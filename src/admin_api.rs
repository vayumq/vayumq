// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! HTTP Admin API (`vayu start --admin ADDR`, like Redpanda's Admin API on 9644): what this node
//! knows that the Kafka protocol does not carry, read-only.
//!
//! * `GET /metrics`: Prometheus text (metrics::prometheus).
//! * `GET /v1/overview`: version, uptime, data dir and its size, fsync mode.
//! * `GET /v1/schedule`: this node's scheduled messages (schedule::STATS is per node).
//! * `GET /v1/live`: the latest 1 s sample of the traffic counters and produce latency, plus the
//!   last 5 minutes (`?history=false` for the latest only).
//!
//! It replaces the in-broker console's /metrics and live view (0.6): the console runs separately
//! and reads this from each node. Security as that console had it: a non-loopback address needs
//! --ssl-cert/--ssl-key (HTTPS) unless --admin-insecure-no-auth; HTTP Basic with a SASL user once
//! users exist or the bind is public; with --authorizer the caller needs DESCRIBE on the cluster
//! (Kafka's DescribeCluster rule). Host and Origin are checked against DNS rebinding.

use std::collections::{HashMap, VecDeque};
use std::convert::Infallible;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use anyhow::Context;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{HeaderMap, Method, Request, Response, StatusCode, body::Incoming, header};
use serde_json::{Value, json};

use crate::auth::{Security, acl, http};
use crate::server::Broker;
use crate::{client, metrics, schedule};

/// Samples kept for charts (1/s).
const HISTORY: usize = 300;
/// Of those, the newest ones keep their per-topic rates.
const HISTORY_TOPICS: usize = 60;
/// Topics per sample (busiest first).
const SAMPLE_TOPICS: usize = 200;

pub struct Admin {
    b: Arc<Broker>,
    sec: Arc<Security>,
    /// Bound to a non-loopback address.
    public: bool,
    insecure_no_auth: bool,
    started: Instant,
    started_ms: i64,
    history: Mutex<VecDeque<Value>>,
    /// Data dir size in bytes, refreshed by the sampler.
    disk: Mutex<u64>,
}

pub async fn serve(
    b: Arc<Broker>,
    addr: &str,
    sec: Arc<Security>,
    tls: Option<Arc<rustls::ServerConfig>>,
    insecure_no_auth: bool,
) -> anyhow::Result<()> {
    let listener = tokio::net::TcpListener::bind(addr).await.with_context(|| format!("admin API listen on {addr}"))?;
    let public = !listener.local_addr()?.ip().is_loopback();
    anyhow::ensure!(
        !public || tls.is_some() || insecure_no_auth,
        "a non-loopback admin API ({addr}) needs HTTPS and a login: pass --ssl-cert/--ssl-key and create users \
         (vayu user add), or bind a loopback address such as 127.0.0.1:9644, or pass --admin-insecure-no-auth"
    );
    let admin = Admin::start(b, sec, public, insecure_no_auth);
    tracing::info!("admin API on {}://{addr}", if tls.is_some() { "https" } else { "http" });
    let service = move |peer: std::net::SocketAddr| {
        let admin = admin.clone();
        hyper::service::service_fn(move |req: Request<Incoming>| {
            let admin = admin.clone();
            async move { Ok::<_, Infallible>(admin.respond(req, peer.ip()).await) }
        })
    };
    match http::serve(listener, tls.map(tokio_rustls::TlsAcceptor::from), "admin API", service).await {}
}

impl Admin {
    fn start(b: Arc<Broker>, sec: Arc<Security>, public: bool, insecure_no_auth: bool) -> Arc<Admin> {
        let a = Arc::new(Admin {
            b,
            sec,
            public,
            insecure_no_auth,
            started: Instant::now(),
            started_ms: client::now_ms(),
            history: Mutex::default(),
            disk: Mutex::new(0),
        });
        tokio::spawn(sampler(a.clone()));
        a
    }

    async fn respond(&self, req: Request<Incoming>, ip: IpAddr) -> Response<Full<Bytes>> {
        let (status, ctype, body) = self.handle(req.method(), req.uri(), req.headers(), ip).await;
        let mut r = Response::new(Full::new(body));
        *r.status_mut() = status;
        let h = r.headers_mut();
        h.insert(header::CONTENT_TYPE, header::HeaderValue::from_static(ctype));
        h.insert(header::CACHE_CONTROL, header::HeaderValue::from_static("no-store"));
        if status == StatusCode::UNAUTHORIZED {
            h.insert(header::WWW_AUTHENTICATE, header::HeaderValue::from_static("Basic realm=\"VayuMQ admin\""));
        }
        r
    }

    async fn handle(
        &self,
        method: &Method,
        uri: &hyper::Uri,
        headers: &HeaderMap,
        ip: IpAddr,
    ) -> (StatusCode, &'static str, Bytes) {
        let json = |s: StatusCode, v: Value| (s, "application/json", Bytes::from(v.to_string()));
        let error = |s: StatusCode, m: &str| json(s, json!({"error": m}));
        let host = headers.get(header::HOST).and_then(|v| v.to_str().ok()).unwrap_or("");
        let origin = headers.get(header::ORIGIN).map(|v| v.to_str().unwrap_or("invalid"));
        if (!self.public && !http::host_ok(host)) || !http::origin_ok(origin, host, self.public) {
            return error(StatusCode::FORBIDDEN, "Host or Origin not allowed");
        }
        let principal = if !self.insecure_no_auth && (self.public || self.sec.has_users()) {
            match http::basic_login(headers, ip, &self.sec).await {
                Some(u) => format!("User:{u}"),
                None => return error(StatusCode::UNAUTHORIZED, "HTTP Basic login required"),
            }
        } else {
            "User:ANONYMOUS".to_string()
        };
        if self.sec.cfg.authorizer
            && !self.sec.allowed(&principal, &ip.to_string(), acl::DESCRIBE, acl::CLUSTER, acl::CLUSTER_NAME)
        {
            return error(StatusCode::FORBIDDEN, "not authorized: needs DESCRIBE on the cluster");
        }
        if method != Method::GET && method != Method::HEAD {
            return error(StatusCode::METHOD_NOT_ALLOWED, "read-only: GET only");
        }
        match uri.path().trim_end_matches('/') {
            "/metrics" => {
                let disk = *self.disk.lock().unwrap();
                match metrics::prometheus(&self.b, self.started.elapsed(), disk).await {
                    Ok(body) => (StatusCode::OK, "text/plain; version=0.0.4; charset=utf-8", Bytes::from(body)),
                    Err(e) => error(StatusCode::INTERNAL_SERVER_ERROR, &e.to_string()),
                }
            }
            "/v1/overview" => json(StatusCode::OK, self.overview()),
            "/v1/schedule" => json(StatusCode::OK, self.schedule()),
            "/v1/live" => {
                let h = self.history.lock().unwrap();
                let mut v = json!({"latest": h.back()});
                if !uri.query().unwrap_or("").split('&').any(|kv| kv == "history=false") {
                    v["history"] = json!(*h);
                }
                json(StatusCode::OK, v)
            }
            _ => error(StatusCode::NOT_FOUND, "not found: /metrics, /v1/overview, /v1/schedule, /v1/live"),
        }
    }

    fn overview(&self) -> Value {
        let topics = self.b.store.topics();
        // Topics acking before fsync (flush.messages above 1, docs/replication.md); the default fsyncs first.
        let flush: Vec<Value> = topics
            .iter()
            .filter_map(|t| {
                let cfg = self.b.store.topic_configs(&t.name)?;
                let n: i64 = cfg.iter().find(|c| c.0 == "flush.messages")?.1.parse().ok()?;
                (n > 1).then(|| json!({"topic": t.name, "flush_messages": n}))
            })
            .collect();
        json!({
            "kind": "vayumq",
            "version": env!("CARGO_PKG_VERSION"),
            // "Community" (vayu), or the edition of a build with an extension, and its licence.
            "edition": crate::ext::edition(),
            "licence": crate::ext::licence_summary(self.b.store.dir()),
            "node_id": self.b.node_id,
            "bootstrap": format!("{}:{}", self.b.host, self.b.port),
            "uptime_s": self.started.elapsed().as_secs(),
            "started_ms": self.started_ms,
            "data_dir": self.b.store.dir().display().to_string(),
            "data_bytes": *self.disk.lock().unwrap(),
            "topics": topics.len(),
            "partitions": topics.iter().map(|t| t.partitions as i64).sum::<i64>(),
            "fsync_before_ack": true,
            "ack_before_fsync_topics": flush,
            // Seconds a broker may stay down before its copies are made again elsewhere; 0: never.
            // null on a single broker.
            "auto_repair_after_secs": self.b.cluster.as_ref().map(|c| c.repair_after_secs()),
            "schedule_topic": schedule::TOPIC,
        })
    }

    fn schedule(&self) -> Value {
        let stats = schedule::STATS.lock().unwrap().clone();
        let parts = self.b.store.partition_stats(schedule::TOPIC).unwrap_or_default();
        let list: Vec<Value> = stats
            .iter()
            .map(|(p, (pending, more, next))| {
                let s = parts.get(*p as usize);
                json!({"partition": p, "pending": pending, "more_beyond_index": more, "next_due": next,
                       "log_bytes": s.map(|s| s.bytes), "end": s.map(|s| s.end)})
            })
            .collect();
        let mut upcoming: Vec<i64> = schedule::UPCOMING.lock().unwrap().values().flatten().copied().collect();
        upcoming.sort_unstable();
        upcoming.truncate(schedule::UPCOMING_MAX);
        json!({"node_id": self.b.node_id, "topic": schedule::TOPIC, "partitions": list, "upcoming": upcoming,
               "delivered_total": schedule::DELIVERED.load(std::sync::atomic::Ordering::Relaxed),
               "headers": {"target": schedule::H_TARGET, "at": schedule::H_AT, "after": schedule::H_AFTER}})
    }
}

/// One sample a second of the lock-free counters in metrics.rs: records and bytes in and out,
/// produce latency p50/p99 over that second, connections, busiest topics, scheduled messages.
async fn sampler(a: Arc<Admin>) {
    let mut tick = tokio::time::interval(Duration::from_secs(1));
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut prev = (Instant::now(), metrics::TOTAL.get(), metrics::PRODUCE_LATENCY.snapshot().0, HashMap::new(), 0u64);
    let mut n = 0u64;
    loop {
        tick.tick().await;
        if n.is_multiple_of(10) {
            let dir = a.b.store.dir().to_path_buf();
            if let Ok(size) = tokio::task::spawn_blocking(move || dir_size(&dir)).await {
                *a.disk.lock().unwrap() = size;
            }
        }
        n += 1;
        let now = Instant::now();
        let secs = now.duration_since(prev.0).as_secs_f64().max(1e-3);
        let rate = |a: u64, b: u64| a.saturating_sub(b) as f64 / secs;
        let total = metrics::TOTAL.get();
        let (lat, _) = metrics::PRODUCE_LATENCY.snapshot();
        let window: [u64; metrics::BUCKETS] = std::array::from_fn(|i| lat[i].saturating_sub(prev.2[i]));
        let ms = |q| metrics::quantile(&window, q).map(|us| (us / 10.0).round() / 100.0);
        let traffic: HashMap<String, [u64; 4]> = a.b.store.traffic().into_iter().collect();
        let mut topics: Vec<(&String, [f64; 4])> = traffic
            .iter()
            .map(|(t, r)| {
                let p = prev.3.get(t).copied().unwrap_or(*r);
                (t, std::array::from_fn(|i| rate(r[i], p[i]).round()))
            })
            .filter(|(_, r)| r.iter().any(|x| *x > 0.0))
            .collect();
        topics.sort_by(|a, b| (b.1[1] + b.1[3]).total_cmp(&(a.1[1] + a.1[3])));
        topics.truncate(SAMPLE_TOPICS);
        let delivered = schedule::DELIVERED.load(std::sync::atomic::Ordering::Relaxed);
        let pending: usize = schedule::STATS.lock().unwrap().values().map(|s| s.0).sum();
        let sample = json!({
            "t": client::now_ms(),
            "in": [rate(total[0], prev.1[0]).round(), rate(total[1], prev.1[1]).round()],
            "out": [rate(total[2], prev.1[2]).round(), rate(total[3], prev.1[3]).round()],
            "p50": ms(0.5), "p99": ms(0.99),
            "conns": metrics::CONNECTIONS.load(std::sync::atomic::Ordering::Relaxed),
            "topics": topics.iter().map(|(t, r)| ((*t).clone(), json!(r))).collect::<serde_json::Map<_, _>>(),
            "sched": {"pending": pending, "delivered": rate(delivered, prev.4).round()},
        });
        {
            let mut h = a.history.lock().unwrap();
            if h.len() >= HISTORY {
                h.pop_front();
            }
            h.push_back(sample);
            let len = h.len();
            if len > HISTORY_TOPICS {
                h[len - HISTORY_TOPICS - 1].as_object_mut().unwrap().remove("topics");
            }
        }
        prev = (now, total, lat, traffic, delivered);
    }
}

fn dir_size(dir: &std::path::Path) -> u64 {
    let Ok(rd) = std::fs::read_dir(dir) else { return 0 };
    rd.flatten()
        .map(|e| match e.metadata() {
            Ok(m) if m.is_dir() => dir_size(&e.path()),
            Ok(m) => m.len(),
            Err(_) => 0,
        })
        .sum()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{self, scram};
    use crate::{data, group};
    use base64::Engine;

    async fn admin(authorizer: bool, user: bool) -> (Arc<Admin>, std::path::PathBuf) {
        let dir = std::env::temp_dir().join(format!("vayu-admin-{}", uuid::Uuid::new_v4()));
        let b = Arc::new(Broker {
            store: data::Store::open(&dir).unwrap(),
            groups: group::Coordinator::open(&dir).unwrap(),
            txn: crate::txn::Coordinator::open(&dir).unwrap(),
            node_id: 0,
            host: "localhost".into(),
            port: 0,
            listeners: vec![],
            default_partitions: 1,
            cluster: None,
        });
        b.store.create_topic("fast", 1).unwrap();
        b.store.set_topic_configs("fast", &[("flush.messages".into(), Some("1000".into()))]).unwrap();
        let cfg = auth::Config { authorizer, super_users: vec!["User:root".into()], ..Default::default() };
        let sec = Arc::new(Security::open(&dir, cfg).unwrap());
        if user {
            sec.alter_users(|u| {
                for name in ["alice", "root"] {
                    u.entry(name.into())
                        .or_default()
                        .insert(scram::Mechanism::Sha512, scram::new_credential(scram::Mechanism::Sha512, "pw", 4096));
                }
            })
            .await
            .unwrap();
        }
        (Admin::start(b, sec, false, false), dir)
    }

    async fn get(a: &Admin, path: &str, user: Option<&str>) -> (StatusCode, Value) {
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "127.0.0.1:9644".parse().unwrap());
        if let Some(u) = user {
            let b = base64::engine::general_purpose::STANDARD.encode(format!("{u}:pw"));
            h.insert(header::AUTHORIZATION, format!("Basic {b}").parse().unwrap());
        }
        let (s, _, body) = a.handle(&Method::GET, &path.parse().unwrap(), &h, "127.0.0.1".parse().unwrap()).await;
        (s, serde_json::from_slice(&body).unwrap_or(Value::Null))
    }

    /// Request headers must arrive within 30 s (hyper's header_read_timeout only applies with a
    /// timer): a client that never finishes them is dropped. Before, it held its connection for ever.
    #[tokio::test(start_paused = true)]
    async fn unfinished_request_headers_close_the_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let (a, dir) = admin(false, false).await;
        let addr = "127.0.0.1:58391";
        tokio::spawn(serve(a.b.clone(), addr, a.sec.clone(), None, false));
        let mut s = loop {
            match tokio::net::TcpStream::connect(addr).await {
                Ok(s) => break s,
                Err(_) => tokio::time::sleep(Duration::from_millis(10)).await,
            }
        };
        s.write_all(b"GET /v1/overview HTTP/1.1\r\nHost: localhost\r\n").await.unwrap();
        // Paused time jumps ahead as soon as the runtime is idle: let the kernel deliver the
        // accept and the bytes first (a real wait), so the server has started its 30 s timer
        // before the 40 s one below can fire. Without it the test failed under load.
        std::thread::sleep(std::time::Duration::from_millis(200));
        let r = tokio::time::timeout(Duration::from_secs(40), s.read_to_end(&mut vec![])).await;
        let _ = std::fs::remove_dir_all(&dir);
        assert!(matches!(r, Ok(Ok(_))), "connection still open after 40 s: {r:?}");
    }

    #[tokio::test]
    async fn login_once_users_exist() {
        let (a, dir) = admin(false, false).await;
        let (s, v) = get(&a, "/v1/overview", None).await;
        assert_eq!(s, StatusCode::OK);
        assert_eq!(v["fsync_before_ack"], true);
        assert_eq!(v["auto_repair_after_secs"], Value::Null, "one broker has nowhere to copy to");
        assert_eq!((&v["edition"], &v["licence"]), (&json!("Community"), &Value::Null));
        assert_eq!(v["ack_before_fsync_topics"], json!([{"topic": "fast", "flush_messages": 1000}]));
        let (a, dir2) = admin(false, true).await;
        assert_eq!(get(&a, "/v1/overview", None).await.0, StatusCode::UNAUTHORIZED);
        assert_eq!(get(&a, "/metrics", Some("alice")).await.0, StatusCode::OK);
        assert_eq!(get(&a, "/v1/schedule", Some("alice")).await.1["topic"], schedule::TOPIC);
        assert_eq!(get(&a, "/v1/live?history=false", Some("alice")).await.1.get("history"), None);
        assert_eq!(get(&a, "/v1/nope", Some("alice")).await.0, StatusCode::NOT_FOUND);
        let mut h = HeaderMap::new();
        h.insert(header::HOST, "evil.example:9644".parse().unwrap());
        let r = a.handle(&Method::GET, &"/metrics".parse().unwrap(), &h, "127.0.0.1".parse().unwrap()).await;
        assert_eq!(r.0, StatusCode::FORBIDDEN, "DNS rebinding: Host must be loopback");
        for d in [dir, dir2] {
            std::fs::remove_dir_all(d).unwrap();
        }
    }

    #[tokio::test]
    async fn authorizer_needs_describe_cluster() {
        let (a, dir) = admin(true, true).await;
        assert_eq!(get(&a, "/v1/overview", Some("alice")).await.0, StatusCode::FORBIDDEN);
        assert_eq!(get(&a, "/metrics", Some("root")).await.0, StatusCode::OK, "super user");
        a.sec
            .add_acls(vec![acl::Acl {
                resource_type: acl::CLUSTER,
                name: acl::CLUSTER_NAME.into(),
                pattern: acl::LITERAL,
                principal: "User:alice".into(),
                host: "*".into(),
                operation: acl::DESCRIBE,
                permission: acl::ALLOW,
            }])
            .await
            .unwrap();
        assert_eq!(get(&a, "/v1/overview", Some("alice")).await.0, StatusCode::OK);
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test]
    async fn public_bind_needs_tls() {
        let b = admin(false, false).await;
        let e = serve(b.0.b.clone(), "0.0.0.0:0", b.0.sec.clone(), None, false).await.unwrap_err();
        assert!(e.to_string().contains("--admin-insecure-no-auth"), "{e}");
        std::fs::remove_dir_all(b.1).unwrap();
    }
}
