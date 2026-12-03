// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 VayuMQ authors

//! `vayu`: the broker (`vayu start`) and its client tools in one binary. This file parses the
//! command line (clap) and wires the broker together: data dir -> `data::Store`, groups ->
//! `group::Coordinator`, security -> `auth::Security`, then `server::run` for the Kafka
//! listeners plus the optional scheduler, console and MCP server. See CONTRIBUTING.md for the
//! code map (file -> responsibility -> Kafka class).

mod admin;
mod auth;
mod banner_art;
mod bench;
mod cdc;
mod cli;
mod client;
mod cluster;
mod console;
mod data;
mod group;
mod mcp;
mod metrics;
mod schedule;
mod server;

use std::sync::Arc;

use clap::{Parser, Subcommand};

/// VayuMQ - Kafka-compatible streaming. One binary: broker, CLI and benchmark.
#[derive(Parser)]
#[command(name = "vayu", version, arg_required_else_help = true)]
struct Cli {
    /// Broker to connect to (client commands; default localhost:9092). `vayu console` takes it
    /// several times, one cluster each: [NAME=]host:port[,host:port...]
    #[arg(short, long, global = true, visible_alias = "bootstrap-server", env = "VAYU_BOOTSTRAP", action = clap::ArgAction::Append)]
    bootstrap: Vec<String>,
    #[command(flatten)]
    security: client::SecurityArgs,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Run the broker
    Start(Start),
    /// Create, list, describe and delete topics
    #[command(subcommand)]
    Topic(cli::Topic),
    /// Send lines from stdin to a topic, one record per line
    Produce(cli::Produce),
    /// Print records of a topic to stdout
    Consume(cli::Consume),
    /// MCP server on stdio so AI agents can use topics (read-only unless --allow-writes)
    Mcp(mcp::Mcp),
    /// Load-test any Kafka-compatible broker: throughput and latency percentiles
    Bench(bench::Bench),
    /// Web console for any Kafka-compatible cluster (Apache Kafka, Redpanda, VayuMQ)
    Console(ConsoleCmd),
    /// Add, list and delete SASL/SCRAM users
    #[command(subcommand)]
    User(auth::cli::User),
    /// Add, list and remove ACLs (like kafka-acls.sh)
    #[command(subcommand)]
    Acl(auth::cli::Acl),
    /// Stream database changes (Postgres CDC) into topics, built into the broker
    #[command(subcommand)]
    Cdc(cdc::Cdc),
    /// Print the version
    Version,
}

#[derive(clap::Args)]
struct Start {
    /// Addresses to listen on for Kafka clients, comma-separated [PROTOCOL://]host:port with
    /// PROTOCOL one of PLAINTEXT (default), SSL, SASL_PLAINTEXT, SASL_SSL (Kafka `listeners`),
    /// e.g. SASL_SSL://0.0.0.0:9093,PLAINTEXT://127.0.0.1:9092
    #[arg(long, env = "VAYUMQ_LISTEN", default_value = "0.0.0.0:9092")]
    listen: String,
    /// TLS certificate chain (PEM) for SSL / SASL_SSL listeners and an HTTPS console
    #[arg(long, env = "VAYUMQ_SSL_CERT", requires = "ssl_key")]
    ssl_cert: Option<String>,
    /// TLS private key (PEM: PKCS#8, PKCS#1 or SEC1)
    #[arg(long, env = "VAYUMQ_SSL_KEY", requires = "ssl_cert")]
    ssl_key: Option<String>,
    /// CA (PEM) that signs client certificates, for --ssl-client-auth
    #[arg(long, env = "VAYUMQ_SSL_CA")]
    ssl_ca: Option<String>,
    /// Client certificates on TLS listeners (Kafka ssl.client.auth); on SSL listeners the
    /// certificate's subject DN becomes the principal, e.g. User:CN=alice,O=Acme
    #[arg(long, env = "VAYUMQ_SSL_CLIENT_AUTH", value_enum, default_value = "none")]
    ssl_client_auth: auth::tls::ClientAuth,
    /// SASL mechanisms offered on SASL listeners (Kafka sasl.enabled.mechanisms): any of
    /// SCRAM-SHA-256, SCRAM-SHA-512, PLAIN. PLAIN sends the password itself: use it with SASL_SSL.
    #[arg(
        long,
        env = "VAYUMQ_SASL_ENABLED_MECHANISMS",
        default_value = "SCRAM-SHA-256,SCRAM-SHA-512",
        value_delimiter = ','
    )]
    sasl_enabled_mechanisms: Vec<String>,
    /// Enforce ACLs (Kafka authorizer.class.name=StandardAuthorizer). Manage them with
    /// `vayu acl` or kafka-acls.sh
    #[arg(long, env = "VAYUMQ_AUTHORIZER")]
    authorizer: bool,
    /// Principals that bypass ACLs, semicolon-separated (Kafka super.users), e.g. User:admin
    #[arg(long, env = "VAYUMQ_SUPER_USERS", value_delimiter = ';')]
    super_users: Vec<String>,
    /// Allow an action on a resource that has no ACLs at all (Kafka allow.everyone.if.no.acl.found)
    #[arg(long, env = "VAYUMQ_ALLOW_EVERYONE_IF_NO_ACL_FOUND")]
    allow_everyone_if_no_acl_found: bool,
    /// SASL session lifetime; clients must re-authenticate before it ends (Kafka
    /// connections.max.reauth.ms, KIP-368). 0 = never
    #[arg(long, env = "VAYUMQ_CONNECTIONS_MAX_REAUTH_MS", default_value_t = 0)]
    connections_max_reauth_ms: i64,
    /// Where topics and offsets are stored
    #[arg(long, env = "VAYUMQ_DATA_DIR", default_value = "./data")]
    data_dir: String,
    /// Host name clients are told to connect to
    #[arg(long, env = "VAYUMQ_ADVERTISED_HOST", default_value = "localhost")]
    advertised_host: String,
    /// Port clients are told to connect to (default: the --listen port; set it when
    /// a container maps the port, e.g. `-p 9393:9092` needs 9393). With several listeners
    /// it applies to the first; the others advertise their own port
    #[arg(long, env = "VAYUMQ_ADVERTISED_PORT")]
    advertised_port: Option<i32>,
    /// This node's id in a cluster (Kafka node.id); needs --peers
    #[arg(long, env = "VAYUMQ_NODE_ID", requires = "peers")]
    node_id: Option<i32>,
    /// Every node of the cluster with its internal (Raft + replication) address, this one included,
    /// e.g. 1@host1:9193,2@host2:9193,3@host3:9193. Without it the broker runs as a single node
    #[arg(long, env = "VAYUMQ_PEERS", requires = "node_id")]
    peers: Option<String>,
    /// Certificate (PEM) this node shows the other nodes. With --cluster-ssl-key and
    /// --cluster-ssl-ca, node-to-node traffic is mutual TLS (default: --ssl-cert/--ssl-key/--ssl-ca
    /// when all three are given). Each node's certificate needs its --peers host name or IP
    /// (subjectAltName) and both serverAuth and clientAuth key usage
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_CERT", requires_all = ["cluster_ssl_key", "cluster_ssl_ca"])]
    cluster_ssl_cert: Option<String>,
    /// Private key (PEM) of --cluster-ssl-cert
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_KEY", requires = "cluster_ssl_cert")]
    cluster_ssl_key: Option<String>,
    /// CA (PEM) that signs every node's certificate; only nodes with such a certificate connect.
    /// With --authorizer, a node's principal (User:<certificate subject>) must also be in
    /// --super-users or be allowed ClusterAction on the cluster, as in Kafka
    #[arg(long, env = "VAYUMQ_CLUSTER_SSL_CA", requires = "cluster_ssl_cert")]
    cluster_ssl_ca: Option<String>,
    /// Replication factor of topics created without one (default: 3, or the node count if smaller)
    #[arg(long, env = "VAYUMQ_DEFAULT_REPLICATION_FACTOR")]
    default_replication_factor: Option<i32>,
    /// Partitions for auto-created topics and CreateTopics with no count
    #[arg(long, env = "VAYUMQ_DEFAULT_PARTITIONS", default_value_t = 1)]
    default_partitions: i32,
    /// Also serve MCP (Streamable HTTP) at http://ADDR/mcp; loopback only
    #[arg(long, value_name = "ADDR", num_args = 0..=1, default_missing_value = "127.0.0.1:9093")]
    mcp: Option<String>,
    /// Enable MCP write tools (create_topic, delete_topic, produce)
    #[arg(long, requires = "mcp")]
    mcp_allow_writes: bool,
    /// Serve the web console (live traffic, topics, messages, groups) and /metrics at http://ADDR.
    /// Requires a login once SASL users exist; a non-loopback ADDR needs that login plus
    /// --ssl-cert (HTTPS), or --console-insecure-no-auth
    #[arg(long, value_name = "ADDR", num_args = 0..=1, default_missing_value = "127.0.0.1:9080")]
    console: Option<String>,
    /// Let the console create/delete topics and produce test messages
    #[arg(long, requires = "console")]
    console_allow_writes: bool,
    /// Serve the console without login or TLS, on any address (trusted networks only)
    #[arg(long, requires = "console")]
    console_insecure_no_auth: bool,
    /// Console settings file: other clusters to show and data-masking rules
    /// (default ~/.config/vayu/console.toml)
    #[arg(long, value_name = "PATH", env = "VAYU_CONSOLE_CONFIG", requires = "console")]
    console_config: Option<std::path::PathBuf>,
}

/// Mutual TLS on the internal port when cluster certificates are given; else a loud warning.
fn cluster_tls(s: &Start, sec: &Arc<auth::Security>) -> anyhow::Result<()> {
    let certs = match (&s.cluster_ssl_cert, &s.cluster_ssl_key, &s.cluster_ssl_ca) {
        (Some(c), Some(k), Some(ca)) => Some((c, k, ca)),
        _ => match (&s.ssl_cert, &s.ssl_key, &s.ssl_ca) {
            (Some(c), Some(k), Some(ca)) => Some((c, k, ca)),
            _ => None,
        },
    };
    let Some((cert, key, ca)) = certs else {
        tracing::warn!(
            "cluster: node-to-node traffic is NOT encrypted or authenticated: anyone who reaches a --peers port can read data or act as a node. Give --cluster-ssl-cert, --cluster-ssl-key and --cluster-ssl-ca, or keep these ports on a private network"
        );
        return Ok(());
    };
    let sec = sec.clone();
    cluster::rpc::use_tls(cluster::rpc::Tls {
        server: auth::tls::server_config(cert, key, Some(ca), auth::tls::ClientAuth::Required)?,
        client: auth::tls::client_config(ca, Some(cert), Some(key))?,
        authorize: Box::new(move |principal, ip| {
            sec.allowed(
                principal,
                &ip.to_string(),
                auth::acl::CLUSTER_ACTION,
                auth::acl::CLUSTER,
                auth::acl::CLUSTER_NAME,
            )
        }),
    });
    tracing::info!("cluster: node-to-node traffic is mutual TLS (certificate {cert}, CA {ca})");
    Ok(())
}

/// `vayu console`: the web console on its own, for clusters it reaches over the Kafka protocol.
/// Clusters come from --bootstrap (with the global --tls/--ca/--sasl-mechanism/--username flags
/// and VAYU_PASSWORD) and from the settings file, where the Settings page saves them.
#[derive(clap::Args)]
struct ConsoleCmd {
    /// Address to serve the console on
    #[arg(long, env = "VAYU_CONSOLE_LISTEN", default_value = "127.0.0.1:9080")]
    listen: String,
    /// Settings file: clusters and masking rules, saved with mode 600
    /// (default ~/.config/vayu/console.toml). Login users live next to it (users.json, see
    /// `vayu user add NAME --data-dir DIR`); once one exists the console asks for a login
    #[arg(long, value_name = "PATH", env = "VAYU_CONSOLE_CONFIG")]
    config: Option<std::path::PathBuf>,
    /// Let the console change the --bootstrap clusters (create topics, produce, reset offsets, ...)
    #[arg(long)]
    allow_writes: bool,
    /// TLS certificate (PEM) to serve the console over HTTPS (needed on a non-loopback --listen)
    #[arg(long, requires = "ssl_key")]
    ssl_cert: Option<String>,
    /// TLS private key (PEM)
    #[arg(long, requires = "ssl_cert")]
    ssl_key: Option<String>,
    /// Serve without login or TLS on any address (trusted networks only)
    #[arg(long)]
    insecure_no_auth: bool,
}

/// Startup banner: the cloud-and-breeze art blows in (about 0.6 s) when stderr is a
/// terminal. Plain text when piped or logged; static art with NO_COLOR or VAYU_NO_ANIMATION.
fn banner(listen: &str, data_dir: &str, port: i32) {
    use std::io::{IsTerminal, Write};
    let ver = env!("CARGO_PKG_VERSION");
    let tty = std::io::stderr().is_terminal();
    let color = tty && std::env::var_os("NO_COLOR").is_none();
    let animate = color && std::env::var_os("VAYU_NO_ANIMATION").is_none();
    let mut err = std::io::stderr().lock();
    if tty {
        let frames: &[[&str; banner_art::FRAMES[0].len()]] =
            if animate { &banner_art::FRAMES } else { &banner_art::FRAMES[banner_art::FRAMES.len() - 1..] };
        let strip = |l: &str| l.split('\x1b').map(|p| p.find('m').map_or(p, |i| &p[i + 1..])).collect::<String>();
        let _ = write!(err, "\n\x1b[?25l"); // hide cursor while animating
        for (i, frame) in frames.iter().enumerate() {
            if i > 0 {
                let _ = write!(err, "\x1b[{}A", frame.len()); // back to the top of the art
            }
            for line in frame {
                let _ = if color { writeln!(err, "\x1b[2K  {line}") } else { writeln!(err, "  {}", strip(line)) };
            }
            let _ = err.flush();
            if i + 1 < frames.len() {
                std::thread::sleep(std::time::Duration::from_millis(45));
            }
        }
        let _ = write!(err, "\x1b[?25h");
    }
    let (s, b, d, r) = if color { ("\x1b[38;5;208m", "\x1b[1m", "\x1b[2m", "\x1b[0m") } else { ("", "", "", "") };
    let _ = writeln!(
        err,
        r#"
   {b}VayuMQ {ver}{r} {d}·{r} Kafka-compatible streaming {d}·{r} {s}Simple. Fast. Proven.{r}

   {d}Kafka API{r}   {b}{listen}{r}
   {d}Data dir{r}    {data_dir}
   {d}License{r}     AGPL-3.0

   {d}Try it:{r}  echo hi | vayu produce hello -b localhost:{port}
            vayu consume hello -b localhost:{port} --from-beginning
"#
    );
}

#[tokio::main]
async fn main() -> anyhow::Result<()> {
    let cli = Cli::parse();
    let b = cli.bootstrap.first().map_or("localhost:9092", String::as_str);
    if !matches!(cli.cmd, Cmd::Start(_) | Cmd::Console(_)) {
        client::set_security(&cli.security)?;
    }
    match cli.cmd {
        Cmd::Start(s) => start(s).await,
        Cmd::Topic(t) => cli::topic(b, t).await,
        Cmd::Produce(p) => cli::produce(b, p).await,
        Cmd::Consume(c) => cli::consume(b, c).await,
        Cmd::Mcp(m) => mcp::run(b, m).await,
        Cmd::Bench(x) => bench::run(b, x).await,
        Cmd::Console(c) => console_cmd(c, &cli.bootstrap, &cli.security).await,
        Cmd::User(u) => auth::cli::user(b, u).await,
        Cmd::Acl(a) => auth::cli::acl(b, a).await,
        Cmd::Cdc(c) => cdc::cli(b, c).await,
        Cmd::Version => {
            println!("vayu {}", env!("CARGO_PKG_VERSION"));
            Ok(())
        }
    }
}

async fn start(s: Start) -> anyhow::Result<()> {
    // openraft logs every vote and heartbeat at info.
    tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info,openraft=warn".into()),
        )
        .init();
    let port_of = |addr: &str| -> anyhow::Result<i32> {
        addr.rsplit(':').next().unwrap_or_default().parse().map_err(|_| anyhow::anyhow!("bad listen address {addr}"))
    };
    let parsed = server::parse_listeners(&s.listen)?;
    anyhow::ensure!(!parsed.is_empty(), "--listen is empty");
    let listeners = parsed
        .iter()
        .enumerate()
        .map(|(i, (protocol, addr))| {
            let advertised_port = match s.advertised_port.filter(|_| i == 0) {
                Some(p) => p,
                None => port_of(addr)?,
            };
            Ok(server::Listener { protocol: *protocol, addr: addr.clone(), advertised_port })
        })
        .collect::<anyhow::Result<Vec<_>>>()?;
    let port = listeners[0].advertised_port;
    for m in &s.sasl_enabled_mechanisms {
        anyhow::ensure!(
            matches!(m.as_str(), "PLAIN" | "SCRAM-SHA-256" | "SCRAM-SHA-512"),
            "unsupported SASL mechanism {m} (use PLAIN, SCRAM-SHA-256, SCRAM-SHA-512)"
        );
    }
    let sec = Arc::new(auth::Security::open(
        s.data_dir.as_ref(),
        auth::Config {
            authorizer: s.authorizer,
            super_users: s.super_users.iter().map(|u| u.trim().to_string()).filter(|u| !u.is_empty()).collect(),
            allow_if_no_acl: s.allow_everyone_if_no_acl_found,
            mechanisms: s.sasl_enabled_mechanisms.clone(),
            reauth_ms: s.connections_max_reauth_ms.max(0),
        },
    )?);
    let tls = match (&s.ssl_cert, &s.ssl_key) {
        (Some(c), Some(k)) => Some(auth::tls::server_config(c, k, s.ssl_ca.as_deref(), s.ssl_client_auth)?),
        _ => None,
    };
    banner(&s.listen, &s.data_dir, port);
    if listeners.iter().any(|l| l.protocol.sasl()) && !sec.has_users() {
        tracing::warn!(
            "SASL listener but no users yet: add one with `vayu user add NAME --data-dir {}` (broker stopped) or kafka-configs.sh",
            s.data_dir
        );
    }
    if listeners.iter().any(|l| l.protocol == server::Protocol::SaslPlaintext)
        && s.sasl_enabled_mechanisms.iter().any(|m| m == "PLAIN")
    {
        tracing::warn!("PLAIN on a SASL_PLAINTEXT listener sends passwords in clear text; prefer SASL_SSL or SCRAM");
    }
    if s.authorizer && sec.cfg.super_users.is_empty() {
        tracing::warn!(
            "--authorizer without --super-users: only ACLs grant access, and none can be added without an ACL allowing ALTER on the cluster"
        );
    }
    let store = data::Store::open(s.data_dir.as_ref())?;
    let (cluster, internal) = match (&s.peers, s.node_id) {
        (Some(peers), Some(me)) => {
            let peers = cluster::parse_peers(peers)?;
            let rf = s.default_replication_factor.unwrap_or(3).clamp(1, peers.len() as i32);
            cluster_tls(&s, &sec)?;
            store.enter_cluster_mode(me)?;
            let (c, l) = cluster::Cluster::open(me, peers, s.data_dir.as_ref(), rf).await?;
            (Some(c), Some(l))
        }
        _ => (None, None),
    };
    let broker = Arc::new(server::Broker {
        store,
        groups: group::Coordinator::open(s.data_dir.as_ref())?,
        node_id: s.node_id.unwrap_or(0),
        host: s.advertised_host,
        port,
        default_partitions: s.default_partitions,
        cluster,
    });
    match internal {
        Some(l) => {
            // Limit: scheduled topics and CDC are single-node only for now (docs/replication.md)
            tracing::warn!("cluster mode: scheduled topics (vayu.schedule) and built-in CDC are not available yet");
            cluster::run(broker.clone(), l, sec.clone());
        }
        None => {
            schedule::spawn(broker.clone())?;
            cdc::spawn(broker.clone())?;
        }
    }
    // The MCP server is a Kafka client of this broker over loopback, on a listener without TLS.
    let mcp_listener = listeners
        .iter()
        .find(|l| !l.protocol.tls())
        .map(|l| (format!("127.0.0.1:{}", port_of(&l.addr).unwrap_or(9092)), l.protocol.sasl()));
    if s.mcp.is_some() && mcp_listener.is_none() {
        anyhow::bail!(
            "--mcp needs a PLAINTEXT or SASL_PLAINTEXT listener to talk to the broker over loopback, e.g. --listen ...,SASL_PLAINTEXT://127.0.0.1:9094"
        );
    }
    let mcp = async {
        match (&s.mcp, mcp_listener) {
            (Some(addr), Some((bootstrap, sasl))) => {
                mcp::serve_http(addr, bootstrap, s.mcp_allow_writes, sec.clone(), sasl).await
            }
            _ => std::future::pending().await,
        }
    };
    let console = async {
        match s.console.clone() {
            Some(addr) => {
                let opts = console::Opts {
                    addr,
                    allow_writes: s.console_allow_writes,
                    insecure_no_auth: s.console_insecure_no_auth,
                    mcp: s.mcp.clone(),
                    sec: sec.clone(),
                    tls: tls.clone(),
                    config: s.console_config.clone().unwrap_or_else(console::default_config_path),
                    extra: vec![],
                    ext: None,
                };
                console::serve(Some(broker.clone()), opts).await
            }
            None => std::future::pending().await,
        }
    };
    tokio::try_join!(server::run(broker.clone(), listeners, sec.clone(), tls.clone()), mcp, console).map(|_| ())
}

async fn console_cmd(c: ConsoleCmd, bootstrap: &[String], security: &client::SecurityArgs) -> anyhow::Result<()> {
    tracing_subscriber::fmt()
        .with_env_filter(tracing_subscriber::EnvFilter::try_from_default_env().unwrap_or_else(|_| "info".into()))
        .init();
    let config = c.config.unwrap_or_else(console::default_config_path);
    let mut extra: Vec<console::ClusterCfg> = vec![];
    for (i, b) in bootstrap.iter().enumerate() {
        let (name, servers) = match b.split_once('=') {
            Some((n, s)) => (n.trim().to_string(), s.trim().to_string()),
            None => (b.trim().to_string(), b.trim().to_string()),
        };
        let mut id: String =
            name.to_lowercase().chars().map(|c| if c.is_ascii_alphanumeric() { c } else { '-' }).collect();
        id = format!("cli-{}", id.trim_matches('-'));
        if extra.iter().any(|x| x.id == id) {
            id = format!("{id}-{i}");
        }
        extra.push(console::ClusterCfg {
            id,
            name,
            bootstrap: servers,
            tls: security.tls || security.ca.is_some(),
            ca: security.ca.clone(),
            sasl_mechanism: security.sasl_mechanism.as_ref().map(|m| m.to_ascii_uppercase()),
            username: security.username.clone(),
            password: security.password.clone(),
            password_env: None,
            writes: c.allow_writes,
        });
    }
    let users_dir = config.parent().map(|p| p.to_path_buf()).unwrap_or_default();
    let sec = Arc::new(auth::Security::open(&users_dir, auth::Config::default())?);
    let tls = match (&c.ssl_cert, &c.ssl_key) {
        (Some(cert), Some(key)) => Some(auth::tls::server_config(cert, key, None, auth::tls::ClientAuth::None)?),
        _ => None,
    };
    let opts = console::Opts {
        addr: c.listen,
        allow_writes: false,
        insecure_no_auth: c.insecure_no_auth,
        mcp: None,
        sec,
        tls,
        config,
        extra,
        ext: None,
    };
    console::serve(None, opts).await
}
