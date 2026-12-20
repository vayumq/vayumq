// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Protocol fuzzing over TCP against the real `vayu` binary, on stable Rust, std only.
//!
//!   cargo test --release --test fuzz -- --nocapture                 # 20,000 cases, random seed
//!   FUZZ_SEED=123 FUZZ_CASES=100000 cargo test --release --test fuzz -- --nocapture
//!   FUZZ_SEED=123 FUZZ_FROM=4000 FUZZ_CASES=4500 ...                # replay a failing round
//!
//! Seeds are real client requests in tests/fuzz-corpus/ (recorded by tests/fuzz_capture.py from
//! the compat clients: Java, librdkafka, franz-go, kafkajs, against VayuMQ and Apache Kafka).
//! Each case opens a connection and sends random, truncated, oversized-length or mutated frames
//! (mutation ideas from Tansu/Nisshi's fuzz/ and Iggy's listener_robustness_tests.rs). The broker
//! may close the connection, but it must never exit, panic, stop answering, or leak fds/memory.
//! Finally every unmodified seed is replayed and must get the same answer/no-answer as before fuzzing.
//! A second test, `known_crashers`, replays tests/fuzz-repro/ (inputs that once killed or froze
//! the broker): add each new find there.

use std::io::{Read, Write};
use std::net::{Shutdown, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::LazyLock;
use std::time::{Duration, Instant};
use std::{env, fs, thread};

/// Listener ports are FUZZ_PORT_BASE (default 21150) to +3, so checkouts fuzzing side by side
/// don't probe each other's brokers. Below Linux's ephemeral range (32768-60999, macOS
/// 49152-65535): there any outgoing connection, these tests' own clients included, can hold the
/// port first (CI saw "Address already in use" at the old default, 49150).
fn port(i: u16) -> u16 {
    env::var("FUZZ_PORT_BASE").ok().and_then(|v| v.parse().ok()).unwrap_or(21150) + i
}
static ADDR: LazyLock<String> = LazyLock::new(|| format!("127.0.0.1:{}", port(0)));
static REPRO_ADDR: LazyLock<String> = LazyLock::new(|| format!("127.0.0.1:{}", port(1)));
/// SASL fuzzing: fuzz cases go to 127.0.0.1; the liveness probe logs in from another loopback
/// address (IPv6 ::1, or 127.0.0.2 where the machine has no IPv6, like some CI runners), so the
/// broker's per-IP brake on failed logins (which the fuzzing trips at once) doesn't block it.
static SASL_ADDR: LazyLock<String> = LazyLock::new(|| format!("127.0.0.1:{}", port(2)));
static SASL_PROBE_ADDR: LazyLock<String> = LazyLock::new(|| {
    let ip = if std::net::TcpListener::bind("[::1]:0").is_ok() { "[::1]" } else { "127.0.0.2" };
    format!("{ip}:{}", port(3))
});
const WORKERS: usize = 8;
const ROUND: usize = 500; // cases between liveness checks
const MAX_FRAME: i32 = 100 << 20; // server.rs MAX_FRAME

struct Rng(u64);
impl Rng {
    fn new(seed: u64) -> Rng {
        Rng(seed.wrapping_mul(0x9E3779B97F4A7C15) | 1)
    }
    fn next(&mut self) -> u64 {
        // xorshift64*
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545F4914F6CDD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n.max(1) as u64) as usize
    }
    fn bytes(&mut self, n: usize) -> Vec<u8> {
        (0..n).map(|_| self.next() as u8).collect()
    }
}

/// What one case sends: bytes, and whether to half-close afterwards (EOF mid-frame).
struct Case {
    kind: &'static str,
    data: Vec<u8>,
    eof: bool,
}

fn frame(body: &[u8]) -> Vec<u8> {
    let mut f = (body.len() as i32).to_be_bytes().to_vec();
    f.extend_from_slice(body);
    f
}

const INTERESTING: &[i64] =
    &[0, 1, -1, 2, 0x7f, 0x80, 0xff, 0x7fff, -0x8000, 0xffff, 0x7fff_ffff, -0x8000_0000, 1 << 20];

fn mutate(r: &mut Rng, b: &mut Vec<u8>) {
    for _ in 0..1 + r.below(8) {
        if b.is_empty() {
            b.push(r.next() as u8);
        }
        let at = r.below(b.len());
        match r.below(9) {
            0 => b[at] ^= 1 << r.below(8),
            1 => b[at] = INTERESTING[r.below(INTERESTING.len())] as u8,
            2 if at + 2 <= b.len() => {
                b[at..at + 2].copy_from_slice(&(INTERESTING[r.below(INTERESTING.len())] as i16).to_be_bytes())
            }
            3 if at + 4 <= b.len() => {
                b[at..at + 4].copy_from_slice(&(INTERESTING[r.below(INTERESTING.len())] as i32).to_be_bytes())
            }
            4 => drop(b.drain(at..(at + 1 + r.below(16)).min(b.len()))),
            5 => {
                let n = 1 + r.below(16);
                let ins = r.bytes(n);
                b.splice(at..at, ins);
            }
            6 => {
                let end = (at + 1 + r.below(64)).min(b.len());
                let dup = b[at..end].to_vec();
                b.splice(end..end, dup);
            }
            7 if b.len() >= 4 => b[2..4].copy_from_slice(&(r.below(20) as i16).to_be_bytes()), // other version
            8 if b.len() >= 2 => b[0..2].copy_from_slice(&(r.below(80) as i16).to_be_bytes()), // other api
            _ => b[at] = r.next() as u8,
        }
    }
}

fn gen_case(seed: u64, corpus: &[Vec<u8>]) -> Case {
    let mut r = Rng::new(seed);
    let seed_body = |r: &mut Rng| corpus[r.below(corpus.len())][4..].to_vec();
    let (kind, data, eof) = match r.below(10) {
        0 => {
            let n = r.below(512);
            ("random-frame", frame(&r.bytes(n)), false)
        }
        1 => {
            let n = r.below(64);
            ("random-stream", r.bytes(n), true)
        }
        2 => {
            // truncated on the wire: length prefix promises more than arrives
            let f = frame(&seed_body(&mut r));
            let cut = r.below(f.len());
            ("truncated-wire", f[..cut].to_vec(), true)
        }
        3 => {
            // truncated body, consistent prefix: decoder sees a short message
            let b = seed_body(&mut r);
            let cut = r.below(b.len());
            ("truncated-body", frame(&b[..cut]), false)
        }
        4 => {
            let len = [i32::MAX, -1, i32::MIN, MAX_FRAME, MAX_FRAME + 1, MAX_FRAME - 1, r.next() as i32][r.below(7)];
            let mut d = len.to_be_bytes().to_vec();
            let n = r.below(4096);
            d.extend(r.bytes(n));
            ("oversized-length", d, true)
        }
        5 => {
            // header of one request, body of another
            let a = seed_body(&mut r);
            let b = seed_body(&mut r);
            let (ca, cb) = (r.below(a.len()), r.below(b.len()));
            ("splice", frame(&[&a[..ca], &b[cb..]].concat()), false)
        }
        6 => {
            // pipeline: several mutated frames, then a valid one
            let mut d = Vec::new();
            for _ in 0..2 + r.below(4) {
                let mut b = seed_body(&mut r);
                mutate(&mut r, &mut b);
                d.extend(frame(&b));
            }
            d.extend(frame(&seed_body(&mut r)));
            ("pipeline", d, false)
        }
        _ => {
            let mut b = seed_body(&mut r);
            mutate(&mut r, &mut b);
            let mut f = frame(&b);
            if r.below(10) == 0 {
                f[..4].copy_from_slice(&(r.next() as i32).to_be_bytes()); // stale prefix
            }
            ("mutated", f, r.below(10) == 0)
        }
    };
    Case { kind, data, eof }
}

/// Send a case and drain whatever comes back until `wait` passes with no data (or, with
/// `first`, until the first bytes arrive). Returns bytes received.
fn run_case(addr: &str, c: &Case, wait: Duration, first: bool) -> usize {
    let Ok(mut s) = TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_secs(2)) else { return 0 };
    s.set_read_timeout(Some(wait)).unwrap();
    s.set_write_timeout(Some(Duration::from_secs(5))).unwrap();
    let _ = s.write_all(&c.data);
    if c.eof {
        let _ = s.shutdown(Shutdown::Write);
    }
    let (mut buf, mut got) = ([0u8; 65536], 0);
    while let Ok(n) = s.read(&mut buf) {
        if n == 0 {
            break;
        }
        got += n;
        if first {
            break;
        }
    }
    got
}

/// ApiVersions v0, then Metadata v4 for one topic (which takes the topic-table lock), on a fresh
/// connection; each must answer within 5s.
fn probe(addr: &str) -> Result<(), String> {
    let mut s = TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_secs(2))
        .map_err(|e| format!("connect: {e}"))?;
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let header = |key: i16, ver: i16, cid: i32| {
        [&key.to_be_bytes()[..], &ver.to_be_bytes(), &cid.to_be_bytes(), &(-1i16).to_be_bytes()].concat()
    };
    let metadata = [&header(3, 4, 4243)[..], &1i32.to_be_bytes(), &5i16.to_be_bytes(), b"probe", &[0u8]].concat();
    for (what, req, cid) in [("ApiVersions", header(18, 0, 4242), 4242i32), ("Metadata", metadata, 4243)] {
        s.write_all(&frame(&req)).map_err(|e| format!("write: {e}"))?;
        let mut hdr = [0u8; 8];
        s.read_exact(&mut hdr).map_err(|e| format!("no {what} answer: {e}"))?;
        if hdr[4..8] != cid.to_be_bytes() {
            return Err(format!("{what}: wrong correlation id"));
        }
        let mut rest = vec![0u8; i32::from_be_bytes(hdr[..4].try_into().unwrap()) as usize - 4];
        s.read_exact(&mut rest).map_err(|e| format!("short {what} answer: {e}"))?;
    }
    Ok(())
}

/// (open sockets, RSS KiB, threads). Sockets, not all fds: fuzzed CreateTopics/Metadata
/// legitimately create topics, and each partition keeps its log file open.
fn proc_stat(pid: u32) -> (usize, u64, u64) {
    let fds = fs::read_dir(format!("/proc/{pid}/fd"))
        .map(|d| {
            d.filter(|e| {
                e.as_ref()
                    .is_ok_and(|e| fs::read_link(e.path()).is_ok_and(|l| l.to_string_lossy().starts_with("socket:")))
            })
            .count()
        })
        .unwrap_or(0);
    let status = fs::read_to_string(format!("/proc/{pid}/status")).unwrap_or_default();
    let field = |k: &str| {
        status.lines().find(|l| l.starts_with(k)).and_then(|l| l.split_whitespace().nth(1)?.parse().ok()).unwrap_or(0)
    };
    (fds, field("VmRSS:"), field("Threads:"))
}

/// Replay every seed unmodified; record whether each got an answer within 6s (Fetch seeds
/// long-poll up to their max_wait_ms, 5s for franz-go, once fuzzing has created their topic).
fn replay(corpus: &[Vec<u8>]) -> Vec<bool> {
    corpus
        .iter()
        .map(|f| run_case(&ADDR, &Case { kind: "seed", data: f.clone(), eof: false }, Duration::from_secs(6), true) > 0)
        .collect()
}

struct Broker(Child, PathBuf);
impl Drop for Broker {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
        let _ = fs::remove_dir_all(&self.1); // fuzzed CreateTopics can leave many partitions behind
    }
}

fn start(addr: &str, tag: &str) -> (Broker, PathBuf) {
    start_with(addr, tag, &[], &|| probe(addr))
}

fn start_with(
    addr: &str,
    tag: &str,
    envs: &[(&str, &str)],
    probe: &dyn Fn() -> Result<(), String>,
) -> (Broker, PathBuf) {
    let dir = env::temp_dir().join(format!("vayumq-{tag}-{}", std::process::id()));
    fs::create_dir_all(&dir).unwrap();
    let log = dir.join("broker.log");
    let child = Command::new(env!("CARGO_BIN_EXE_vayu"))
        .arg("start") // older builds ignore it
        .env("VAYUMQ_LISTEN", addr)
        .env("VAYUMQ_DATA_DIR", dir.join("data"))
        .envs(envs.iter().copied())
        .stdout(Stdio::null())
        .stderr(fs::File::create(&log).unwrap())
        .spawn()
        .unwrap();
    let broker = Broker(child, dir);
    let t0 = Instant::now();
    while let Err(e) = probe() {
        if t0.elapsed() > Duration::from_secs(10) {
            let out = fs::read_to_string(&log).unwrap_or_default();
            panic!("broker did not start ({e}); its log:\n{out}");
        }
        thread::sleep(Duration::from_millis(50));
    }
    (broker, log)
}

/// Every input in tests/fuzz-repro/ once crashed or froze the broker. Each is sent on its own
/// connection; afterwards the broker must still be running and answering.
#[test]
fn known_crashers() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let (mut broker, _log) = start(&REPRO_ADDR, "repro");
    let mut failed = Vec::new();
    for e in fs::read_dir(root.join("tests/fuzz-repro")).unwrap() {
        let p = e.unwrap().path();
        run_case(
            &REPRO_ADDR,
            &Case { kind: "repro", data: fs::read(&p).unwrap(), eof: false },
            Duration::from_millis(500),
            false,
        );
        thread::sleep(Duration::from_millis(200));
        let exited = broker.0.try_wait().unwrap();
        if let Some(status) = exited {
            failed.push(format!("{}: broker exited ({status})", p.display()));
            drop(broker);
            broker = start(&REPRO_ADDR, "repro").0;
        } else if let Err(e) = probe(&REPRO_ADDR) {
            failed.push(format!("{}: broker stopped answering ({e})", p.display()));
            drop(broker);
            broker = start(&REPRO_ADDR, "repro").0;
        }
    }
    assert!(failed.is_empty(), "known crashers still crash:\n{}", failed.join("\n"));
}

#[test]
fn fuzz_tcp() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut names: Vec<_> = fs::read_dir(root.join("tests/fuzz-corpus")).unwrap().map(|e| e.unwrap().path()).collect();
    names.sort();
    let corpus: Vec<Vec<u8>> = names.iter().map(|p| fs::read(p).unwrap()).collect();
    let seed: u64 = env::var("FUZZ_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or_else(|| {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64 % 1_000_000_007
    });
    let from: usize = env::var("FUZZ_FROM").ok().and_then(|s| s.parse().ok()).unwrap_or(0);
    let cases: usize = env::var("FUZZ_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(20_000);

    let (mut broker, log) = start(&ADDR, "fuzz");
    let pid = broker.0.id();
    println!(
        "fuzz: seed {seed}, cases {from}..{cases}, {} seed requests, broker pid {pid}, log {}",
        corpus.len(),
        log.display()
    );

    let before = replay(&corpus);
    thread::sleep(Duration::from_millis(500));
    let base = proc_stat(pid);
    let case_seed = |i: usize| seed ^ (i as u64).wrapping_mul(0xD1B54A32D192ED03);
    let mut kinds = std::collections::BTreeMap::<&str, usize>::new();
    let started = Instant::now();
    for round in (from..cases).step_by(ROUND) {
        let end = (round + ROUND).min(cases);
        thread::scope(|s| {
            for w in 0..WORKERS {
                let corpus = &corpus;
                s.spawn(move || {
                    (round + w..end).step_by(WORKERS).for_each(|i| {
                        run_case(&ADDR, &gen_case(case_seed(i), corpus), Duration::from_millis(100), false);
                    })
                });
            }
        });
        for i in round..end {
            *kinds.entry(gen_case(case_seed(i), &corpus).kind).or_default() += 1;
        }
        let exited = broker.0.try_wait().unwrap();
        let alive = probe(&ADDR);
        let panicked = fs::read_to_string(&log).unwrap_or_default().contains("panicked");
        if exited.is_some() || alive.is_err() || panicked {
            // save the round's inputs as a reproducer
            let out = root.join(format!("target/fuzz-failures/seed-{seed}-cases-{round}-{end}"));
            fs::create_dir_all(&out).unwrap();
            for i in round..end {
                let c = gen_case(case_seed(i), &corpus);
                fs::write(out.join(format!("case-{i}-{}{}.bin", c.kind, if c.eof { "-eof" } else { "" })), &c.data)
                    .unwrap();
            }
            let _ = fs::copy(&log, out.join("broker.log"));
            panic!(
                "broker failed in cases {round}..{end}: exited={exited:?} probe={alive:?} panicked={panicked}\n\
                 inputs saved in {}\nreproduce: FUZZ_SEED={seed} FUZZ_FROM={round} FUZZ_CASES={end} cargo test --release --test fuzz -- --nocapture",
                out.display()
            );
        }
    }
    let ran = cases.saturating_sub(from);
    println!("fuzz: {ran} cases in {:.1}s, by kind {kinds:?}", started.elapsed().as_secs_f64());

    // leaks: all our connections are closed, so fds must return to baseline
    thread::sleep(Duration::from_secs(2));
    let after = proc_stat(pid);
    println!(
        "fuzz: broker sockets {} -> {}, RSS {} -> {} KiB, threads {} -> {}",
        base.0, after.0, base.1, after.1, base.2, after.2
    );
    assert!(after.0 <= base.0 + 4, "socket leak: {} -> {}", base.0, after.0);
    assert!(after.1 < base.1 + 512 * 1024, "RSS grew by more than 512 MiB");

    // a normal client still works: real client requests get the same answers as before fuzzing
    let after_replay = replay(&corpus);
    let changed: Vec<_> = names
        .iter()
        .zip(before.iter().zip(&after_replay))
        .filter(|(_, (a, b))| a != b)
        .map(|(n, (a, _))| {
            format!(
                "{} {}",
                n.file_name().unwrap().to_string_lossy(),
                if *a { "answered before, not after" } else { "answered only after" }
            )
        })
        .collect();
    println!(
        "fuzz: replayed {} real client requests, {} answered",
        corpus.len(),
        after_replay.iter().filter(|x| **x).count()
    );
    assert!(changed.is_empty(), "answers changed after fuzzing for {changed:?}");
    probe(&ADDR).unwrap();
    drop(broker);
    println!("fuzz: PASS");
}

// ---------------------------------------------------------------------------
// SASL path: handshake / authenticate frames (valid, mutated, pipelined with other requests),
// against a SASL_PLAINTEXT listener with the authorizer on.

fn hdr(key: i16, ver: i16, cid: i32) -> Vec<u8> {
    [&key.to_be_bytes()[..], &ver.to_be_bytes(), &cid.to_be_bytes(), &(-1i16).to_be_bytes()].concat()
}
fn handshake(mech: &str) -> Vec<u8> {
    [&hdr(17, 1, 7)[..], &(mech.len() as i16).to_be_bytes(), mech.as_bytes()].concat()
}
fn authenticate(token: &[u8]) -> Vec<u8> {
    [&hdr(36, 0, 8)[..], &(token.len() as i32).to_be_bytes(), token].concat()
}

/// Log in with PLAIN as `fuzz` (a super user) on a fresh connection, then Metadata must answer.
fn sasl_probe(addr: &str) -> Result<(), String> {
    let mut s = TcpStream::connect_timeout(&addr.parse().unwrap(), Duration::from_secs(2))
        .map_err(|e| format!("connect: {e}"))?;
    s.set_read_timeout(Some(Duration::from_secs(5))).unwrap();
    let metadata = [&hdr(3, 4, 9)[..], &1i32.to_be_bytes(), &5i16.to_be_bytes(), b"probe", &[0u8]].concat();
    for (what, req) in [
        ("SaslHandshake", handshake("PLAIN")),
        ("SaslAuthenticate", authenticate(b"\0fuzz\0pw")),
        ("Metadata", metadata),
    ] {
        s.write_all(&frame(&req)).map_err(|e| format!("write: {e}"))?;
        let mut len = [0u8; 4];
        s.read_exact(&mut len).map_err(|e| format!("no {what} answer: {e}"))?;
        let mut rest = vec![0u8; i32::from_be_bytes(len) as usize];
        s.read_exact(&mut rest).map_err(|e| format!("short {what} answer: {e}"))?;
        if what != "Metadata" && rest[4..6] != [0, 0] {
            return Err(format!("{what} failed: error {}", i16::from_be_bytes([rest[4], rest[5]])));
        }
    }
    Ok(())
}

#[test]
fn fuzz_sasl() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut names: Vec<_> = fs::read_dir(root.join("tests/fuzz-corpus")).unwrap().map(|e| e.unwrap().path()).collect();
    names.sort();
    let others: Vec<Vec<u8>> = names.iter().map(|p| fs::read(p).unwrap()[4..].to_vec()).collect();
    let seed: u64 = env::var("FUZZ_SEED").ok().and_then(|s| s.parse().ok()).unwrap_or_else(|| {
        std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).unwrap().as_nanos() as u64 % 1_000_000_007
    });
    let cases: usize = env::var("FUZZ_SASL_CASES").ok().and_then(|s| s.parse().ok()).unwrap_or(5_000);

    let dir = env::temp_dir().join(format!("vayumq-sasl-{}", std::process::id()));
    let _ = fs::remove_dir_all(&dir);
    for user in ["fuzz", "limited"] {
        let st = Command::new(env!("CARGO_BIN_EXE_vayu"))
            .args(["user", "add", user, "--data-dir"])
            .arg(dir.join("data"))
            .env("VAYU_USER_PASSWORD", "pw")
            .status()
            .unwrap();
        assert!(st.success());
    }
    let listen = format!("SASL_PLAINTEXT://{},SASL_PLAINTEXT://{}", *SASL_ADDR, *SASL_PROBE_ADDR);
    let envs = [
        ("VAYUMQ_SASL_ENABLED_MECHANISMS", "PLAIN,SCRAM-SHA-256,SCRAM-SHA-512"),
        ("VAYUMQ_AUTHORIZER", "true"),
        ("VAYUMQ_SUPER_USERS", "User:fuzz"),
    ];
    let (mut broker, log) = start_with(&listen, "sasl", &envs, &|| sasl_probe(&SASL_PROBE_ADDR));
    let pid = broker.0.id();
    println!("fuzz_sasl: seed {seed}, cases {cases}, broker pid {pid}, log {}", log.display());

    let tokens: Vec<Vec<u8>> = vec![
        b"\0fuzz\0pw".to_vec(),
        b"\0limited\0pw".to_vec(),
        b"fuzz\0fuzz\0pw".to_vec(),
        b"\0fuzz\0wrong".to_vec(),
        b"n,,n=fuzz,r=abcdefghijklmnop".to_vec(),
        b"n,a=fuzz,n=fuzz,r=x".to_vec(),
        b"c=biws,r=abcdefghijklmnopXYZ,p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=".to_vec(),
    ];
    let make = |i: usize| -> Case {
        let mut r = Rng::new(seed ^ (i as u64).wrapping_mul(0xD1B54A32D192ED03));
        let mech = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512", "GSSAPI", ""][r.below(5)];
        let mut d = Vec::new();
        let mut hs = handshake(mech);
        let mut tok = tokens[r.below(tokens.len())].clone();
        match r.below(4) {
            0 => mutate(&mut r, &mut hs),
            1 => mutate(&mut r, &mut tok),
            _ => {}
        }
        let mut au = authenticate(&tok);
        if r.below(4) == 0 {
            mutate(&mut r, &mut au);
        }
        let n = r.below(4);
        if r.below(3) == 0 {
            d.extend(frame(&hdr(18, 0, 1))); // ApiVersions first
        }
        d.extend(frame(&hs));
        d.extend(frame(&au));
        // then requests that must wait for (or be refused without) the login
        for _ in 0..n {
            let mut o = others[r.below(others.len())].clone();
            if r.below(2) == 0 {
                mutate(&mut r, &mut o);
            }
            d.extend(frame(&o));
        }
        if r.below(5) == 0 {
            let cut = r.below(d.len());
            d.truncate(cut);
        }
        Case { kind: "sasl", data: d, eof: r.below(8) == 0 }
    };
    let started = Instant::now();
    for round in (0..cases).step_by(ROUND) {
        let end = (round + ROUND).min(cases);
        thread::scope(|s| {
            for w in 0..WORKERS {
                let make = &make;
                s.spawn(move || {
                    (round + w..end).step_by(WORKERS).for_each(|i| {
                        run_case(&SASL_ADDR, &make(i), Duration::from_millis(100), false);
                    })
                });
            }
        });
        let exited = broker.0.try_wait().unwrap();
        let alive = sasl_probe(&SASL_PROBE_ADDR);
        let panicked = fs::read_to_string(&log).unwrap_or_default().contains("panicked");
        if exited.is_some() || alive.is_err() || panicked {
            let out = root.join(format!("target/fuzz-failures/sasl-seed-{seed}-cases-{round}-{end}"));
            fs::create_dir_all(&out).unwrap();
            for i in round..end {
                fs::write(out.join(format!("case-{i}.bin")), make(i).data).unwrap();
            }
            let _ = fs::copy(&log, out.join("broker.log"));
            panic!(
                "broker failed in SASL cases {round}..{end}: exited={exited:?} probe={alive:?} panicked={panicked}; inputs in {}",
                out.display()
            );
        }
    }
    println!("fuzz_sasl: {cases} cases in {:.1}s", started.elapsed().as_secs_f64());
    // Failed logins are answered after a 1 s delay; let those connections finish, then no leaks.
    thread::sleep(Duration::from_secs(3));
    let (socks, rss, _) = proc_stat(pid);
    println!("fuzz_sasl: broker sockets {socks}, RSS {rss} KiB");
    assert!(socks < 16, "socket leak: {socks} sockets open");
    sasl_probe(&SASL_PROBE_ADDR).unwrap();
    drop(broker);
    let _ = fs::remove_dir_all(&dir);
    println!("fuzz_sasl: PASS");
}
