// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! Run the real console consumer against a local broker with pipes that fill or close.
//! Kafka's ConsoleConsumerTest.shouldStopWhenOutputCheckErrorFails checks the same
//! downstream failure with a mock PrintStream.

use std::fs::{self, File};
use std::io;
use std::net::SocketAddr;
use std::os::unix::process::ExitStatusExt;
use std::path::PathBuf;
use std::process::{Output, Stdio};
use std::time::Duration;

use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, TcpStream};
use tokio::process::Command;
use tokio::time::{sleep, timeout};

const WAIT: Duration = Duration::from_secs(10);
const TOPIC: &str = "orders";
const FIRST: &[u8] = b"{\"order\":1}\n";

struct Broker {
    addr: SocketAddr,
    dir: PathBuf,
    child: Option<std::process::Child>,
}

impl Broker {
    async fn start() -> Self {
        let mut broker = Self {
            addr: TcpListener::bind("127.0.0.1:0").await.unwrap().local_addr().unwrap(),
            dir: std::env::temp_dir().join(format!("vayumq-consume-{}", uuid::Uuid::new_v4())),
            child: None,
        };
        fs::create_dir(&broker.dir).unwrap();
        broker.launch().await;
        let result = output(&mut broker.cli(&["topic", "create", TOPIC, "--partitions", "1"])).await;
        assert!(result.status.success(), "{result:?}");
        broker
    }

    async fn launch(&mut self) {
        let log = self.dir.join("broker.log");
        let stdout = File::create(&log).unwrap();
        self.child = Some(
            vayu()
                .args(["start", "--listen", &self.addr.to_string(), "--data-dir"])
                .arg(self.dir.join("data"))
                .stderr(stdout.try_clone().unwrap())
                .stdout(stdout)
                .as_std_mut()
                .spawn()
                .unwrap(),
        );
        timeout(WAIT, async {
            while TcpStream::connect(self.addr).await.is_err() {
                sleep(Duration::from_millis(20)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("broker did not start:\n{}", fs::read_to_string(log).unwrap()));
    }

    fn cli(&self, args: &[&str]) -> Command {
        let mut command = vayu();
        command.args(["-b", &self.addr.to_string()]).args(args);
        command
    }

    fn consume(&self) -> Command {
        self.cli(&["consume", TOPIC, "--from-beginning"])
    }

    async fn produce(&self) {
        let mut input = FIRST.to_vec();
        // One record larger than the pipe but within the broker's 1 MiB message limit.
        input.extend(b"{\"order\":\"");
        input.extend(std::iter::repeat_n(b'x', 512 * 1024));
        input.extend(b"\"}\n");
        let path = self.dir.join("orders.jsonl");
        fs::write(&path, input).unwrap();
        let result = output(self.cli(&["produce", TOPIC]).stdin(File::open(path).unwrap())).await;
        assert!(result.status.success(), "{result:?}");
    }
}

impl Drop for Broker {
    fn drop(&mut self) {
        if let Some(mut child) = self.child.take() {
            let _ = child.kill();
            let _ = child.wait();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

fn vayu() -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_vayu"));
    command.kill_on_drop(true).env("TOKIO_WORKER_THREADS", "2").stdout(Stdio::piped()).stderr(Stdio::piped());
    command
}

async fn output(command: &mut Command) -> Output {
    let child = command.spawn().unwrap();
    timeout(WAIT, child.wait_with_output()).await.expect("command timed out").unwrap()
}

async fn read_first(reader: &mut tokio::process::ChildStdout) {
    let mut first = [0; FIRST.len()];
    timeout(WAIT, reader.read_exact(&mut first)).await.expect("consumer did not write").unwrap();
    assert_eq!(first, FIRST);
}

#[tokio::test]
async fn sigint_exits_while_consumer_is_writing_to_a_full_pipe() {
    let mut broker = Broker::start().await;
    broker.produce().await;

    // A non-interactive shell can pass SIG_IGN to a background pipeline. Keep the reader
    // open and stop draining it after stdout starts, so EOF or EPIPE cannot unblock vayu.
    let mut consumer = Command::new("sh")
        .args(["-c", "trap '' INT; exec \"$@\"", "sh", env!("CARGO_BIN_EXE_vayu")])
        .args(["-b", &broker.addr.to_string(), "consume", TOPIC, "--from-beginning", "--max-messages", "2"])
        .env("TOKIO_WORKER_THREADS", "1")
        .kill_on_drop(true)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut reader = consumer.stdout.take().unwrap();
    read_first(&mut reader).await;
    // Read into the large record so the signal is sent during output.
    let mut byte = [0];
    timeout(WAIT, reader.read_exact(&mut byte)).await.unwrap().unwrap();
    assert_eq!(byte, *b"{");
    assert!(timeout(Duration::from_millis(100), consumer.wait()).await.is_err(), "consumer completed before SIGINT");
    let sigint = Command::new("kill").args(["-s", "INT", &consumer.id().unwrap().to_string()]).status().await.unwrap();
    assert!(sigint.success(), "{sigint}");
    let result = timeout(WAIT, consumer.wait_with_output()).await.expect("SIGINT left vayu blocked on stdout").unwrap();
    assert_eq!(result.status.code(), Some(130), "{result:?}");
    assert!(result.stderr.is_empty(), "{result:?}");
    drop(reader);

    let mut child = broker.child.take().unwrap();
    child.kill().unwrap(); // SIGKILL
    assert_eq!(child.wait().unwrap().signal(), Some(libc::SIGKILL));
    broker.launch().await;
    // Kafka ConsoleConsumerTest.shouldLimitReadsToMaxMessageLimit, after crash recovery.
    let result = output(broker.consume().args(["--max-messages", "1", "--print-key", "--print-offset"])).await;
    assert!(result.status.success(), "{result:?}");
    assert_eq!(result.stdout, b"0\t0\tnull\t{\"order\":1}\n");
}

#[tokio::test]
async fn closed_stdout_is_success_but_other_errors_surface() {
    let broker = Broker::start().await;
    let empty = output(broker.consume().args(["--timeout-ms", "1"])).await;
    assert!(empty.status.success() && empty.stdout.is_empty(), "{empty:?}");
    let bad = output(broker.consume().arg("--partition=-1")).await;
    assert!(!bad.status.success(), "{bad:?}");
    assert!(String::from_utf8_lossy(&bad.stderr).contains("partition -1 does not exist (orders has 1)"), "{bad:?}");
    broker.produce().await;

    let (reader, writer) = io::pipe().unwrap();
    drop(reader);
    let closed = output(broker.consume().stdout(writer)).await;
    assert!(closed.status.success() && closed.stderr.is_empty(), "{closed:?}");

    let mut consumer = broker.consume().stdout(Stdio::piped()).stderr(Stdio::piped()).spawn().unwrap();
    let mut reader = consumer.stdout.take().unwrap();
    read_first(&mut reader).await;
    drop(reader);
    let closed = timeout(WAIT, consumer.wait_with_output()).await.unwrap().unwrap();
    assert!(closed.status.success() && closed.stderr.is_empty(), "{closed:?}");

    #[cfg(target_os = "linux")]
    {
        let full = File::options().write(true).open("/dev/full").unwrap();
        let error = output(broker.consume().stdout(full)).await;
        assert!(!error.status.success(), "{error:?}");
        let stderr = String::from_utf8_lossy(&error.stderr);
        assert!(stderr.contains("write stdout for orders partition 0 offset 0"), "{stderr}");
        assert!(stderr.contains("No space left on device"), "{stderr}");
    }
}
