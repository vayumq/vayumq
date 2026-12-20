// SPDX-License-Identifier: AGPL-3.0-only
// Copyright (c) 2026 Cubiconix Technologies Private Limited

//! MCP stdio audit recovery. Invalid tool calls exercise the real process without
//! needing a broker or sockets. Kill only the child started by this test.

use std::process::Stdio;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::Command;

#[tokio::test]
async fn mcp_audit_appends_after_sigkill() {
    let dir = std::env::temp_dir().join(format!("vayu-mcp-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir(&dir).unwrap();
    let path = dir.join("audit.jsonl");
    for i in 0..2 {
        let mut child = Command::new(env!("CARGO_BIN_EXE_vayu"))
            .args(["mcp", "--allow-writes", "--audit-log"])
            .arg(&path)
            .arg("--config")
            .arg(dir.join("console.toml"))
            .env("VAYU_USERNAME", "alice")
            .env("VAYU_PASSWORD", "private-password")
            .env("VAYU_SASL_MECHANISM", "PLAIN")
            .kill_on_drop(true)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut input = child.stdin.take().unwrap();
        let mut output = BufReader::new(child.stdout.take().unwrap()).lines();
        let call = if i == 0 {
            json!({"name":"produce","arguments":{"topic":"..","key":"private-key","value":"private-value","headers":{"authorization":"Bearer private-token"}}})
        } else {
            json!({"name":"delete_topic","arguments":{"topic":"orders","confirm":"wrong"}})
        };
        let requests = [
            json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{"protocolVersion":"2025-11-25","capabilities":{},"clientInfo":{"name":"audit-test","version":"1"}}}),
            json!({"jsonrpc":"2.0","method":"notifications/initialized"}),
            json!({"jsonrpc":"2.0","id":2,"method":"tools/call","params":call}),
        ];
        tokio::time::timeout(Duration::from_secs(10), async {
            for request in requests {
                input.write_all(format!("{request}\n").as_bytes()).await.unwrap();
                if let Some(id) = request.get("id") {
                    loop {
                        let line = output.next_line().await.unwrap().unwrap();
                        let reply: Value = serde_json::from_str(&line).unwrap();
                        if reply["id"] == *id {
                            assert!(reply["result"].is_object(), "{reply}");
                            break;
                        }
                    }
                }
            }
            if i == 0 {
                // Only a completed line is expected to survive SIGKILL.
                while !std::fs::read(&path).unwrap().ends_with(b"\n") {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
                child.kill().await.unwrap();
            } else {
                drop(input);
                assert!(child.wait().await.unwrap().success());
            }
        })
        .await
        .unwrap();
    }
    let text = std::fs::read_to_string(&path).unwrap();
    assert!(!text.contains("private-"));
    let events: Vec<Value> = text.lines().map(|line| serde_json::from_str(line).unwrap()).collect();
    assert_eq!(events.len(), 2);
    for event in &events {
        assert_eq!(event["principal"], "User:alice");
        assert_eq!(event["client_address"], "stdio");
        assert_eq!(event["transport"], "stdio");
        assert_eq!(event["action"], event["tool"]);
        assert_eq!(event["outcome"], "failure");
        assert_eq!(event["ok"], false);
    }
    assert_eq!(events[0]["args"]["value"]["bytes"], 13);
    assert_eq!(events[1]["resource"], "orders");
    assert!(events[1]["error"].as_str().unwrap().contains("confirm"));
    std::fs::remove_dir_all(dir).unwrap();
}
