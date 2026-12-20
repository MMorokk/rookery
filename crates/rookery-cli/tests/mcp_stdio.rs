//! Exercise the actual stdio protocol without granting a worker any backend access.
use std::{io::Write, process::Stdio, time::Duration};

use serde_json::{json, Value};
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    process::Command,
    time::timeout,
};

#[tokio::test]
async fn stdio_handshake_lists_worker_tools_and_exits_on_eof() {
    let mut credential = tempfile::NamedTempFile::new().unwrap();
    writeln!(credential, "{}", uuid::Uuid::new_v4()).unwrap();
    let mut child = Command::new(env!("CARGO_BIN_EXE_rookery"))
        .args(["mcp", "serve"])
        .env_remove("ROOKERY_BROKER_SOCKET")
        .env("ROOKERY_CREDENTIAL_FILE", credential.path())
        .env("ROOKERY_WORKER_URL", "http://127.0.0.1:1")
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .unwrap();
    timeout(Duration::from_secs(10), async {
        let mut input = child.stdin.take().unwrap();
        let mut lines = BufReader::new(child.stdout.take().unwrap()).lines();
        let init = json!({"jsonrpc":"2.0","id":1,"method":"initialize","params":{
            "protocolVersion":"2025-03-26","capabilities":{},"clientInfo":{"name":"fixture","version":"1"}
        }});
        input.write_all(format!("{init}\n").as_bytes()).await.unwrap();
        let line = lines.next_line().await.unwrap().unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        assert!(response["result"]["capabilities"]["tools"].is_object());
        let ready = json!({"jsonrpc":"2.0","method":"notifications/initialized"});
        let list = json!({"jsonrpc":"2.0","id":2,"method":"tools/list","params":{}});
        input.write_all(format!("{ready}\n{list}\n").as_bytes()).await.unwrap();
        let line = lines.next_line().await.unwrap().unwrap();
        let response: Value = serde_json::from_str(&line).unwrap();
        let tools = response["result"]["tools"].as_array().unwrap();
        for name in ["send_message", "submit_result", "submit_plan_review"] {
            assert!(tools.iter().any(|tool| tool["name"] == name));
        }
        drop(input);
        assert!(child.wait().await.unwrap().success());
    }).await.expect("MCP handshake and shutdown timed out");
}
