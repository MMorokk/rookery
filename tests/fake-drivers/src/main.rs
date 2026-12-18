//! Offline provider conformance fixture. Select a harness by copying the
//! executable to the corresponding harness name.
use serde_json::{json, Value};
use std::{
    env,
    io::{self, BufRead},
    path::Path,
};

fn emit(v: Value) {
    println!("{v}")
}
fn main() {
    let args: Vec<_> = env::args().collect();
    let h = Path::new(&args[0]).file_stem().unwrap().to_str().unwrap();
    let version = match h {
        "claude-code" => "2.1.337",
        "codex" => "0.174.0",
        "antigravity" => "1.5.21",
        "qwen-code" => "0.28.7",
        "opencode" => "2.5.0",
        _ => panic!("unknown fixture"),
    };
    if args[1] == "--version" {
        println!("{h} {version}");
        return;
    }
    let mode = env::var("ROOKERY_FIXTURE").unwrap_or_default();
    let mut turn = 0;
    if h == "antigravity" {
        assert!(args
            .windows(2)
            .any(|s| s[0] == "--mode" && matches!(s[1].as_str(), "plan" | "accept-edits")));
        assert!(args.iter().any(|a| a == "--disable-slash-commands"))
    }
    for line in io::stdin().lock().lines().map_while(Result::ok) {
        let v: Value = serde_json::from_str(&line).unwrap_or_default();
        match h {
            "codex" => {
                let id = &v["id"];
                match v["method"].as_str() {
                    Some("initialize") => {
                        emit(json!({"id":id,"result":{"userAgent":"fixture"}}));
                        continue;
                    }
                    Some("initialized") => continue,
                    Some("thread/start" | "thread/resume") => {
                        emit(
                            json!({"id":id,"result":{"thread":{"id":"fixture"},"cwd":v["params"]["cwd"],"model":v["params"]["model"],"sandbox":{"type":"readOnly"},"approvalPolicy":"on-request"}}),
                        );
                        continue;
                    }
                    Some("turn/start") => {
                        emit(json!({"id":id,"result":{"turn":{"id":"t"}}}));
                    }
                    Some("turn/interrupt") => {
                        emit(
                            json!({"method":"turn/completed","params":{"turn":{"status":"interrupted"}}}),
                        );
                        continue;
                    }
                    None if id == 77 => {
                        assert_eq!(v["result"]["decision"], "decline");
                        emit(
                            json!({"method":"turn/completed","params":{"turn":{"status":"completed"}}}),
                        );
                        continue;
                    }
                    _ => panic!("unexpected request"),
                }
            }
            "antigravity" => assert_eq!(v["event"], "user"),
            "claude-code" => assert_eq!(v["type"], "user"),
            "qwen-code" => assert!(args.iter().any(|a| a == "--openai-base-url")),
            "opencode" => assert!(env::var("OPENCODE_CONFIG_CONTENT")
                .unwrap()
                .contains("ollama")),
            _ => unreachable!(),
        }
        match mode.as_str() {
            "crash" => std::process::exit(13),
            "malformed" => {
                println!("not-json");
                return;
            }
            "truncated" => {
                print!("{{");
                return;
            }
            "quota" | "auth" => {
                let msg = if mode == "quota" {
                    "quota exhausted"
                } else {
                    "authentication required"
                };
                match h {
                    "codex" => emit(
                        json!({"method":"turn/completed","params":{"turn":{"status":"failed","error":{"message":msg}}}}),
                    ),
                    "antigravity" => {
                        emit(json!({"event":"result","result":{"status":"ERROR","error":msg}}))
                    }
                    _ => emit(json!({"type":"error","error":{"message":msg}})),
                }
                return;
            }
            "approval" => {
                if h == "codex" {
                    emit(
                        json!({"id":77,"method":"item/commandExecution/requestApproval","params":{"threadId":"fixture","turnId":"t","command":"example"}}),
                    )
                } else {
                    emit(json!({"type":"control_request","event":"permission_request"}))
                }
                continue;
            }
            "hold" => continue,
            _ => {}
        }
        turn += 1;
        match h {
            "codex" => {
                emit(json!({"method":"item/agentMessage/delta","params":{"delta":"ok"}}));
                emit(json!({"method":"turn/completed","params":{"turn":{"status":"completed"}}}))
            }
            "antigravity" => {
                if turn == 1 {
                    emit(
                        json!({"event":"init","conversation_id":"fixture","init":{"permission_mode":if mode=="edits"{"accept-edits"}else{"request-review"}}}),
                    )
                }
                emit(json!({"event":"step_update","step_update":{"text_delta":"ok"}}));
                emit(
                    json!({"event":"result","result":{"status":"SUCCESS","usage":{"input_tokens":2}}}),
                )
            }
            "opencode" => {
                emit(json!({"type":"step_start","sessionID":"fixture"}));
                emit(json!({"type":"text","part":{"text":"ok"}}));
                emit(json!({"type":"step_finish","part":{"reason":"stop","tokens":{"input":2}}}))
            }
            _ => {
                emit(json!({"type":"system","subtype":"init","session_id":"fixture"}));
                emit(
                    json!({"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}),
                );
                emit(json!({"type":"result","subtype":"success","usage":{"input_tokens":2}}))
            }
        }
    }
}
