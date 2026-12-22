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
/// Seconds since the epoch as an IMF-fixdate (RFC 9110), without a time crate.
fn imf_fixdate(secs: u64) -> String {
    let (days, rem) = (secs / 86400, secs % 86400);
    let weekday = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"][(days % 7) as usize];
    // Civil-from-days (Hinnant), valid for dates after 1970.
    let z = days as i64 + 719_468;
    let era = z / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = if mp < 10 { mp + 3 } else { mp - 9 };
    let year = yoe + era * 400 + i64::from(month <= 2);
    let name = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][month as usize - 1];
    format!(
        "{weekday}, {day:02} {name} {year} {:02}:{:02}:{:02} GMT",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}
/// Provider error shapes for the resilience modes.
fn provider_error(mode: &str) -> Option<Value> {
    Some(match mode {
        "ratelimit-seconds" => {
            json!({"type":"rate_limit_error","status":429,"message":"rate limited","retry_after":30})
        }
        "ratelimit-date" => {
            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_secs();
            json!({"type":"rate_limit_error","status":429,"message":"rate limited","retry_after":imf_fixdate(now + 120)})
        }
        "quota-typed" => {
            json!({"type":"insufficient_quota","code":"insufficient_quota","message":"plan limit reached","resets_in_seconds":3600})
        }
        "context" => json!({"type":"invalid_request_error","code":"context_length_exceeded"}),
        "refusal" => json!({"type":"invalid_request_error","code":"content_filter"}),
        "outage" => {
            json!({"type":"overloaded_error","status":503,"message":"upstream unavailable"})
        }
        "quota" => json!({"message":"quota exhausted"}),
        "auth" => json!({"message":"authentication required"}),
        _ => return None,
    })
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
    // usage-threshold:<fraction> reports that share of the quota as used on every turn.
    let used = mode
        .strip_prefix("usage-threshold:")
        .and_then(|f| f.parse::<f64>().ok());
    let usage = |input: &str, tokens: u64| {
        let mut u = json!({input: tokens});
        if let Some(f) = used {
            u["quota_used_fraction"] = json!(f);
        }
        u
    };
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
            "silent-exit" => std::process::exit(0),
            m if provider_error(m).is_some() => {
                let err = provider_error(m).unwrap();
                match h {
                    "codex" => emit(
                        json!({"method":"turn/completed","params":{"turn":{"status":"failed","error":err}}}),
                    ),
                    "antigravity" => {
                        emit(json!({"event":"result","result":{"status":"ERROR","error":err}}))
                    }
                    _ => emit(json!({"type":"error","error":err})),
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
                emit(
                    json!({"type":"step_finish","part":{"reason":"stop","tokens":usage("input", 2)}}),
                )
            }
            _ => {
                emit(json!({"type":"system","subtype":"init","session_id":"fixture"}));
                emit(
                    json!({"type":"assistant","message":{"content":[{"type":"text","text":"ok"}]}}),
                );
                emit(json!({"type":"result","subtype":"success","usage":usage("input_tokens", 2)}))
            }
        }
    }
}
