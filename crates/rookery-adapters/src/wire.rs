//! Translate only documented structured events. Free text never changes permissions.
use super::*;
use AdapterEvent as E;

pub(crate) fn classify(v: &Value) -> F {
    let s = v.to_string().to_ascii_lowercase();
    if [
        "content_filter",
        "safety refusal",
        "content_policy",
        "content refusal",
    ]
    .iter()
    .any(|k| s.contains(k))
    {
        F::ContentRefusal
    } else if ["quota", "429", "rate_limit", "rate limit"]
        .iter()
        .any(|k| s.contains(k))
    {
        F::QuotaExhausted
    } else if ["unauthorized", "401", "authentication", "login required"]
        .iter()
        .any(|k| s.contains(k))
    {
        F::AuthRequired
    } else if s.contains("context_length") || s.contains("context window") {
        F::ContextOverflow
    } else if s.contains("model_not_found") {
        F::ModelUnavailable
    } else if s.contains("invalid_tool") {
        F::MalformedToolCall
    } else if s.contains("overloaded") || s.contains("network_error") {
        F::Transport
    } else {
        F::AmbiguousDenial
    }
}
pub(crate) fn failed(class: F) -> E {
    E::Error {
        class,
        message: format!("{class:?}"),
    }
}
fn string(v: &Value) -> Result<String> {
    v.as_str()
        .map(|s| redact(s).into_owned())
        .ok_or_else(|| error(F::MalformedOutput))
}
pub(crate) fn started(id: &Value, model: &Value) -> Result<E> {
    let id = id
        .as_str()
        .filter(|s| command::valid_id(s))
        .ok_or_else(|| error(F::ProtocolMismatch))?;
    Ok(E::SessionStarted {
        session_id: Some(SessionId(id.into())),
        model: model.as_str().map(|s| redact(s).into_owned()),
        account_label: None,
    })
}
fn complete(u: &Value, outcome: TurnOutcome) -> E {
    E::TurnCompleted {
        outcome,
        usage: u.is_object().then(|| UsageReport {
            input_tokens: u["input_tokens"].as_u64().or_else(|| u["input"].as_u64()),
            output_tokens: u["output_tokens"].as_u64().or_else(|| u["output"].as_u64()),
            ..Default::default()
        }),
    }
}
pub(crate) fn decode(h: H, permission: PermissionMode, v: &Value) -> Result<Vec<E>> {
    let kind = match h {
        H::Codex => &v["method"],
        H::Antigravity => &v["event"],
        _ => &v["type"],
    };
    if !v["error"].is_null() || kind == "error" || v["is_error"] == true {
        return Err(error(classify(v)));
    }
    let kind = kind.as_str().ok_or_else(|| error(F::MalformedOutput))?;
    let p = &v["params"];
    let mut events = vec![];
    let e = match (h, kind) {
        (H::Codex, "item/agentMessage/delta") => E::OutputDelta {
            text: string(&p["delta"])?,
        },
        (H::Codex, "turn/completed") => {
            let outcome = match p["turn"]["status"].as_str() {
                Some("completed") => TurnOutcome::Completed,
                Some("interrupted") => TurnOutcome::Interrupted,
                Some("failed") => return Err(error(classify(&p["turn"]["error"]))),
                _ => return Err(error(F::MalformedOutput)),
            };
            complete(&Value::Null, outcome)
        }
        (H::Codex, "item/started" | "item/completed")
            if matches!(
                p["item"]["type"].as_str(),
                Some("commandExecution" | "fileChange" | "mcpToolCall")
            ) =>
        {
            let call_id = string(&p["item"]["id"])?;
            if kind == "item/started" {
                E::ToolCall {
                    call_id,
                    name: string(&p["item"]["type"])?,
                    summary: String::new(),
                }
            } else {
                E::ToolResult {
                    call_id,
                    ok: p["item"]["status"] == "completed",
                }
            }
        }
        (H::Antigravity, "init") => {
            let mode = v["init"]["permission_mode"].as_str();
            if !(matches!(mode, Some("request-review" | "plan"))
                || permission == PermissionMode::WorkspaceWrite && mode == Some("accept-edits"))
            {
                return Err(error(F::AmbiguousDenial));
            }
            started(&v["conversation_id"], &Value::Null)?
        }
        (H::Antigravity, "step_update") if v["step_update"]["text_delta"].is_string() => {
            E::OutputDelta {
                text: string(&v["step_update"]["text_delta"])?,
            }
        }
        (H::Antigravity, "result") => {
            if v["result"]["status"] != "SUCCESS" {
                return Err(error(classify(&v["result"]["error"])));
            }
            complete(&v["result"]["usage"], TurnOutcome::Completed)
        }
        (H::Opencode, "step_start") => started(&v["sessionID"], &Value::Null)?,
        (H::Opencode, "text") => E::OutputDelta {
            text: string(&v["part"]["text"])?,
        },
        (H::Opencode, "step_finish") if v["part"]["reason"] == "stop" => {
            complete(&v["part"]["tokens"], TurnOutcome::Completed)
        }
        (H::Opencode, "tool_use") => {
            let part = &v["part"];
            let call_id = string(&part["callID"])?;
            events.push(E::ToolCall {
                call_id: call_id.clone(),
                name: string(&part["tool"])?,
                summary: String::new(),
            });
            E::ToolResult {
                call_id,
                ok: part["state"]["status"] == "completed",
            }
        }
        (H::ClaudeCode | H::QwenCode, "system") if v["subtype"] == "init" => {
            started(&v["session_id"], &v["model"])?
        }
        (H::ClaudeCode | H::QwenCode, "result") => {
            if v["subtype"] != "success" {
                return Err(error(classify(v)));
            }
            complete(&v["usage"], TurnOutcome::Completed)
        }
        (H::ClaudeCode | H::QwenCode, "assistant" | "user") => {
            for block in v["message"]["content"]
                .as_array()
                .ok_or_else(|| error(F::MalformedOutput))?
            {
                match block["type"].as_str() {
                    Some("text") if kind == "assistant" => events.push(E::OutputDelta {
                        text: string(&block["text"])?,
                    }),
                    Some("tool_use") => {
                        if !block["input"].is_object() {
                            return Err(error(F::MalformedToolCall));
                        }
                        events.push(E::ToolCall {
                            call_id: string(&block["id"])?,
                            name: string(&block["name"])?,
                            summary: String::new(),
                        })
                    }
                    Some("tool_result") => events.push(E::ToolResult {
                        call_id: string(&block["tool_use_id"])?,
                        ok: block["is_error"] != true,
                    }),
                    _ => {}
                }
            }
            return Ok(events);
        }
        (_, "control_request" | "permission_request" | "approval_request") => {
            return Err(error(F::UnsupportedCapability))
        }
        _ => E::Unknown {
            kind: redact(kind).into_owned(),
        },
    };
    events.push(e);
    Ok(events)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unknowns_and_tools_preserve_only_sanitized_metadata() {
        let decode = |v: &Value| super::decode(H::ClaudeCode, PermissionMode::ReadOnly, v);
        let ev = decode(&json!({"type":"future","data":"do not relay"})).unwrap();
        assert_eq!(
            ev,
            vec![E::Unknown {
                kind: "future".into()
            }]
        );
        let tools=decode(&json!({"type":"assistant","message":{"content":[{"type":"tool_use","id":"a","name":"read","input":{"path":"private"}}]}})).unwrap();
        assert!(matches!(&tools[0],E::ToolCall{summary,..} if summary.is_empty()));
        assert_eq!(
            decode(
                &json!({"type":"assistant","message":{"content":[{"type":"tool_use","input":42}]}})
            )
            .unwrap_err()
            .class,
            F::MalformedToolCall
        );
        assert_eq!(
            classify(&json!({"error":"content_policy refusal"})),
            F::ContentRefusal
        )
    }
}
