//! Translate only documented structured events. Free text never changes permissions.
use super::*;
use rookery_core::domain::budget::Money;
use AdapterEvent as E;

/// Error type, code and status strings that identify a failure without
/// reading message text.
fn typed_class(codes: &[String], status: Option<u64>) -> Option<F> {
    for c in codes {
        let class = match c.as_str() {
            "rate_limit_error" | "rate_limit_exceeded" | "rate_limited" | "too_many_requests" => {
                F::RateLimited
            }
            "insufficient_quota"
            | "quota_exceeded"
            | "quota_exhausted"
            | "usage_limit_reached"
            | "usage_limit_exceeded" => F::QuotaExhausted,
            "billing_hard_limit_reached"
            | "credit_balance_too_low"
            | "insufficient_credits"
            | "api_budget_exhausted" => F::ApiBudgetExhausted,
            "model_retired" | "model_deprecated" | "model_sunset" | "model_decommissioned" => {
                F::ModelRetired
            }
            "model_not_found" => F::ModelUnavailable,
            "content_filter" | "content_policy_violation" => F::ContentRefusal,
            "context_length_exceeded" | "context_window_exceeded" => F::ContextOverflow,
            "authentication_error" | "invalid_api_key" | "unauthorized" => F::AuthRequired,
            "overloaded_error" | "service_unavailable" | "server_error" => F::Transport,
            _ => continue,
        };
        return Some(class);
    }
    match status? {
        401 => Some(F::AuthRequired),
        402 => Some(F::ApiBudgetExhausted),
        502..=504 | 529 => Some(F::Transport),
        _ => None,
    }
}

fn norm(key: &str) -> String {
    key.to_ascii_lowercase().replace('-', "_")
}
type Map = serde_json::Map<String, Value>;
/// Scopes that may hold structured fields: the payload and its `error`.
fn scopes(v: &Value) -> impl Iterator<Item = &Map> {
    [v, &v["error"]].into_iter().filter_map(Value::as_object)
}
/// First non-null field named like one of `keys` (lowercase, underscores) in
/// a scope or its `headers` object. The flag is true for a header.
fn field<'a>(v: &'a Value, keys: &[&str]) -> Option<(&'a Value, bool)> {
    let find = |m: &'a Map| {
        m.iter()
            .find(|(k, val)| !val.is_null() && keys.contains(&norm(k).as_str()))
            .map(|(_, val)| val)
    };
    scopes(v).find_map(|m| {
        find(m).map(|x| (x, false)).or_else(|| {
            m.get("headers")
                .and_then(Value::as_object)
                .and_then(find)
                .map(|x| (x, true))
        })
    })
}
fn text(v: &Value) -> Option<String> {
    match v {
        Value::String(s) => Some(s.clone()),
        Value::Number(n) => Some(n.to_string()),
        _ => None,
    }
}
fn status_of(v: &Value) -> Option<u64> {
    let (s, _) = field(v, &["status", "status_code", "http_status"])?;
    s.as_u64().or_else(|| s.as_str()?.trim().parse().ok())
}
/// Reset time from structured fields only, validated like `Retry-After`.
fn reset_of(v: &Value, now: Timestamp) -> (Option<Timestamp>, ResetSource) {
    let source = |header| {
        if header {
            ResetSource::ProviderHeader
        } else {
            ResetSource::ProviderBody
        }
    };
    for keys in [
        &["retry_after", "retry_after_seconds"][..],
        &["resets_in_seconds", "reset_after_seconds"],
    ] {
        if let Some((x, header)) = field(v, keys) {
            if let Some(at) = text(x).and_then(|t| parse_retry_after(&t, now)) {
                return (Some(at), source(header));
            }
        }
    }
    if let Some((x, header)) = field(v, &["resets_at", "reset_at"]) {
        let at = x
            .as_i64()
            .and_then(|s| s.checked_mul(1000))
            .and_then(Timestamp::from_unix_millis)
            .or_else(|| Timestamp::parse_rfc3339(x.as_str()?));
        if let Some(at) = at.filter(|a| *a >= now) {
            let secs = at.since(now).as_secs().to_string();
            if let Some(at) = parse_retry_after(&secs, now) {
                return (Some(at), source(header));
            }
        }
    }
    (None, ResetSource::Unknown)
}
/// Text fallback. It is heuristic: it never yields a reset time.
fn heuristic_class(v: &Value) -> F {
    let s = v.to_string().to_ascii_lowercase();
    let any = |keys: &[&str]| keys.iter().any(|k| s.contains(k));
    if any(&[
        "content_filter",
        "safety refusal",
        "content_policy",
        "content refusal",
    ]) {
        F::ContentRefusal
    } else if any(&["quota"]) {
        F::QuotaExhausted
    } else if any(&["credit balance", "billing_hard_limit"]) {
        F::ApiBudgetExhausted
    } else if any(&["429", "rate_limit", "rate limit"]) {
        F::RateLimited
    } else if any(&["unauthorized", "401", "authentication", "login required"]) {
        F::AuthRequired
    } else if any(&["context_length", "context window"]) {
        F::ContextOverflow
    } else if any(&["model_not_found"]) {
        F::ModelUnavailable
    } else if any(&["invalid_tool"]) {
        F::MalformedToolCall
    } else if any(&["overloaded", "network_error"]) {
        F::Transport
    } else {
        F::AmbiguousDenial
    }
}
/// Classify a provider error payload. Structured fields (status, error
/// type or code, `Retry-After` and reset fields) give `Confidence::Typed`;
/// message text gives `Confidence::Heuristic` and never a reset time. A bare
/// 429 is `RateLimited`, not a quota exhaustion. Incidents are produced for
/// the classes that drive failover; the session attaches the quota bucket.
/// The field shapes are shared by all harnesses (see the live gate note in
/// docs/contracts/adapters.md).
pub fn classify_error(_harness: H, payload: &Value, now: Timestamp) -> (F, Option<IncidentReport>) {
    // Every scope contributes candidates, the inner `error` first, so an
    // envelope `type: "error"` cannot shadow `error.type`.
    let mut scoped: Vec<&Map> = scopes(payload).collect();
    scoped.reverse();
    let codes: Vec<String> = scoped
        .iter()
        .flat_map(|m| m.iter())
        .filter(|(k, _)| ["type", "code", "error_type", "status"].contains(&norm(k).as_str()))
        .filter_map(|(_, x)| x.as_str().map(norm))
        .collect();
    let status = status_of(payload);
    let has_retry = field(payload, &["retry_after", "retry_after_seconds"]).is_some();
    let (class, confidence) = match typed_class(&codes, status) {
        Some(c) => (c, Confidence::Typed),
        None if status == Some(429) && has_retry => (F::RateLimited, Confidence::Typed),
        None => (heuristic_class(payload), Confidence::Heuristic),
    };
    let incident = matches!(
        class,
        F::RateLimited | F::QuotaExhausted | F::ApiBudgetExhausted | F::ModelRetired
    )
    .then(|| {
        let (retry_after, source) = if confidence == Confidence::Typed {
            reset_of(payload, now)
        } else {
            (None, ResetSource::Unknown)
        };
        IncidentReport::new(
            class,
            None,
            now,
            retry_after,
            source,
            confidence,
            payload.to_string(),
        )
    });
    (class, incident)
}
fn fail(h: H, payload: &Value, now: Timestamp, sink: &mut Option<IncidentReport>) -> AdapterError {
    let (class, incident) = classify_error(h, payload, now);
    *sink = incident;
    error(class)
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
/// Reported share of the quota window used (`quota_used_fraction` in
/// `[0, 1]`), in basis points. Out-of-range or non-finite values are unknown.
/// Live gate unverified: current harnesses do not report it; the field shape
/// is the one the fake drivers emit.
fn quota_used_bp(u: &Value) -> Option<u32> {
    u["quota_used_fraction"]
        .as_f64()
        .filter(|f| f.is_finite() && (0.0..=1.0).contains(f))
        .map(|f| (f * 10_000.0).round() as u32)
}
/// Normalize a usage object (spec 8.1). `input_tokens` always includes
/// cached input and `cached_input_tokens` is its cached share, so a cache hit
/// is never counted twice:
/// - Anthropic-style `cache_read_input_tokens` / `cache_creation_input_tokens`
///   and opencode `cache.read` / `cache.write` are reported beside the input
///   and are folded into it;
/// - OpenAI-style `cached_input_tokens` is already inside the input.
///
/// `cumulative`, `image_units`, `tool_calls`, `quota_units` and
/// `cost_usd_micros` are the shapes the fake drivers emit. Live gate
/// unverified: whether real harnesses report cumulative totals, images, tool
/// counts, quota units or a cost on this event.
fn usage_report(u: &Value) -> UsageReport {
    let n = |v: &Value| v.as_u64();
    let input = n(&u["input_tokens"]).or_else(|| n(&u["input"]));
    let beside_read = n(&u["cache_read_input_tokens"]).or_else(|| n(&u["cache"]["read"]));
    let beside_write = n(&u["cache_creation_input_tokens"]).or_else(|| n(&u["cache"]["write"]));
    let inside =
        n(&u["cached_input_tokens"]).or_else(|| n(&u["input_tokens_details"]["cached_tokens"]));
    let input_tokens = if beside_read.is_some() || beside_write.is_some() {
        input.map(|i| {
            i.saturating_add(beside_read.unwrap_or(0))
                .saturating_add(beside_write.unwrap_or(0))
        })
    } else {
        input
    };
    UsageReport {
        input_tokens,
        output_tokens: n(&u["output_tokens"]).or_else(|| n(&u["output"])),
        quota_used_bp: quota_used_bp(u),
        cached_input_tokens: beside_read.or(inside),
        image_units: n(&u["image_units"]),
        tool_calls: n(&u["tool_calls"]),
        quota_units: n(&u["quota_units"]),
        cumulative: u["cumulative"] == true,
        cost: n(&u["cost_usd_micros"]).map(Money::usd_micros),
        ..Default::default()
    }
}
/// Claude Code's `total_cost_usd` (USD, beside `usage` on a result) as the
/// session's running cost. Live gate unverified: whether it is the session
/// total or the turn's share in streaming-input mode; treating it as a
/// running total never double counts. A usage-level cost wins.
fn with_session_cost(e: &mut E, total: &Value) {
    let Some(usd) = total.as_f64().filter(|f| f.is_finite() && *f >= 0.0) else {
        return;
    };
    if let E::TurnCompleted { usage: Some(u), .. } = e {
        if u.cost.is_none() {
            u.cost = Some(Money::usd_micros((usd * 1_000_000.0).round() as u64));
            u.cost_cumulative = true;
        }
    }
}
fn complete(u: &Value, outcome: TurnOutcome) -> E {
    E::TurnCompleted {
        outcome,
        usage: u.is_object().then(|| usage_report(u)),
    }
}
pub(crate) fn decode(
    h: H,
    permission: PermissionMode,
    v: &Value,
    now: Timestamp,
    incident: &mut Option<IncidentReport>,
) -> Result<Vec<E>> {
    let kind = match h {
        H::Codex => &v["method"],
        H::Antigravity => &v["event"],
        _ => &v["type"],
    };
    if !v["error"].is_null() || kind == "error" || v["is_error"] == true {
        return Err(fail(h, v, now, incident));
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
                Some("failed") => return Err(fail(h, &p["turn"]["error"], now, incident)),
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
                let item = &p["item"];
                // The item's arguments, never its id, status or output.
                let args = json!({
                    "command": item["command"],
                    "cwd": item["cwd"],
                    "changes": item["changes"],
                    "server": item["server"],
                    "tool": item["tool"],
                    "arguments": item["arguments"],
                });
                E::ToolCall {
                    call_id,
                    name: string(&item["type"])?,
                    summary: args_digest(&args),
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
                return Err(fail(h, &v["result"]["error"], now, incident));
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
                summary: args_digest(&part["state"]["input"]),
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
                return Err(fail(h, v, now, incident));
            }
            let mut e = complete(&v["usage"], TurnOutcome::Completed);
            if h == H::ClaudeCode {
                with_session_cost(&mut e, &v["total_cost_usd"]);
            }
            e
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
                            summary: args_digest(&block["input"]),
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

/// A tool call's arguments as `args sha256:<hex>`: SHA-256 over the
/// redacted canonical JSON (sorted keys, null and empty members omitted),
/// for the daemon's repeated-call breaker (spec 8.1). The arguments
/// themselves are never relayed. Empty when the stream exposes no
/// arguments: such a call cannot be proven identical to another. Live gate
/// unverified for every harness's field layout.
fn args_digest(args: &Value) -> String {
    let Ok(canonical) = rookery_core::digest::canonical_json(args) else {
        return String::new();
    };
    if matches!(canonical.as_str(), "null" | "{}" | "[]" | "\"\"") {
        return String::new();
    }
    let clean = redact(&canonical);
    format!(
        "args {}",
        rookery_core::digest::ContentDigest::of_bytes(clean.as_bytes())
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn unknowns_and_tools_preserve_only_sanitized_metadata() {
        let decode = |v: &Value| {
            super::decode(
                H::ClaudeCode,
                PermissionMode::ReadOnly,
                v,
                Timestamp::now_utc(),
                &mut None,
            )
        };
        let ev = decode(&json!({"type":"future","data":"do not relay"})).unwrap();
        assert_eq!(
            ev,
            vec![E::Unknown {
                kind: "future".into()
            }]
        );
        let tools=decode(&json!({"type":"assistant","message":{"content":[{"type":"tool_use","id":"a","name":"read","input":{"path":"private"}}]}})).unwrap();
        // Only a digest of the arguments is relayed, never the arguments.
        let E::ToolCall { summary, .. } = &tools[0] else {
            panic!("{tools:?}")
        };
        assert!(summary.starts_with("args sha256:"), "{summary}");
        assert!(!summary.contains("private"));
        assert_eq!(
            decode(
                &json!({"type":"assistant","message":{"content":[{"type":"tool_use","input":42}]}})
            )
            .unwrap_err()
            .class,
            F::MalformedToolCall
        );
        assert_eq!(
            classify_error(
                H::ClaudeCode,
                &json!({"error":"content_policy refusal"}),
                Timestamp::now_utc()
            )
            .0,
            F::ContentRefusal
        )
    }

    #[test]
    fn tool_call_digests_are_canonical_redacted_and_argument_bound() {
        // Live gate unverified: Claude Code's stream-json `tool_use.input`,
        // Codex `item/started` items and OpenCode `tool_use` parts.
        let claude = |input: Value| {
            match &decode(
                H::ClaudeCode,
                PermissionMode::WorkspaceWrite,
                &json!({"type":"assistant","message":{"content":[{"type":"tool_use","id":"x","name":"Bash","input":input}]}}),
                Timestamp::now_utc(),
                &mut None,
            )
            .unwrap()[0]
            {
                E::ToolCall { summary, .. } => summary.clone(),
                other => panic!("{other:?}"),
            }
        };
        let a = claude(json!({"command": "pytest -q", "timeout": 60}));
        // Key order does not matter; argument values do.
        assert_eq!(a, claude(json!({"timeout": 60, "command": "pytest -q"})));
        assert_ne!(
            a,
            claude(json!({"command": "pytest -q tests/a.py", "timeout": 60}))
        );
        // A secret in the arguments never reaches the digest input: two
        // calls differing only in a redacted secret digest alike.
        let k1 = claude(
            json!({"command": "curl -H 'Authorization: Bearer sk-ant-api03-AAAAAAAAAAAAAAAAAAAAAAAA'"}),
        );
        let k2 = claude(
            json!({"command": "curl -H 'Authorization: Bearer sk-ant-api03-BBBBBBBBBBBBBBBBBBBBBBBB'"}),
        );
        assert_eq!(k1, k2);
        assert!(!k1.contains("sk-ant"));
        let codex = |item: Value| match &decode(
            H::Codex,
            PermissionMode::WorkspaceWrite,
            &json!({"method":"item/started","params":{"item":item}}),
            Timestamp::now_utc(),
            &mut None,
        )
        .unwrap()[0]
        {
            E::ToolCall { summary, .. } => summary.clone(),
            other => panic!("{other:?}"),
        };
        let c1 = codex(
            json!({"id":"i1","type":"commandExecution","command":"cargo test","status":"inProgress"}),
        );
        let c2 = codex(
            json!({"id":"i2","type":"commandExecution","command":"cargo test","status":"inProgress"}),
        );
        assert!(c1.starts_with("args sha256:"));
        assert_eq!(c1, c2, "the item id is not an argument");
        assert_ne!(
            c1,
            codex(json!({"id":"i3","type":"commandExecution","command":"cargo build"}))
        );
    }

    #[test]
    fn usage_reports_carry_the_quota_fraction_in_basis_points() {
        let usage = |u: Value| match complete(&u, TurnOutcome::Completed) {
            E::TurnCompleted { usage, .. } => usage.unwrap().quota_used_bp,
            _ => unreachable!(),
        };
        assert_eq!(
            usage(json!({"input_tokens": 2, "quota_used_fraction": 0.6})),
            Some(6000)
        );
        assert_eq!(usage(json!({"input_tokens": 2})), None);
        assert_eq!(usage(json!({"quota_used_fraction": 1.5})), None);
        assert_eq!(usage(json!({"quota_used_fraction": -0.1})), None);
    }

    #[test]
    fn claude_result_total_cost_is_a_cumulative_session_cost() {
        // Live gate unverified: Claude Code reports `total_cost_usd` beside
        // `usage` on its result; treated as the session's running total.
        let events = decode(
            H::ClaudeCode,
            PermissionMode::WorkspaceWrite,
            &json!({"type": "result", "subtype": "success", "total_cost_usd": 0.012345,
                    "usage": {"input_tokens": 3, "output_tokens": 1}}),
            Timestamp::now_utc(),
            &mut None,
        )
        .unwrap();
        let E::TurnCompleted { usage: Some(u), .. } = &events[0] else {
            panic!("{events:?}");
        };
        assert_eq!(u.cost, Some(Money::usd_micros(12_345)));
        assert!(u.cost_cumulative);
        assert!(!u.cumulative, "token counters stay per turn");
    }

    #[test]
    fn usage_reports_carry_cache_images_tools_quota_and_cumulative_flags() {
        let report = |u: Value| match complete(&u, TurnOutcome::Completed) {
            E::TurnCompleted { usage, .. } => usage.unwrap(),
            _ => unreachable!(),
        };
        // Anthropic-style: cache reads and writes are reported beside the
        // input, so they are folded into it; the cached share is the reads.
        let r = report(json!({
            "input_tokens": 10, "output_tokens": 5,
            "cache_read_input_tokens": 80, "cache_creation_input_tokens": 30
        }));
        assert_eq!(r.input_tokens, Some(120));
        assert_eq!(r.cached_input_tokens, Some(80));
        assert!(!r.cumulative);
        // OpenAI-style: the cached tokens are already inside the input.
        let r = report(json!({"input_tokens": 100, "cached_input_tokens": 60, "output_tokens": 1}));
        assert_eq!(r.input_tokens, Some(100));
        assert_eq!(r.cached_input_tokens, Some(60));
        // opencode: `cache.read` / `cache.write` beside `input`.
        let r = report(json!({"input": 7, "output": 3, "cache": {"read": 50, "write": 0}}));
        assert_eq!(r.input_tokens, Some(57));
        assert_eq!(r.cached_input_tokens, Some(50));
        // Running totals, images, tool calls, quota units and USD cost.
        let r = report(json!({
            "input_tokens": 1, "cumulative": true, "image_units": 2,
            "tool_calls": 3, "quota_units": 4, "cost_usd_micros": 900
        }));
        assert!(r.cumulative);
        assert_eq!(
            (r.image_units, r.tool_calls, r.quota_units),
            (Some(2), Some(3), Some(4))
        );
        assert_eq!(r.cost, Some(Money::usd_micros(900)));
        // Nothing reported stays unknown.
        let r = report(json!({"input_tokens": 1}));
        assert_eq!(
            (
                r.cached_input_tokens,
                r.image_units,
                r.tool_calls,
                r.quota_units,
                r.cost
            ),
            (None, None, None, None, None)
        );
    }
}
