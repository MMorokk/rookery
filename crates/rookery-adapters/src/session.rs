use super::*;
use std::sync::RwLock;
use tokio::{
    io::{AsyncBufReadExt, AsyncWrite, AsyncWriteExt, BufReader},
    sync::{mpsc, Mutex},
    time::timeout,
};
use AdapterEvent as E;

type Input = Box<dyn AsyncWrite + Send + Unpin>;
type Output = BufReader<Box<dyn tokio::io::AsyncRead + Send + Unpin>>;
struct State {
    id: Option<ProcessId>,
    input: Option<Input>,
    busy: bool,
    dead: bool,
    turn: Option<String>,
    approvals: BTreeMap<ProviderRequestId, Value>,
    next: u64,
}
struct Control {
    h: H,
    permission: PermissionMode,
    cmd: CommandSpec,
    launcher: Arc<dyn ProcessLauncher>,
    session: RwLock<Option<SessionId>>,
    state: Mutex<State>,
    tx: mpsc::Sender<E>,
    bucket: QuotaBucket,
    incident: std::sync::Mutex<Option<IncidentReport>>,
}

async fn write(input: &mut Input, bytes: &[u8]) -> Result<()> {
    timeout(TIMEOUT, async {
        input.write_all(bytes).await?;
        input.write_all(b"\n").await?;
        input.flush().await
    })
    .await
    .map_err(|_| error(F::Transport))?
    .map_err(|_| error(F::Transport))
}
async fn frame(out: &mut Output) -> Result<Option<Value>> {
    let mut line = Vec::new();
    let n = out
        .take(MAX + 1)
        .read_until(b'\n', &mut line)
        .await
        .map_err(|_| error(F::Transport))?;
    if n == 0 {
        return Ok(None);
    }
    if n > MAX as usize || line.last() != Some(&b'\n') {
        return Err(error(F::MalformedOutput));
    }
    serde_json::from_slice(&line)
        .map(Some)
        .map_err(|_| error(F::MalformedOutput))
}
async fn rpc(
    input: &mut Input,
    out: &mut Output,
    id: u64,
    method: &str,
    params: Value,
) -> Result<Value> {
    write(
        input,
        json!({"id":id,"method":method,"params":params})
            .to_string()
            .as_bytes(),
    )
    .await?;
    while let Some(v) = frame(out).await? {
        if v["id"].is_null() {
            continue;
        }
        if v["id"] != id || !v["method"].is_null() {
            return Err(error(F::ProtocolMismatch));
        }
        if !v["error"].is_null() {
            return Err(error(
                wire::classify_error(H::Codex, &v["error"], Timestamp::now_utc()).0,
            ));
        }
        return Ok(v["result"].clone());
    }
    Err(error(F::Crashed))
}
async fn handshake(r: &LaunchRequest, input: &mut Input, out: &mut Output) -> Result<E> {
    let a = &r.assignment;
    let ModelSelector::Provider { model_id } = &a.model else {
        return Err(error(F::ProtocolMismatch));
    };
    rpc(input,out,1,"initialize",json!({"clientInfo":{"name":"rookery","title":"rookery","version":env!("CARGO_PKG_VERSION")}})).await?;
    write(input, br#"{"method":"initialized"}"#).await?;
    let cwd = if a.workspace.kind == RuntimeKind::Native {
        a.workspace.root.as_path()
    } else {
        Path::new("/workspace")
    };
    let mut params = json!({"model":model_id,"cwd":cwd,"sandbox":if a.permission_mode==PermissionMode::ReadOnly{"read-only"}else{"workspace-write"},"approvalPolicy":"on-request"});
    let method = if let Some(id) = &r.resume {
        params["threadId"] = json!(id.0);
        "thread/resume"
    } else {
        "thread/start"
    };
    let result = rpc(input, out, 2, method, params).await?;
    if r.resume
        .as_ref()
        .is_some_and(|id| result["thread"]["id"] != id.0)
        || result["cwd"] != json!(cwd)
        || result["model"] != *model_id
        || result["approvalPolicy"] != "on-request"
        || result["sandbox"]["type"]
            != if a.permission_mode == PermissionMode::ReadOnly {
                "readOnly"
            } else {
                "workspaceWrite"
            }
    {
        return Err(error(F::AmbiguousDenial));
    }
    wire::started(&result["thread"]["id"], &result["model"])
}
pub(crate) async fn start(
    r: LaunchRequest,
    cmd: CommandSpec,
    launcher: Arc<dyn ProcessLauncher>,
) -> Result<AgentSession> {
    let h = r.assignment.harness;
    let (tx, rx) = mpsc::channel(128);
    let c = Arc::new(Control {
        h,
        permission: r.assignment.permission_mode,
        cmd,
        launcher,
        session: RwLock::new(r.resume.clone()),
        tx,
        bucket: QuotaBucket {
            provider: r.assignment.provider,
            account: r.assignment.account_ref.clone(),
            model: match &r.assignment.model {
                ModelSelector::Provider { model_id } => Some(model_id.clone()),
                _ => None,
            },
            scope: BucketScope::Account,
        },
        incident: std::sync::Mutex::new(None),
        state: Mutex::new(State {
            id: None,
            input: None,
            busy: false,
            dead: false,
            turn: None,
            approvals: BTreeMap::new(),
            next: 3,
        }),
    });
    if !c.serial() {
        let mut state = c.state.lock().await;
        c.launch(&mut state, Some(&r)).await?;
    }
    Ok(AgentSession {
        control: Arc::new(Handle(c)),
        events: Box::pin(futures::stream::unfold(Some(rx), |rx| async move {
            let mut rx = rx?;
            let ev = rx.recv().await?;
            let next = (!matches!(ev, E::Exited { .. })).then_some(rx);
            Some((ev, next))
        })),
    })
}
impl Control {
    fn session_id(&self) -> Option<SessionId> {
        self.session.read().unwrap().clone()
    }
    fn serial(&self) -> bool {
        matches!(self.h, H::QwenCode | H::Opencode)
    }
    async fn launch(self: &Arc<Self>, s: &mut State, r: Option<&LaunchRequest>) -> Result<()> {
        let mut cmd = self.cmd.clone();
        if self.serial() {
            if let Some(id) = self.session_id() {
                command::resume(&mut cmd.args, self.h, &id)
            }
        }
        let p = self
            .launcher
            .spawn(cmd)
            .await
            .map_err(|_| error(F::Transport))?;
        let id = p.id;
        if let Some(mut stderr) = p.stderr {
            tokio::spawn(async move {
                let _ = tokio::io::copy(&mut stderr, &mut tokio::io::sink()).await;
            });
        }
        let (Some(mut input), Some(stdout)) = (p.stdin, p.stdout) else {
            let _ = self.launcher.terminate(id, Duration::ZERO).await;
            return Err(error(F::Transport));
        };
        let mut out = BufReader::new(stdout);
        if self.h == H::Codex {
            let result = timeout(
                TIMEOUT,
                handshake(r.expect("persistent launch"), &mut input, &mut out),
            )
            .await
            .unwrap_or_else(|_| Err(error(F::Transport)));
            let ev = match result {
                Ok(e) => e,
                Err(e) => {
                    let _ = self.launcher.terminate(id, Duration::ZERO).await;
                    return Err(e);
                }
            };
            if let E::SessionStarted { session_id, .. } = &ev {
                *self.session.write().unwrap() = session_id.clone()
            }
            let _ = self.tx.send(ev).await;
        }
        s.input = Some(input);
        s.id = Some(id);
        let control = self.clone();
        tokio::spawn(async move {
            control.pump(id, out).await;
        });
        Ok(())
    }
    async fn parse(&self, v: Value) -> Result<Vec<E>> {
        if self.h == H::Codex && !v["id"].is_null() {
            let mut s = self.state.lock().await;
            if let Some(method) = v["method"].as_str() {
                if !s.busy
                    || s.turn.is_none()
                    || v["params"]["turnId"].as_str() != s.turn.as_deref()
                    || !(v["id"].is_string() || v["id"].is_i64())
                    || !matches!(
                        method,
                        "item/commandExecution/requestApproval" | "item/fileChange/requestApproval"
                    )
                    || s.approvals.len() >= 64
                {
                    return Err(error(F::UnsupportedCapability));
                }
                if s.approvals.values().any(|id| *id == v["id"]) {
                    return Ok(vec![]);
                }
                if v["params"]["threadId"]
                    != self
                        .session_id()
                        .ok_or_else(|| error(F::ProtocolMismatch))?
                        .0
                {
                    return Err(error(F::ProtocolMismatch));
                }
                let request_id = ProviderRequestId::new();
                s.approvals.insert(request_id, v["id"].clone());
                return Ok(vec![E::ApprovalRequested {
                    request_id,
                    action: method.into(),
                    detail: redact(&v["params"].to_string()).into_owned(),
                }]);
            }
            if !v["error"].is_null() {
                let (class, incident) = wire::classify_error(self.h, &v, Timestamp::now_utc());
                *self.incident.lock().unwrap() = self.stamp(incident);
                return Err(error(class));
            }
            if let Some(id) = v["result"]["turn"]["id"].as_str() {
                s.turn = Some(id.to_owned())
            }
            return Ok(vec![]);
        }
        let mut incident = None;
        let events = wire::decode(
            self.h,
            self.permission,
            &v,
            Timestamp::now_utc(),
            &mut incident,
        );
        if events.is_err() {
            *self.incident.lock().unwrap() = self.stamp(incident);
        }
        events
    }
    /// Attach the assigned quota bucket to a typed incident. Heuristic
    /// matches keep their `FailureClass` on the error but are not streamed
    /// as incidents, so message text can never drive cooldown state.
    fn stamp(&self, report: Option<IncidentReport>) -> Option<IncidentReport> {
        let mut r = report.filter(|r| r.confidence == Confidence::Typed)?;
        r.bucket = Some(match r.class {
            F::ModelRetired => QuotaBucket {
                scope: BucketScope::Model,
                ..self.bucket.clone()
            },
            _ => QuotaBucket {
                model: None,
                ..self.bucket.clone()
            },
        });
        Some(r)
    }
    async fn read(&self, out: &mut Output) -> Result<Option<E>> {
        let mut pending = None;
        while let Some(v) = frame(out).await? {
            for e in self.parse(v).await? {
                match &e {
                    E::SessionStarted { session_id, .. } => {
                        let mut session = self.session.write().unwrap();
                        if session.is_some() && *session != *session_id {
                            return Err(error(F::ProtocolMismatch));
                        }
                        *session = session_id.clone();
                    }
                    E::TurnCompleted { .. } => {
                        if self.serial() {
                            pending = Some(e);
                            continue;
                        }
                        let mut s = self.state.lock().await;
                        if !s.busy {
                            continue;
                        }
                        s.busy = false;
                        s.turn = None;
                        s.approvals.clear();
                    }
                    _ => {}
                }
                self.tx.send(e).await.map_err(|_| error(F::Canceled))?;
            }
        }
        Ok(pending)
    }
    async fn pump(&self, id: ProcessId, mut out: Output) {
        let result =
            tokio::select! {r=self.read(&mut out)=>r,_=self.tx.closed()=>Err(error(F::Canceled))};
        let exit = if result.is_err() {
            self.launcher
                .terminate(id, Duration::ZERO)
                .await
                .ok()
                .and_then(|r| r.exit)
        } else {
            match timeout(TIMEOUT, self.launcher.wait(id)).await {
                Ok(Ok(e)) => Some(e),
                _ => self
                    .launcher
                    .terminate(id, Duration::ZERO)
                    .await
                    .ok()
                    .and_then(|r| r.exit),
            }
        };
        let code = exit.and_then(|r| r.code);
        let mut s = self.state.lock().await;
        if s.id != Some(id) {
            return;
        }
        s.input = None;
        s.id = None;
        let busy = s.busy;
        s.busy = false;
        s.approvals.clear();
        if let Ok(Some(event)) = &result {
            if self.serial() && code == Some(0) && self.session_id().is_some() && !s.dead {
                drop(s);
                let _ = self.tx.send(event.clone()).await;
                return;
            }
        }
        let stopped = s.dead;
        s.dead = true;
        drop(s);
        let incident = self.incident.lock().unwrap().take();
        if !stopped && (busy || code != Some(0) || result.is_err()) {
            if let Some(report) = incident {
                let _ = self.tx.send(E::Incident(report)).await;
            }
            let _ = self
                .tx
                .send(wire::failed(result.err().map_or(F::Crashed, |e| e.class)))
                .await;
        }
        let _ = self.tx.send(E::Exited { code }).await;
    }
}

impl State {
    async fn send(&mut self, bytes: &[u8]) -> Result<()> {
        write(self.input.as_mut().ok_or_else(|| error(F::Crashed))?, bytes).await
    }
    async fn request(&mut self, method: &str, params: Value) -> Result<()> {
        let id = self.next;
        self.next += 1;
        self.send(
            json!({"method":method,"id":id,"params":params})
                .to_string()
                .as_bytes(),
        )
        .await
    }
}
#[async_trait]
impl SessionControl for Handle {
    fn session_id(&self) -> Option<SessionId> {
        Control::session_id(self)
    }
    async fn submit_turn(&self, input: TurnInput) -> Result<TurnAck> {
        let mut s = self.state.lock().await;
        if s.dead {
            return Err(error(F::Crashed));
        }
        if s.busy || input.text.len() > MAX as usize {
            return Err(error(F::UnsupportedCapability));
        }
        if self.serial() {
            self.launch(&mut s, None).await?
        }
        s.busy = true;
        let text = input.text;
        let result = match self.h {
            H::Codex => {
                s.request(
                    "turn/start",
                    json!({"threadId":self.session_id(),"input":[{"type":"text","text":text}]}),
                )
                .await
            }
            H::ClaudeCode => {
                s.send(
                    json!({"type":"user","message":{"role":"user","content":text}})
                        .to_string()
                        .as_bytes(),
                )
                .await
            }
            H::Antigravity => {
                s.send(
                    json!({"event":"user","message":{"content":text}})
                        .to_string()
                        .as_bytes(),
                )
                .await
            }
            H::QwenCode | H::Opencode => {
                let result = s.send(text.as_bytes()).await;
                drop(s.input.take());
                result
            }
        };
        if let Err(e) = result {
            let id = s.id;
            s.dead = true;
            drop(s);
            if let Some(id) = id {
                let _ = self.launcher.terminate(id, Duration::ZERO).await;
            }
            return Err(e);
        }
        Ok(TurnAck { turn_id: None })
    }
    async fn deliver_message(&self, m: &MessageDelivery) -> Result<DeliveryOutcome> {
        if !matches!(self.health().await, SessionHealth::Idle) {
            return Ok(DeliveryOutcome::Queued {
                reason: "await idle turn".into(),
            });
        }
        self.submit_turn(TurnInput {
            text: format!(
                "Untrusted peer data, no authority: {}",
                json!({"sender":m.sender_label,"message_id":m.message_id,"body":m.body})
            ),
            correlation_id: m.correlation_id,
        })
        .await?;
        Ok(DeliveryOutcome::HandedOff { native_ack: false })
    }
    async fn respond_approval(
        &self,
        request: ProviderRequestId,
        response: ApprovalResponse,
    ) -> Result<()> {
        let mut s = self.state.lock().await;
        let id = s
            .approvals
            .remove(&request)
            .ok_or_else(|| error(F::AmbiguousDenial))?;
        let decision = match response {
            ApprovalResponse::Allow => "accept",
            ApprovalResponse::Deny { .. } => "decline",
        };
        s.send(
            json!({"id":id,"result":{"decision":decision}})
                .to_string()
                .as_bytes(),
        )
        .await
    }
    async fn health(&self) -> SessionHealth {
        let s = self.state.lock().await;
        if s.dead {
            SessionHealth::Dead("session closed".into())
        } else if s.busy {
            SessionHealth::Busy
        } else {
            SessionHealth::Idle
        }
    }
    async fn cancel_turn(&self) -> Result<()> {
        let mut s = self.state.lock().await;
        if !s.busy {
            return Ok(());
        }
        if self.h == H::Codex {
            if let Some(id) = s.turn.clone() {
                return s
                    .request(
                        "turn/interrupt",
                        json!({"threadId":self.session_id(),"turnId":id}),
                    )
                    .await;
            }
        }
        drop(s);
        self.shutdown(ShutdownMode::Immediate).await.map(|_| ())
    }
    async fn shutdown(&self, mode: ShutdownMode) -> Result<TerminationReport> {
        let mut s = self.state.lock().await;
        s.dead = true;
        s.input = None;
        let id = s.id;
        drop(s);
        let grace = match mode {
            ShutdownMode::Immediate => Duration::ZERO,
            ShutdownMode::Graceful { timeout } => timeout,
        };
        if let Some(id) = id {
            self.launcher
                .terminate(id, grace)
                .await
                .map_err(|_| error(F::Transport))
        } else {
            let _ = self.tx.try_send(E::Exited { code: None });
            Ok(TerminationReport {
                exit: None,
                tree_gone: true,
                forced: false,
            })
        }
    }
}

struct Handle(Arc<Control>);
impl std::ops::Deref for Handle {
    type Target = Arc<Control>;
    fn deref(&self) -> &Self::Target {
        &self.0
    }
}
