use super::*;
use crossterm::event::{self, Event, KeyCode, KeyEventKind, KeyModifiers};
use reqwest::{Client, RequestBuilder};
use rookery_core::{
    api::operator::{
        LogsResponse, PlanView, PoolList, RecoveryActionResponse, ResumeRecoveryRequest,
        RoutesHealth, RunRecovery, RunStatus, RunUsage,
    },
    domain::RunState,
};
use std::time::{Duration, Instant};
struct Operator {
    client: Client,
    base: String,
    token: String,
}
impl Operator {
    fn new(base: &str, token: &str) -> Result<Self, String> {
        let addr = base
            .strip_prefix("http://")
            .and_then(|v| v.trim_end_matches('/').parse::<std::net::SocketAddr>().ok())
            .filter(|a| a.ip().is_loopback())
            .ok_or("Expected a loopback HTTP address")?;
        let client = Client::builder()
            .no_proxy()
            .redirect(reqwest::redirect::Policy::none())
            .timeout(Duration::from_secs(5))
            .build()
            .map_err(|_| "Cannot create operator client")?;
        Ok(Self {
            client,
            base: format!("http://{addr}/v1"),
            token: token.to_owned(),
        })
    }
    fn post(&self, path: String) -> RequestBuilder {
        self.client
            .post(format!("{}{path}", self.base))
            .bearer_auth(&self.token)
    }
    async fn get<T: serde::de::DeserializeOwned>(&self, path: String) -> Result<T, String> {
        decode(
            self.client
                .get(format!("{}{path}", self.base))
                .bearer_auth(&self.token),
        )
        .await
    }
}
async fn send(request: RequestBuilder) -> Result<reqwest::Response, String> {
    let response = request.send().await.map_err(|_| "Daemon unreachable")?;
    if !response.status().is_success() {
        return Err(format!("Operator API returned {}", response.status()));
    }
    Ok(response)
}
async fn decode<T: serde::de::DeserializeOwned>(request: RequestBuilder) -> Result<T, String> {
    send(request)
        .await?
        .json()
        .await
        .map_err(|_| "Invalid daemon response".to_owned())
}
#[async_trait]
impl OperatorClient for Operator {
    async fn refresh(&self, run: RunId) -> Result<DashboardSnapshot, String> {
        let s: RunStatus = self.get(format!("/runs/{run}")).await?;
        if s.run.id != run {
            return Err("Unexpected run ID".into());
        }
        let mut d = DashboardSnapshot {
            goal: s.run.goal.unwrap_or_default(),
            paused: s.run.state == RunState::Paused,
            run_state: format!("{:?}", s.run.state),
            ..Default::default()
        };
        for w in s.workers {
            let o = w.observed_identity.as_ref();
            d.workers.push(WorkerRow {
                name: w.id.to_string(),
                state: format!("{:?}", w.state),
                identity: format!(
                    "{} / {}",
                    o.and_then(|x| x.account_label.as_deref())
                        .unwrap_or("unknown"),
                    o.and_then(|x| x.model.as_deref()).unwrap_or("unknown")
                ),
                activity: w.role.to_string(),
            });
        }
        for t in s.tasks {
            d.tasks.push(TaskRow {
                name: t.title,
                state: format!("{:?}", t.state),
                route_reason: t
                    .route
                    .map(|r| r.to_string())
                    .unwrap_or_else(|| "Unassigned".into()),
            });
        }
        for a in s.pending_approvals {
            d.approvals.push(ApprovalRow {
                id: a.id,
                summary: format!("{:?}", a.subject),
            });
        }
        for q in s.open_questions {
            d.review.push(q.question);
        }
        if let Some(id) = s.run.plan_id {
            match self.get::<PlanView>(format!("/plans/{id}")).await {
                Ok(p) => {
                    d.plan_state =
                        format!("{:?} revision {}", p.plan.state, p.plan.current_revision);
                    d.review.extend(p.findings.into_iter().map(|f| f.evidence));
                    d.review.extend(p.decisions.into_iter().map(|v| v.summary));
                }
                Err(e) => d.plan_state = e,
            }
        }
        match self.get::<RunUsage>(format!("/runs/{run}/usage")).await {
            Ok(u) => {
                for r in u.records.into_iter().rev().take(5) {
                    d.usage.push(format!(
                        "Input {:?} / output {:?} / spend {:?}",
                        r.input_tokens, r.output_tokens, r.spend
                    ));
                }
            }
            Err(e) => d.usage.push(e),
        }
        match self
            .get::<RunRecovery>(format!("/runs/{run}/recovery"))
            .await
        {
            Ok(r) => {
                d.health = r.summary.as_str().to_owned();
                d.recoveries = r.recoveries.iter().map(recovery_row).collect();
                d.review.extend(
                    r.review_waits
                        .into_iter()
                        .map(|w| format!("review wait {}: {}", w.task_id, w.reason)),
                );
            }
            Err(e) => d.health = e,
        }
        if let Ok(h) = self.get::<RoutesHealth>("/routes/health".into()).await {
            d.routes.extend(h.routes.into_iter().map(|r| {
                let cap = r.cap_bp.map_or(String::new(), |c| {
                    format!(
                        " cap {:.1}%{}",
                        f64::from(c) / 100.0,
                        if r.unenforced {
                            " (unenforced: usage unknown)"
                        } else {
                            ""
                        }
                    )
                });
                format!(
                    "{} {:?} reset {}{cap}{}",
                    r.route,
                    r.state,
                    wake_text(r.until, r.reset),
                    r.proxy
                        .map(|p| format!(" proxy {:?}", p.state))
                        .unwrap_or_default()
                )
            }));
        }
        if let Ok(p) = self.get::<PoolList>("/pools".into()).await {
            d.routes.extend(p.pools.into_iter().map(|p| {
                format!(
                    "pool {} ({} members) tier 1 {}: {}",
                    p.name,
                    p.members.len(),
                    if p.tier1_active { "active" } else { "off" },
                    p.tier1_reason
                )
            }));
        }
        match self
            .get::<LogsResponse>(format!("/runs/{run}/logs?limit=100"))
            .await
        {
            Ok(l) => {
                for e in l.events.into_iter().rev().take(10) {
                    d.events.push(format!("{} {:?}", e.sequence, e.kind));
                }
            }
            Err(e) => d.events.push(e),
        }
        Ok(d)
    }
    async fn send_message(
        &self,
        run: RunId,
        agent: WorkerId,
        request: OperatorMessageRequest,
    ) -> Result<(), String> {
        send(
            self.post(format!("/runs/{run}/agents/{agent}/messages"))
                .json(&request),
        )
        .await
        .map(drop)
    }
    async fn pause(&self, run: RunId) -> Result<RunControlResponse, String> {
        decode(self.post(format!("/runs/{run}/pause"))).await
    }
    async fn resume(&self, run: RunId) -> Result<RunControlResponse, String> {
        decode(self.post(format!("/runs/{run}/resume"))).await
    }
    async fn resolve_approval(
        &self,
        id: ApprovalId,
        request: ResolveApprovalRequest,
    ) -> Result<(), String> {
        send(self.post(format!("/approvals/{id}/resolve")).json(&request))
            .await
            .map(drop)
    }
    async fn resume_recovery(&self, run: RunId, task: TaskId) -> Result<String, String> {
        let r: RecoveryActionResponse = decode(
            self.post(format!("/runs/{run}/tasks/{task}/recovery/resume"))
                .json(&ResumeRecoveryRequest::default()),
        )
        .await?;
        Ok(r.message)
    }
}
enum Mode {
    Browse,
    Message(WorkerId, String),
    Confirm(ApprovalId, String),
}
/// Interactive terminal session. Only explicit key presses send operator actions.
pub async fn run(base_url: &str, token: &str, run: RunId) -> Result<(), String> {
    let mut dashboard = Dashboard::new(Operator::new(base_url, token)?, run);
    let mut terminal = ratatui::try_init().map_err(|e| e.to_string())?;
    let result = drive(&mut dashboard, &mut terminal).await;
    ratatui::restore();
    result.map_err(|e| e.to_string())
}
async fn drive(
    d: &mut Dashboard<Operator>,
    terminal: &mut ratatui::DefaultTerminal,
) -> std::io::Result<()> {
    let mut mode = Mode::Browse;
    let mut worker = 0usize;
    let mut next = Instant::now();
    loop {
        if matches!(mode, Mode::Browse) && Instant::now() >= next {
            d.refresh().await;
            next = Instant::now() + Duration::from_secs(3);
        }
        let recipient = d
            .snapshot
            .workers
            .get(worker)
            .map(|w| w.name.as_str())
            .unwrap_or("none");
        let prompt = match &mode {
            Mode::Browse => d.notice.clone().unwrap_or_else(|| {
                format!("q quit | p pause/resume | a review | r resume capacity wait | Tab select | m message {recipient}")
            }),
            Mode::Message(id, text) => format!("To {id} (Enter sends, Esc cancels) {text}"),
            Mode::Confirm(id, summary) => format!("Grant {id}? y confirms, Esc cancels. {summary}"),
        };
        let mut fits = false;
        terminal.draw(|frame| {
            let area = frame.area();
            let text = safe(&prompt);
            if matches!(mode, Mode::Confirm(..)) {
                // Refuse to approve when any part of the detail would be clipped.
                let width = usize::from(area.width);
                fits =
                    width > 4 && text.is_ascii() && text.len() <= width * usize::from(area.height);
                let details = if fits {
                    text.as_bytes()
                        .chunks(width)
                        .map(String::from_utf8_lossy)
                        .collect::<Vec<_>>()
                        .join("\n")
                } else {
                    "Cannot display the full approval. Use the web dashboard. Esc returns.".into()
                };
                frame.render_widget(Paragraph::new(details), area);
            } else {
                let areas =
                    Layout::vertical([Constraint::Min(1), Constraint::Length(2)]).split(area);
                render_area(frame, &d.snapshot, areas[0]);
                frame.render_widget(Paragraph::new(text).wrap(Wrap { trim: false }), areas[1]);
            }
        })?;
        if !event::poll(Duration::from_millis(150))? {
            continue;
        }
        let Event::Key(k) = event::read()? else {
            continue;
        };
        if k.kind != KeyEventKind::Press {
            continue;
        }
        if k.modifiers.contains(KeyModifiers::CONTROL) && k.code == KeyCode::Char('c') {
            break;
        }
        match (&mut mode, k.code) {
            (_, KeyCode::Esc) => mode = Mode::Browse,
            (Mode::Browse, KeyCode::Char('q')) => break,
            (Mode::Browse, KeyCode::Char('p')) => d.toggle_pause().await,
            (Mode::Browse, KeyCode::Char('r')) => d.resume_capacity().await,
            (Mode::Browse, KeyCode::Tab) => worker = (worker + 1) % d.snapshot.workers.len().max(1),
            (Mode::Browse, KeyCode::Char('m')) => {
                if let Ok(id) = recipient.parse() {
                    mode = Mode::Message(id, String::new())
                }
            }
            (Mode::Browse, KeyCode::Char('a')) => {
                if let Some(a) = d.snapshot.approvals.first() {
                    mode = Mode::Confirm(a.id, a.summary.clone())
                }
            }
            (Mode::Confirm(id, _), KeyCode::Char('y')) if fits => {
                d.approve(*id).await;
                mode = Mode::Browse;
            }
            (Mode::Message(_, text), KeyCode::Char(c)) if text.len() < 4096 => text.push(c),
            (Mode::Message(_, text), KeyCode::Backspace) => {
                text.pop();
            }
            (Mode::Message(id, text), KeyCode::Enter) if !text.trim().is_empty() => {
                d.send_message(
                    *id,
                    OperatorMessageRequest {
                        body: text.clone(),
                        correlation_id: None,
                        idempotency_key: None,
                    },
                )
                .await;
                mode = Mode::Browse;
            }
            _ => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn refuses_remote_or_credential_bearing_operator_urls() {
        for endpoint in [
            "http://192.0.2.1:8000",
            "http://localhost@127.0.0.1:80",
            "http://127.0.0.1:8000/?code=x",
            "https://127.0.0.1:8000",
        ] {
            assert!(Operator::new(endpoint, "fixture").is_err());
        }
        assert!(Operator::new("http://[::1]:8000", "fixture").is_ok());
    }
}
