//! Terminal dashboard presentation and operator API boundary.
//!
//! The TUI consumes snapshots from the daemon client. It never reads the store,
//! launches workers, or makes policy decisions locally.
mod operator;
use async_trait::async_trait;
pub use operator::run;
use ratatui::{
    backend::Backend,
    layout::{Constraint, Direction, Layout},
    style::{Color, Modifier, Style},
    text::{Line, Span},
    widgets::{Block, Borders, List, ListItem, Paragraph, Wrap},
    Frame, Terminal,
};
use rookery_core::{
    api::operator::{
        ApprovalDecision, OperatorMessageRequest, ResolveApprovalRequest, RunControlResponse,
    },
    ids::{ApprovalId, RunId, TaskId, WorkerId},
};

/// Sanitized, display-ready state returned by the authenticated operator API.
#[derive(Clone, Debug, Default)]
pub struct DashboardSnapshot {
    pub goal: String,
    pub plan_state: String,
    pub review: Vec<String>,
    pub workers: Vec<WorkerRow>,
    pub tasks: Vec<TaskRow>,
    pub messages: Vec<String>,
    pub usage: Vec<String>,
    pub approvals: Vec<ApprovalRow>,
    pub events: Vec<String>,
    pub paused: bool,
    pub run_state: String,
    /// Run health summary (healthy | degraded | blocked-on-dependencies |
    /// waiting-user | completed).
    pub health: String,
    /// Open recoveries, read-only (one action: resume a capacity wait).
    pub recoveries: Vec<RecoveryRow>,
    /// Route health and pools, read-only.
    pub routes: Vec<String>,
}
#[derive(Clone, Debug)]
pub struct WorkerRow {
    pub name: String,
    pub state: String,
    pub identity: String,
    pub activity: String,
}
#[derive(Clone, Debug)]
pub struct TaskRow {
    pub name: String,
    pub state: String,
    pub route_reason: String,
}
#[derive(Clone, Debug)]
pub struct RecoveryRow {
    pub task_id: TaskId,
    pub line: String,
    /// A capacity wait: the only recovery the dashboard resumes.
    pub capacity: bool,
}
#[derive(Clone, Debug)]
pub struct ApprovalRow {
    pub id: ApprovalId,
    pub summary: String,
}

/// Narrow client used by the dashboard. Implementations authenticate to the
/// loopback operator API and rely on its authorization checks.
#[async_trait]
pub trait OperatorClient: Send + Sync {
    async fn refresh(&self, run: RunId) -> Result<DashboardSnapshot, String>;
    async fn send_message(
        &self,
        run: RunId,
        agent: WorkerId,
        request: OperatorMessageRequest,
    ) -> Result<(), String>;
    async fn pause(&self, run: RunId) -> Result<RunControlResponse, String>;
    async fn resume(&self, run: RunId) -> Result<RunControlResponse, String>;
    async fn resolve_approval(
        &self,
        id: ApprovalId,
        request: ResolveApprovalRequest,
    ) -> Result<(), String>;
    /// Resume a capacity-blocked recovery now (the daemon re-evaluates it).
    async fn resume_recovery(&self, run: RunId, task: TaskId) -> Result<String, String>;
}

/// Dashboard state bound to one run. All controls call the operator API.
pub struct Dashboard<C> {
    client: C,
    run: RunId,
    pub snapshot: DashboardSnapshot,
    pub notice: Option<String>,
}
impl<C: OperatorClient> Dashboard<C> {
    pub fn new(client: C, run: RunId) -> Self {
        Self {
            client,
            run,
            snapshot: DashboardSnapshot::default(),
            notice: None,
        }
    }
    pub async fn refresh(&mut self) {
        match self.client.refresh(self.run).await {
            Ok(s) => {
                self.snapshot = s;
                self.notice = None;
            }
            Err(e) => self.notice = Some(e),
        }
    }
    pub async fn send_message(&mut self, agent: WorkerId, request: OperatorMessageRequest) {
        self.notice = self
            .client
            .send_message(self.run, agent, request)
            .await
            .err();
    }
    pub async fn toggle_pause(&mut self) {
        let r = if self.snapshot.paused {
            self.client.resume(self.run).await
        } else {
            self.client.pause(self.run).await
        };
        match r {
            Ok(_) => self.refresh().await,
            Err(e) => self.notice = Some(e),
        }
    }
    pub async fn approve(&mut self, id: ApprovalId) {
        self.notice = self
            .client
            .resolve_approval(
                id,
                ResolveApprovalRequest {
                    decision: ApprovalDecision::Grant,
                    reason: Some("Approved in terminal dashboard".into()),
                },
            )
            .await
            .err();
    }
    /// Resume the first capacity-blocked recovery (explicit key press only).
    /// Parked recoveries (deadline, review) are resumed with the CLI, which
    /// carries the revalidation options; pools are never changed here.
    pub async fn resume_capacity(&mut self) {
        let Some(row) = self.snapshot.recoveries.iter().find(|r| r.capacity) else {
            self.notice = Some("No capacity-blocked recovery to resume".into());
            return;
        };
        match self.client.resume_recovery(self.run, row.task_id).await {
            Ok(message) => {
                self.refresh().await;
                self.notice = Some(message);
            }
            Err(e) => self.notice = Some(e),
        }
    }
}

/// A time with how it is known ("estimated" when predicted, "unknown"
/// without one).
pub fn wake_text(
    at: Option<rookery_core::timestamp::Timestamp>,
    label: rookery_core::api::operator::ResetLabel,
) -> String {
    use rookery_core::api::operator::ResetLabel;
    match (at, label) {
        (Some(t), ResetLabel::Unknown) => format!("unknown (next check {})", t.to_rfc3339()),
        (Some(t), l) => format!("{} ({})", t.to_rfc3339(), l.as_str()),
        (None, _) => "unknown".into(),
    }
}

/// One display line for an open recovery.
pub fn recovery_row(r: &rookery_core::api::operator::RecoveryView) -> RecoveryRow {
    use rookery_core::resilience::{RecoveryState, RecoveryWait};
    let (state, capacity) = match &r.state {
        RecoveryState::Waiting { reason, .. } => (
            format!("waiting ({reason:?})"),
            *reason == RecoveryWait::Capacity,
        ),
        RecoveryState::NeedsReview { .. } => ("needs review".into(), false),
        s => (format!("{s:?}"), false),
    };
    RecoveryRow {
        task_id: r.task_id,
        line: format!(
            "{} · {state} · {} · wakes {}",
            r.title,
            r.blocked_reason.as_deref().unwrap_or("-"),
            wake_text(r.wake_at, r.wake)
        ),
        capacity,
    }
}

pub fn render(frame: &mut Frame<'_>, data: &DashboardSnapshot) {
    render_area(frame, data, frame.area())
}
fn render_area(frame: &mut Frame<'_>, data: &DashboardSnapshot, area: ratatui::layout::Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(6),
            Constraint::Min(8),
            Constraint::Length(7),
            Constraint::Length(7),
        ])
        .split(area);
    render_recovery(frame, data, rows[2]);
    frame.render_widget(
        Paragraph::new(vec![
            Line::from(vec![
                Span::styled(
                    "ROOKERY",
                    Style::default()
                        .fg(Color::Cyan)
                        .add_modifier(Modifier::BOLD),
                ),
                Span::raw("  "),
                Span::styled(
                    if data.run_state.is_empty() {
                        "UNKNOWN".into()
                    } else {
                        data.run_state.to_uppercase()
                    },
                    Style::default().fg(if data.paused {
                        Color::Yellow
                    } else {
                        Color::Green
                    }),
                ),
            ]),
            Line::from(format!("Goal: {}", safe(&data.goal))),
            Line::from(format!("Plan: {}", safe(&data.plan_state))),
            Line::from(format!(
                "Health: {}",
                if data.health.is_empty() {
                    "unknown"
                } else {
                    data.health.as_str()
                }
            )),
        ])
        .block(Block::default().borders(Borders::ALL).title("Run")),
        rows[0],
    );
    let cols = Layout::default()
        .direction(Direction::Horizontal)
        .constraints([
            Constraint::Percentage(34),
            Constraint::Percentage(33),
            Constraint::Percentage(33),
        ])
        .split(rows[1]);
    let workers = data
        .workers
        .iter()
        .map(|w| {
            ListItem::new(format!(
                "{} · {}\n{}\n{}",
                safe(&w.name),
                safe(&w.state),
                safe(&w.identity),
                safe(&w.activity)
            ))
        })
        .collect::<Vec<_>>();
    frame.render_widget(
        List::new(workers).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Workers / identity"),
        ),
        cols[0],
    );
    let tasks = data
        .tasks
        .iter()
        .map(|t| {
            ListItem::new(format!(
                "{} · {}\n{}",
                safe(&t.name),
                safe(&t.state),
                safe(&t.route_reason)
            ))
        })
        .collect::<Vec<_>>();
    frame.render_widget(
        List::new(tasks).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Tasks / routing"),
        ),
        cols[1],
    );
    let mut right = data
        .approvals
        .iter()
        .map(|a| ListItem::new(format!("Approval {}\n{}", a.id, safe(&a.summary))))
        .collect::<Vec<_>>();
    right.extend(
        data.review
            .iter()
            .map(|s| ListItem::new(format!("Review · {}", safe(s)))),
    );
    right.extend(
        data.usage
            .iter()
            .map(|s| ListItem::new(format!("Usage · {}", safe(s)))),
    );
    frame.render_widget(
        List::new(right).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Review / approvals / usage"),
        ),
        cols[2],
    );
    let bottom = data
        .events
        .iter()
        .chain(data.messages.iter())
        .map(|s| Line::from(safe(s)))
        .collect::<Vec<_>>();
    frame.render_widget(
        Paragraph::new(bottom).wrap(Wrap { trim: true }).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Recent events and messages"),
        ),
        rows[3],
    );
}
/// Open recoveries, route health and pools: read-only (the only action is
/// `r`, resuming a capacity wait).
fn render_recovery(frame: &mut Frame<'_>, data: &DashboardSnapshot, area: ratatui::layout::Rect) {
    let mut lines = data
        .recoveries
        .iter()
        .map(|r| {
            Line::from(format!(
                "Recovery · {}{}",
                safe(&r.line),
                if r.capacity { " [r resumes]" } else { "" }
            ))
        })
        .collect::<Vec<_>>();
    lines.extend(
        data.routes
            .iter()
            .map(|s| Line::from(format!("Route · {}", safe(s)))),
    );
    frame.render_widget(
        Paragraph::new(lines).wrap(Wrap { trim: true }).block(
            Block::default()
                .borders(Borders::ALL)
                .title("Recovery / route health / pools (read-only)"),
        ),
        area,
    );
}

fn safe(s: &str) -> String {
    rookery_core::redact::redact(s)
        .chars()
        .map(|c| if c.is_control() { ' ' } else { c })
        .collect::<String>()
        .replace('<', "‹")
        .replace('>', "›")
}

/// Draw once using ratatui's backend abstraction. Event handling belongs to the
/// binary, which translates explicit operator input into `Dashboard` methods.
pub fn draw<B: Backend>(
    terminal: &mut Terminal<B>,
    snapshot: &DashboardSnapshot,
) -> Result<(), B::Error> {
    terminal.draw(|f| render(f, snapshot)).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use ratatui::{backend::TestBackend, Terminal};
    #[test]
    fn test_backend_renders_live_dashboard_panels_and_redacts_secrets() {
        let mut t = Terminal::new(TestBackend::new(120, 30)).unwrap();
        let d = DashboardSnapshot {
            goal: "Review authentication".into(),
            plan_state: "reviewing".into(),
            review: vec!["2 findings".into()],
            workers: vec![WorkerRow {
                name: "reviewer".into(),
                state: "active".into(),
                identity: "gemini / model-x".into(),
                activity: "reading".into(),
            }],
            tasks: vec![TaskRow {
                name: "inspect".into(),
                state: "running".into(),
                route_reason: "verified route".into(),
            }],
            messages: vec!["Bearer secret-canary-123".into()],
            usage: vec!["unknown".into()],
            approvals: vec![],
            events: vec!["connected".into()],
            paused: false,
            run_state: "Running".into(),
            health: "degraded".into(),
            recoveries: vec![],
            routes: vec![],
        };
        t.draw(|f| render(f, &d)).unwrap();
        let b = t.backend();
        let text = b
            .buffer()
            .content
            .iter()
            .map(|c| c.symbol())
            .collect::<String>();
        assert!(text.contains("ROOKERY"));
        assert!(text.contains("reviewer"));
        assert!(text.contains("inspect"));
        assert!(!text.contains("secret-canary-123"));
    }

    fn view(
        state: rookery_core::resilience::RecoveryState,
    ) -> rookery_core::api::operator::RecoveryView {
        use rookery_core::api::operator::{RecoveryView, ResetLabel};
        RecoveryView {
            task_id: TaskId::new(),
            title: "implement the change".into(),
            task_state: rookery_core::domain::task::TaskState::Waiting(
                rookery_core::domain::task::WaitReason::Quota,
            ),
            generation: 2,
            state,
            from_route: rookery_core::ids::RouteId::new("claude-a").unwrap(),
            to_route: None,
            tier: rookery_core::resilience::SwitchTier::Provider,
            incident: rookery_core::traits::adapter::FailureClass::QuotaExhausted,
            evidence: "quota exhausted".into(),
            wake_at: None,
            wake: ResetLabel::Unknown,
            blocked_reason: Some("no capacity: every qualified route is exhausted".into()),
            resumable: true,
        }
    }

    #[test]
    fn recovery_panel_shows_blocked_reason_and_wake_time() {
        use rookery_core::api::operator::ResetLabel;
        use rookery_core::resilience::{RecoveryState, RecoveryWait};
        let at = rookery_core::timestamp::Timestamp::from_unix_millis(1_766_000_000_000).unwrap();
        let mut capacity = view(RecoveryState::Waiting {
            wake_at: Some(at),
            reason: RecoveryWait::Capacity,
        });
        capacity.wake_at = Some(at);
        capacity.wake = ResetLabel::Estimated;
        let mut deadline = view(RecoveryState::Waiting {
            wake_at: None,
            reason: RecoveryWait::Deadline,
        });
        deadline.blocked_reason = Some("run deadline passed".into());
        let rows = vec![recovery_row(&capacity), recovery_row(&deadline)];
        assert!(rows[0].capacity);
        assert!(
            !rows[1].capacity,
            "a parked recovery is resumed with the CLI"
        );
        assert!(rows[0]
            .line
            .contains(&format!("{} (estimated)", at.to_rfc3339())));
        assert!(rows[1].line.ends_with("wakes unknown"), "{}", rows[1].line);

        let mut t = Terminal::new(TestBackend::new(200, 40)).unwrap();
        let d = DashboardSnapshot {
            health: "waiting-user".into(),
            recoveries: rows,
            routes: vec![
                "claude-a Exhausted reset unknown cap 50.0% (unenforced: usage unknown)".into(),
            ],
            run_state: "Running".into(),
            ..Default::default()
        };
        t.draw(|f| render(f, &d)).unwrap();
        let text = t
            .backend()
            .buffer()
            .content
            .iter()
            .map(|c| c.symbol())
            .collect::<String>();
        assert!(text.contains("Health: waiting-user"));
        assert!(text.contains("no capacity: every qualified"));
        assert!(text.contains("[r resumes]"));
        assert!(text.contains("unenforced"));
    }

    struct Fake {
        resumed: std::sync::Mutex<Vec<TaskId>>,
    }

    #[async_trait]
    impl OperatorClient for Fake {
        async fn refresh(&self, _run: RunId) -> Result<DashboardSnapshot, String> {
            Err("offline".into())
        }
        async fn send_message(
            &self,
            _run: RunId,
            _agent: WorkerId,
            _request: OperatorMessageRequest,
        ) -> Result<(), String> {
            Ok(())
        }
        async fn pause(&self, _run: RunId) -> Result<RunControlResponse, String> {
            Err("no".into())
        }
        async fn resume(&self, _run: RunId) -> Result<RunControlResponse, String> {
            Err("no".into())
        }
        async fn resolve_approval(
            &self,
            _id: ApprovalId,
            _request: ResolveApprovalRequest,
        ) -> Result<(), String> {
            Ok(())
        }
        async fn resume_recovery(&self, _run: RunId, task: TaskId) -> Result<String, String> {
            self.resumed.lock().unwrap().push(task);
            Ok("waiting: capacity".into())
        }
    }

    #[test]
    fn resume_key_only_resumes_a_capacity_wait() {
        use rookery_core::resilience::{RecoveryState, RecoveryWait};
        let fake = Fake {
            resumed: std::sync::Mutex::new(Vec::new()),
        };
        let mut d = Dashboard::new(fake, RunId::new());
        let parked = recovery_row(&view(RecoveryState::NeedsReview {
            reason: "deadline".into(),
        }));
        d.snapshot.recoveries = vec![parked];
        futures_lite(d.resume_capacity());
        assert!(d.client.resumed.lock().unwrap().is_empty());
        assert!(d.notice.as_deref().unwrap().contains("No capacity-blocked"));
        let capacity = recovery_row(&view(RecoveryState::Waiting {
            wake_at: None,
            reason: RecoveryWait::Capacity,
        }));
        let id = capacity.task_id;
        d.snapshot.recoveries.push(capacity);
        futures_lite(d.resume_capacity());
        assert_eq!(*d.client.resumed.lock().unwrap(), vec![id]);
    }

    /// Poll a future to completion on this thread (the fake never pends).
    fn futures_lite<F: std::future::Future>(f: F) -> F::Output {
        use std::task::{Context, Poll, Waker};
        let mut cx = Context::from_waker(Waker::noop());
        let mut f = std::pin::pin!(f);
        loop {
            if let Poll::Ready(v) = f.as_mut().poll(&mut cx) {
                return v;
            }
        }
    }
}
