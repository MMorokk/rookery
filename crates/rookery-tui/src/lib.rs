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
    ids::{ApprovalId, RunId, WorkerId},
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
}

pub fn render(frame: &mut Frame<'_>, data: &DashboardSnapshot) {
    render_area(frame, data, frame.area())
}
fn render_area(frame: &mut Frame<'_>, data: &DashboardSnapshot, area: ratatui::layout::Rect) {
    let rows = Layout::default()
        .direction(Direction::Vertical)
        .constraints([
            Constraint::Length(5),
            Constraint::Min(8),
            Constraint::Length(7),
        ])
        .split(area);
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
        rows[2],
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
}
