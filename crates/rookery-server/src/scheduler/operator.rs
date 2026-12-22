//! Scheduler support for the operator surfaces (Task 12): review waits,
//! reviewer exclusions and proxy compatibility for the views. Only the
//! operator API calls these; agent or peer text never reaches them.

use std::collections::BTreeSet;

use rookery_core::api::operator::ReviewWaitView;
use rookery_core::domain::provider::HarnessKind;
use rookery_core::domain::task::TaskState;
use rookery_core::domain::worker::{RoleKind, WorkerState};
use rookery_core::domain::StateMachine;
use rookery_core::ids::{CommitSha, RouteId, RunId, TaskId, WorkerId};
use rookery_core::timestamp::Timestamp;
use rookery_core::traits::store::{TaskStore, WorkerStore};

use super::Scheduler;
use crate::account_proxy::ProxyCompat;

impl Scheduler {
    /// Account-proxy compatibility of `harness`, as the proxy sees it.
    pub(crate) fn proxy_compat(&self, harness: HarnessKind) -> ProxyCompat {
        self.account_proxy().map_or_else(
            || crate::account_proxy::compat(harness),
            |p| p.compat_of(harness),
        )
    }

    /// Whether a live reviewer of `task` runs in this daemon.
    pub(crate) async fn has_live_reviewer(&self, run_id: RunId, task: TaskId) -> bool {
        let live: Vec<WorkerId> = self.live_workers.lock().await.keys().copied().collect();
        self.store
            .list_workers(run_id)
            .await
            .unwrap_or_default()
            .iter()
            .any(|w| {
                w.role_kind == RoleKind::Reviewer
                    && w.task_id == Some(task)
                    && !w.state.is_terminal()
                    && live.contains(&w.id)
            })
    }

    /// The submitted commit of `task` (by its assigned author) and when.
    pub(crate) async fn submitted_commit(
        &self,
        run_id: RunId,
        task: TaskId,
    ) -> Option<(CommitSha, Timestamp)> {
        let t = self.store.get_task(task).await.ok()?;
        let author = t.assigned_worker?;
        self.latest_submission(run_id, task, author).await.ok()?
    }

    /// Routes a replacement reviewer of `task` at the commit submitted at
    /// `submitted_at` never uses: reviewers of that commit that failed
    /// (derived from durable workers, so it survives a restart) and those a
    /// deferred replacement already excluded. A reviewer that was merely
    /// interrupted (`Exited`) keeps its route.
    pub(crate) async fn review_exclusions(
        &self,
        run_id: RunId,
        task: TaskId,
        commit: &CommitSha,
        submitted_at: Timestamp,
    ) -> BTreeSet<RouteId> {
        let mut exclude: BTreeSet<RouteId> = self
            .store
            .list_workers(run_id)
            .await
            .unwrap_or_default()
            .into_iter()
            .filter(|w| {
                w.role_kind == RoleKind::Reviewer
                    && w.task_id == Some(task)
                    && w.state == WorkerState::Failed
                    && w.created_at >= submitted_at
            })
            .filter_map(|w| w.route)
            .collect();
        if let Some(d) = self.deferred_reviews.lock().await.get(&task) {
            if &d.commit == commit {
                exclude.extend(d.exclude.iter().cloned());
            }
        }
        exclude
    }

    /// Pending-review tasks of `run_id` whose required review has no live
    /// reviewer and no recorded review of the submitted commit: the merge
    /// gate is closed until a reviewer is dispatched (`Waiting { Review }`,
    /// or deferred for capacity).
    pub(crate) async fn review_waits(&self, run_id: RunId) -> Vec<ReviewWaitView> {
        let mut out = Vec::new();
        for t in self.store.list_tasks(run_id).await.unwrap_or_default() {
            if t.state != TaskState::PendingReview || !Self::review_required(&t) {
                continue;
            }
            if self.has_live_reviewer(run_id, t.id).await {
                continue;
            }
            let submitted = self.submitted_commit(run_id, t.id).await;
            let commit = submitted.as_ref().map(|(c, _)| c.clone());
            let reviews = self.store.list_code_reviews(t.id).await.unwrap_or_default();
            let reviewed = commit
                .as_ref()
                .is_some_and(|c| reviews.iter().any(|r| &r.commit == c));
            let reason = if reviewed {
                // Approved, but a criterion is still not met (R36).
                let unmet = rookery_core::domain::criteria::unmet(&t.criteria);
                if unmet.is_empty() {
                    continue;
                }
                format!(
                    "reviewed; {} criterion(s) not met ({}): `criteria waive`, `criteria recheck` or `task resume`",
                    unmet.len(),
                    unmet
                        .iter()
                        .map(|c| format!(
                            "{} {}",
                            c.id,
                            rookery_core::domain::criteria::status_label(c.status)
                        ))
                        .collect::<Vec<_>>()
                        .join(", ")
                )
            } else if self.deferred_reviews.lock().await.contains_key(&t.id) {
                "review deferred until a turn frees (capacity)".to_owned()
            } else {
                "no independent qualified reviewer is running: `recovery replace-reviewer` or `recovery resume`".to_owned()
            };
            out.push(ReviewWaitView {
                task_id: t.id,
                commit,
                reason,
            });
        }
        out
    }
}
