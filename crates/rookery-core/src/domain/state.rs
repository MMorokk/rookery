//! Shared state-machine helper.

use std::fmt::Debug;

use crate::error::InvalidTransition;

/// A finite state machine whose legal transitions are defined in one place.
pub trait StateMachine: Copy + PartialEq + Debug {
    /// Entity name used in errors, e.g. `task`.
    const ENTITY: &'static str;

    /// Whether `self → next` is a legal transition.
    fn can_transition_to(&self, next: &Self) -> bool;

    /// True for states with no outgoing transitions.
    fn is_terminal(&self) -> bool;

    /// Validate `self → next`, returning `next` or a typed error.
    fn transition(self, next: Self) -> Result<Self, InvalidTransition> {
        if self.can_transition_to(&next) {
            Ok(next)
        } else {
            Err(InvalidTransition {
                entity: Self::ENTITY,
                from: format!("{self:?}"),
                to: format!("{next:?}"),
            })
        }
    }
}
