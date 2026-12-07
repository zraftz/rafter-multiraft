//! Application effects retained when a typed group step fails.

use rafter_app::{group::PoisonedWaiters, membership::MembershipEvent, proposal::ProposalEvent};

/// Effects a driver retained outside its successful step reports.
///
/// Route the proposal and membership events before resolving the poisoned
/// waiters. The remaining poisoned proposals have unknown outcomes, and the
/// remaining read barriers are terminal.
#[derive(Debug)]
#[must_use = "retained effects must be routed to the embedding"]
pub struct FailedStepEffects<G, R> {
    /// Proposal lifecycle events already produced before the failure.
    pub proposal_events: Vec<ProposalEvent<R>>,
    /// Configuration changes retained by the application group.
    pub membership_events: Vec<MembershipEvent<G>>,
    /// Waiters stranded by a permanent group failure.
    pub poisoned_waiters: PoisonedWaiters,
}

impl<G, R> Default for FailedStepEffects<G, R> {
    fn default() -> Self {
        Self {
            proposal_events: Vec::new(),
            membership_events: Vec::new(),
            poisoned_waiters: PoisonedWaiters::default(),
        }
    }
}
