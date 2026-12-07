//! Failed effects remain available through the byte-oriented host and driver.

use std::{cell::Cell, io};

use rafter::{LocalProposalId, LogIndex, NodeConfig, NodeId, ProposalRejection, ReadId, Role};
use rafter_app::{
    group::{GroupInput, GroupStepReport, RaftGroup},
    membership::MembershipEvent,
    metrics::RaftGroupMetrics,
    proposal::{Proposal, ProposalEvent},
    read::{ReadBarrierRequest, ReadEvent},
    state_machine::{
        ApplyBatch, ApplyResult, ReadBarrier, ReplicatedStateMachine, SnapshotSupport,
    },
};
use rafter_multiraft::{
    DriverError, FailedStepEffects, GroupDriver, MultiRaftError, MultiRaftErrorKind, MultiRaftHost,
    TypedGroupDriver,
};
use rafter_runtime::DurableRaftNode;
use rafter_storage::InMemoryRaftHardStateStore;

#[test]
fn host_drains_a_committed_byte_result_after_a_failed_step() {
    let mut host = host_with_failed_write();
    let effects = host
        .drain_failed_step_effects(&1)
        .expect("the open group retains its effects");
    assert_committed_write(&effects);
    assert!(effects.poisoned_waiters.is_empty());

    let effects = host
        .drain_failed_step_effects(&1)
        .expect("the open group can be drained again");
    assert!(effects.proposal_events.is_empty());
}

#[test]
fn retired_driver_drains_the_committed_result_after_poison() {
    let mut host = host_with_failed_write();
    let error = host
        .step_group(&1, proposal(2, b"later"))
        .expect_err("the persistent index fault poisons the group during apply");
    assert_eq!(error.kind(), MultiRaftErrorKind::DriverPoisoned);

    let mut retired = host.remove_group(&1).expect("the host returns the driver");
    assert!(matches!(
        host.drain_failed_step_effects(&1),
        Err(MultiRaftError::UnknownGroup { group_id: 1 })
    ));
    let effects = retired.drain_failed_step_effects();
    assert_committed_write(&effects);
    assert_eq!(effects.poisoned_waiters.reads, [ReadId(1)]);
    assert_eq!(
        effects.poisoned_waiters.proposals,
        [(LocalProposalId(2), None)]
    );

    let effects = retired.drain_failed_step_effects();
    assert!(effects.proposal_events.is_empty());
    assert!(effects.poisoned_waiters.is_empty());
}

#[test]
fn byte_host_rejects_retained_membership_events_for_another_group() {
    let mut driver = byte_driver();
    driver.retained_membership = Some(MembershipEvent::Rejected {
        group_id: 2,
        reason: ProposalRejection::LeadershipTransferInProgress { target: NodeId(1) },
        leader_hint: None,
    });
    let mut host = MultiRaftHost::new();
    host.open_group(1, driver).expect("open group");

    assert!(matches!(
        host.drain_failed_step_effects(&1),
        Err(MultiRaftError::InvalidReport {
            group_id: 1,
            field: "membership_events",
            reported: 2,
        })
    ));
}

fn assert_committed_write(effects: &FailedStepEffects<u64, Vec<u8>>) {
    assert!(matches!(
        effects.proposal_events.as_slice(),
        [
            ProposalEvent::Appended {
                local_proposal_id: LocalProposalId(1),
                ..
            },
            ProposalEvent::Applied {
                local_proposal_id: LocalProposalId(1),
                result,
                ..
            },
            ..
        ] if result.as_slice() == b"committed"
    ));
}

fn byte_driver() -> ByteDriver {
    let config = NodeConfig::new(NodeId(1), Vec::new(), 1)
        .expect("single-voter configuration")
        .with_pre_vote(false);
    let raft = DurableRaftNode::new(config, InMemoryRaftHardStateStore::new())
        .expect("open in-memory durable runtime");
    ByteDriver {
        group: RaftGroup::new(1, NodeId(1), raft, ReadinessFault::default()),
        retained_membership: None,
    }
}

fn host_with_failed_write() -> MultiRaftHost<u64> {
    let mut host = MultiRaftHost::new();
    host.open_group(1, byte_driver()).expect("open group");
    let _tick = host.step_group(&1, GroupInput::Tick).expect("elect leader");
    assert_eq!(host.metrics().groups[0].role, Role::Leader);

    let report = host
        .step_group(
            &1,
            GroupInput::ReadBarrier {
                request: ReadBarrierRequest {
                    group_id: 1,
                    read_id: ReadId(1),
                    min_applied_index: Some(LogIndex(2)),
                    context: Vec::new(),
                },
            },
        )
        .expect("start a read that waits for the first application entry");
    assert!(matches!(
        report.read_events.as_slice(),
        [ReadEvent::FreshnessUnavailable {
            read_id: ReadId(1),
            ..
        }]
    ));

    let error = host
        .step_group(&1, proposal(1, b"committed"))
        .expect_err("the write applies before the pending read's index lookup fails");
    assert_eq!(error.kind(), MultiRaftErrorKind::DriverTransient);
    host
}

fn proposal(id: u64, bytes: &[u8]) -> GroupInput<u64, Vec<u8>> {
    GroupInput::Proposal {
        proposal: Proposal {
            local_proposal_id: LocalProposalId(id),
            client_request_id: None,
            command: bytes.to_vec(),
        },
    }
}

#[derive(Debug)]
struct ByteDriver {
    group: RaftGroup<u64, ReadinessFault, DurableRaftNode>,
    retained_membership: Option<MembershipEvent<u64>>,
}

impl GroupDriver<u64> for ByteDriver {
    fn step(
        &mut self,
        input: GroupInput<u64, Vec<u8>>,
    ) -> Result<GroupStepReport<u64, Vec<u8>>, DriverError> {
        TypedGroupDriver::step(&mut self.group, input)
    }

    fn metrics(&self) -> RaftGroupMetrics<u64> {
        self.group.metrics()
    }

    fn drain_failed_step_effects(&mut self) -> FailedStepEffects<u64, Vec<u8>> {
        let mut effects = TypedGroupDriver::drain_failed_step_effects(&mut self.group);
        effects
            .membership_events
            .extend(self.retained_membership.take());
        effects
    }
}

#[derive(Debug, Default)]
struct ReadinessFault {
    applied: LogIndex,
    verify_apply: Cell<bool>,
}

impl ReplicatedStateMachine for ReadinessFault {
    type Command = Vec<u8>;
    type CommandResult = Vec<u8>;
    type Query = ();
    type QueryResult = ();
    type Error = io::Error;

    const SNAPSHOT_SUPPORT: SnapshotSupport = SnapshotSupport::Unsupported;

    fn applied_index(&self) -> io::Result<LogIndex> {
        if self.applied == LogIndex::ZERO || self.verify_apply.replace(false) {
            return Ok(self.applied);
        }
        Err(io::Error::other("injected applied-index lookup failure"))
    }

    fn encode_command(&self, command: &Vec<u8>) -> io::Result<Vec<u8>> {
        Ok(command.clone())
    }

    fn decode_command(&self, payload: &[u8]) -> io::Result<Vec<u8>> {
        Ok(payload.to_vec())
    }

    fn apply_batch(&mut self, batch: ApplyBatch<Vec<u8>>) -> io::Result<Vec<ApplyResult<Vec<u8>>>> {
        let mut results = Vec::with_capacity(batch.entries.len());
        for entry in batch.entries {
            self.applied = entry.index;
            results.push(ApplyResult {
                index: entry.index,
                term: entry.term,
                result: entry.command,
                local_proposal_id: entry.local_proposal_id,
            });
        }
        // Let the group verify the apply before the pending read checks its floor.
        self.verify_apply.set(true);
        Ok(results)
    }

    fn read(&self, (): (), _barrier: ReadBarrier) -> io::Result<()> {
        Ok(())
    }
}
