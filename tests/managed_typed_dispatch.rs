//! Managed dispatch behavior through the typed host.

use rafter::{
    LocalProposalId, LogIndex, MembershipConfig, MembershipSet, NodeId, ReadId, Role, Term,
};
use rafter_app::{
    group::{GroupFatalState, GroupInput, GroupStepReport},
    metrics::RaftGroupMetrics,
    read::ReadBarrierRequest,
    state_machine::ApplyResult,
};
use rafter_multiraft::{
    managed::{ArmPass, BeginDispatch, ManagedTypedMultiRaftHost, WorkClass},
    DriverError, DriverErrorKind, ErrorCause, MultiRaftErrorKind, TypedGroupDriver,
};

#[path = "support/managed_config.rs"]
mod managed_config;

use managed_config::config;

#[derive(Debug)]
struct TypedTestDriver {
    group_id: u64,
    applied: u64,
    poisoned: bool,
}

impl TypedTestDriver {
    fn healthy(group_id: u64) -> Self {
        Self {
            group_id,
            applied: 0,
            poisoned: false,
        }
    }

    fn poisoned(group_id: u64) -> Self {
        Self {
            group_id,
            applied: 0,
            poisoned: true,
        }
    }
}

impl TypedGroupDriver<u64> for TypedTestDriver {
    type Command = Vec<u8>;
    type CommandResult = Vec<u8>;

    fn step(
        &mut self,
        _input: GroupInput<u64, Self::Command>,
    ) -> Result<GroupStepReport<u64, Self::CommandResult>, DriverError> {
        if self.poisoned {
            return Err(DriverError::new(
                DriverErrorKind::Poisoned,
                ErrorCause::new(std::io::Error::other("poisoned test group")),
            ));
        }
        self.applied += 1;
        Ok(GroupStepReport {
            group_id: self.group_id,
            peer_messages: Vec::new(),
            applied: vec![ApplyResult {
                index: LogIndex(self.applied),
                term: Term(1),
                result: b"applied".to_vec(),
                local_proposal_id: Some(LocalProposalId(self.applied)),
            }],
            proposal_events: Vec::new(),
            read_events: Vec::new(),
            leadership_transfer_events: Vec::new(),
            snapshot_events: Vec::new(),
            membership_events: Vec::new(),
            metrics: None,
        })
    }

    fn metrics(&self) -> RaftGroupMetrics<u64> {
        RaftGroupMetrics {
            group_id: self.group_id,
            node_id: NodeId(1),
            role: Role::Follower,
            term: Term(1),
            leader_hint: None,
            commit_index: LogIndex(self.applied),
            applied_index: LogIndex(self.applied),
            last_log_index: LogIndex(self.applied),
            snapshot_index: LogIndex::ZERO,
            membership: MembershipConfig::Stable(
                MembershipSet::new(vec![NodeId(1)], Vec::new()).expect("valid membership"),
            ),
            replication: Vec::new(),
            pending_proposals: 0,
            pending_read_barriers: 0,
            pending_query_reads: 0,
            completed_query_reads: 0,
            reserved_reads: 0,
            fatal_state: if self.poisoned {
                GroupFatalState::Poisoned {
                    reason: "test poison".to_string(),
                }
            } else {
                GroupFatalState::Healthy
            },
        }
    }
}

#[test]
fn typed_composition_retains_reports_and_isolates_a_poisoned_group() {
    let mut host = ManagedTypedMultiRaftHost::<u64, Vec<u8>, Vec<u8>>::new(config(1, 4, 12, 1));
    host.open_group(&1, TypedTestDriver::healthy(1), None)
        .expect("first group opens");
    host.open_group(&2, TypedTestDriver::poisoned(2), None)
        .expect("failing group opens");
    host.open_group(&3, TypedTestDriver::healthy(3), None)
        .expect("later group opens");
    for group_id in [1, 2, 3] {
        host.admit(&group_id, WorkClass::Command, GroupInput::Tick)
            .expect("tick is admitted");
        host.set_available(&group_id, true)
            .expect("group becomes available");
    }

    let ArmPass::Armed(plan) = host.arm_pass().expect("pass identity remains") else {
        panic!("three ready groups arm a pass");
    };
    assert_eq!(plan.groups, vec![1, 2, 3]);

    let mut reports = Vec::new();
    for expected_group in [1, 2, 3] {
        let BeginDispatch::Dispatched(dispatch) =
            host.begin_dispatch().expect("dispatch identity remains")
        else {
            panic!("each group receives its opportunity");
        };
        assert_eq!(dispatch.group_id, expected_group);
        reports.push(
            host.execute_dispatch(dispatch)
                .expect("owned dispatch executes losslessly"),
        );
    }
    assert!(reports[0].items[0].result.is_ok());
    assert!(reports[1].items[0].result.is_err());
    assert!(reports[2].items[0].result.is_ok());
    for report in [&reports[0], &reports[2]] {
        let outcome = report.items[0].result.as_ref().expect("group succeeds");
        assert_eq!(outcome.applied.len(), 1);
    }
    assert!(reports.iter().all(|report| report.completion.is_ok()));

    let metrics = host.managed_metrics();
    assert_eq!(metrics.admitted, 3);
    assert_eq!(metrics.serviced, 2);
    assert_eq!(metrics.failed, 1);
    assert_eq!(metrics.queued + metrics.in_flight_work, 0);

    let queued_after_poison = host
        .admit(&2, WorkClass::Command, GroupInput::Tick)
        .expect("poisoned group admission remains explicit");
    assert!(matches!(
        host.arm_pass().expect("no new identity is needed"),
        ArmPass::AlreadyArmed(_)
    ));
    assert!(matches!(
        host.begin_dispatch().expect("pass completes"),
        BeginDispatch::PassComplete(_)
    ));
    assert!(matches!(
        host.arm_pass().expect("poisoned group stays unavailable"),
        ArmPass::Idle
    ));
    assert!(
        host.remove_group(&2).is_err(),
        "accepted poisoned backlog fences removal"
    );
    let retired = host
        .fail_queued(&2)
        .expect("explicit drain owns poisoned backlog retirement");
    assert_eq!(retired.len(), 1);
    assert_eq!(retired[0].work_id, queued_after_poison.work_id);
    assert_eq!(retired[0].class, WorkClass::Command);
    assert!(matches!(retired[0].payload, GroupInput::Tick));
    assert!(
        host.fail_queued(&2)
            .expect("repeated drain is lossless and idempotent")
            .is_empty(),
        "each failure is returned exactly once"
    );
    let metrics = host.managed_metrics();
    assert_eq!(metrics.admitted, 4);
    assert_eq!(metrics.serviced, 2);
    assert_eq!(metrics.failed, 2);
    assert_eq!(metrics.queued + metrics.in_flight_work, 0);
    assert!(host
        .remove_group(&2)
        .expect("drained group is removable")
        .is_some());
}

#[test]
fn a_host_rejection_does_not_step_the_driver_or_fail_later_items() {
    let mut host = ManagedTypedMultiRaftHost::new(config(1, 2, 2, 2));
    host.open_group(&1, TypedTestDriver::healthy(1), None)
        .expect("group opens");
    host.set_available(&1, true).expect("group is ready");
    let rejected = host
        .admit(
            &1,
            WorkClass::Command,
            GroupInput::ReadBarrier {
                request: ReadBarrierRequest {
                    group_id: 2,
                    read_id: ReadId(1),
                    min_applied_index: None,
                    context: Vec::new(),
                },
            },
        )
        .expect("scheduler does not interpret typed input");
    let accepted = host
        .admit(&1, WorkClass::Command, GroupInput::Tick)
        .expect("tick admitted");
    let _ = host.arm_pass().expect("arm pass");
    let BeginDispatch::Dispatched(dispatch) = host.begin_dispatch().expect("dispatch ready") else {
        panic!("both items are ready");
    };

    let report = host
        .execute_dispatch(dispatch)
        .expect("dispatch belongs to host");
    let [wrong_group, tick] = report.items.as_slice() else {
        panic!("each item keeps its report");
    };
    assert_eq!(wrong_group.work_id, rejected.work_id);
    assert_eq!(
        wrong_group
            .result
            .as_ref()
            .expect_err("wrong group is rejected")
            .kind(),
        MultiRaftErrorKind::WrongGroup
    );
    let effects = wrong_group
        .failed_step_effects
        .as_ref()
        .expect("no driver failure to drain");
    assert!(effects.proposal_events.is_empty());
    assert!(effects.membership_events.is_empty());
    assert!(effects.poisoned_waiters.is_empty());
    assert_eq!(tick.work_id, accepted.work_id);
    let applied = &tick
        .result
        .as_ref()
        .expect("later tick still steps")
        .applied;
    assert_eq!(
        applied[0].index,
        LogIndex(1),
        "the rejected input never stepped the driver"
    );
    assert!(report.completion.is_ok());
    let metrics = host.managed_metrics();
    assert_eq!(
        (metrics.serviced, metrics.failed, metrics.occupied_workers),
        (1, 1, 0)
    );
}
