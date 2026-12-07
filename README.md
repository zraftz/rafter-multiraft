# Rafter Multi-Raft

Host independent Rafter groups in one process. Each group keeps its own Raft
state, and the caller uses a group ID to route ticks, peer messages, proposals,
and read barriers.

- `TypedMultiRaftHost` accepts groups with a shared command and result type.
  It can host `RaftGroup` instances directly.
- `MultiRaftHost` accepts groups with different state machines through a
  shared byte-oriented interface.
- `ManagedTypedMultiRaftHost` and `ManagedScheduler` add deterministic
  ready-group turns, bounded queues, per-group quotas, and explicit completion
  accounting.

Route each group's reports in order. After a driver error, either manual host
can use `drain_failed_step_effects` to retrieve retained proposal events,
membership events, and poisoned waiters. Byte-oriented adapters provide this
drain through `GroupDriver`. Managed typed dispatches carry these effects in
their item outcomes.

The embedding owns networking, storage, clocks, worker execution, group
placement, and lifecycle policy. Use exact Git revisions for this crate and its Rafter dependencies
during development.

Run `zcheck` for formatting, architecture checks, lints, and tests.

[Apache-2.0 license](LICENSE)
