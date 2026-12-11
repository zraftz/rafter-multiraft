//! Compact constructor for valid scheduler test bounds.

use std::num::NonZeroUsize;

use rafter_multiraft::managed::ManagedConfig;

pub(super) fn config(
    workers: usize,
    group_queue: usize,
    global_queue: usize,
    quota: usize,
) -> ManagedConfig {
    ManagedConfig::new(
        NonZeroUsize::new(workers).expect("workers are nonzero"),
        NonZeroUsize::new(group_queue).expect("group queue is nonzero"),
        NonZeroUsize::new(global_queue).expect("global queue is nonzero"),
        NonZeroUsize::new(quota).expect("quota is nonzero"),
    )
    .expect("test bounds are valid")
}
