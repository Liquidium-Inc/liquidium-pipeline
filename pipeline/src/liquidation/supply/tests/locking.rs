use super::*;
use futures::FutureExt;

#[tokio::test]
async fn supply_changes_of_the_same_pool_serialize_but_other_pools_do_not_wait() {
    let held = supply_lock::acquire(pool()).await;
    // Acquires an unrelated pool immediately while the first pool remains locked.
    let other = supply_lock::acquire(Principal::from_slice(&[9]))
        .now_or_never()
        .unwrap();
    assert!(supply_lock::acquire(pool()).now_or_never().is_none());

    // Releases the original pool and verifies it can be acquired on the next poll.
    drop(held);
    assert!(supply_lock::acquire(pool()).now_or_never().is_some());
    drop(other);
}
