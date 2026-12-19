use super::*;
use futures::FutureExt;

#[tokio::test]
async fn busy_pool_rejects_new_submissions_but_returns_saved_requests() {
    let (_file, wal) = journal();
    let pool = Principal::from_slice(&[42, 17]);
    let submit = |request| {
        super::super::commands::submit(
            &wal,
            request,
            Principal::from_slice(&[1]),
            Principal::from_slice(&[2]),
            "http://localhost:8000",
        )
    };
    let first = SupplyRequest { pool, ..request() };
    let held = supply_lock::acquire(pool).await;
    assert!(matches!(submit(first.clone()), Err(SupplyError::Busy)));
    drop(held);
    assert!(wal.supply_operation(&first.id).unwrap().is_none());
    submit(first.clone()).unwrap();

    let _held = supply_lock::acquire(pool).await;
    assert_eq!(submit(first.clone()).unwrap().request, first);
    let changed = SupplyRequest {
        amount: "2".into(),
        ..first
    };
    assert!(matches!(submit(changed), Err(SupplyError::Invalid(_))));
}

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
