use super::KeyedLocks;
use futures::FutureExt;

#[tokio::test]
async fn matching_keys_wait_and_dropping_the_guard_releases_the_key() {
    let locks = KeyedLocks::default();
    let held = locks.acquire("pool-a").await;
    assert!(locks.acquire("pool-a").now_or_never().is_none());
    drop(held);
    assert!(locks.acquire("pool-a").now_or_never().is_some());
}

#[tokio::test]
async fn unrelated_keys_can_be_held_together() {
    let locks = KeyedLocks::default();
    let _first = locks.acquire("pool-a").await;
    let second = locks.acquire("pool-b").now_or_never();
    assert!(second.is_some());
}

#[tokio::test]
async fn registries_do_not_block_each_other_for_the_same_key() {
    let first = KeyedLocks::default();
    let second = KeyedLocks::default();
    let _held = first.acquire("BTCUSDC").await;
    assert!(second.acquire("BTCUSDC").now_or_never().is_some());
}
