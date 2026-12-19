//! Serializes supply accounting changes in one pool across daemon tasks.
use crate::utils::keyed_lock::KeyedLocks;
use candid::Principal;
use std::sync::OnceLock;
use tokio::sync::OwnedMutexGuard;

static LOCKS: OnceLock<KeyedLocks<Principal>> = OnceLock::new();

/// Holds one pool's supply lock until the returned guard is dropped.
pub async fn acquire(pool: Principal) -> OwnedMutexGuard<()> {
    LOCKS.get_or_init(KeyedLocks::default).acquire(pool).await
}
