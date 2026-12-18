//! Reconciles wallet and supply capacity with journaled claims.
#[path = "accounting/supply.rs"]
pub(crate) mod supply;
#[path = "accounting/wallet.rs"]
pub(crate) mod wallet;
#[path = "accounting/reconciler.rs"]
mod reconciler;
pub use reconciler::SwapCheckpoint;
pub(crate) use reconciler::{Incoming, Provisional, confirmed_return, direct_return, protect_swap};
#[cfg(test)]
#[path = "accounting/tests/reconciliation.rs"]
mod reconciliation;
