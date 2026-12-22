//! Exercises concurrent liquidation batches against a local ledger model and a real SQLite journal.
use super::{supply_authorization::funding_profile, *};
use crate::{
    liquidation::{
        funding_policy::WalletFunds,
        intent_recovery::IntentRecovery,
        share_position_adapter::{MockSharePositions, SharePosition, WithdrawAccepted},
        supply_reservations::SupplyPositionKey,
    },
    persistance::{ResultStatus, WalStore, sqlite::SqliteWalStore},
    stages::share_withdraw_watcher::ShareWithdrawWatcher,
    wal::{decode_receipt_wrapper, encode_meta},
};
use chain::{Call, Chain, Outcome};
use liquidium_pipeline_connectors::backend::ledger_history_backend::MockLedgerHistoryBackend;
use liquidium_pipeline_core::ray_math::RAY;
use num_traits::ToPrimitive;
use std::{collections::HashMap, time::Duration};

mod chain;
mod contention;
mod cross_chain;
mod planning;
mod volume;
mod workers;

const POOLS: usize = 10;
const START: u64 = 100_000_000;
const FEE: u64 = 10;
const CREDIT: u64 = 1_000;

fn pool(i: usize) -> Principal {
    Principal::from_slice(&[1, i as u8])
}

fn ledger(i: usize) -> Principal {
    if i == 0 {
        return p("xevnm-gaaaa-aaaar-qafnq-cai");
    }
    Principal::from_slice(&[2, i as u8])
}

fn token(i: usize) -> ChainToken {
    ChainToken::Icp {
        ledger: ledger(i),
        symbol: format!("TEST{i}"),
        decimals: 6,
        fee: FEE.into(),
    }
}

fn shares(i: usize, amount: u64) -> SharePosition {
    SharePosition {
        ledger: ledger(i),
        shares: amount.into(),
        native: amount.into(),
        lending_index: Some(RAY.into()),
    }
}

fn key(i: usize) -> SupplyPositionKey {
    SupplyPositionKey {
        profile: funding_profile(),
        pool: pool(i),
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Mode {
    WalletTokens,
    WalletShares,
    SupplyTokens,
    SupplyShares,
}

impl Mode {
    const ALL: [Self; 4] = [
        Self::WalletTokens,
        Self::WalletShares,
        Self::SupplyTokens,
        Self::SupplyShares,
    ];

    fn supply(self) -> bool {
        matches!(self, Self::SupplyTokens | Self::SupplyShares)
    }

    fn shares(self) -> bool {
        matches!(self, Self::WalletShares | Self::SupplyShares)
    }
}

fn request(id: u64, mode: Mode, debt: usize, collateral: usize, amount: u64) -> ExecutorRequest {
    let mut request = make_request(Principal::self_authenticating(id.to_be_bytes()), token(debt));
    if mode.supply() {
        request.funding = SelectedFunding::Supply {
            profile: funding_profile(),
        };
    }
    request.debt_approval_needed = false;
    request.liquidation.debt_pool_id = pool(debt);
    request.liquidation.debt_amount = amount.into();
    request.liquidation.collateral_pool_id = pool(collateral);
    request.liquidation.collateral_share_receiver = mode.shares().then(funding_profile);
    request.collateral_asset = token(collateral);
    if debt == collateral {
        request.swap_args = None;
    } else {
        let swap = request.swap_args.as_mut().unwrap();
        swap.pay_asset = request.collateral_asset.asset_id();
        swap.pay_amount.token = request.collateral_asset.clone();
    }
    request
}

struct Fixture {
    file: tempfile::NamedTempFile,
    chain: Arc<Chain>,
    wal: Arc<SqliteWalStore>,
}

impl Fixture {
    fn new() -> Self {
        let file = tempfile::NamedTempFile::new().unwrap();
        let wal = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        Self {
            file,
            chain: Arc::new(Chain::new()),
            wal,
        }
    }

    fn reopen(&mut self) {
        self.wal = Arc::new(SqliteWalStore::new(self.file.path().to_str().unwrap()).unwrap());
    }

    fn executor(&self) -> BasicExecutor<Chain, SqliteWalStore> {
        BasicExecutor::new(
            self.chain.clone(),
            self.chain.owner().into(),
            lending_canister(),
            self.wal.clone(),
            Arc::new(ApprovalState::new()),
            FundingConfig::parse(Some("wallet,supply"), None, None, None).unwrap(),
        )
        .with_wallet_journal(self.wal.clone(), "simulation".into())
    }

    fn supply(&self, i: usize) -> u64 {
        let position = shares(i, self.chain.balance(pool(i)));
        self.wal
            .funding_position_snapshot(key(i), position)
            .unwrap()
            .shares
            .0
            .to_u64()
            .unwrap()
    }

    fn main(&self, i: usize) -> WalletFunds {
        WalletFunds::preview(
            &self.wal,
            self.chain.owner(),
            ledger(i),
            self.chain.balance(ledger(i)).into(),
        )
        .unwrap()
    }

    async fn recover(&self) -> usize {
        let recovery = IntentRecovery::new(
            self.chain.clone(),
            self.wal.clone(),
            Arc::new(MockLedgerHistoryBackend::new()),
            lending_canister(),
            self.chain.owner(),
        );
        let supply = recovery.resolve_ambiguous_supply().await.unwrap();
        let wallet = recovery.resolve_ambiguous().await.unwrap();
        assert_eq!((supply.open, wallet.open, supply.failed, wallet.failed), (0, 0, 0, 0));
        supply.recovered + wallet.recovered
    }

    /// Holds every signed ingress until the test has inspected the whole batch.
    async fn batch(&self, requests: &Vec<ExecutorRequest>, schedule: impl FnOnce(Vec<Call>)) -> Vec<ExecutionReceipt> {
        let executor = self.executor();
        let batch = executor.process(requests);
        tokio::pin!(batch);
        let first = futures::poll!(&mut batch);
        schedule(self.chain.take_calls());
        match first {
            std::task::Poll::Ready(result) => result.unwrap(),
            std::task::Poll::Pending => tokio::time::timeout(Duration::from_secs(30), batch)
                .await
                .expect("executor stalled after all replies")
                .unwrap(),
        }
    }

    async fn accepted(&self, requests: Vec<ExecutorRequest>, expected: usize) {
        let receipts = self
            .batch(&requests, |calls| {
                assert_eq!(calls.len(), expected);
                for call in calls.into_iter().rev() {
                    self.chain.complete(call, Outcome::Paid);
                }
            })
            .await;
        assert_eq!(
            receipts
                .iter()
                .filter(|r| matches!(r.status, ExecutionStatus::Success))
                .count(),
            expected
        );
    }
}
