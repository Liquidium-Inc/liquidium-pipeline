//! Flow tests of the recovery on a real SQLite store.
use std::sync::Arc;

use candid::Decode;
use liquidium_pipeline_connectors::backend::ledger_history_backend::{
    AccountEntry, LedgerHistoryBackend, MockLedgerHistoryBackend,
};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
use liquidium_pipeline_core::types::protocol_types::ProtocolError;

use super::super::{IntentRecovery, RecoverySummary};
use super::*;
use crate::persistance::sqlite::SqliteWalStore;
use crate::liquidation::funding_policy::SelectedFunding;
use crate::persistance::{LiquidationIntentStatus, LiquidationIntentStore, ResultStatus, WalStore};
use crate::stages::executor::ExecutionReceipt;
use crate::wal::decode_receipt_wrapper;

struct StalledLedger;

#[async_trait::async_trait]
impl LedgerHistoryBackend for StalledLedger {
    async fn replicated_page(
        &self,
        _: Principal,
        _: Account,
        _: Option<u64>,
        _: u64,
    ) -> Result<Vec<AccountEntry>, String> {
        unreachable!()
    }

    async fn recent_transfers(&self, ledger: Principal, _: Account, _: u64) -> Result<Vec<LedgerTransfer>, String> {
        if ledger != debt_ledger() {
            return std::future::pending().await;
        }
        Ok(vec![fresh_offer(1833)])
    }

    async fn newest_index(&self, _: Principal, _: Account) -> Result<u64, String> {
        unreachable!()
    }

    async fn verified_transfers_since(&self, _: Principal, _: Account, _: u64) -> Result<Vec<LedgerTransfer>, String> {
        unreachable!()
    }
}

struct Fixture {
    _file: tempfile::NamedTempFile,
    store: Arc<SqliteWalStore>,
}

impl Fixture {
    /// A store with one journal entry per request, each with an unknown outcome, as after a stop during the call.
    async fn with_interrupted(requests: Vec<(&str, ExecutorRequest)>) -> Self {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = Arc::new(SqliteWalStore::new(file.path().to_str().unwrap()).unwrap());
        for (intent_id, mut request) in requests {
            request.liquidation.borrower = Principal::self_authenticating(intent_id.as_bytes());
            store.create_submitting(intent_id, &request).await.unwrap();
        }
        store
            .recover_submitting_as_ambiguous("process restarted")
            .await
            .unwrap();
        Self { _file: file, store }
    }

    /// Runs the recovery with the given ledger transfers and canister results.
    async fn recover(&self, transfers: Vec<LedgerTransfer>, results: Vec<LiquidationResult>) -> RecoverySummary {
        self.recover_with(history_of(transfers), agent_with(results)).await
    }

    async fn recover_with(&self, history: MockLedgerHistoryBackend, agent: MockPipelineAgent) -> RecoverySummary {
        IntentRecovery::new(
            Arc::new(agent),
            self.store.clone(),
            Arc::new(history),
            p("nja4y-2yaaa-aaaae-qddxa-cai"),
            liquidator(),
        )
        .resolve_ambiguous()
        .await
        .unwrap()
    }

    /// Adds an entry whose call answered but whose row write failed, so the entry holds the liquidation id of `result`.
    async fn lose_row_write(&self, intent_id: &str, result: LiquidationResult) {
        self.store.create_submitting(intent_id, &request(false)).await.unwrap();
        let receipt = ExecutionReceipt::from_result(request(false), result);
        self.store
            .mark_ambiguous(intent_id, "execution insert failed", Some(receipt))
            .await
            .unwrap();
    }

    /// Sets the time when the bot wrote entry `intent_id`.
    fn set_created_at(&self, intent_id: &str, created_at: i64) {
        self.update_entry(intent_id, &format!("created_at = {created_at}"));
    }

    /// Makes the saved request of entry `intent_id` unreadable, as after a change of its format.
    fn corrupt_request(&self, intent_id: &str) {
        self.update_entry(intent_id, "request_json = '{}'");
    }

    fn update_entry(&self, intent_id: &str, assignment: &str) {
        use diesel::connection::SimpleConnection;
        use diesel::{Connection, SqliteConnection};
        SqliteConnection::establish(self._file.path().to_str().unwrap())
            .unwrap()
            .batch_execute(&format!(
                "UPDATE liquidation_intents SET {assignment} WHERE intent_id = '{intent_id}'"
            ))
            .unwrap();
    }

    /// Adds one more entry with an unknown outcome, as after another stop during a call.
    async fn interrupt(&self, intent_id: &str) {
        self.store.create_submitting(intent_id, &request(false)).await.unwrap();
        self.store
            .recover_submitting_as_ambiguous("process restarted")
            .await
            .unwrap();
    }

    async fn intent_status(&self, intent_id: &str) -> LiquidationIntentStatus {
        self.store.get_intent(intent_id).await.unwrap().unwrap().status
    }
}

/// A ledger index that returns `transfers` to each read.
fn history_of(transfers: Vec<LedgerTransfer>) -> MockLedgerHistoryBackend {
    let mut history = MockLedgerHistoryBackend::new();
    history.expect_recent_transfers().returning(move |ledger, account, _| {
        assert_eq!(ledger, debt_ledger());
        assert_eq!(account.owner, liquidator());
        Ok(transfers.clone())
    });
    history
}

/// A lending canister that answers `get_liquidation` from `results`.
fn agent_with(results: Vec<LiquidationResult>) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
        .returning(move |_, method, arg| {
            assert_eq!(method, "get_liquidation");
            let id = Decode!(&arg, u128).unwrap();
            results
                .iter()
                .find(|result| result.id == id)
                .cloned()
                .map(Ok)
                .ok_or_else(|| format!("no liquidation {id}"))
        });
    agent
}

/// The offer transfer of liquidation `id`, made at `at` seconds.
fn offer_at(id: u128, at: i64) -> LedgerTransfer {
    let mut transfer = offer_transfer(id, OFFER, 0);
    transfer.timestamp_nanos = Some(at as u64 * 1_000_000_000);
    transfer
}

/// The offer transfer of a journal entry that the test wrote now.
fn fresh_offer(id: u128) -> LedgerTransfer {
    offer_at(id, crate::utils::now_ts())
}

fn recovered(count: usize) -> RecoverySummary {
    RecoverySummary {
        recovered: count,
        ..RecoverySummary::default()
    }
}

fn open(count: usize) -> RecoverySummary {
    RecoverySummary {
        open: count,
        ..RecoverySummary::default()
    }
}

/// Liquidation 1833 on staging: the bot stopped during the call.
/// A share payout gets a held row, and a token payout gets a row for the swap.
#[tokio::test]
async fn an_interrupted_liquidation_gets_the_row_of_its_payout() {
    let profile = p("g4oj7-diaaa-aaaaa-aaaaa-aaaaa-aaaaa-phai");
    let seized = Nat::from(6_554_695_335_714_284u64);
    for (name, shares, status) in [
        ("share payout", true, ResultStatus::HeldAsShares),
        ("token payout", false, ResultStatus::Enqueued),
    ] {
        let fixture = Fixture::with_interrupted(vec![("intent-1", request(shares))]).await;
        let credited = shares.then_some(profile);

        let summary = fixture
            .recover(vec![fresh_offer(1833)], vec![result(1833, credited)])
            .await;

        assert_eq!(summary, recovered(1), "{name}");
        assert_eq!(
            fixture.intent_status("intent-1").await,
            LiquidationIntentStatus::Accepted,
            "{name}"
        );
        let row = fixture.store.get_result("1833").await.unwrap().unwrap();
        assert_eq!(row.status, status, "{name}");
        let holding = decode_receipt_wrapper(&row).unwrap().unwrap().share_holding;
        assert_eq!(
            holding.map(|holding| (holding.profile, holding.seized)),
            credited.map(|profile| (profile, seized.clone())),
            "{name}"
        );
    }
}

#[tokio::test]
async fn an_interrupted_liquidation_that_failed_closes_the_entry_without_a_row() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    let mut failed = result(1833, None);
    failed.status = LiquidationStatus::FailedLiquidation("NoLiquidity".to_string());

    let summary = fixture.recover(vec![fresh_offer(1833)], vec![failed]).await;

    assert_eq!(summary.failed, 1);
    assert_eq!(fixture.intent_status("intent-1").await, LiquidationIntentStatus::Failed);
    assert!(fixture.store.get_result("1833").await.unwrap().is_none());
}

/// The index can be behind, so a missing transfer is no proof that the call did not run.
#[tokio::test]
async fn an_entry_without_an_offer_transfer_stays_open() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(true))]).await;

    let summary = fixture.recover(Vec::new(), Vec::new()).await;

    assert_eq!(summary, open(1));
    assert_eq!(
        fixture.intent_status("intent-1").await,
        LiquidationIntentStatus::Ambiguous
    );
}

#[tokio::test]
async fn a_result_that_does_not_fit_the_request_leaves_the_entry_open() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    let mut other = result(1833, None);
    other.collateral_asset = AssetType::CkAsset(debt_ledger());

    let summary = fixture.recover(vec![fresh_offer(1833)], vec![other]).await;

    assert_eq!(summary, open(1));
    assert_eq!(
        fixture.intent_status("intent-1").await,
        LiquidationIntentStatus::Ambiguous
    );
    assert!(fixture.store.get_result("1833").await.unwrap().is_none());
}

/// An operator possibly moved the collateral of an old entry by hand, so the recovery does not make a row for it.
#[tokio::test]
async fn an_entry_older_than_a_week_stays_for_an_operator() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    let created_at = crate::utils::now_ts() - 8 * 24 * 3_600;
    fixture.set_created_at("intent-1", created_at);

    // The canister mock has no expectation, so a canister call fails the test.
    let summary = fixture
        .recover_with(
            history_of(vec![offer_at(1833, created_at + 5)]),
            MockPipelineAgent::new(),
        )
        .await;

    assert_eq!(summary, open(1));
    assert_eq!(
        fixture.intent_status("intent-1").await,
        LiquidationIntentStatus::Ambiguous
    );
}

#[tokio::test]
async fn a_second_run_changes_nothing() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    assert_eq!(
        fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await,
        recovered(1)
    );
    let before = fixture.store.get_result("1833").await.unwrap().unwrap();

    let again = fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;

    assert_eq!(again, RecoverySummary::default());
    let after = fixture.store.get_result("1833").await.unwrap().unwrap();
    assert_eq!(after.meta_json, before.meta_json);
    assert_eq!(after.status, before.status);
}

/// A transfer whose liquidation already has a row belongs to an answered call, not to the open entry.
#[tokio::test]
async fn an_offer_transfer_of_a_liquidation_with_a_row_is_not_taken_again() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;
    // A new interrupted call with the same offer amount.
    fixture.interrupt("intent-2").await;

    let summary = fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;

    assert_eq!(summary, open(1));
    assert_eq!(
        fixture.intent_status("intent-2").await,
        LiquidationIntentStatus::Ambiguous
    );
}

/// Two entries with the same offer stay open, with one fitting transfer or with two.
/// The canister result does not name the borrower, so the bot cannot tell which entry a transfer belongs to.
#[tokio::test]
async fn two_entries_with_the_same_offer_stay_open() {
    for ids in [vec![1833u128], vec![1833, 1834]] {
        let fixture = Fixture::with_interrupted(vec![("intent-1", request(false)), ("intent-2", request(false))]).await;
        let offers = ids.iter().map(|id| fresh_offer(*id)).collect();
        let results = ids.iter().map(|id| result(*id, None)).collect();

        let summary = fixture.recover(offers, results).await;

        assert_eq!(summary, open(2), "{ids:?}");
        for id in &ids {
            let row = fixture.store.get_result(&id.to_string()).await.unwrap();
            assert!(row.is_none(), "{ids:?}");
        }
        for intent_id in ["intent-1", "intent-2"] {
            assert_eq!(
                fixture.intent_status(intent_id).await,
                LiquidationIntentStatus::Ambiguous,
                "{ids:?}"
            );
        }
    }
}

/// A failed liquidation has no row, but its entry keeps the id.
/// A later entry with the same offer takes only its own transfer.
#[tokio::test]
async fn an_id_that_a_failed_entry_holds_is_no_candidate() {
    let fixture = Fixture::with_interrupted(vec![("intent-1", request(false))]).await;
    let mut failed = result(1833, None);
    failed.status = LiquidationStatus::FailedLiquidation("NoLiquidity".to_string());
    assert_eq!(
        fixture
            .recover(vec![fresh_offer(1833)], vec![failed.clone()])
            .await
            .failed,
        1
    );
    fixture.interrupt("intent-2").await;

    let summary = fixture
        .recover(
            vec![fresh_offer(1833), fresh_offer(1834)],
            vec![failed, result(1834, None)],
        )
        .await;

    assert_eq!(summary, recovered(1));
    assert_eq!(
        fixture.intent_status("intent-2").await,
        LiquidationIntentStatus::Accepted
    );
    assert!(fixture.store.get_result("1834").await.unwrap().is_some());
}

/// Entry A is just older than a week and entry B just younger, with the same offer. Only A's transfer is on the ledger.
/// A expired, but its transfer still belongs to it, so B must not take it.
#[tokio::test]
async fn an_expired_entry_still_competes_for_its_transfer() {
    let fixture = Fixture::with_interrupted(vec![("intent-a", request(false)), ("intent-b", request(false))]).await;
    let week = 7 * 24 * 3_600;
    let a_at = crate::utils::now_ts() - week - 10;
    fixture.set_created_at("intent-a", a_at);
    fixture.set_created_at("intent-b", a_at + 60);

    let summary = fixture
        .recover(vec![offer_at(1833, a_at + 5)], vec![result(1833, None)])
        .await;

    assert_eq!(summary, open(2));
    assert!(fixture.store.get_result("1833").await.unwrap().is_none());
}

/// The call answered with liquidation 1833, but the row write failed.
/// A second transfer with the same offer does not make it unclear.
#[tokio::test]
async fn an_entry_that_holds_its_id_is_closed_by_that_id() {
    let fixture = Fixture::with_interrupted(Vec::new()).await;
    fixture.lose_row_write("intent-1", result(1833, None)).await;

    let summary = fixture
        .recover(
            vec![fresh_offer(1833), fresh_offer(1834)],
            vec![result(1833, None), result(1834, None)],
        )
        .await;

    assert_eq!(summary, recovered(1));
    assert_eq!(
        fixture.intent_status("intent-1").await,
        LiquidationIntentStatus::Accepted
    );
    assert!(fixture.store.get_result("1833").await.unwrap().is_some());
    assert!(fixture.store.get_result("1834").await.unwrap().is_none());
}

/// Keeps an expired entry's competing claim because its funding call can still finish later.
#[tokio::test]
async fn an_expired_entry_does_not_release_a_transfer_by_age_alone() {
    let fixture = Fixture::with_interrupted(vec![("intent-a", request(false)), ("intent-b", request(false))]).await;
    fixture.set_created_at("intent-a", crate::utils::now_ts() - 8 * 24 * 3_600);

    let summary = fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;

    assert_eq!(summary, open(2));
    assert!(fixture.store.get_result("1833").await.unwrap().is_none());
    for intent_id in ["intent-a", "intent-b"] {
        assert_eq!(
            fixture.intent_status(intent_id).await,
            LiquidationIntentStatus::Ambiguous
        );
    }
}

/// Recovers a verified saved id despite an unreadable competing request, without assigning unknown ids by age.
#[tokio::test]
async fn a_failed_search_holds_only_the_entries_that_can_share_its_offer() {
    let day_ago = crate::utils::now_ts() - 24 * 3_600;
    let fixture = Fixture::with_interrupted(vec![
        ("unreadable", request(false)),
        ("same-time", request(false)),
        ("day-old", request(false)),
    ])
    .await;
    fixture.corrupt_request("unreadable");
    fixture.set_created_at("day-old", day_ago);
    fixture.lose_row_write("holds-id", result(1835, None)).await;

    let summary = fixture
        .recover(
            vec![fresh_offer(1833), offer_at(1834, day_ago + 5)],
            vec![result(1833, None), result(1834, None), result(1835, None)],
        )
        .await;

    assert_eq!(
        summary,
        RecoverySummary {
            recovered: 1,
            open: 3,
            ..RecoverySummary::default()
        }
    );
    for (intent_id, status) in [
        ("unreadable", LiquidationIntentStatus::Ambiguous),
        ("same-time", LiquidationIntentStatus::Ambiguous),
        ("day-old", LiquidationIntentStatus::Ambiguous),
        ("holds-id", LiquidationIntentStatus::Accepted),
    ] {
        assert_eq!(fixture.intent_status(intent_id).await, status, "{intent_id}");
    }
    assert!(fixture.store.get_result("1833").await.unwrap().is_none());
    assert!(fixture.store.get_result("1834").await.unwrap().is_none());
    assert!(fixture.store.get_result("1835").await.unwrap().is_some());
}

/// Recovers delayed funding only when no other entry can own its transfer.
#[tokio::test]
async fn delayed_funding_is_not_given_to_a_newer_entry() {
    for has_newer_entry in [false, true] {
        let mut requests = vec![("delayed", request(false))];
        if has_newer_entry {
            requests.push(("newer", request(false)));
        }
        let fixture = Fixture::with_interrupted(requests).await;
        fixture.set_created_at("delayed", crate::utils::now_ts() - 20 * 60);

        let summary = fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;

        if has_newer_entry {
            assert_eq!(summary, open(2));
            assert!(fixture.store.get_result("1833").await.unwrap().is_none());
            for intent_id in ["delayed", "newer"] {
                assert_eq!(
                    fixture.intent_status(intent_id).await,
                    LiquidationIntentStatus::Ambiguous
                );
            }
        } else {
            assert_eq!(summary, recovered(1));
            assert_eq!(
                fixture.intent_status("delayed").await,
                LiquidationIntentStatus::Accepted
            );
            assert!(fixture.store.get_result("1833").await.unwrap().is_some());
        }
    }
}

/// Blocks a competing offer when its ledger search fails, even when its entry is old.
/// Allows an offer from another pool or for another amount to recover independently.
#[tokio::test]
async fn a_failed_search_blocks_only_matching_offers_without_a_time_limit() {
    for (same_pool, same_amount) in [(true, true), (false, true), (true, false)] {
        let mut unavailable = request(false);
        if !same_pool {
            unavailable.liquidation.debt_pool_id = Principal::management_canister();
        }
        if !same_amount {
            unavailable.liquidation.debt_amount += Nat::from(1u8);
        }
        let fixture = Fixture::with_interrupted(vec![("unavailable", unavailable), ("newer", request(false))]).await;
        fixture.set_created_at("unavailable", crate::utils::now_ts() - 20 * 60);
        let mut history = MockLedgerHistoryBackend::new();
        let mut reads = mockall::Sequence::new();
        history
            .expect_recent_transfers()
            .times(1)
            .in_sequence(&mut reads)
            .returning(|_, _, _| Err("index unavailable".to_string()));
        history
            .expect_recent_transfers()
            .times(1)
            .in_sequence(&mut reads)
            .returning(|_, _, _| Ok(vec![fresh_offer(1833)]));

        let summary = fixture
            .recover_with(history, agent_with(vec![result(1833, None)]))
            .await;

        if same_pool && same_amount {
            assert_eq!(summary, open(2));
            assert!(fixture.store.get_result("1833").await.unwrap().is_none());
        } else {
            assert_eq!(summary.recovered, 1);
            assert_eq!(summary.open, 1);
            assert_eq!(fixture.intent_status("newer").await, LiquidationIntentStatus::Accepted);
            assert!(fixture.store.get_result("1833").await.unwrap().is_some());
        }
    }
}

#[tokio::test]
async fn supply_intents_stay_open_without_wallet_transfer_searches() {
    let profile = Principal::self_authenticating(b"funding profile");
    for shares in [false, true] {
        let mut saved_request = request(shares);
        saved_request.funding = SelectedFunding::Supply { profile };
        let fixture = Fixture::with_interrupted(vec![("supply", saved_request)]).await;
        let before = fixture.store.get_intent("supply").await.unwrap().unwrap();
        let restored: ExecutorRequest = serde_json::from_str(&before.request_json).unwrap();
        assert_eq!(restored.funding, SelectedFunding::Supply { profile });
        for _ in 0..2 {
            let summary = fixture
                .recover_with(MockLedgerHistoryBackend::new(), MockPipelineAgent::new())
                .await;
            assert_eq!(summary, open(1));
            let after = fixture.store.get_intent("supply").await.unwrap().unwrap();
            assert_eq!(after.status, LiquidationIntentStatus::Ambiguous);
            assert_eq!(after.request_json, before.request_json);
        }
    }
}

#[tokio::test]
async fn supply_intents_do_not_compete_for_wallet_offer_transfers() {
    let mut supplied = request(false);
    supplied.funding = SelectedFunding::Supply { profile: liquidator() };
    let fixture = Fixture::with_interrupted(vec![("supply", supplied), ("wallet", request(false))]).await;
    let summary = fixture.recover(vec![fresh_offer(1833)], vec![result(1833, None)]).await;
    assert_eq!(
        summary,
        RecoverySummary {
            recovered: 1,
            failed: 0,
            open: 1
        }
    );
    assert_eq!(
        fixture.intent_status("supply").await,
        LiquidationIntentStatus::Ambiguous
    );
    assert_eq!(fixture.intent_status("wallet").await, LiquidationIntentStatus::Accepted);
    let row = fixture.store.get_result("1833").await.unwrap().unwrap();
    let restored = decode_receipt_wrapper(&row).unwrap().unwrap();
    assert_eq!(restored.receipt.request.funding, SelectedFunding::Wallet);
}

#[tokio::test(start_paused = true)]
async fn one_stalled_ledger_does_not_delay_an_independent_recovery() {
    let mut slow = request(false);
    slow.liquidation.debt_pool_id = Principal::from_slice(&[42]);
    slow.debt_asset = token(Principal::from_slice(&[43]), "SLOW", 8);
    let fixture = Fixture::with_interrupted(vec![("slow", slow), ("ready", request(false))]).await;
    fixture.set_created_at("slow", crate::utils::now_ts() - 10);
    let recovery = IntentRecovery::new(
        Arc::new(agent_with(vec![result(1833, None)])),
        fixture.store.clone(),
        Arc::new(StalledLedger),
        p("nja4y-2yaaa-aaaae-qddxa-cai"),
        liquidator(),
    );
    let run = recovery.resolve_ambiguous();
    tokio::pin!(run);
    assert!(
        tokio::time::timeout(std::time::Duration::from_secs(1), &mut run)
            .await
            .is_err()
    );
    assert_eq!(fixture.intent_status("ready").await, LiquidationIntentStatus::Accepted);
    assert_eq!(fixture.intent_status("slow").await, LiquidationIntentStatus::Ambiguous);
    assert_eq!(
        run.await.unwrap(),
        RecoverySummary {
            recovered: 1,
            failed: 0,
            open: 1
        }
    );
}
