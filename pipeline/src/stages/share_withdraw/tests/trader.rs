//! Exercises Trader reservations through the SQLite journal.
use super::*;
use crate::accounting::trader::{TraderJournal, funds};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;

use crate::{
    finalizers::{
        finalizer::{Finalizer, FinalizerError, FinalizerResult, RouteCommit},
        profit_calculator::SimpleProfitCalculator,
    },
    stage::PipelineStage,
    stages::finalize::FinalizeStage,
};

fn queued(id: &str, budget: u64) -> LiqResultRecord {
    let mut row = held_record(id, budget, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.receipt.request.liquidation.collateral_share_receiver = Some(liquidator());
    encode_meta(&mut row, &meta).unwrap();
    row.status = ResultStatus::Enqueued;
    row
}

fn direct(id: &str, budget: u64) -> LiqResultRecord {
    let mut row = queued(id, budget);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    meta.share_holding = None;
    meta.receipt.request.liquidation.receiver_address = trader();
    meta.receipt.request.liquidation.collateral_share_receiver = None;
    meta.receipt
        .liquidation_result
        .as_mut()
        .unwrap()
        .collateral_share_receiver = None;
    encode_meta(&mut row, &meta).unwrap();
    row
}

fn commit(
    wal: &SqliteWalStore,
    row: &LiqResultRecord,
    amount: u64,
    funds: &crate::accounting::wallet::WalletFunds,
) -> anyhow::Result<()> {
    wal.commit_swap(&mut row.clone(), &recovery_plan(row, amount), trader(), funds)
}

fn recovery_plan(row: &LiqResultRecord, amount: u64) -> crate::persistance::LiqMetaWrapper {
    use crate::persistance::{FINALIZER_META_V2_VERSION, FinalizerMetaV2, RecoverySweepState, RecoverySweepStatus};
    let mut plan = decode_receipt_wrapper(row).unwrap().unwrap();
    plan.meta_v2 = Some(FinalizerMetaV2 {
        version: FINALIZER_META_V2_VERSION,
        payload: RecoverySweepState {
            liquidation_id: row.id.clone(),
            reason: "below minimum".into(),
            amount: ChainTokenAmount::from_raw(token("ckBTC", 10), (amount - 10).into()),
            destination: liquidium_pipeline_core::account::model::ChainAccount::IcpLedger("recovery".into()),
            status: RecoverySweepStatus::ReadyToSubmit,
            txid: None,
            last_error: None,
        }
        .into(),
    });
    plan
}

fn balance(value: u64) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Nat>()
        .once()
        .return_once(move |_, method, args| {
            assert_eq!(method, "icrc1_balance_of");
            let account: icrc_ledger_types::icrc1::account::Account = candid::decode_one(&args).unwrap();
            assert_eq!(account, trader().into());
            Ok(value.into())
        });
    agent
}

struct SwapLog(Mutex<Vec<u128>>);

#[async_trait::async_trait]
impl Finalizer for SwapLog {
    async fn finalize_with(
        &self,
        _: &dyn WalStore,
        receipt: ExecutionReceipt,
        _: &dyn RouteCommit,
    ) -> Result<FinalizerResult, FinalizerError> {
        self.0.lock().unwrap().push(receipt.liquidation_result.unwrap().id);
        Ok(FinalizerResult::finished_without_swap(None, None))
    }
}

fn stage(
    fixture: &Fixture,
    balances: Vec<u64>,
) -> FinalizeStage<SwapLog, SqliteWalStore, SimpleProfitCalculator, MockPipelineAgent> {
    let mut agent = MockPipelineAgent::new();
    for available in balances {
        agent
            .expect_call_update::<Nat>()
            .once()
            .return_once(move |_, method, _| {
                assert_eq!(method, "icrc1_balance_of");
                Ok(available.into())
            });
    }
    FinalizeStage::new(
        fixture.wal.clone(),
        Arc::new(SwapLog(Mutex::new(Vec::new()))),
        Arc::new(SimpleProfitCalculator),
        Arc::new(agent),
        pool(),
        0,
        0,
    )
    .with_trader(trader())
}

#[derive(Default)]
struct ShortfallAlerts(Mutex<Vec<String>>);

#[async_trait::async_trait]
impl Watchdog for ShortfallAlerts {
    async fn notify(&self, ev: WatchdogEvent<'_>) {
        if let WatchdogEvent::OperatorRequired { details, .. } = ev {
            self.0.lock().unwrap().push(details);
        }
    }
}

fn manual_send(id: &str, ledger: Principal, amount: u64) -> crate::persistance::main_transfers::WalletWithdrawal {
    use crate::persistance::main_transfers::{SendSource, WalletWithdrawal};
    use liquidium_pipeline_connectors::outbound::IcpSend;
    use liquidium_pipeline_core::{account::model::ChainAccount, outbound::PreparedSend};
    WalletWithdrawal {
        source: SendSource::Trader,
        id: id.into(),
        owner: trader(),
        ledger,
        lending: pool(),
        network: "test".into(),
        created_at: now_ts(),
        prepared: Some(PreparedSend {
            sender: "icp".into(),
            identity: "time".into(),
            replay_safe: true,
            payload: serde_json::to_string(&IcpSend {
                ledger,
                to: ChainAccount::Icp(liquidator().into()),
                amount: amount.into(),
                fee: Some(10u8.into()),
                created_at_time_nanos: 1,
            })
            .unwrap(),
        }),
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    }
}

async fn assert_estimated_outcome(fixture: &Fixture, expected: i128, symbol: &str) {
    use crate::{finalizers::liquidation_outcome::Profit, stages::export::ExportStage};

    let worker = stage(fixture, vec![]);
    let outcomes = worker.process(&()).await.unwrap();
    assert_eq!(outcomes.len(), 1);
    assert_eq!(outcomes[0].profit, Profit::Estimated(expected));
    assert!(worker.finalizer.0.lock().unwrap().is_empty());
    assert!(worker.process(&()).await.unwrap().is_empty());
    let (finished, saved) = fixture.row("7").await;
    assert_eq!(finished.status, ResultStatus::Succeeded);
    let profit = saved.profit_snapshot.unwrap();
    assert_eq!(profit.realized_profit_raw, None);
    assert_eq!(profit.estimated_profit_raw, Some(expected.to_string()));
    let csv = tempfile::NamedTempFile::new().unwrap();
    ExportStage {
        path: csv.path().to_str().unwrap().into(),
    }
    .process(&outcomes)
    .await
    .unwrap();
    let mut reader = csv::Reader::from_path(csv.path()).unwrap();
    let record = reader.records().next().unwrap().unwrap();
    assert_eq!(&record[0], "Estimated");
    assert_eq!(&record[2], expected.to_string());
    assert_eq!(&record[3], "");
    assert_eq!(&record[10], symbol);
}

#[tokio::test]
async fn trader_deposits_check_for_uncommitted_swaps_at_submission_and_before_funding() {
    use crate::{
        accounting::wallet::WalletHold,
        liquidation::supply_service::{SupplyAction, SupplyPhase, SupplyRequest, SupplyWallet},
    };

    let fixture = Fixture::with_rows(vec![]).await;
    let wal = fixture.wal.as_ref();
    let token = token("ckBTC", 10);
    let ledger = ledger_of(&token).unwrap();
    let submit = |id: &str, pool, source| {
        wal.insert_supply_operation(
            SupplyRequest {
                id: id.into(),
                pool,
                action: SupplyAction::Deposit {
                    source,
                    asset: Some(token.asset_id()),
                },
                amount: "all".into(),
            },
            liquidator(),
            pool,
            "test".into(),
        )
    };
    let mut op = submit("first", pool(), SupplyWallet::Trader).unwrap();
    let other = Principal::from_slice(&[21]);
    assert!(submit("second", other, SupplyWallet::Trader).is_err());
    op.token = Some(token.clone());
    op.wallet_funds = Some(funds(wal, &balance(100), trader(), ledger).await.unwrap());
    op.phase = SupplyPhase::Funding {
        profile: liquidator(),
        source_account: trader().into(),
        prepared: manual_send("deposit", ledger, 90).prepared.unwrap(),
    };
    let mut swap = direct("7", 100);
    wal.upsert_result(swap.clone()).await.unwrap();
    let err = wal.save_supply_operation(&op).unwrap_err();
    assert!(matches!(err.downcast_ref::<WalletHold>(), Some(WalletHold::TraderBusy(id)) if id == "7"));
    assert!(matches!(
        wal.supply_operation("first").unwrap().unwrap().phase,
        SupplyPhase::Queued
    ));
    op.phase = SupplyPhase::Rejected {
        reason: err.to_string(),
    };
    wal.save_supply_operation(&op).unwrap();
    assert!(!wal.supply_pool_busy(pool()).unwrap());
    swap.status = ResultStatus::FailedRetryable;
    wal.upsert_result(swap).await.unwrap();
    let err = submit("retry", pool(), SupplyWallet::Trader).unwrap_err();
    assert!(matches!(err.downcast_ref::<WalletHold>(), Some(WalletHold::TraderBusy(id)) if id == "7"));
    assert!(wal.supply_operation("retry").unwrap().is_none());
    let mut unreadable = direct("7", 100);
    unreadable.meta_json = "{".into();
    wal.upsert_result(unreadable).await.unwrap();
    let err = submit("unreadable", pool(), SupplyWallet::Trader).unwrap_err();
    assert!(matches!(err.downcast_ref::<WalletHold>(), Some(WalletHold::TraderBusy(id)) if id == "7"));
    submit("main", pool(), SupplyWallet::Main).unwrap();
}

#[tokio::test]
async fn manual_sends_require_an_idle_trader_even_when_the_queued_swap_uses_another_token() {
    use crate::accounting::wallet::WalletHold;
    let fixture = Fixture::with_rows(vec![]).await;
    let wal = fixture.wal.as_ref();
    let before = funds(wal, &balance(100), trader(), pool()).await.unwrap();
    let send = manual_send("manual", pool(), 1);
    let mut row = direct("7", 20);
    for status in [
        ResultStatus::WaitingCollateral,
        ResultStatus::Enqueued,
        ResultStatus::InFlight,
        ResultStatus::FailedRetryable,
        ResultStatus::OperatorRequired,
        ResultStatus::Unresumable,
    ] {
        row.status = status;
        wal.upsert_result(row.clone()).await.unwrap();
        let err = wal.prepare_wallet_withdrawal(&send, &before).unwrap_err();
        assert!(matches!(err.downcast_ref::<WalletHold>(), Some(WalletHold::TraderBusy(id)) if id == "7"));
    }
    wal.upsert_result(held_record("7", 20, 1, true)).await.unwrap();
    assert!(wal.ensure_trader_idle().is_err());
    wal.upsert_result(held_record("7", 20, 1, false)).await.unwrap();
    wal.prepare_wallet_withdrawal(&send, &before).unwrap();
}

#[tokio::test]
async fn a_manual_send_reserves_its_fee_and_invalidates_a_stale_route_even_after_restart() {
    use crate::accounting::wallet::WalletFunds;
    let fixture = Fixture::with_rows(vec![]).await;
    let wal = fixture.wal.as_ref();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let before = funds(wal, &balance(100), trader(), ledger).await.unwrap();
    let send = manual_send("manual", ledger, 90);
    wal.prepare_wallet_withdrawal(&send, &before).unwrap();
    let restarted = SqliteWalStore::new(fixture._file.path().to_str().unwrap()).unwrap();
    assert!(restarted.ensure_trader_idle().is_err());
    assert_eq!(
        funds(&restarted, &balance(100), trader(), ledger)
            .await
            .unwrap()
            .available(),
        0u8
    );
    assert_eq!(
        WalletFunds::preview(&restarted, liquidator(), ledger, 100u8.into())
            .unwrap()
            .available(),
        100u8
    );
    let row = direct("8", 20);
    wal.upsert_result(row.clone()).await.unwrap();
    assert!(commit(wal, &row, 20, &before).is_err());
    restarted.finish_wallet_withdrawal("manual").unwrap();
    assert!(commit(wal, &row, 20, &before).is_err());
    let fresh = funds(&restarted, &balance(20), trader(), ledger).await.unwrap();
    commit(wal, &row, 20, &fresh).unwrap();
    assert!(restarted.ensure_trader_idle().is_err());
}

#[tokio::test]
async fn an_open_swap_intent_or_trader_deposit_blocks_a_manual_send() {
    use crate::persistance::LiquidationIntentStore;
    use crate::liquidation::supply_service::{SupplyAction, SupplyWallet, SupplyRequest};
    let fixture = Fixture::with_rows(vec![]).await;
    let wal = fixture.wal.as_ref();
    let meta = decode_receipt_wrapper(&direct("9", 10)).unwrap().unwrap();
    wal.create_submitting("pending", &meta.receipt.request).await.unwrap();
    assert!(wal.ensure_trader_idle().is_err());
    for source in [SupplyWallet::Main, SupplyWallet::Trader] {
        let other = Fixture::with_rows(vec![]).await;
        other
            .wal
            .insert_supply_operation(
                SupplyRequest {
                    id: "deposit".into(),
                    pool: pool(),
                    amount: "all".into(),
                    action: SupplyAction::Deposit {
                        source,
                        asset: Some(meta.receipt.request.collateral_asset.asset_id()),
                    },
                },
                liquidator(),
                pool(),
                "test".into(),
            )
            .unwrap();
        assert_eq!(other.wal.ensure_trader_idle().is_err(), source == SupplyWallet::Trader);
    }
}

#[tokio::test]
async fn competing_swaps_recheck_the_claim_even_after_restart_and_settlement() {
    let first = queued("7", 20);
    let next = direct("8", 15);
    let fixture = Fixture::with_rows(vec![first.clone(), next.clone()]).await;
    let wal = fixture.wal.as_ref();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let before = funds(wal, &balance(20), trader(), ledger).await.unwrap();
    assert_eq!(before.available(), 20u8);
    commit(wal, &first, 20, &before).unwrap();
    let restarted = SqliteWalStore::new(fixture._file.path().to_str().unwrap()).unwrap();
    let available = funds(&restarted, &balance(20), trader(), ledger).await.unwrap();
    assert_eq!(available.available(), 0u8);
    assert!(available.covers_hop("7", &20u8.into()));
    assert!(!available.covers_hop("8", &20u8.into()));
    let depleted = funds(&restarted, &balance(19), trader(), ledger).await.unwrap();
    assert!(!depleted.covers_hop("7", &20u8.into()));
    assert!(
        commit(&restarted, &next, 15, &before)
            .is_err()
    );
    let top_up = funds(&restarted, &balance(35), trader(), ledger).await.unwrap();
    assert_eq!(top_up.available(), 15u8);
    wal.update_status("7", ResultStatus::Succeeded, true).await.unwrap();
    assert!(commit(wal, &next, 15, &before).is_err());
    let fresh = funds(&restarted, &balance(15), trader(), ledger).await.unwrap();
    commit(&restarted, &next, 15, &fresh)
        .unwrap();
}

#[tokio::test]
async fn admission_checks_the_exact_budget_ledger_and_saved_receipt() {
    let row = queued("7", 20);
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    let wal = fixture.wal.as_ref();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let before = funds(wal, &balance(50), trader(), ledger).await.unwrap();
    assert!(commit(wal, &row, 30, &before).is_err());
    let other = funds(wal, &balance(50), trader(), pool()).await.unwrap();
    assert!(commit(wal, &row, 20, &other).is_err());
    let mut mismatched = queued("8", 20);
    mismatched.id = "7".into();
    wal.upsert_result(mismatched.clone()).await.unwrap();
    assert!(
        commit(wal, &mismatched, 20, &before)
            .is_err()
    );
    wal.upsert_result(queued("7", 30)).await.unwrap();
    assert!(commit(wal, &row, 20, &before).is_err());
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn stale_routes_defer_but_invalid_budgets_are_reported() {
    let mut row = direct("7", 20);
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    let stage = stage(&fixture, vec![50, 50]);
    let invalid = recovery_plan(&row, 30);
    assert!(matches!(
        stage.commit(&mut row, &invalid).await,
        Err(FinalizerError::InvalidRoute(_))
    ));
    let valid = recovery_plan(&row, 20);
    fixture.wal.upsert_result(direct("7", 30)).await.unwrap();
    assert!(matches!(
        stage.commit(&mut row, &valid).await,
        Err(FinalizerError::TraderUnavailable(_))
    ));
    assert_eq!(fixture.row("7").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn a_changed_trader_parks_only_the_original_token_payout_before_quoting() {
    let mut previous = direct("7", 50);
    let mut meta = decode_receipt_wrapper(&previous).unwrap().unwrap();
    let original = Principal::from_slice(&[42, 1]);
    meta.receipt.request.liquidation.receiver_address = original;
    encode_meta(&mut previous, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![previous.clone(), direct("8", 20)]).await;
    let alerts = Arc::new(ShortfallAlerts::default());
    let worker = stage(&fixture, vec![100]).with_watchdog(alerts.clone());
    worker.process(&()).await.unwrap();
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
    let (parked, saved) = fixture.row("7").await;
    assert_eq!(parked.status, ResultStatus::OperatorRequired);
    assert!(saved.meta_v2.is_none());
    assert!(saved.shortfall_since.is_none());
    assert_eq!(alerts.0.lock().unwrap().len(), 1);
    assert!(parked.last_error.unwrap().contains(&original.to_text()));

    fixture.wal.upsert_result(previous.clone()).await.unwrap();
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let funds = funds(fixture.wal.as_ref(), &balance(100), trader(), ledger)
        .await
        .unwrap();
    let error = commit(&fixture.wal, &previous, 50, &funds).unwrap_err();
    assert!(matches!(
        error.downcast_ref::<crate::accounting::trader::AdmissionError>(),
        Some(crate::accounting::trader::AdmissionError::Invalid(_))
    ));
    assert!(fixture.row("7").await.1.meta_v2.is_none());
}

#[tokio::test]
async fn cross_asset_bad_debt_retains_only_verified_dust_and_counts_no_debt_proceeds() {
    use crate::liquidation::funding_policy::SelectedFunding;

    for (seized, planned_swap, status) in [
        (5u64, false, ResultStatus::Enqueued),
        (60, true, ResultStatus::Enqueued),
        (101, false, ResultStatus::OperatorRequired),
    ] {
        let mut row = held_record("7", seized, 100, planned_swap);
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        let req = &mut meta.receipt.request;
        req.funding = SelectedFunding::Supply { profile: liquidator() };
        req.liquidation.collateral_share_receiver = Some(liquidator());
        req.liquidation.buy_bad_debt = true;
        if let ChainToken::Icp { ledger, .. } = &mut req.debt_asset {
            *ledger = pool();
        }
        assert_ne!(req.collateral_asset.asset_id(), req.debt_asset.asset_id());
        let amounts = &mut meta.receipt.liquidation_result.as_mut().unwrap().amounts;
        amounts.collateral_received = 0u8.into();
        amounts.collateral_received_as_shares_native = Some(seized.into());
        meta.share_holding.as_mut().unwrap().earmarked_shares = Some(seized.into());
        encode_meta(&mut row, &meta).unwrap();
        let fixture = Fixture::with_rows(vec![row]).await;
        let positions = if planned_swap {
            liquid_pool(seized, seized)
        } else {
            MockSharePositions::new()
        };
        fixture.tick(positions).await;
        let (row, meta) = fixture.row("7").await;
        assert_eq!(row.status, status);
        let holding = meta.share_holding.unwrap();
        assert!(holding.withdrawals.is_empty());
        if status == ResultStatus::Enqueued {
            assert_eq!(holding.retained, seized);
            assert!(holding.released_at.is_some());
            assert_estimated_outcome(&fixture, -50_000_000, "ckUSDC").await;
            let (_, saved) = fixture.row("7").await;
            assert_eq!(saved.receipt.request.swap_args.is_some(), planned_swap);
        } else {
            assert!(holding.released_at.is_none());
        }
    }
}

#[tokio::test]
async fn no_swap_profit_uses_verified_shares_or_net_accepted_slices_and_stays_provisional() {
    use crate::liquidation::funding_policy::SelectedFunding;
    for (funding, seized, slices, retained, expected) in [
        (SelectedFunding::Wallet, 1200u64, 2usize, 0u64, 150i128),
        (SelectedFunding::Wallet, 1250, 2, 50, 200),
        (SelectedFunding::Wallet, 60, 0, 60, -950),
        (SelectedFunding::Supply { profile: liquidator() }, 1200, 0, 1200, 200),
    ] {
        let mut row = held_record("7", seized, 100, false);
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        let req = &mut meta.receipt.request;
        req.funding = funding;
        req.debt_asset = req.collateral_asset.clone();
        req.liquidation.collateral_share_receiver = Some(liquidator());
        req.liquidation.debt_amount = 1000u32.into();
        let amounts = &mut meta.receipt.liquidation_result.as_mut().unwrap().amounts;
        amounts.debt_repaid = 1000u32.into();
        amounts.collateral_received = 0u8.into();
        amounts.collateral_received_as_shares_native = Some(seized.into());
        meta.share_holding.as_mut().unwrap().earmarked_shares = Some(seized.into());
        encode_meta(&mut row, &meta).unwrap();
        let fixture = Fixture::with_rows(vec![row]).await;
        if funding == SelectedFunding::Wallet {
            if slices == 0 {
                fixture.tick(liquid_pool(600, seized)).await;
            }
            for id in ["first", "second"].into_iter().take(slices) {
                let mut positions = indexed_pool(600, seized, Some(liquidium_pipeline_core::ray_math::RAY.into()));
                positions
                    .expect_withdraw()
                    .once()
                    .return_once(move |_, _, amount, destination, _| {
                        assert_eq!(destination, liquidator());
                        assert_eq!(amount, 600u32);
                        Ok(WithdrawAccepted {
                            amount,
                            outflow_id: id.into(),
                            accepted_at: None,
                        })
                    });
                fixture.tick(positions).await;
            }
        } else {
            fixture.tick(MockSharePositions::new()).await;
        }
        let holding = fixture.holding("7").await;
        assert_eq!(holding.retained, retained);
        assert_eq!(holding.withdrawals.len(), slices);
        assert_estimated_outcome(&fixture, expected, "ckBTC").await;
    }
}

#[tokio::test]
async fn largest_fitting_swap_wins_with_oldest_first_on_ties() {
    let mut recent = direct("3", 20);
    recent.created_at = 9;
    let fixture = Fixture::with_rows(vec![direct("1", 30), queued("2", 10), recent, queued("4", 20)]).await;
    let stage = stage(&fixture, vec![20, 20, 0]);
    stage.process(&()).await.unwrap();
    assert_eq!(*stage.finalizer.0.lock().unwrap(), vec![4]);
    assert_eq!(fixture.row("1").await.0.status, ResultStatus::Enqueued);
    assert_eq!(fixture.row("2").await.0.status, ResultStatus::Enqueued);
}

#[tokio::test]
async fn rotating_pages_find_a_funded_swap_behind_a_large_backlog() {
    let mut rows: Vec<_> = (1000..1200).map(|id| queued(&id.to_string(), 30)).collect();
    let mut small = queued("1200", 10);
    small.updated_at = 999;
    rows.push(small);
    let fixture = Fixture::with_rows(rows).await;
    let stage = stage(&fixture, vec![10, 10, 10, 10]);
    for _ in 0..3 {
        stage.process(&()).await.unwrap();
    }
    assert_eq!(*stage.finalizer.0.lock().unwrap(), vec![1200]);
}

#[tokio::test]
async fn uncommitted_payments_never_claim_trader_funds() {
    let mut rows = vec![];
    for (index, status) in [
        ResultStatus::WaitingCollateral,
        ResultStatus::WaitingProfit,
        ResultStatus::OperatorRequired,
        ResultStatus::Enqueued,
        ResultStatus::FailedRetryable,
        ResultStatus::InFlight,
    ]
    .into_iter()
    .enumerate()
    {
        let mut row = direct(&index.to_string(), 30);
        row.status = status;
        rows.push(row);
    }
    rows.push(queued("8", 10));
    let fixture = Fixture::with_rows(rows).await;
    let ledger = ledger_of(&token("ckBTC", 10)).unwrap();
    let available = funds(fixture.wal.as_ref(), &balance(10), trader(), ledger)
        .await
        .unwrap();
    assert_eq!(available.available(), 10u8);
    let worker = stage(&fixture, vec![10, 10]);
    worker.process(&()).await.unwrap();
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
}

#[tokio::test]
async fn a_shortfall_survives_restart_and_parks_only_the_unfunded_swap() {
    let mut held = queued("7", SEIZED);
    held.status = ResultStatus::HeldAsShares;
    let fixture = Fixture::with_rows(vec![held]).await;
    let mut positions = liquid_pool(SEIZED, SEIZED);
    accept(&mut positions, SEIZED, SEIZED, "outflow-7");
    fixture.tick(positions).await;
    stage(&fixture, vec![0]).process(&()).await.unwrap();
    let (mut row, mut meta) = fixture.row("7").await;
    assert!(meta.shortfall_since.is_some());
    meta.shortfall_since = Some(now_ts() - 1801);
    encode_meta(&mut row, &meta).unwrap();
    fixture.wal.upsert_result(row).await.unwrap();
    fixture.wal.upsert_result(queued("8", 10)).await.unwrap();
    let alerts = Arc::new(ShortfallAlerts::default());
    let worker = stage(&fixture, vec![10, 10]).with_watchdog(alerts.clone());
    worker.process(&()).await.unwrap();
    worker.process(&()).await.unwrap();
    let (parked, meta) = fixture.row("7").await;
    assert_eq!(parked.status, ResultStatus::OperatorRequired);
    assert_eq!(meta.share_holding.unwrap().withdrawn, SEIZED);
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
    let messages = alerts.0.lock().unwrap();
    assert_eq!(messages.len(), 1);
    assert!(messages[0].contains("outflow-7") && messages[0].contains("ckBTC"));
    assert_eq!(parked.last_error.as_ref(), messages.first());
}

#[tokio::test]
async fn an_expired_swap_rechecks_a_cached_shortfall_before_parking() {
    let mut small = queued("8", 10);
    let mut meta = decode_receipt_wrapper(&small).unwrap().unwrap();
    meta.shortfall_since = Some(now_ts() - 1801);
    encode_meta(&mut small, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![queued("7", 20), small]).await;
    let worker = stage(&fixture, vec![0, 10]);
    worker.process(&()).await.unwrap();
    assert_eq!(*worker.finalizer.0.lock().unwrap(), vec![8]);
    assert_eq!(fixture.row("7").await.0.updated_at, 1);
    assert_eq!(fixture.row("8").await.0.status, ResultStatus::Succeeded);
}
