//! Runs the withdrawal watcher with delayed payments and overlapping manual operations.
use super::*;
use crate::{
    liquidation::{
        supply_service::{SupplyAction, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet},
        withdrawal_payout::{PayoutQuery, sweep},
    },
    persistance::{OpenWithdraw, main_transfers::WalletWithdrawal},
    utils::now_ts,
};
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::{AccountEntry, LedgerParty, LedgerTransfer},
    outbound::IcpSend,
};
use liquidium_pipeline_core::{
    account::model::ChainAccount, outbound::PreparedSend, tokens::chain_token_amount::ChainTokenAmount,
};
use std::sync::atomic::AtomicUsize;

fn prepared(id: u64, amount: u64) -> PreparedSend {
    PreparedSend {
        sender: "icp".into(),
        identity: id.to_string(),
        replay_safe: true,
        payload: serde_json::to_string(&IcpSend {
            ledger: ledger(0),
            to: ChainAccount::Icp(Principal::anonymous().into()),
            amount: amount.into(),
            fee: Some(FEE.into()),
            created_at_time_nanos: id,
        })
        .unwrap(),
    }
}

fn operation(fixture: &Fixture, id: &str, action: SupplyAction) -> SupplyOperation {
    let request = SupplyRequest {
        id: id.into(),
        pool: pool(0),
        action,
        amount: CREDIT.to_string(),
    };
    let mut op = fixture
        .wal
        .insert_supply_operation(request, fixture.chain.owner(), lending_canister(), "simulation".into())
        .unwrap();
    op.token = Some(token(0));
    op
}

fn pending_withdrawal(fixture: &Fixture, id: u8) -> SupplyOperation {
    let mut op = operation(fixture, &format!("manual-{id}"), SupplyAction::Withdraw);
    let before = fixture.wal.position_checkpoint(key(0)).unwrap();
    op.withdrawal_claim = Some((funding_profile(), CREDIT.into()));
    op.withdrawal_ingress = Some(ic_agent::RequestId::new(&[id; 32]));
    op.phase = SupplyPhase::Withdrawing {
        profile: funding_profile(),
        amount: CREDIT.into(),
        shares_before: Some(fixture.chain.balance(pool(0)).into()),
        expiry: now_ts() as u64 + 60,
        after_index: 1,
    };
    fixture.wal.save_withdrawal(&op, &before).unwrap();
    op
}

fn accept_withdrawal(fixture: &Fixture, op: &mut SupplyOperation) {
    fixture.chain.set(pool(0), fixture.chain.balance(pool(0)) - CREDIT);
    op.phase = SupplyPhase::AwaitingPayout {
        amount: CREDIT.into(),
        outflow_id: op.request.id.clone(),
        after_index: 1,
    };
    fixture.wal.save_supply_operation(op).unwrap();
}

fn watcher(fixture: &Fixture, calls: Arc<AtomicUsize>, liquid: bool) -> ShareWithdrawWatcher<SqliteWalStore> {
    let mut positions = MockSharePositions::new();
    positions
        .expect_available_liquidity()
        .returning(move |_| Ok(if liquid { START } else { 0 }.into()));
    let chain = fixture.chain.clone();
    positions
        .expect_confirmed_position()
        .returning(move |profile, target, _| {
            assert_eq!((profile, target), (funding_profile(), pool(0)));
            Ok(shares(0, chain.balance(target)))
        });
    positions.expect_newest_index().returning(|_, _| Ok(1));
    let chain = fixture.chain.clone();
    positions.expect_withdraw().returning(move |_, target, amount, _, _| {
        assert_eq!(amount, CREDIT);
        chain.set(target, chain.balance(target) - CREDIT);
        let id = calls.fetch_add(1, Ordering::SeqCst);
        Ok(WithdrawAccepted {
            accepted_at: None,
            outflow_id: format!("watch-{id}"),
            amount,
        })
    });
    positions.expect_arrived().returning(|_| Ok(None));
    let owner = fixture.chain.owner();
    ShareWithdrawWatcher::new(fixture.wal.clone(), Arc::new(positions), owner, owner)
}

fn entry(transfer: LedgerTransfer) -> AccountEntry {
    AccountEntry {
        timestamp_nanos: transfer.timestamp_nanos,
        index: transfer.index,
        transfer: Some((transfer, Some(FEE.into()))),
        created_at: None,
        other: None,
    }
}

fn sweep_parts(owner: Principal, names: Vec<String>) -> Vec<sweep::Contribution> {
    let source = sweep::source(pool(0), owner);
    let payout = LedgerTransfer {
        index: 100,
        from: LedgerParty::Account(source),
        to: LedgerParty::Account(owner.into()),
        amount: ((CREDIT - FEE) * names.len() as u64 - FEE).into(),
        memo: None,
        timestamp_nanos: None,
    };
    let mut entries = vec![entry(payout.clone())];
    for (i, name) in names.into_iter().enumerate().rev() {
        entries.push(entry(LedgerTransfer {
            index: 2 + i as u64,
            from: LedgerParty::Account(pool(0).into()),
            to: LedgerParty::Account(source),
            amount: (CREDIT - FEE).into(),
            memo: Some(name.into_bytes()),
            timestamp_nanos: None,
        }));
    }
    let parts = sweep::prove(pool(0), owner, &payout, &entries).unwrap();
    assert_eq!(
        payout.amount,
        parts.iter().map(|p| p.net.0.to_u64().unwrap()).sum::<u64>()
    );
    parts
}

#[tokio::test]
async fn manual_deposit_withdrawal_and_main_send_compete_with_live_liquidations() {
    let mut fixture = Fixture::new();
    let owner = fixture.chain.owner();
    fixture.chain.set(ledger(0), 5_000);
    fixture.chain.set(pool(0), 3_000);
    let mut withdrawal = pending_withdrawal(&fixture, 1);
    let transfer = WalletWithdrawal {
        source: Default::default(),
        id: "send".into(),
        owner,
        ledger: ledger(0),
        lending: lending_canister(),
        network: "simulation".into(),
        created_at: now_ts(),
        prepared: Some(prepared(1, CREDIT)),
        balance_before: None,
        approval: None,
        transfer_ingress: None,
    };
    fixture
        .wal
        .prepare_wallet_withdrawal(&transfer, &fixture.main(0))
        .unwrap();
    let mut deposit = operation(
        &fixture,
        "deposit",
        SupplyAction::Deposit {
            source: SupplyWallet::Main,
        },
    );
    deposit.wallet_funds = Some(fixture.main(0));
    deposit.phase = SupplyPhase::Funding {
        profile: funding_profile(),
        source_account: owner.into(),
        prepared: prepared(2, CREDIT),
    };
    fixture.wal.save_supply_operation(&deposit).unwrap();
    fixture.reopen();
    assert_eq!(fixture.main(0).available(), 2_980u64);
    assert_eq!(fixture.supply(0), 2_000);
    let requests = (0..20)
        .map(|id| request(id, Mode::ALL[id as usize % 4], 0, 1, CREDIT))
        .collect();
    fixture.accepted(requests, 4).await;
    assert_eq!(fixture.main(0).available(), 960u64);
    assert_eq!(fixture.supply(0), 0);
    accept_withdrawal(&fixture, &mut withdrawal);
    fixture.chain.set(ledger(0), 960);
    fixture.wal.finish_wallet_withdrawal("send").unwrap();
    deposit.phase = SupplyPhase::Crediting {
        profile: funding_profile(),
        transfer: "2".into(),
        subaccount: vec![0; 32],
    };
    fixture.wal.save_supply_operation(&deposit).unwrap();
    assert_eq!(fixture.main(0).available(), 960u64);
    fixture.chain.set(pool(0), CREDIT - FEE);
    deposit.phase = SupplyPhase::Completed { receipt: "2".into() };
    deposit.deposit_profile = Some(funding_profile());
    fixture.wal.save_supply_operation(&deposit).unwrap();
    fixture.wal.save_supply_operation(&deposit).unwrap();
    assert!(fixture.wal.finish_wallet_withdrawal("send").is_err());
    assert_eq!(fixture.supply(0), CREDIT - FEE);
    fixture
        .accepted(vec![request(50, Mode::SupplyTokens, 0, 1, CREDIT - FEE)], 1)
        .await;
    assert_eq!(fixture.supply(0), 0);
}

#[tokio::test]
async fn failed_collateral_does_not_freeze_later_wallet_or_supply_repayments() {
    let mut fixture = Fixture::new();
    let resupply = Principal::from_slice(&[21]);
    let mut requests = Vec::new();
    for id in 0..24 {
        let mut req = request(id, Mode::SupplyTokens, 0, 1, CREDIT);
        req.swap_args.as_mut().unwrap().receive_address = Some(resupply.to_text());
        requests.push(req);
    }
    let mut direct = request(24, Mode::SupplyTokens, 0, 0, CREDIT);
    direct.liquidation.receiver_address = resupply;
    requests.push(direct);
    fixture
        .batch(&requests, |calls| {
            assert_eq!(calls.len(), requests.len());
            for call in calls {
                fixture.chain.complete(call, Outcome::FailedCollateral);
            }
        })
        .await;
    fixture.reopen();
    assert_eq!(
        fixture
            .wal
            .list_by_status(ResultStatus::WaitingCollateral, 26)
            .await
            .unwrap()
            .len(),
        25
    );
    assert_eq!(fixture.main(0).available(), START);
    assert_eq!(fixture.supply(0), START - 25 * CREDIT);
    fixture
        .accepted(
            vec![
                request(25, Mode::WalletTokens, 0, 1, CREDIT),
                request(26, Mode::SupplyTokens, 0, 1, CREDIT),
                request(27, Mode::WalletShares, 0, 2, CREDIT),
                request(28, Mode::SupplyShares, 0, 2, CREDIT),
            ],
            4,
        )
        .await;
    assert_eq!(fixture.chain.payments(), 29);
    assert_eq!(fixture.main(0).available(), START - 2 * (CREDIT + FEE));
    assert_eq!(fixture.supply(0), START - 27 * CREDIT);
    assert!(fixture.wal.pending_debts().unwrap().is_empty());
}

#[tokio::test]
async fn delayed_equal_payouts_settle_manual_and_watcher_withdrawals_exactly_once() {
    let mut fixture = Fixture::new();
    let count = 20;
    let requests = (0..count)
        .map(|id| request(id as u64, Mode::WalletShares, 0, 0, CREDIT))
        .collect();
    fixture.accepted(requests, count).await;
    let calls = Arc::new(AtomicUsize::new(0));
    let rows = fixture
        .wal
        .list_by_status(ResultStatus::HeldAsShares, count)
        .await
        .unwrap();
    for mut row in rows {
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        meta.share_holding.as_mut().unwrap().earmarked_shares = Some(CREDIT.into());
        encode_meta(&mut row, &meta).unwrap();
        fixture.wal.upsert_result(row).await.unwrap();
    }
    watcher(&fixture, calls.clone(), false).tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    assert_eq!(fixture.supply(0), START);
    let mut manual = pending_withdrawal(&fixture, 1);
    accept_withdrawal(&fixture, &mut manual);
    for mut row in fixture
        .wal
        .list_by_status(ResultStatus::HeldAsShares, count)
        .await
        .unwrap()
    {
        let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
        meta.share_holding.as_mut().unwrap().next_try_at = 0;
        encode_meta(&mut row, &meta).unwrap();
        fixture.wal.upsert_result(row).await.unwrap();
    }
    watcher(&fixture, calls.clone(), true).tick().await.unwrap();
    fixture.reopen();
    let resumed = watcher(&fixture, calls.clone(), true);
    resumed.tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert_eq!(fixture.supply(0), START - CREDIT);
    fixture
        .accepted(vec![request(100, Mode::SupplyTokens, 0, 2, CREDIT)], 1)
        .await;
    let owner = fixture.chain.owner();
    let query = PayoutQuery::for_withdrawal(token(0), pool(0), owner, manual.request.id.clone(), 1, &CREDIT.into());
    let pending = fixture
        .wal
        .list_by_status(ResultStatus::HeldAsShares, count)
        .await
        .unwrap();
    assert_eq!(pending.len(), count);
    let mut expected = HashMap::new();
    for row in pending {
        let holding = decode_receipt_wrapper(&row).unwrap().unwrap().share_holding.unwrap();
        let Some(OpenWithdraw::Accepted { outflow_id, .. }) = holding.open else {
            panic!("expected an accepted withdrawal for {}", row.id);
        };
        assert!(expected.insert(outflow_id, row.id).is_none());
    }
    let settle = |bad: bool| {
        let mut names = vec![manual.request.id.clone()];
        for id in 0..count {
            let name = if bad && id == count - 1 {
                "unknown".into()
            } else {
                format!("watch-{id}")
            };
            names.push(name);
        }
        fixture
            .wal
            .settle_payout(
                "simulation",
                lending_canister(),
                owner,
                owner,
                &query,
                100,
                sweep_parts(owner, names),
            )
            .unwrap()
    };
    assert!(!settle(true));
    assert!(
        fixture
            .wal
            .supply_operation(&manual.request.id)
            .unwrap()
            .unwrap()
            .active()
    );
    assert!(settle(false));
    assert!(fixture.wal.save_supply_operation(&manual).is_err());
    let reload = || fixture.wal.supply_operation(&manual.request.id).unwrap().unwrap();
    let paid = reload();
    assert!(matches!(&paid.phase, SupplyPhase::Completed { receipt } if receipt == "100"));
    assert_eq!(
        paid.withdrawal_payout.as_ref().map(|p| p.outflow_id.as_str()),
        Some(manual.request.id.as_str())
    );
    let net = ChainTokenAmount::from_raw(token(0), (CREDIT - FEE - 1).into());
    assert_eq!(paid.note.as_deref(), Some(net.formatted().as_str()));
    assert!(!settle(false));
    assert_eq!(
        serde_json::to_value(reload()).unwrap(),
        serde_json::to_value(paid).unwrap()
    );
    resumed.tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), count);
    assert!(fixture.wal.active_supply_operations().unwrap().is_empty());
    let mut queued = fixture
        .wal
        .list_by_status(ResultStatus::Enqueued, count + 2)
        .await
        .unwrap()
        .into_iter()
        .map(|row| {
            let receipt = decode_receipt_wrapper(&row).unwrap().unwrap().receipt;
            (row.id, receipt.liquidation_result.unwrap().amounts.collateral_received)
        })
        .collect::<HashMap<_, _>>();
    assert_eq!(queued.len(), count + 1);
    // Charges one extra fee unit to the earliest equal inputs, starting with the manual payout.
    let members = count as u64 + 1;
    for id in 0..count {
        let row = &expected[&format!("watch-{id}")];
        let fee = FEE / members + u64::from((id as u64 + 1) < FEE % members);
        assert_eq!(queued.remove(row), Some((CREDIT - FEE - fee).into()), "row {row}");
    }
    assert_eq!(queued.into_values().next(), Some(CREDIT.into()));
    assert_eq!(fixture.supply(0), START - 2 * CREDIT);
}

#[tokio::test]
#[ignore = "builds a 2,001-row SQLite backlog across five watcher pages"]
async fn two_thousand_deferred_holdings_leave_free_shares_and_do_not_starve_the_last_row() {
    let fixture = Fixture::new();
    fixture
        .accepted(vec![request(1, Mode::WalletShares, 1, 0, CREDIT)], 1)
        .await;
    let mut row = fixture.wal.get_result("1").await.unwrap().unwrap();
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let due = now_ts() + 3600;
    for id in 0..=2000u64 {
        let key = if id == 0 { 1 } else { 10_000 + id };
        row.id = key.to_string();
        meta.receipt.liquidation_result.as_mut().unwrap().id = key.into();
        meta.receipt.request.liquidation.borrower = Principal::self_authenticating(key.to_be_bytes());
        let holding = meta.share_holding.as_mut().unwrap();
        holding.earmarked_shares = Some(CREDIT.into());
        holding.next_try_at = if id == 2000 { 0 } else { due };
        encode_meta(&mut row, &meta).unwrap();
        fixture.wal.upsert_result(row.clone()).await.unwrap();
    }
    fixture.chain.set(pool(0), START + 2001 * CREDIT);
    assert_eq!(fixture.supply(0), START);
    let calls = Arc::new(AtomicUsize::new(0));
    let worker = watcher(&fixture, calls.clone(), true);
    for _ in 0..4 {
        worker.tick().await.unwrap();
        assert_eq!(calls.load(Ordering::SeqCst), 0);
    }
    fixture
        .accepted(vec![request(2, Mode::SupplyTokens, 0, 2, CREDIT)], 1)
        .await;
    worker.tick().await.unwrap();
    assert_eq!(calls.load(Ordering::SeqCst), 1);
    let last = fixture.wal.get_result("12000").await.unwrap().unwrap();
    assert_eq!(last.status, ResultStatus::Enqueued);
    assert_eq!(
        decode_receipt_wrapper(&last)
            .unwrap()
            .unwrap()
            .share_holding
            .unwrap()
            .withdrawals
            .len(),
        1
    );
    assert_eq!(fixture.supply(0), START - CREDIT);
}
