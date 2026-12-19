//! Exercises the independent recovery schedule across wallet and worker restarts.
use super::super::payout_recovery::tick;
use super::*;
use crate::persistance::WithdrawalNetwork;
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
use liquidium_pipeline_core::types::protocol_types::LendingPoolError;

struct Alerts(AtomicUsize);

#[async_trait::async_trait]
impl Watchdog for Alerts {
    async fn notify(&self, ev: WatchdogEvent<'_>) {
        let WatchdogEvent::OperatorRequired { details, .. } = ev else {
            panic!("unexpected alert")
        };
        assert!(details.contains("slice-7"));
        self.0.fetch_add(1, Ordering::SeqCst);
    }
}

async fn accepted(asset: ChainToken) -> Fixture {
    let mut row = held_record("7", SEIZED, 1, true);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let holding = meta.share_holding.as_mut().unwrap();
    let id = ic_agent::RequestId::new(&[8; 32]);
    holding.withdrawal_ingress = Some(id);
    holding.open = Some(OpenWithdraw::Submitting {
        amount: SEIZED.into(),
        shares_before: SHARES.into(),
        expiry_timestamp: Some(999),
        at: 900,
    });
    let mut submitted = row.clone();
    encode_meta(&mut submitted, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![submitted.clone()]).await;
    fixture
        .wal
        .track_withdrawal(id, liquidator(), pool(), trader(), 999)
        .unwrap();
    let holding = meta.share_holding.as_mut().unwrap();
    holding
        .record_withdrawal(
            &WithdrawAccepted {
                accepted_at: Some(950),
                amount: SEIZED.into(),
                outflow_id: "slice-7".into(),
            },
            &asset,
            trader(),
            999,
        )
        .unwrap();
    holding.open = None;
    row.status = ResultStatus::Enqueued;
    encode_meta(&mut row, &meta).unwrap();
    fixture.wal.save_holding(&submitted, &row, None).await.unwrap();
    fixture
        .wal
        .update_status("7", ResultStatus::Succeeded, true)
        .await
        .unwrap();
    fixture
}

fn pool_reply(ok: bool, calls: usize) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Result<(), LendingPoolError>>()
        .times(calls)
        .returning(move |target, method, args| {
            assert_eq!((*target, method), (pool(), "check_subaccount"));
            let bytes: Vec<u8> = candid::decode_one(&args).unwrap();
            assert_eq!(bytes.len(), 32);
            assert_eq!(&bytes[..3], &[5, 0, trader().as_slice().len() as u8]);
            assert_eq!(&bytes[3..3 + trader().as_slice().len()], trader().as_slice());
            if ok { Ok(Ok(())) } else { Err("unavailable".into()) }
        });
    agent
}

#[tokio::test]
async fn an_empty_subaccount_success_stops_checks_without_delivering_or_reopening_the_swap() {
    let network = WithdrawalNetwork::test();
    let fixture = accepted(token("ckBTC", 10)).await;
    let alerts = Alerts(AtomicUsize::new(0));
    let before = fixture.row("7").await.0;
    let agent = pool_reply(true, 1);
    for now in [1009, 1010, 1250, 1850, 2750] {
        tick(&fixture.wal, &agent, &network, &alerts, now).await.unwrap();
    }
    assert!(fixture.wal.due_checks(&network, i64::MAX).unwrap().is_empty());
    assert_eq!(alerts.0.load(Ordering::SeqCst), 0);
    let (row, meta) = fixture.row("7").await;
    assert_eq!(row.status, ResultStatus::Succeeded);
    assert_eq!(row.meta_json, before.meta_json);
    assert_eq!(meta.share_holding.unwrap().withdrawals.len(), 1);
}

#[tokio::test]
async fn a_foreign_worker_cannot_consume_the_last_check_or_send_an_alert() {
    let fixture = accepted(token("ckBTC", 10)).await;
    let network = WithdrawalNetwork::test();
    let other = WithdrawalNetwork {
        ic_url: "https://other.invalid".into(),
        ..network.clone()
    };
    let alerts = Alerts(AtomicUsize::new(0));
    tick(&fixture.wal, &pool_reply(false, 0), &other, &alerts, 2750)
        .await
        .unwrap();
    let wal = SqliteWalStore::new(fixture._file.path().to_str().unwrap()).unwrap();
    let pending = wal.due_checks(&network, 2750).unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].check_after, 1010);
    tick(&wal, &pool_reply(true, 1), &network, &alerts, 2750).await.unwrap();
    assert!(wal.due_checks(&network, i64::MAX).unwrap().is_empty());
    assert_eq!(alerts.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn only_failures_retry_and_the_last_one_alerts_once_across_restart() {
    let network = WithdrawalNetwork::test();
    let fixture = accepted(token("ckBTC", 10)).await;
    let alerts = Alerts(AtomicUsize::new(0));
    let agent = pool_reply(false, 4);
    for now in [1010, 1250, 1850, 2750] {
        let wal = SqliteWalStore::new(fixture._file.path().to_str().unwrap()).unwrap();
        assert!(wal.due_checks(&network, now - 1).unwrap().is_empty());
        assert_eq!(wal.due_checks(&network, now).unwrap().len(), 1);
        assert_eq!(alerts.0.load(Ordering::SeqCst), 0);
        tick(&wal, &agent, &network, &alerts, now).await.unwrap();
    }
    tick(&fixture.wal, &agent, &network, &alerts, 5000).await.unwrap();
    assert_eq!(alerts.0.load(Ordering::SeqCst), 1);
}

#[tokio::test]
async fn native_icp_needs_no_sweep_and_a_late_restart_skips_missed_checks() {
    let network = WithdrawalNetwork::test();
    let icp = ChainToken::Icp {
        ledger: p(crate::utils::ICP_LEDGER_PRINCIPAL),
        symbol: "ICP".into(),
        decimals: 8,
        fee: 10_000u64.into(),
    };
    let direct = accepted(icp).await;
    assert!(direct.wal.due_checks(&network, i64::MAX).unwrap().is_empty());
    let fixture = accepted(token("ckBTC", 10)).await;
    let alerts = Alerts(AtomicUsize::new(0));
    tick(&fixture.wal, &pool_reply(false, 1), &network, &alerts, 2100)
        .await
        .unwrap();
    let pending = fixture.wal.due_checks(&network, i64::MAX).unwrap();
    assert_eq!(pending[0].check_after, 2750);
    tick(&fixture.wal, &pool_reply(true, 1), &network, &alerts, 2750)
        .await
        .unwrap();
    assert!(fixture.wal.due_checks(&network, i64::MAX).unwrap().is_empty());
    assert_eq!(alerts.0.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn a_refused_watcher_debit_cannot_claim_a_later_manual_outflow() {
    let network = WithdrawalNetwork::test();
    use crate::liquidation::supply_reservations::SupplyPositionKey;
    use crate::persistance::supply_records::WithdrawalAttribution;
    let key = SupplyPositionKey {
        profile: liquidator(),
        pool: pool(),
    };
    let first = ic_agent::RequestId::new(&[1; 32]);
    let second = ic_agent::RequestId::new(&[2; 32]);
    let mut row = held_record("7", SEIZED, 1, false);
    let mut meta = decode_receipt_wrapper(&row).unwrap().unwrap();
    let holding = meta.share_holding.as_mut().unwrap();
    holding.withdrawal_ingress = Some(first);
    holding.open = Some(OpenWithdraw::Submitting {
        amount: SEIZED.into(),
        shares_before: SHARES.into(),
        expiry_timestamp: Some(999),
        at: 939,
    });
    encode_meta(&mut row, &meta).unwrap();
    let fixture = Fixture::with_rows(vec![row.clone()]).await;
    for id in [first, second] {
        fixture
            .wal
            .track_withdrawal(id, key.profile, key.pool, liquidator(), 999)
            .unwrap();
    }
    let attribution = || {
        fixture
            .wal
            .withdrawal_attribution(&second, key, liquidator(), 980, "second")
            .unwrap()
    };
    assert_eq!(attribution(), WithdrawalAttribution::Uncertain);
    let mut refused = row.clone();
    meta.share_holding.as_mut().unwrap().open = None;
    encode_meta(&mut refused, &meta).unwrap();
    fixture.wal.save_holding(&row, &refused, None).await.unwrap();
    assert_eq!(attribution(), WithdrawalAttribution::Unique);
    assert!(fixture.wal.due_checks(&network, i64::MAX).unwrap().is_empty());
}
