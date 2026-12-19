//! Checks standalone wallet recovery independently of pending supply operations.
use super::*;
use crate::{
    accounting::wallet::{Wallet, WalletFunds},
    persistance::main_transfers::{
        SendSource,
        tests::{send, withdrawal},
    },
};
use candid::{Nat, Principal};
use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;

#[tokio::test]
async fn a_lone_trader_send_schedules_wallet_recovery_without_refills() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap();
    let store = SqliteWalStore::new(path).unwrap();
    let owner = Principal::from_slice(&[1]);
    let ledger = Principal::from_slice(&[2]);
    let mut transfer = withdrawal("trader", owner, ledger);
    transfer.source = SendSource::Trader;
    transfer.prepared = Some(send(ledger, 29));
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_update::<Nat>()
        .once()
        .returning(|_, _, _| Ok(100u8.into()));
    let funds = WalletFunds::read(&store, &agent, Wallet::Trader(owner), ledger)
        .await
        .unwrap();
    store.prepare_wallet_withdrawal(&transfer, &funds).unwrap();
    let mut reader = None;
    let network = WithdrawalNetwork::test();
    for (check_wallet, expected) in [(false, LocalWork::Idle), (true, LocalWork::Wallet)] {
        let (history, work, payout_due) = local_history(path, &mut reader, vec![], check_wallet, network.clone())
            .await
            .unwrap();
        assert!(history.is_empty());
        assert_eq!(work, expected);
        assert!(!payout_due);
    }
    store.finish_wallet_withdrawal(&transfer.id).unwrap();
    let (_, work, _) = local_history(path, &mut reader, vec![], true, network).await.unwrap();
    assert_eq!(work, LocalWork::Idle);
}
