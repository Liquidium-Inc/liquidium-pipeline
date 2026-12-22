use super::*;
use crate::{liquidation::supply_service::SupplyPhase, persistance::LiquidationIntentStore};
use liquidium_pipeline_core::account::model::ChainAccount;

pub(crate) fn send(ledger: Principal, amount: u32) -> PreparedSend {
    PreparedSend {
        sender: "icp".into(),
        identity: "time".into(),
        replay_safe: true,
        payload: serde_json::to_string(&IcpSend {
            ledger,
            to: ChainAccount::Icp(Principal::anonymous().into()),
            amount: amount.into(),
            fee: Some(1u8.into()),
            created_at_time_nanos: 1,
        })
        .unwrap(),
    }
}

pub(crate) fn withdrawal(id: &str, owner: Principal, ledger: Principal) -> WalletWithdrawal {
    WalletWithdrawal {
        source: Default::default(),
        id: id.into(),
        owner,
        ledger,
        lending: Principal::management_canister(),
        network: "test".into(),
        created_at: now_ts(),
        prepared: None,
        approval: None,
        balance_before: None,
        transfer_ingress: None,
    }
}

#[test]
fn journal_claims_survive_restart_and_new_chain_reads_include_topups() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let open = || SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let store = open();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let read = |raw: u8| WalletFunds::preview(&open(), owner, ledger, raw.into()).unwrap();
    let funds = read(100);
    let mut first = withdrawal("first", owner, ledger);
    first.prepared = Some(send(ledger, 29));
    store.prepare_wallet_withdrawal(&first, &funds).unwrap();
    assert_eq!(read(100).available(), 70u8);
    assert_eq!(read(150).available(), 120u8);
    assert_eq!(read(70).available(), 40u8);
    let mut second = withdrawal("second", owner, ledger);
    second.prepared = Some(send(ledger, 70));
    assert!(store.prepare_wallet_withdrawal(&second, &funds).is_err());
    store.finish_wallet_withdrawal(&first.id).unwrap();
    assert!(store.prepare_wallet_withdrawal(&second, &funds).is_err());
    assert_eq!(read(70).available(), 70u8);
    store.prepare_wallet_withdrawal(&second, &read(150)).unwrap();
    assert_eq!(read(150).available(), 79u8);
}

#[test]
fn a_deposit_reserves_its_saved_send_once_and_releases_at_crediting() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyRequest, SupplyWallet};
    use liquidium_pipeline_core::tokens::chain_token::ChainToken;
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let token = ChainToken::Icp {
        ledger,
        symbol: "X".into(),
        decimals: 8,
        fee: 1u8.into(),
    };
    let request = SupplyRequest {
        id: "deposit".into(),
        pool: Principal::from_slice(&[13]),
        amount: "all".into(),
        action: SupplyAction::Deposit {
            source: SupplyWallet::Main,
            asset: Some(token.asset_id()),
        },
    };
    let mut op = store
        .insert_supply_operation(request, owner, Principal::anonymous(), "test".into())
        .unwrap();
    op.token = Some(token);
    op.phase = SupplyPhase::Funding {
        prepared: send(ledger, 29),
        profile: owner,
        source_account: owner.into(),
    };
    let read = || WalletFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    assert!(store.save_supply_operation(&op).is_err());
    op.wallet_funds = Some(read());
    store.save_supply_operation(&op).unwrap();
    let mut saved = store.supply_operation("deposit").unwrap().unwrap();
    assert!(saved.wallet_funds.is_none());
    store.save_supply_operation(&saved).unwrap();
    assert_eq!(read().available(), 70u8);
    saved.phase = SupplyPhase::Crediting {
        profile: owner,
        transfer: "15".into(),
        subaccount: vec![0; 32],
    };
    store.save_supply_operation(&saved).unwrap();
    assert_eq!(read().available(), 100u8);
}

#[test]
fn a_completed_send_during_a_balance_read_invalidates_only_that_ledger() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let other = Principal::from_slice(&[13]);
    let snapshot = |ledger| WalletFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    let initial = snapshot(ledger);
    let unaffected = snapshot(other);
    let mut op = withdrawal("during", owner, ledger);
    op.prepared = Some(send(ledger, 59));
    store.prepare_wallet_withdrawal(&op, &initial).unwrap();
    store.finish_wallet_withdrawal(&op.id).unwrap();
    assert!(
        initial
            .check(
                Wallet::Main(owner),
                ledger,
                &store.main_obligations(owner, ledger).unwrap(),
                &100u8.into()
            )
            .is_err()
    );
    unaffected
        .check(
            Wallet::Main(owner),
            other,
            &store.main_obligations(owner, other).unwrap(),
            &100u8.into(),
        )
        .unwrap();
}

#[tokio::test]
async fn main_requests_stay_out_of_liquidation_recovery() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let funds = WalletFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    let mut op = withdrawal("send", owner, ledger);
    op.prepared = Some(send(ledger, 29));
    store.prepare_wallet_withdrawal(&op, &funds).unwrap();
    let agent = ic_agent::Agent::builder()
        .with_url("http://127.0.0.1:4943")
        .build()
        .unwrap();
    let signed = agent.update(&ledger, "icrc1_transfer").sign().unwrap();
    let track = || store.track_transfer(&op.id, &signed, TransferJournal::WalletSend);
    assert_eq!(track().unwrap(), None);
    assert_eq!(track().unwrap(), Some(signed.request_id));
    let mut approval = withdrawal("fee", owner, ledger);
    approval.approval = Some(Approval {
        id: signed.request_id,
        expires_ns: signed.ingress_expiry,
        fee: 2u8.into(),
    });
    store.prepare_wallet_withdrawal(&approval, &funds).unwrap();
    assert_eq!(store.recover_submitting_as_ambiguous("restart").await.unwrap(), 0);
    assert!(store.pending_debts().unwrap().is_empty());
    assert!(store.get_intent(&op.id).await.unwrap().is_none());
    assert!(store.list_ambiguous().await.unwrap().is_empty());
    assert!(store.list_ambiguous_supply().await.unwrap().is_empty());
    assert_eq!(
        WalletFunds::preview(&store, owner, ledger, 100u8.into())
            .unwrap()
            .available(),
        68u8
    );
    store.finish_wallet_withdrawal(&op.id).unwrap();
    assert!(track().is_err());
    assert_eq!(store.pending_wallet_withdrawals().unwrap().len(), 1);
    assert_eq!(
        WalletFunds::preview(&store, owner, ledger, 100u8.into())
            .unwrap()
            .available(),
        98u8
    );
}

#[test]
fn an_expired_approval_invalidates_earlier_reads_and_only_holds_its_fee() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let mut op = withdrawal("approval/test", owner, ledger);
    let read = |raw: u8| WalletFunds::preview(&store, owner, ledger, raw.into()).unwrap();
    let approval = Approval {
        id: ic_agent::RequestId::new(&[4; 32]),
        expires_ns: 1_000_000_000_000,
        fee: 10u8.into(),
    };
    assert!(!approval.expired(1_000));
    assert!(approval.expired(1_121));
    op.approval = Some(approval);
    store.prepare_wallet_withdrawal(&op, &read(100)).unwrap();
    let before = read(100);
    assert_eq!(before.available(), 90u8);
    store.finish_wallet_withdrawal(&op.id).unwrap();
    let mut next = withdrawal("next", owner, ledger);
    next.prepared = Some(send(ledger, 49));
    assert!(store.prepare_wallet_withdrawal(&next, &before).is_err());
    assert_eq!(read(90).available(), 90u8);
}

#[test]
fn mismatched_trader_sends_are_never_replayed_or_charged_to_main() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let mut op = withdrawal("trader", owner, ledger);
    op.source = SendSource::Trader;
    op.prepared = Some(send(Principal::from_slice(&[13]), 29));
    let mismatched = serde_json::to_string(&op).unwrap();
    for saved in [
        mismatched,
        r#"{"source":"Trader"}"#.into(),
        r#"{"source":"Trader","ledger":"invalid"}"#.into(),
    ] {
        diesel::sql_query(
            "INSERT OR REPLACE INTO liquidation_intents
            (intent_id, status, request_json, created_at, updated_at) VALUES ('trader', ?, ?, 0, 0)",
        )
        .bind::<Integer, _>(Status::WalletPending as i32)
        .bind::<Text, _>(saved)
        .execute(&mut store.get_conn().unwrap())
        .unwrap();
        assert!(store.pending_wallet_withdrawals().unwrap().is_empty());
        assert!(store.obligations(Wallet::Trader(owner), ledger).is_err());
        assert!(store.ensure_trader_idle().is_err());
        assert!(store.main_obligations(owner, ledger).unwrap().debits.is_empty());
        assert!(store.prepared_wallet_withdrawal("trader").is_err());
    }
    op.id = "different".into();
    op.prepared = Some(send(ledger, 29));
    diesel::sql_query("UPDATE liquidation_intents SET request_json = ? WHERE intent_id = 'trader'")
        .bind::<Text, _>(serde_json::to_string(&op).unwrap())
        .execute(&mut store.get_conn().unwrap())
        .unwrap();
    assert!(store.prepared_wallet_withdrawal("trader").is_err());
    assert!(store.pending_wallet_withdrawals().unwrap().is_empty());
}

#[test]
fn broken_main_history_does_not_hide_other_withdrawals_or_release_uncertain_funds() {
    use diesel::connection::SimpleConnection;
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let owner = Principal::from_slice(&[12]);
    let read = |ledger| WalletFunds::preview(&store, owner, ledger, 100u8.into());
    for (id, number) in [("done", 10), ("broken", 11), ("healthy", 13)] {
        let ledger = Principal::from_slice(&[number]);
        let mut op = withdrawal(id, owner, ledger);
        op.prepared = Some(send(ledger, 29));
        store.prepare_wallet_withdrawal(&op, &read(ledger).unwrap()).unwrap();
    }
    store.finish_wallet_withdrawal("done").unwrap();
    store
        .get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_intents SET request_json = '{' WHERE intent_id = 'done'")
        .unwrap();
    assert_eq!(read(Principal::from_slice(&[13])).unwrap().available(), 70u8);
    store
        .get_conn()
        .unwrap()
        .batch_execute("UPDATE liquidation_intents SET request_json = '{' WHERE intent_id = 'broken'")
        .unwrap();
    for malformed in ["{}", r#"{"ledger":[]}"#, r#"{"ledger":"invalid"}"#] {
        store
            .get_conn()
            .unwrap()
            .batch_execute(&format!(
                "UPDATE liquidation_intents SET request_json = '{malformed}' WHERE intent_id = 'broken'"
            ))
            .unwrap();
        assert!(read(Principal::from_slice(&[11])).is_err());
    }
    assert!(read(Principal::from_slice(&[11])).is_err());
    let pending = store.pending_wallet_withdrawals().unwrap();
    assert_eq!(pending.len(), 1);
    assert_eq!(pending[0].id, "healthy");
}
