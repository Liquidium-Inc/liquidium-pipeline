use super::*;
use crate::{liquidation::supply_service::SupplyPhase, persistance::LiquidationIntentStore};
use liquidium_pipeline_core::account::model::ChainAccount;

pub(in crate::persistance) fn send(ledger: Principal, amount: u32) -> PreparedSend {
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

pub(in crate::persistance) fn withdrawal(id: &str, owner: Principal, ledger: Principal) -> MainWithdrawal {
    MainWithdrawal {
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
    let read = |raw: u8| MainFunds::preview(&open(), owner, ledger, raw.into()).unwrap();
    let funds = read(100);
    let mut first = withdrawal("first", owner, ledger);
    first.prepared = Some(send(ledger, 29));
    store.prepare_main_withdrawal(&first, &funds).unwrap();
    assert_eq!(read(100).available(), 70u8);
    assert_eq!(read(150).available(), 120u8);
    assert_eq!(read(70).available(), 40u8);
    let mut second = withdrawal("second", owner, ledger);
    second.prepared = Some(send(ledger, 70));
    assert!(store.prepare_main_withdrawal(&second, &funds).is_err());
    store.finish_main_withdrawal(&first.id).unwrap();
    assert!(store.prepare_main_withdrawal(&second, &funds).is_err());
    assert_eq!(read(70).available(), 70u8);
    store.prepare_main_withdrawal(&second, &read(150)).unwrap();
    assert_eq!(read(150).available(), 79u8);
}

#[test]
fn recorded_topup_never_adds_money_to_the_chain_balance() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    for _ in 0..2 {
        store.record_topup(ledger, 15, &75u8.into()).unwrap();
        assert!(store.verified_topup(ledger, 15, &75u8.into()).unwrap());
        assert_eq!(
            MainFunds::preview(&store, owner, ledger, 20u8.into())
                .unwrap()
                .available(),
            20u8
        );
    }
}

#[test]
fn a_deposit_reserves_its_saved_send_once_and_releases_at_crediting() {
    use crate::liquidation::supply_service::{SupplyAction, SupplyRequest, SupplyWallet};
    use liquidium_pipeline_core::tokens::chain_token::ChainToken;
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let request = SupplyRequest {
        id: "deposit".into(),
        pool: Principal::from_slice(&[13]),
        amount: "all".into(),
        action: SupplyAction::Deposit {
            source: SupplyWallet::Main,
        },
    };
    let mut op = store
        .insert_supply_operation(request, owner, Principal::anonymous(), "test".into())
        .unwrap();
    op.token = Some(ChainToken::Icp {
        ledger,
        symbol: "X".into(),
        decimals: 8,
        fee: 1u8.into(),
    });
    op.phase = SupplyPhase::Funding {
        prepared: send(ledger, 29),
        profile: owner,
        source_account: owner.into(),
    };
    let read = || MainFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    assert!(store.save_supply_operation(&op).is_err());
    op.main_funds = Some(read());
    store.save_supply_operation(&op).unwrap();
    let mut saved = store.supply_operation("deposit").unwrap().unwrap();
    assert!(saved.main_funds.is_none());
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
    let snapshot = |ledger| MainFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    let initial = snapshot(ledger);
    let unaffected = snapshot(other);
    let mut op = withdrawal("during", owner, ledger);
    op.prepared = Some(send(ledger, 59));
    store.prepare_main_withdrawal(&op, &initial).unwrap();
    store.finish_main_withdrawal(&op.id).unwrap();
    assert!(
        initial
            .check(
                owner,
                ledger,
                &store.main_obligations(owner, ledger).unwrap(),
                Spend::Free,
                &100u8.into()
            )
            .is_err()
    );
    unaffected
        .check(
            owner,
            other,
            &store.main_obligations(owner, other).unwrap(),
            Spend::Free,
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
    let funds = MainFunds::preview(&store, owner, ledger, 100u8.into()).unwrap();
    let mut op = withdrawal("send", owner, ledger);
    op.prepared = Some(send(ledger, 29));
    store.prepare_main_withdrawal(&op, &funds).unwrap();
    let agent = ic_agent::Agent::builder()
        .with_url("http://127.0.0.1:4943")
        .build()
        .unwrap();
    let signed = agent.update(&ledger, "icrc1_transfer").sign().unwrap();
    let track = || store.track_transfer(&op.id, &signed, TransferJournal::MainSend);
    assert_eq!(track().unwrap(), None);
    assert_eq!(track().unwrap(), Some(signed.request_id));
    let mut approval = withdrawal("fee", owner, ledger);
    approval.approval = Some(Approval {
        id: signed.request_id,
        expires_ns: signed.ingress_expiry,
        fee: 2u8.into(),
    });
    store.prepare_main_withdrawal(&approval, &funds).unwrap();
    store.record_topup(ledger, 9, &15u8.into()).unwrap();
    assert!(store.record_topup(ledger, 9, &16u8.into()).is_err());
    assert_eq!(store.recover_submitting_as_ambiguous("restart").await.unwrap(), 0);
    assert!(store.pending_debts().unwrap().is_empty());
    assert!(store.get_intent(&op.id).await.unwrap().is_none());
    assert!(store.list_ambiguous().await.unwrap().is_empty());
    assert!(store.list_ambiguous_supply().await.unwrap().is_empty());
    assert_eq!(
        MainFunds::preview(&store, owner, ledger, 100u8.into())
            .unwrap()
            .available(),
        68u8
    );
    store.finish_main_withdrawal(&op.id).unwrap();
    assert!(track().is_err());
    assert_eq!(store.pending_main_withdrawals().unwrap().len(), 1);
    assert_eq!(
        MainFunds::preview(&store, owner, ledger, 100u8.into())
            .unwrap()
            .available(),
        98u8
    );
    assert!(store.finish_main_withdrawal(&format!("topup/{ledger}/9")).is_err());
}

#[test]
fn an_expired_approval_invalidates_earlier_reads_and_only_holds_its_fee() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let mut op = withdrawal("approval/test", owner, ledger);
    let read = |raw: u8| MainFunds::preview(&store, owner, ledger, raw.into()).unwrap();
    let approval = Approval {
        id: ic_agent::RequestId::new(&[4; 32]),
        expires_ns: 1_000_000_000_000,
        fee: 10u8.into(),
    };
    assert!(!approval.expired(1_000));
    assert!(approval.expired(1_121));
    op.approval = Some(approval);
    store.prepare_main_withdrawal(&op, &read(100)).unwrap();
    let before = read(100);
    assert_eq!(before.available(), 90u8);
    store.finish_main_withdrawal(&op.id).unwrap();
    let mut next = withdrawal("next", owner, ledger);
    next.prepared = Some(send(ledger, 49));
    assert!(store.prepare_main_withdrawal(&next, &before).is_err());
    assert_eq!(read(90).available(), 90u8);
}
