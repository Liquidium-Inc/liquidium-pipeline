use super::*;
use liquidium_pipeline_connectors::{
    backend::ledger_history_backend::MockLedgerHistoryBackend, pipeline_agent::MockPipelineAgent,
};

fn withdrawal() -> WalletWithdrawal {
    WalletWithdrawal {
        source: Default::default(),
        id: "expired".into(),
        owner: Principal::from_slice(&[1]),
        ledger: Principal::from_slice(&[2]),
        lending: Principal::from_slice(&[3]),
        network: "test".into(),
        created_at: 1000,
        prepared: None,
        balance_before: Some(100u8.into()),
        approval: None,
        transfer_ingress: None,
    }
}

fn send() -> IcpSend {
    IcpSend {
        ledger: withdrawal().ledger,
        to: ChainAccount::Icp(Principal::from_slice(&[4]).into()),
        amount: 29u8.into(),
        fee: Some(1u8.into()),
        created_at_time_nanos: 1000 * 1_000_000_000,
    }
}

fn incoming(owner: Principal) -> LedgerTransfer {
    LedgerTransfer {
        index: 22,
        amount: 30u8.into(),
        from: LedgerParty::Account(Principal::anonymous().into()),
        to: LedgerParty::Account(owner.into()),
        memo: None,
        timestamp_nanos: Some(1001 * 1_000_000_000),
    }
}

#[test]
fn the_replay_cutoff_is_too_early_to_prove_absence() {
    assert!(!transfer_expired(&send(), 1000 + 3601));
    assert!(!transfer_expired(&send(), 1000 + 86_520));
    assert!(transfer_expired(&send(), 1000 + 86_521));
}

#[tokio::test]
async fn only_an_unchanged_unmasked_balance_releases_the_send() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let saved = withdrawal();
    for (balance, credit, changed) in [
        (100u8, false, false),
        (70, false, false),
        (100, true, false),
        (100, false, true),
    ] {
        let mut agent = MockPipelineAgent::new();
        let other = store.clone();
        let ledger = saved.ledger;
        agent
            .expect_call_update::<Nat>()
            .once()
            .return_once(move |target, method, _| {
                assert_eq!((*target, method), (ledger, "icrc1_balance_of"));
                if changed {
                    let mut op = withdrawal();
                    op.id = "other".into();
                    op.approval = Some(crate::persistance::main_transfers::Approval {
                        id: ic_agent::RequestId::new(&[1; 32]),
                        expires_ns: 1,
                        fee: 1u8.into(),
                    });
                    let funds = crate::accounting::wallet::WalletFunds::preview(&other, op.owner, ledger, 100u8.into())
                        .unwrap();
                    other.prepare_wallet_withdrawal(&op, &funds).unwrap();
                }
                Ok(balance.into())
            });
        let mut history = MockLedgerHistoryBackend::new();
        history
            .expect_verified_transfers_since()
            .times(usize::from(balance == 100))
            .returning(move |_, account, _| Ok(if credit { vec![incoming(account.owner)] } else { vec![] }));
        assert_eq!(
            unchanged_balance(&agent, &history, &store, &saved, &send())
                .await
                .unwrap(),
            balance == 100 && !credit && !changed
        );
    }
}

#[tokio::test]
async fn a_live_transfer_never_uses_the_balance_fallback() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let mut pending = send();
    pending.created_at_time_nanos = now_ts() as u64 * 1_000_000_000;
    assert!(
        !unchanged_balance(
            &MockPipelineAgent::new(),
            &MockLedgerHistoryBackend::new(),
            &store,
            &withdrawal(),
            &pending,
        )
        .await
        .unwrap()
    );
}

#[tokio::test]
async fn an_incomplete_replicated_window_cannot_release_a_main_debit() {
    let op = withdrawal();
    let send = send();
    let mut tx = incoming(op.owner);
    tx.timestamp_nanos = Some(send.created_at_time_nanos + LEDGER_EXPIRY_NANOS + 1);
    let after_expiry = AccountEntry {
        index: tx.index,
        timestamp_nanos: tx.timestamp_nanos,
        created_at: None,
        transfer: Some((tx, None)),
        other: None,
    };
    let page = |before| {
        std::future::ready(match before {
            None => Ok(vec![after_expiry.clone()]),
            Some(22) => Err("replicated page unavailable".into()),
            _ => panic!("unexpected cursor"),
        })
    };
    assert!(transfer_evidence(page, op.owner.into(), &send).await.is_err());
}

#[tokio::test]
async fn a_later_mint_does_not_hide_a_landed_withdrawal() {
    use liquidium_pipeline_connectors::backend::ledger_history_backend::{AccountEntry, OtherMovement};
    let op = withdrawal();
    let send = send();
    let mut tx = incoming(op.owner);
    tx.from = LedgerParty::Account(op.owner.into());
    let ChainAccount::Icp(to) = &send.to else {
        unreachable!()
    };
    tx.to = LedgerParty::Account(*to);
    tx.amount = send.amount.clone();
    let mint = AccountEntry {
        index: 23,
        timestamp_nanos: None,
        created_at: None,
        transfer: None,
        other: Some(OtherMovement::Credit(LedgerParty::Account(op.owner.into()), 1u8.into())),
    };
    let landed = AccountEntry {
        index: 22,
        timestamp_nanos: tx.timestamp_nanos,
        created_at: Some(send.created_at_time_nanos),
        transfer: Some((tx, None)),
        other: None,
    };
    let history = |before: Option<u64>| {
        assert!(before.is_none());
        std::future::ready(Ok(vec![mint.clone(), landed.clone()]))
    };
    assert!(matches!(
        transfer_evidence(&history, op.owner.into(), &send).await.unwrap(),
        Some(MainWithdrawalResolution::Landed { block: 22 })
    ));
}
