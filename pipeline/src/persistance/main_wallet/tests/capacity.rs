use super::*;

fn approval(ledger: Principal) -> SignedUpdate {
    ic_agent::Agent::builder()
        .with_url("http://127.0.0.1:8000")
        .build()
        .unwrap()
        .update(&ledger, "icrc2_approve")
        .sign()
        .unwrap()
}

#[test]
fn a_possible_credit_cannot_consume_verified_free_funds() {
    let free = |raw: u8, credit: Option<u8>| {
        spendable(
            100u8.into(),
            &raw.into(),
            &0u8.into(),
            &0u8.into(),
            credit.map(Nat::from),
        )
    };
    assert_eq!(free(100, Some(60)), 100u8);
    assert_eq!(free(170, Some(60)), 110u8);
    assert_eq!(free(170, None), 100u8);
    assert_eq!(free(90, None), 90u8);
}

#[test]
fn reservations_survive_restart_and_stale_reads_cannot_restore_debits() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let open = || SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let store = open();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let revision = store.begin_main_read("test", owner, ledger).unwrap();
    let balance = Nat::from(100u8);
    store.finish_main_read(ledger, revision, &balance, Some(9)).unwrap();
    let stale = store.begin_main_read("test", owner, ledger).unwrap();
    store
        .reserve_fee(ledger, "first", &30u8.into(), &approval(ledger))
        .unwrap();
    assert_eq!(open().finish_main_read(ledger, stale, &balance, None).unwrap(), 70u8);
    assert!(
        store
            .reserve_fee(ledger, "too-large", &71u8.into(), &approval(ledger))
            .is_err()
    );
    store
        .reserve_fee(ledger, "second", &50u8.into(), &approval(ledger))
        .unwrap();
    store.finish_fee("second", true).unwrap();
    store.finish_fee("first", false).unwrap();
    store.finish_fee("first", false).unwrap();
    assert_eq!(open().main_preview(ledger, owner, &balance).unwrap(), 50u8);
}

#[test]
fn an_expired_approval_cannot_leak_a_fee_or_restore_it_before_a_fresh_read() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let open = || SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    let store = open();
    let ledger = Principal::from_slice(&[11]);
    let owner = Principal::from_slice(&[12]);
    let revision = store.begin_main_read("test", owner, ledger).unwrap();
    store.finish_main_read(ledger, revision, &100u8.into(), None).unwrap();
    let mut expired = approval(ledger);
    expired.ingress_expiry = 1;
    store
        .reserve_fee(ledger, "approval/expired", &20u8.into(), &expired)
        .unwrap();
    store
        .reserve_fee(ledger, "approval/live", &10u8.into(), &approval(ledger))
        .unwrap();
    let reopened = open();
    let revision = reopened.begin_main_read("test", owner, ledger).unwrap();
    assert_eq!(reopened.main_preview(ledger, owner, &100u8.into()).unwrap(), 70u8);
    assert_eq!(
        reopened.finish_main_read(ledger, revision, &80u8.into(), None).unwrap(),
        70u8
    );
    let revision = reopened.begin_main_read("test", owner, ledger).unwrap();
    assert_eq!(
        reopened
            .finish_main_read(ledger, revision, &100u8.into(), None)
            .unwrap(),
        90u8
    );
}

#[test]
fn a_read_only_quote_works_before_the_first_capacity_read() {
    let file = tempfile::NamedTempFile::new().unwrap();
    let path = file.path().to_str().unwrap();
    SqliteWalStore::new(path)
        .unwrap()
        .get_conn()
        .unwrap()
        .batch_execute("DROP TABLE main_capacity")
        .unwrap();
    let wal = SqliteWalStore::new_read_only_with_busy_timeout(path, 5000).unwrap();
    assert_eq!(
        wal.main_preview(Principal::anonymous(), Principal::anonymous(), &42u8.into())
            .unwrap(),
        42u8
    );
}
