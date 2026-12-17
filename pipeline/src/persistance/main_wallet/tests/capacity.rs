use super::*;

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
    store.reserve_fee(ledger, "first", &30u8.into()).unwrap();
    assert_eq!(open().finish_main_read(ledger, stale, &balance, None).unwrap(), 70u8);
    assert!(store.reserve_fee(ledger, "too-large", &71u8.into()).is_err());
    store.reserve_fee(ledger, "second", &50u8.into()).unwrap();
    store.finish_fee("second", true).unwrap();
    store.finish_fee("first", false).unwrap();
    store.finish_fee("first", false).unwrap();
    assert_eq!(open().main_preview(ledger, owner, &balance).unwrap(), 50u8);
}
