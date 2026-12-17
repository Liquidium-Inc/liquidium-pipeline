use super::*;
use diesel::{Connection, connection::SimpleConnection};

#[test]
fn a_duplicate_id_keeps_the_saved_transfer_and_a_different_request_is_refused() {
    let (_file, wal) = journal();
    let request = request();
    let mut op = save_new(&wal, request.clone());
    op.phase = SupplyPhase::Funding {
        prepared: prepared(),
        profile: pool(),
        source_account: Principal::from_slice(&[3]).into(),
    };
    wal.save_supply_operation(&op).unwrap();
    // Returns the saved transfer instead of creating a replacement for a repeated request.
    let repeated = save_new(&wal, request.clone());
    assert!(matches!(repeated.phase, SupplyPhase::Funding { ref prepared, .. } if prepared.identity == "12345"));
    let mut changed = request;
    changed.amount = "2".into();
    assert!(
        wal.insert_supply_operation(changed, op.owner, op.lending_canister, op.ic_url)
            .is_err()
    );
}

#[test]
fn a_restart_keeps_an_unknown_withdrawal_active_and_preserves_its_expiry() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let mut op = save_new(&wal, request());
    op.phase = SupplyPhase::Withdrawing {
        profile: pool(),
        amount: Nat::from(100u64),
        expiry: 123456,
        after_index: 42,
    };
    wal.save_supply_operation(&op).unwrap();
    // Reopens from disk to prove the saved intent survives a daemon restart.
    drop(wal);
    let reopened = SqliteWalStore::new(path).unwrap();
    let operations = reopened.active_supply_operations().unwrap();
    assert_eq!(operations.len(), 1);
    assert!(matches!(
        operations[0].phase,
        SupplyPhase::Withdrawing {
            expiry: 123456,
            after_index: 42,
            ..
        }
    ));
    assert!(reopened.supply_pool_busy(pool()).unwrap());
    assert!(!reopened.supply_pool_busy(Principal::from_slice(&[99])).unwrap());
}

#[test]
fn a_step_timeout_recovers_the_phase_written_before_the_send_and_parks_when_due() {
    let (_file, wal) = journal();
    let mut operation = save_new(&wal, request());
    operation.phase = funding();
    wal.save_supply_operation(&operation).unwrap();
    let recovered = super::super::reload_timed_out_operation(&wal, &operation.request.id).unwrap();
    assert!(matches!(recovered.phase, SupplyPhase::Funding { .. }));
    operation.created_at -= super::super::OPERATION_REVIEW_SECS + 1;
    wal.save_supply_operation(&operation).unwrap();
    let recovered = super::super::reload_timed_out_operation(&wal, &operation.request.id).unwrap();
    assert!(matches!(
        recovered.phase,
        SupplyPhase::NeedsReview { previous, .. }
            if matches!(&*previous, SupplyPhase::Funding { prepared, .. } if prepared.identity == "12345")
    ));
}

#[test]
fn parking_keeps_the_pool_reserved_and_completion_releases_it() {
    let (_file, wal) = journal();
    let mut op = save_new(&wal, request());
    op.phase = SupplyPhase::AwaitingPayout {
        amount: Nat::from(100u8),
        outflow_id: "withdraw_7".into(),
        after_index: 10,
    };
    op.park("ledger unreachable");
    wal.save_supply_operation(&op).unwrap();
    assert!(wal.supply_pool_busy(pool()).unwrap());
    assert!(
        matches!(wal.supply_operation(&op.request.id).unwrap().unwrap().phase, SupplyPhase::NeedsReview { previous, .. } if matches!(*previous, SupplyPhase::AwaitingPayout { .. }))
    );
    op.phase = SupplyPhase::Completed {
        receipt: "withdraw_7".into(),
    };
    wal.save_supply_operation(&op).unwrap();
    assert!(!wal.supply_pool_busy(pool()).unwrap());
    assert_eq!(wal.recent_supply_operations().unwrap().len(), 1);
}

#[test]
fn read_only_clients_cannot_create_or_update_operations() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    let op = save_new(&wal, request());
    let reader = SqliteWalStore::new_read_only_with_busy_timeout(path, 1000).unwrap();
    assert_eq!(reader.recent_supply_operations().unwrap().len(), 1);
    assert!(reader.save_supply_operation(&op).is_err());
    assert!(
        reader
            .insert_supply_operation(request(), op.owner, op.lending_canister, op.ic_url)
            .is_err()
    );
}

#[test]
fn unfinished_operations_stay_visible_after_the_recent_history_window() {
    let (_file, wal) = journal();
    let unfinished = save_new(&wal, request());
    for _ in 0..25 {
        let mut next = request();
        next.pool = Principal::from_slice(&[99]);
        let mut completed = save_new(&wal, next);
        completed.phase = SupplyPhase::Completed {
            receipt: "confirmed".into(),
        };
        wal.save_supply_operation(&completed).unwrap();
    }
    let visible = wal.recent_supply_operations().unwrap();
    assert_eq!(visible.len(), 21);
    assert!(
        visible
            .iter()
            .any(|op| op.request.id == unfinished.request.id && op.active())
    );
}

#[test]
fn a_pool_accepts_a_second_request_only_after_the_first_operation_is_terminal() {
    let (_file, wal) = journal();
    let mut first = save_new(&wal, request());
    let second = request();

    // Checks the database constraint directly instead of relying on the command's busy check.
    assert!(
        wal.insert_supply_operation(
            second.clone(),
            first.owner,
            first.lending_canister,
            first.ic_url.clone(),
        )
        .is_err()
    );
    assert_eq!(wal.active_supply_operations().unwrap().len(), 1);

    first.phase = SupplyPhase::Completed {
        receipt: "confirmed".into(),
    };
    wal.save_supply_operation(&first).unwrap();
    let saved = save_new(&wal, second.clone());
    assert_eq!(saved.request, second);
    assert_eq!(wal.active_supply_operations().unwrap().len(), 1);
}

#[test]
fn a_read_only_old_database_has_empty_supply_history_until_local_initialization() {
    let (file, wal) = journal();
    let path = file.path().to_str().unwrap();
    drop(wal);
    let mut connection = diesel::SqliteConnection::establish(path).unwrap();
    connection.batch_execute("DROP TABLE supply_operations").unwrap();
    drop(connection);
    let read_only = SqliteWalStore::new_read_only_with_busy_timeout(path, 1000).unwrap();
    assert!(read_only.recent_supply_operations().unwrap().is_empty());
    drop(read_only);
    let writable = SqliteWalStore::new(path).unwrap();
    let operation = save_new(&writable, request());
    assert_eq!(
        writable.recent_supply_operations().unwrap()[0].request.id,
        operation.request.id
    );
}
