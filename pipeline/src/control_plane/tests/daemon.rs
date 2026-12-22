use super::*;

#[test]
fn intake_database_lock_rejects_a_second_holder_and_releases_on_drop() {
    let tmp = TempDir::new().expect("tmp");
    let db_path = tmp.path().join("liquidations.db");

    let first = acquire_db_lock(&db_path).expect("first daemon lock");
    assert_eq!(
        first.path(),
        tmp.path()
            .canonicalize()
            .expect("canonical temp directory")
            .join("liquidations.db.daemon.lock")
    );

    let error = acquire_db_lock(&db_path).expect_err("second daemon must be rejected");
    assert!(
        error.to_string().contains("another liquidation daemon"),
        "unexpected error: {error:#}"
    );

    drop(first);
    acquire_db_lock(&db_path).expect("lock should be released when daemon exits");
}

#[cfg(unix)]
#[test]
fn intake_database_lock_canonicalizes_symlink_aliases() {
    use std::os::unix::fs::symlink;

    let tmp = TempDir::new().expect("tmp");
    let db_path = tmp.path().join("liquidations.db");
    let db_alias = tmp.path().join("liquidations-alias.db");
    fs::write(&db_path, b"").expect("create intake database");
    symlink(&db_path, &db_alias).expect("create intake database alias");

    let _first = acquire_db_lock(&db_path).expect("first daemon lock");
    let error = acquire_db_lock(&db_alias).expect_err("canonical alias must share the same lock");

    assert!(
        error.to_string().contains("another liquidation daemon"),
        "unexpected error: {error:#}"
    );
}

#[tokio::test]
async fn same_database_is_rejected_even_with_a_different_socket() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let db_path = tmp.path().join("liquidations.db");
    let first_socket = tmp.path().join("first.sock");
    let second_socket = tmp.path().join("second.sock");

    let _first = acquire_daemon_instance(&db_path, &first_socket).expect("first daemon");
    let error = acquire_daemon_instance(&db_path, &second_socket).expect_err("second daemon must be rejected");

    assert!(
        error.to_string().contains("another liquidation daemon"),
        "unexpected error: {error:#}"
    );
    assert!(
        !second_socket.exists(),
        "rejected daemon must not bind its alternate socket"
    );
}

#[test]
fn a_standalone_supply_lease_and_a_daemon_cannot_own_the_database_together() {
    let directory = TempDir::new().unwrap();
    let database = directory.path().join("wal.db");
    let local = crate::control_plane::try_acquire_db_lock(&database).unwrap().unwrap();
    assert!(crate::control_plane::try_acquire_db_lock(&database).unwrap().is_none());
    assert!(acquire_db_lock(&database).is_err());
    drop(local);
    let daemon = acquire_db_lock(&database).unwrap();
    assert!(crate::control_plane::try_acquire_db_lock(&database).unwrap().is_none());
    drop(daemon);
    assert!(crate::control_plane::try_acquire_db_lock(&database).unwrap().is_some());
}
