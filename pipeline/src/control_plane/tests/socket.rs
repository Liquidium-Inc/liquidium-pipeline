use super::*;

#[tokio::test]
async fn bind_removes_stale_socket_file() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);

    let stale = std_uds::UnixListener::bind(&path).expect("bind stale");
    drop(stale);
    assert!(path.exists(), "stale socket file should remain after drop");

    let listener = bind_control_listener(&path).expect("bind should remove stale socket");
    drop(listener);
    assert!(path.exists(), "socket should be present after successful bind");
}

#[tokio::test]
async fn bind_rejects_non_socket_path() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);

    fs::create_dir_all(&path).expect("create dir at socket path");

    let err = bind_control_listener(&path).expect_err("expected bind failure");
    assert!(err.to_string().contains("occupied"));
}

#[tokio::test]
async fn bind_rejects_active_socket_path() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let _active = std_uds::UnixListener::bind(&path).expect("bind active socket");

    let err = bind_control_listener(&path).expect_err("expected active-socket bind failure");
    let msg = err.to_string();
    assert!(
        msg.contains("already in use") || msg.contains("another daemon"),
        "unexpected error message: {msg}"
    );
}

