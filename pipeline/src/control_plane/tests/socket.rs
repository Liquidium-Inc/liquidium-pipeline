use std::os::unix::fs::{PermissionsExt, symlink};

use super::*;

#[tokio::test]
async fn bind_preserves_operator_directory_and_sets_socket_mode() {
    let tmp = TempDir::new().unwrap();
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o750)).unwrap();
    let _listener = bind_control_listener(&path).unwrap();
    assert_eq!(fs::metadata(tmp.path()).unwrap().permissions().mode() & 0o777, 0o750);
    assert_eq!(fs::metadata(path).unwrap().permissions().mode() & 0o777, 0o660);
    let nested = tmp.path().join("new");
    let _nested_listener = bind_control_listener(&nested.join("ctl.sock")).unwrap();
    assert_eq!(fs::metadata(nested).unwrap().permissions().mode() & 0o777, 0o770);
}

#[tokio::test]
async fn bind_refuses_dangling_socket_symlinks_and_unsafe_directories() {
    let tmp = TempDir::new().unwrap();
    let path = sock_path(&tmp);
    symlink(tmp.path().join("missing"), &path).unwrap();
    assert!(bind_control_listener(&path).is_err());
    assert!(path.is_symlink());

    let alias = tmp.path().join("alias");
    symlink(tmp.path(), &alias).unwrap();
    assert!(bind_control_listener(&alias.join("other.sock")).is_err());
    assert!(bind_control_listener(&alias.join("new/other.sock")).is_err());
    assert!(!tmp.path().join("new").exists());
    fs::set_permissions(tmp.path(), fs::Permissions::from_mode(0o777)).unwrap();
    assert!(bind_control_listener(&tmp.path().join("other.sock")).is_err());
    assert_eq!(fs::metadata(tmp.path()).unwrap().permissions().mode() & 0o777, 0o777);
}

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

