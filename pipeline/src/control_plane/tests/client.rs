use super::*;

#[tokio::test]
async fn client_maps_error_reply() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let listener = std_uds::UnixListener::bind(&path).expect("bind mock");

    let server = tokio::task::spawn_blocking(move || {
        let (mut stream, _) = listener.accept().expect("accept");
        let mut buf = [0_u8; 32];
        let _ = std::io::Read::read(&mut stream, &mut buf).expect("read");
        std::io::Write::write_all(&mut stream, b"err:mock failure\n").expect("write");
    });

    let err = send_control_command(&path, ControlCommand::Pause)
        .await
        .expect_err("expected error");
    assert_eq!(err, "err:mock failure");
    server.await.expect("join");
}

