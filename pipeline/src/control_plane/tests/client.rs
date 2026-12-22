use super::*;

#[test]
fn a_private_supply_lock_routes_to_the_daemon_and_other_io_errors_surface() {
    use crate::control_plane::client::{SupplyRoute, supply_lease_or_daemon};
    use std::io::{Error, ErrorKind};

    let denied = anyhow::Error::new(Error::from(ErrorKind::PermissionDenied)).context("open daemon lock");
    assert!(matches!(supply_lease_or_daemon(Err(denied)), Ok(SupplyRoute::Daemon)));
    let invalid = anyhow::Error::new(Error::from(ErrorKind::InvalidInput));
    assert!(supply_lease_or_daemon(Err(invalid)).is_err());
}

#[tokio::test]
async fn a_busy_local_lease_stays_standalone_after_the_other_client_finishes() {
    use crate::control_plane::client::{SupplyRoute, supply_route};

    let tmp = TempDir::new().unwrap();
    let socket = sock_path(&tmp);
    let db = tmp.path().join("wal.db");
    let lease = crate::control_plane::try_acquire_db_lock(&db).unwrap().unwrap();
    let route = supply_route(&socket, &db).await.unwrap();
    assert!(matches!(route, SupplyRoute::LocalBusy));
    assert!(matches!(route.local_lease(&socket), Err(SupplyError::AtCapacity)));
    assert!(matches!(
        SupplyRoute::Daemon.local_lease(&socket),
        Err(SupplyError::Unavailable(_))
    ));
    drop(lease);
    assert!(matches!(
        supply_route(&socket, &db).await,
        Ok(SupplyRoute::Standalone(_))
    ));
}

#[test]
fn timeout_command_uses_the_selected_socket() {
    use crate::control_plane::{client::submit_timeout, default_sock_path};

    let default = submit_timeout("saved", &default_sock_path());
    assert!(default.ends_with("liquidator supply-reconcile saved"));
    let custom = submit_timeout("saved", std::path::Path::new("/tmp/operator's bot/$ctl.sock"));
    assert!(custom.ends_with("liquidator supply-reconcile --sock-path='/tmp/operator'\\''s bot/$ctl.sock' saved"));
}

#[tokio::test(start_paused = true)]
async fn a_lost_submit_reply_points_to_the_original_operation() {
    use crate::control_plane::client::run_supply_command;
    use crate::liquidation::supply_service::{SupplyAction, SupplyRequest};
    use candid::Principal;

    let tmp = TempDir::new().unwrap();
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let _silent_daemon = tokio::net::UnixListener::bind(&path).unwrap();
    let id = uuid::Uuid::new_v4().to_string();
    let command = SupplyCommand::Submit {
        request: SupplyRequest {
            id: id.clone(),
            pool: Principal::from_slice(&[1]),
            action: SupplyAction::Withdraw,
            amount: "10".into(),
        },
        owner: Principal::from_slice(&[2]),
        lending_canister: Principal::from_slice(&[3]),
        ic_url: "http://localhost:8000".into(),
    };
    let reply = run_supply_command(&path, None, command, async { panic!("unexpected local submit") }).await;
    let command = format!("liquidator supply-reconcile --sock-path='{}' {id}", path.display());
    assert!(matches!(reply, Err(SupplyError::Unavailable(message)) if message.ends_with(&command)));
}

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

#[tokio::test]
async fn supply_route_prefers_the_socket_to_an_unowned_local_journal() {
    use crate::control_plane::client::{SupplyRoute, run_supply_command, supply_route};

    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    let db_dir = tmp.path().join("different-home");
    let db_path = db_dir.join("wal.db");
    let listener = tokio::net::UnixListener::bind(&path).expect("bind mock");
    let server = tokio::spawn(async move {
        let (stream, _) = listener.accept().await.expect("accept");
        let (reader, mut writer) = stream.into_split();
        let mut line = String::new();
        BufReader::new(reader).read_line(&mut line).await.expect("read");
        assert!(line.starts_with(SUPPLY_PREFIX));
        let reply = serde_json::to_vec(&Err::<SupplyOperation, _>(SupplyError::NotFound)).unwrap();
        writer.write_all(&reply).await.expect("write");
    });

    let reply = run_supply_command(&path, None, SupplyCommand::Status { id: "saved".into() }, async {
        panic!("daemon commands must not load local credentials")
    })
    .await;
    assert!(matches!(reply, Err(SupplyError::NotFound)));
    assert!(!db_dir.exists());
    server.await.unwrap();

    let retry = run_supply_command(
        &path,
        Some(SupplyBackend::Daemon),
        SupplyCommand::Status { id: "saved".into() },
        async { panic!("a lost daemon must never open a second journal") },
    )
    .await;
    assert!(matches!(retry, Err(SupplyError::Unavailable(_))));
    assert!(!db_dir.exists());

    assert!(matches!(
        supply_route(&path, &db_path).await.unwrap(),
        SupplyRoute::Standalone(_)
    ));
}

#[tokio::test]
async fn supply_history_gets_daemon_completions_through_the_socket_in_bounded_batches() {
    let tmp = TempDir::new().expect("tmp");
    if skip_if_uds_unsupported(&tmp) {
        return;
    }
    let path = sock_path(&tmp);
    assert!(daemon_supply_history(&path, &[]).await.unwrap().is_none());

    let listener = tokio::net::UnixListener::bind(&path).unwrap();
    let console = Arc::new(RecordingConsole::default());
    let server = tokio::spawn({
        let console = console.clone();
        async move {
            for _ in 0..2 {
                let (stream, _) = listener.accept().await.unwrap();
                handle_client(
                    stream,
                    Arc::new(AtomicBool::new(false)),
                    None,
                    Some(console.clone()),
                    operator_slots(),
                )
                .await
                .unwrap();
            }
        }
    });
    let tracked: Vec<_> = (0..25).map(|_| uuid::Uuid::new_v4().to_string()).collect();
    let history = daemon_supply_history(&path, &tracked).await.unwrap().unwrap();
    server.await.unwrap();
    assert_eq!(*console.supply_history_ids.lock().unwrap(), tracked);
    assert_eq!(history.len(), tracked.len());
    assert!(history.iter().all(|op| !op.reserves_pool()));
}
