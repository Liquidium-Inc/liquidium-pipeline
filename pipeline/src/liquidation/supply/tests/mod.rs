//! Checks durable manual-operation identity, reservations, and safe retries.
use super::{SupplyAction, SupplyError, SupplyOperation, SupplyPhase, SupplyRequest, SupplyWallet, supply_lock};
use crate::persistance::sqlite::SqliteWalStore;
use candid::{Nat, Principal};
use liquidium_pipeline_core::{outbound::PreparedSend, types::protocol_types::AssetType};

fn pool() -> Principal {
    Principal::from_slice(&[42])
}

fn request() -> SupplyRequest {
    SupplyRequest {
        id: uuid::Uuid::new_v4().to_string(),
        pool: pool(),
        action: SupplyAction::Deposit {
            source: SupplyWallet::Recovery,
        },
        amount: "1.25".into(),
    }
}

/// Journals a request under the same owner and lending configuration used by the fixtures.
fn save_new(wal: &SqliteWalStore, request: SupplyRequest) -> SupplyOperation {
    wal.insert_supply_operation(
        request,
        Principal::from_slice(&[1]),
        Principal::from_slice(&[2]),
        "http://localhost:8000".into(),
    )
    .unwrap()
}

/// Builds one saved transfer identity so recovery tests can detect accidental replacement.
fn prepared() -> PreparedSend {
    PreparedSend {
        sender: "icp".into(),
        identity: "12345".into(),
        payload: "saved payload".into(),
        replay_safe: true,
    }
}

/// Opens a journal whose temporary file stays alive with the returned guard.
fn journal() -> (tempfile::NamedTempFile, SqliteWalStore) {
    let file = tempfile::NamedTempFile::new().unwrap();
    let wal = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
    (file, wal)
}

fn operation(phase: SupplyPhase) -> SupplyOperation {
    let mut operation = SupplyOperation::new(
        request(),
        Principal::from_slice(&[1]),
        Principal::from_slice(&[2]),
        "http://localhost:8000".into(),
    );
    operation.phase = phase;
    operation
}

fn funding() -> SupplyPhase {
    SupplyPhase::Funding {
        prepared: prepared(),
        profile: pool(),
        shares_before: Nat::from(1u8),
        source_account: pool().into(),
    }
}

fn crediting() -> SupplyPhase {
    SupplyPhase::Crediting {
        profile: pool(),
        shares_before: Nat::from(1u8),
        transfer: "confirmed-funding".into(),
        subaccount: vec![3; 32],
    }
}

mod adapter;
mod commands;
mod journal;
mod locking;
mod prepare;
mod withdraw;
