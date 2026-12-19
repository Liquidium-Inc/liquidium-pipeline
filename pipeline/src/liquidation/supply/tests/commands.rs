use super::*;
use crate::liquidation::supply_service::commands::validate_absence;

#[test]
fn submission_requires_the_wallet_and_network_shown_in_the_tui() {
    use super::super::SupplyCommand;

    let owner = Principal::from_slice(&[1]);
    let lending = Principal::from_slice(&[2]);
    let url = "https://icp0.io";
    for action in [request().action, SupplyAction::Withdraw] {
        let command = SupplyCommand::Submit {
            request: SupplyRequest { action, ..request() },
            owner,
            lending_canister: lending,
            ic_url: format!("{url}/"),
        };
        let encoded = serde_json::to_string(&command).unwrap();
        let received: SupplyCommand = serde_json::from_str(&encoded).unwrap();
        assert_eq!(received.id(), command.id());
        received.check_target(owner, lending, url).unwrap();
        for (account, canister, network) in [
            (pool(), lending, url),
            (owner, pool(), url),
            (owner, lending, "http://localhost:8000"),
        ] {
            assert!(matches!(
                received.check_target(account, canister, network),
                Err(SupplyError::Invalid(_))
            ));
        }
    }
}

#[test]
fn rechecking_an_old_credit_preserves_the_cursor_and_restarts_the_review_window() {
    let mut op = operation(crediting());
    op.created_at = 0;
    op.credit_event_cursor = Some(25);
    op.park("check the credit");
    op.recheck();
    let saved: SupplyOperation = serde_json::from_slice(&serde_json::to_vec(&op).unwrap()).unwrap();
    assert_eq!(saved.created_at, 0);
    assert_eq!(saved.credit_event_cursor, Some(25));
    assert!(!saved.review_due());
}

#[test]
fn an_operator_block_receipt_must_be_numeric() {
    assert_eq!(super::super::ledger_block("12_345").unwrap(), 12_345);
    assert!(matches!(
        super::super::ledger_block("withdraw_7"),
        Err(SupplyError::Invalid(_))
    ));
}

#[test]
fn a_funding_transfer_cannot_be_declared_absent_inside_its_ledger_window() {
    let mut prepared = prepared();
    prepared.identity = "1000000000000".into();
    let phase = SupplyPhase::Funding {
        prepared,
        profile: pool(),
        source_account: pool().into(),
    };
    assert!(matches!(validate_absence(&phase, 87_520), Err(SupplyError::Invalid(_))));
    assert!(validate_absence(&phase, 87_521).is_ok());
}

#[test]
fn an_unreadable_funding_timestamp_keeps_the_operation_reserved() {
    let mut prepared = prepared();
    prepared.identity = "unknown".into();
    let phase = SupplyPhase::Funding {
        prepared,
        profile: pool(),
        source_account: pool().into(),
    };
    assert!(matches!(
        validate_absence(&phase, i64::MAX),
        Err(SupplyError::Invalid(_))
    ));
}

#[test]
fn recheck_restores_the_original_funding_intent_and_keeps_its_identity() {
    let mut operation = operation(funding());
    operation.park("no ledger answer");
    assert!(operation.active());
    assert!(!operation.can_advance());
    operation.recheck();
    operation.recheck();
    assert!(operation.can_advance());
    assert!(matches!(
        operation.phase,
        SupplyPhase::Funding { prepared, .. } if prepared.identity == "12345" && prepared.payload == "saved payload"
    ));
}

#[test]
fn a_refund_requires_a_parked_credit_and_a_nonempty_receipt() {
    let mut operation = operation(crediting());
    assert!(operation.confirm_refund("refund-1".into()).is_err());
    assert!(matches!(operation.phase, SupplyPhase::Crediting { .. }));
    operation.park("credit missing");
    assert!(operation.confirm_refund("  ".into()).is_err());
    assert!(operation.active());
    assert!(!operation.can_advance());
    operation.confirm_refund("refund-1".into()).unwrap();
    assert!(matches!(operation.phase, SupplyPhase::Refunded { receipt } if receipt == "refund-1"));
}

#[test]
fn a_funding_transfer_cannot_be_closed_as_a_refunded_deposit() {
    let mut operation = operation(funding());
    operation.park("transfer outcome unknown");
    assert!(operation.confirm_refund("refund-1".into()).is_err());
    assert!(operation.active());
    assert!(matches!(
        operation.reviewed_phase().unwrap(),
        SupplyPhase::Funding { .. }
    ));
}

#[test]
fn recheck_never_reopens_a_terminal_operation() {
    for phase in [
        SupplyPhase::Completed {
            receipt: "payout-1".into(),
        },
        SupplyPhase::Refunded {
            receipt: "refund-1".into(),
        },
        SupplyPhase::Rejected {
            reason: "refused".into(),
        },
    ] {
        let mut operation = operation(phase);
        operation.recheck();
        assert!(!operation.active());
        assert!(!operation.can_advance());
        assert!(operation.reviewed_phase().is_err());
    }
}
