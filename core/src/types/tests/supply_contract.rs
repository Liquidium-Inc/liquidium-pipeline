use candid::{Decode, Encode};

use super::*;

#[test]
fn supply_authorization_encodes_as_the_generated_canister_request() {
    let caller = Principal::self_authenticating(b"actual submitting caller");
    for shares in [false, true] {
        let request = SignedLiquidateFromSupplyRequest {
            data: supply_request(shares),
            signature_info: LendingSignature::IcpCaller(IcpCallerAuth {
                principal: caller,
                subaccount: None,
            }),
        };
        let args = Encode!(&request.data.funding_profile, &request).unwrap();
        let (profile, wire) = Decode!(&args, Principal, wire::SignedRequest2).unwrap();
        assert_eq!(profile, request.data.funding_profile);
        assert_eq!(wire.data.funding_profile, profile);
        assert_eq!(wire.data.liquidation.debt_amount, request.data.liquidation.debt_amount);
        assert_eq!(wire.data.min_collateral_amount, request.data.min_collateral_amount);
        assert_eq!(wire.data.expiry_timestamp, request.data.expiry_timestamp);
        assert_eq!(
            wire.data.liquidation.collateral_share_receiver,
            shares.then_some(profile)
        );
        let wire::SignatureScheme::IcpCaller(auth) = &wire.signature_info else {
            panic!("expected ICP caller authorization");
        };
        assert_eq!(auth.principal, caller);
        assert_ne!(auth.principal, profile);
        let decoded = Decode!(&Encode!(&wire).unwrap(), SignedLiquidateFromSupplyRequest).unwrap();
        assert_eq!(decoded, request);
    }
}

#[test]
fn supply_results_preserve_funding_and_repayment_while_payout_is_pending_or_failed() {
    for status in [
        wire::TransferStatus::Pending,
        wire::TransferStatus::Failed("delivery failed".into()),
    ] {
        let result = wire_liquidation(false, status);
        let decoded = Decode!(&Encode!(&result).unwrap(), SupplyFundedLiquidationResult).unwrap();
        assert_eq!(decoded.funding, result.funding);
        assert_eq!(decoded.liquidation.supply_funding, Some(decoded.funding.clone()));
        assert_eq!(decoded.liquidation.id, 123);
        assert_eq!(decoded.liquidation.amounts.debt_repaid, Nat::from(750_000u32));
        assert!(decoded.liquidation.amounts.debt_repaid < supply_request(false).liquidation.debt_amount);
        let back = Decode!(&Encode!(&decoded).unwrap(), wire::SupplyFundedLiquidationResult).unwrap();
        assert_eq!(back, result);
    }
}

#[test]
fn supply_share_results_preserve_the_native_share_value_without_token_payout() {
    let result = wire_liquidation(true, wire::TransferStatus::Success);
    let decoded = Decode!(&Encode!(&result).unwrap(), SupplyFundedLiquidationResult).unwrap();
    assert_eq!(decoded.liquidation.amounts.collateral_received, Nat::from(0u8));
    assert_eq!(decoded.liquidation.amounts.share_payout_native(), Nat::from(800_000u32));
    assert_eq!(
        decoded.liquidation.collateral_share_receiver,
        Some(decoded.funding.funding_profile)
    );
    assert!(!decoded.liquidation.amounts.paid_nothing());
}

#[test]
fn ordinary_liquidation_lookup_also_preserves_supply_metadata_and_pending_status() {
    let mut result = wire_liquidation(false, wire::TransferStatus::Pending).liquidation;
    result.status = wire::LiquidationStatus::Pending;
    let decoded = Decode!(&Encode!(&result).unwrap(), LiquidationResult).unwrap();
    assert_eq!(decoded.supply_funding, result.supply_funding);
    assert_eq!(decoded.status, LiquidationStatus::Pending);
}

#[test]
fn legacy_wallet_results_decode_without_inventing_funding_or_share_receivers() {
    let tx = TxStatus {
        tx_id: None,
        status: TransferStatus::Success,
    };
    let result = LegacyLiquidationResult {
        id: 5,
        status: LiquidationStatus::Success,
        change_tx: tx.clone(),
        collateral_tx: tx,
        debt_asset: AssetType::Unknown,
        collateral_asset: AssetType::Unknown,
        timestamp: 1_700_000_000,
        amounts: LiquidationAmounts {
            debt_repaid: Nat::from(7u8),
            collateral_received: Nat::from(8u8),
            collateral_received_as_shares_native: None,
        },
    };
    let bytes = Encode!(&result).unwrap();
    let decoded = Decode!(&bytes, LiquidationResult).unwrap();
    assert_eq!(decoded.supply_funding, None);
    assert_eq!(decoded.collateral_share_receiver, None);
    let wire = Decode!(&bytes, wire::LiquidationResult).unwrap();
    assert_eq!(wire.supply_funding, None);
}

#[test]
fn new_event_variants_round_trip_with_funding_metadata() {
    let funded = wire_liquidation(true, wire::TransferStatus::Success);
    let request = supply_request(true);
    let wire_request = Decode!(&Encode!(&request.liquidation).unwrap(), wire::LiquidationRequest).unwrap();
    let variants = [
        wire::ProtocolEventType::EmergencyPauseUpdated(true),
        wire::ProtocolEventType::LiquidationSharesCredited {
            pool: Principal::anonymous(),
            supply_shares: Nat::from(800_000u32),
            liquidation_id: funded.liquidation.id.clone(),
            value_native: Nat::from(800_000u32),
        },
        wire::ProtocolEventType::LiquidationSharesDebited {
            pool: Principal::anonymous(),
            supply_shares: funded.funding.burned_supply_shares.clone(),
            liquidation_id: funded.liquidation.id.clone(),
            repaid_native: funded.liquidation.amounts.debt_repaid.clone(),
        },
        wire::ProtocolEventType::LiquidationExecuted {
            request: wire_request,
            result: funded.liquidation,
        },
    ];
    for event_type in variants {
        let event = wire::ProtocolEvent {
            id: Nat::from(1u8),
            user: request.funding_profile,
            timestamp: 1_700_000_000,
            event_type,
        };
        let decoded = Decode!(&Encode!(&event).unwrap(), wire::ProtocolEvent).unwrap();
        assert_eq!(decoded, event);
    }
}

#[test]
fn signing_message_matches_canister_text_and_nat_grouping_exactly() {
    let request = supply_request(false);
    let expected = concat!(
        "Liquidium: Liquidate From Supply\n\n",
        "Funding Profile: aaaaa-aa\n",
        "Borrower: 2vxsx-fae\n",
        "Debt Pool: aaaaa-aa\n",
        "Collateral Pool: 2vxsx-fae\n",
        "Maximum Repayment: 1_234_567\n",
        "Receiver: aaaaa-aa\n",
        "Collateral Payout: Underlying tokens\n",
        "Buy Bad Debt: false\n",
        "Minimum Gross Collateral: 9_876\n",
        "Expires: 1700000120\n",
        "Nonce: 12345",
    );
    assert_eq!(request.signing_message(12_345), expected);
    assert_eq!(
        supply_request(true).signing_message(12_345),
        expected.replace("Underlying tokens", "Supply shares to aaaaa-aa"),
    );
    assert_ne!(request.signing_message(12_345), request.signing_message(12_346));
}

#[test]
fn signing_message_binds_every_authorized_spending_term() {
    let original = supply_request(false);
    let changed = Principal::self_authenticating(b"different authorized term");
    for field in 0..10 {
        let mut request = original.clone();
        match field {
            0 => request.funding_profile = changed,
            1 => request.liquidation.borrower = changed,
            2 => request.liquidation.debt_pool_id = changed,
            3 => request.liquidation.collateral_pool_id = changed,
            4 => request.liquidation.debt_amount += Nat::from(1u8),
            5 => request.liquidation.receiver_address = changed,
            6 => request.liquidation.collateral_share_receiver = Some(changed),
            7 => request.liquidation.buy_bad_debt = true,
            8 => request.min_collateral_amount += Nat::from(1u8),
            9 => request.expiry_timestamp += 1,
            _ => unreachable!(),
        }
        assert_ne!(request.signing_message(0), original.signing_message(0), "field {field}");
    }
}
