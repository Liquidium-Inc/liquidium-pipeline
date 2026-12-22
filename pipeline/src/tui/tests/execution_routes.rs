use super::{LiqMetaWrapper, SelectedFunding, TransferStatus, execution_meta, funding_and_payout};
use crate::wal::tests::make_receipt;
use candid::Principal;
use liquidium_pipeline_core::types::protocol_types::LiquidationSupplyFunding;

#[test]
fn distinguishes_funding_and_original_payout_in_both_journal_formats() {
    let profile = Principal::anonymous();
    for (funding, source) in [
        (SelectedFunding::Wallet, "Wallet"),
        (SelectedFunding::Supply { profile }, "Supply"),
    ] {
        for (receiver, payout) in [(None, "Tokens"), (Some(profile), "Shares")] {
            let mut receipt = make_receipt();
            receipt.request.funding = funding;
            receipt.request.liquidation.collateral_share_receiver = receiver;
            let result = receipt.liquidation_result.as_mut().unwrap();
            result.collateral_share_receiver = receiver;
            if funding != SelectedFunding::Wallet {
                result.supply_funding = Some(LiquidationSupplyFunding {
                    burned_supply_shares: 100u64.into(),
                    funding_profile: profile,
                });
            }
            if receiver.is_some() {
                result.amounts.collateral_received_as_shares_native = Some(2_000u64.into());
                result.amounts.collateral_received = 0u64.into();
            }
            for raw in [
                serde_json::to_string(&receipt).unwrap(),
                serde_json::to_string(&LiqMetaWrapper::new(receipt)).unwrap(),
            ] {
                let meta = execution_meta(&raw).unwrap();
                assert_eq!(funding_and_payout(&meta.receipt), format!("{source} → {payout}"));
            }
        }
    }
}

#[test]
fn distinguishes_missing_pending_and_empty_payouts() {
    let mut receipt = make_receipt();
    receipt.liquidation_result.as_mut().unwrap().collateral_tx.status = TransferStatus::Pending;
    assert_eq!(funding_and_payout(&receipt), "Wallet → Pending");
    receipt.liquidation_result.as_mut().unwrap().amounts.collateral_received = 0u64.into();
    assert_eq!(funding_and_payout(&receipt), "Wallet → None");
    receipt.liquidation_result = None;
    assert_eq!(funding_and_payout(&receipt), "Wallet → —");
    assert!(execution_meta("invalid").is_none());
}
