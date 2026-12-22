use candid::{Nat, Principal};

use super::{lending_bindings as wire, protocol_types::*};

mod supply_contract;

fn supply_request(shares: bool) -> LiquidateFromSupplyRequest {
    LiquidateFromSupplyRequest {
        funding_profile: Principal::management_canister(),
        liquidation: LiquidationRequest {
            borrower: Principal::anonymous(),
            debt_pool_id: Principal::management_canister(),
            collateral_pool_id: Principal::anonymous(),
            debt_amount: Nat::from(1_234_567u32),
            receiver_address: Principal::management_canister(),
            buy_bad_debt: false,
            collateral_share_receiver: shares.then(Principal::management_canister),
        },
        min_collateral_amount: Nat::from(9_876u32),
        expiry_timestamp: 1_700_000_120,
    }
}

fn wire_liquidation(shares: bool, status: wire::TransferStatus) -> wire::SupplyFundedLiquidationResult {
    let funding = wire::LiquidationSupplyFunding {
        funding_profile: Principal::management_canister(),
        burned_supply_shares: Nat::from(750_001u32),
    };
    wire::SupplyFundedLiquidationResult {
        funding: funding.clone(),
        liquidation: wire::LiquidationResult {
            id: Nat::from(123u32),
            status: wire::LiquidationStatus::CoreExecuted,
            amounts: wire::LiquidationAmounts {
                debt_repaid: Nat::from(750_000u32),
                collateral_received: Nat::from(if shares { 0u32 } else { 790_000u32 }),
                collateral_received_as_shares_native: shares.then(|| Nat::from(800_000u32)),
            },
            collateral_asset: wire::AssetType::CkAsset(Principal::anonymous()),
            debt_asset: wire::AssetType::CkAsset(Principal::management_canister()),
            timestamp: 1_700_000_000,
            change_tx: wire::TxStatus {
                tx_id: None,
                status: wire::TransferStatus::Success,
            },
            collateral_tx: wire::TxStatus { tx_id: None, status },
            collateral_share_receiver: shares.then(Principal::management_canister),
            supply_funding: Some(funding),
        },
    }
}

#[derive(candid::CandidType)]
struct LegacyLiquidationResult {
    id: u128,
    status: LiquidationStatus,
    change_tx: TxStatus,
    debt_asset: AssetType,
    amounts: LiquidationAmounts,
    collateral_asset: AssetType,
    timestamp: u64,
    collateral_tx: TxStatus,
}
