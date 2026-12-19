use core::fmt;

use candid::{CandidType, Nat, Principal};
use serde::{Deserialize, Serialize};

pub use super::lending_bindings::LiquidationSupplyFunding;

// Max liquidation ratio
pub const MAX_LIQUIDATION_RATIO: u64 = 500; // 50% of debt can be liquidated at once

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LiquidationRequest {
    pub borrower: Principal,           // Portfolio to be liquidated
    pub debt_pool_id: Principal,       // Pool containing the debt to be repaid
    pub collateral_pool_id: Principal, // Pool containing collateral to be liquidated
    pub debt_amount: Nat,              // Amount of debt to repay
    pub receiver_address: Principal,   // Account that receives collateral and change
    pub buy_bad_debt: bool,
    /// Credits collateral supply shares to the authorized funding profile, or the default ICP profile for wallet funding.
    /// Pays underlying tokens to `receiver_address` when absent.
    #[serde(default)]
    pub collateral_share_receiver: Option<Principal>,
}

/// Authorizes the funding profile's supplied assets for the exact liquidation terms until expiry.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LiquidateFromSupplyRequest {
    pub funding_profile: Principal,
    pub liquidation: LiquidationRequest,
    pub min_collateral_amount: Nat,
    pub expiry_timestamp: u64,
}

impl LiquidateFromSupplyRequest {
    /// Returns the canister's exact wallet-signing message using the current wallet nonce.
    pub fn signing_message(&self, nonce: u128) -> String {
        let payout = match self.liquidation.collateral_share_receiver {
            Some(profile) => format!("Supply shares to {profile}"),
            None => "Underlying tokens".to_string(),
        };
        format!(
            "Liquidium: Liquidate From Supply\n\nFunding Profile: {}\nBorrower: {}\nDebt Pool: {}\nCollateral Pool: {}\nMaximum Repayment: {}\nReceiver: {}\nCollateral Payout: {}\nBuy Bad Debt: {}\nMinimum Gross Collateral: {}\nExpires: {}\nNonce: {}",
            self.funding_profile,
            self.liquidation.borrower,
            self.liquidation.debt_pool_id,
            self.liquidation.collateral_pool_id,
            self.liquidation.debt_amount,
            self.liquidation.receiver_address,
            payout,
            self.liquidation.buy_bad_debt,
            self.min_collateral_amount,
            self.expiry_timestamp,
            nonce,
        )
    }
}

/// Binds supply funding to the authenticated caller without an external wallet signature.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SignedLiquidateFromSupplyRequest {
    pub data: LiquidateFromSupplyRequest,
    pub signature_info: LendingSignature,
}

/// Returns actual liquidation amounts together with the exact supply shares burned.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SupplyFundedLiquidationResult {
    pub liquidation: LiquidationResult,
    pub funding: LiquidationSupplyFunding,
}

pub trait Asset {
    fn decimals(&self) -> u32;
    fn symbol(&self) -> String;
}

#[derive(Debug, CandidType, Clone, Deserialize, Serialize, PartialEq, Eq)]
pub enum Assets {
    BTC,
    ICP,
    SOL,
    USDC,
    USDT,
    ETH,
}

impl fmt::Display for Assets {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{:?}", self) // Uses Debug formatting, which works for simple enums
    }
}

impl Asset for Assets {
    fn decimals(&self) -> u32 {
        match self {
            Assets::BTC => 8,
            Assets::ICP => 8,
            Assets::SOL => 9,
            Assets::USDC => 6,
            Assets::USDT => 6,
            Assets::ETH => 18,
        }
    }

    fn symbol(&self) -> String {
        match self {
            Assets::BTC => "BTC".to_string(),
            Assets::ICP => "ICP".to_string(),
            Assets::SOL => "SOL".to_string(),
            Assets::USDC => "USDC".to_string(),
            Assets::USDT => "USDT".to_string(),
            Assets::ETH => "ETH".to_string(),
        }
    }
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LiquidationAmounts {
    pub collateral_received: Nat, // Amount of collateral received by liquidator
    pub debt_repaid: Nat,         // Amount of debt repaid
    /// Native value of the shares that a share payout credited, or `None` for a token payout.
    /// Canisters before pool commit 76723189 do not send it and report that value in `collateral_received`.
    #[serde(default)]
    pub collateral_received_as_shares_native: Option<Nat>,
}

impl LiquidationAmounts {
    /// Returns the native value of the credited shares of a share payout.
    /// Falls back to `collateral_received` when the canister does not send `collateral_received_as_shares_native`.
    pub fn share_payout_native(&self) -> Nat {
        self.collateral_received_as_shares_native
            .clone()
            .unwrap_or_else(|| self.collateral_received.clone())
    }

    /// True when the liquidation paid neither tokens nor shares.
    pub fn paid_nothing(&self) -> bool {
        self.collateral_received == 0u8
            && self
                .collateral_received_as_shares_native
                .as_ref()
                .is_none_or(|shares| *shares == 0u8)
    }
}

/// The pool's record of what one liquidation still owes, from
/// `get_liquidation_inflow`. The pool deletes it once every payment has landed.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LiquidationInflowRecord {
    pub debt_amount: Nat,
    pub collateral_pool_id: Principal,
    pub timestamp: u64,
    pub liquidator: Principal,
    pub debt_pool_id: Principal,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LiquidationResult {
    pub amounts: LiquidationAmounts,
    pub collateral_asset: AssetType, // The collateral type that the liquidator receives
    pub debt_asset: AssetType,       // The debt type that the liquidator spends
    pub status: LiquidationStatus,
    pub timestamp: u64, // Seconds since Unix epoch
    pub change_tx: TxStatus,
    pub collateral_tx: TxStatus,
    pub id: u128, // The liquidation id
    /// Identifies the profile credited with collateral shares, or `None` when no shares were seized.
    #[serde(default)]
    pub collateral_share_receiver: Option<Principal>,
    /// Records supply funding when repayment burned shares instead of taking a wallet transfer.
    #[serde(default)]
    pub supply_funding: Option<LiquidationSupplyFunding>,
}

/// The destination of a lending `withdraw`. The bot uses only the `Native` kind of the canister.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum WithdrawDestination {
    Native(Principal),
}

/// Identifies the signer of a lending request as the caller of the call.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct IcpCallerAuth {
    pub principal: Principal,
    pub subaccount: Option<Vec<u8>>,
}

/// The signature kinds of a lending request that the bot uses.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum LendingSignature {
    IcpCaller(IcpCallerAuth),
}

/// A lending `withdraw` request. An `amount` of 0 withdraws the whole position.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LendingWithdrawRequest {
    pub expiry_timestamp: u64, // Seconds since Unix epoch, at most 300 s ahead
    pub account: WithdrawDestination,
    pub pool_id: Principal,
    pub amount: Nat,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SignedLendingWithdraw {
    pub data: LendingWithdrawRequest,
    pub signature_info: LendingSignature,
}

/// The part of the canister's `OutflowDetails` that the bot reads.
/// `id` is also the memo of the ledger transfer that pays the withdraw.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LendingOutflow {
    pub id: String,
    pub amount: Nat,
}

/// The part of the canister's `PositionView` that the bot reads.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct LendingPositionView {
    pub deposited_native_now: Nat,
    /// The supply shares. Interest does not change this number.
    pub deposit_scaled: Nat,
    /// Returns the current lending index when present in the canister response.
    #[serde(default)]
    pub lending_index_now: Option<Nat>,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum TransferStatus {
    Pending,
    Success,
    Failed(String),
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum SignatureVerificationError {
    InvalidEthSignature,
    IcpCallerMismatch,
    UnsupportedChain,
    InvalidSolSignature,
    InvalidEthAddress,
    AnonymousIcpCaller,
    CouldNotDecode(String),
    ProfileNotFound,
    InvalidBtcSignature,
    InvalidIcpSubaccount,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum ProtocolError {
    PositionNotFound,
    Internal(String),
    InvalidAddress(String),
    InvalidTargetPrincipal,
    SignatureError(SignatureVerificationError),
    SupplyCapExceeded,
    AccountNotFound,
    NotAllowed(String),
    FeeClaimReceiverNotConfigured,
    InsufficientCollateral,
    ProfileNotFound,
    SignatureExpiryTooFarInFuture,
    MaxLtvExceeded,
    ProfileAlreadyExists,
    HealthFactorTooLow,
    NoLiquidity,
    SignatureExpired,
    PoolNotFound(String),
    BorrowingDisabled,
    SameAssetBorrowingDisabled,
    BorrowCapExceeded,
    PoolFrozen,
    TransferFailed(String),
    AccountAlreadyLinked,
    CannotRemoveSoleAccount,
    InsufficientFunds,
    LiquidationNotFound(String),
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct TxStatus {
    // Some chains may not have a tx id yet (queued) — keep it optional.
    pub tx_id: Option<String>,
    pub status: TransferStatus,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum LiquidationStatus {
    Pending,
    Success,
    FailedLiquidation(String),
    CollateralTransferFailed(String),
    ChangeTransferFailed(String),
    InflowProcessed,
    CoreExecuted,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum AssetType {
    CkAsset(Principal), // Only one collateral type for now
    Unknown,
}

impl fmt::Display for LiquidationResult {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "[collateral: {:?}, debt: {:?}, status: {:?}]",
            self.collateral_asset, self.debt_asset, self.status,
        )
    }
}

#[derive(Debug, Clone, Deserialize, CandidType, PartialEq, Eq)]
pub struct LiquidateblePosition {
    pub pool_id: Principal,         // Pool containing the debt to be repaid
    pub debt_amount: Nat,           // The debt amount
    pub collateral_amount: Nat,     // The collateral amount on this position
    pub asset: Assets,              // The debt asset
    pub asset_type: AssetType,      // The collateral type
    pub account: Principal,         // Account that will be liquidated
    pub liquidation_bonus: u64,     // The collateral pool's liquidation bonus in  (in basis points, 1000 = 10%)
    pub liquidation_threshold: u64, // The collateral pool's liquidation threshold (bps)
    pub protocol_fee: u64,          // The fee on the liquidation bonus un  (in basis points, 1000 = 10%)
}

#[derive(Debug, Clone, Deserialize, CandidType, PartialEq, Eq)]
pub struct ScanResult {
    pub users: Vec<LiquidatebleUser>,
    pub next_cursor: Option<Principal>,
    pub scanned: u64,
}

#[derive(Debug, Clone, Deserialize, CandidType, PartialEq, Eq)]
pub struct LiquidatebleUser {
    pub account: Principal,                   // The user's account
    pub health_factor: Nat,                   // The user's health factor
    pub weighted_liquidation_threshold: Nat,  // Weighted liquidation threshold (bps)
    pub positions: Vec<LiquidateblePosition>, // The user's positions
    pub total_debt: Nat,                      // Users total debt in $
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct InitializeAccountRequest {
    pub expiry_timestamp: u64,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct SignedInitializeAccountRequest {
    pub data: InitializeAccountRequest,
    pub signature_info: LendingSignature,
}

#[cfg(test)]
mod share_payout_tests {
    use super::*;
    use candid::{Decode, Encode};

    // Matches the liquidation request in lending.did at 334c66ac.
    #[derive(CandidType, Deserialize)]
    struct LendingRequest {
        borrower: Principal,
        debt_pool_id: Principal,
        collateral_pool_id: Principal,
        debt_amount: Nat,
        receiver_address: Principal,
        buy_bad_debt: bool,
        collateral_share_receiver: Option<Principal>,
    }

    // Matches the liquidation amounts in lending.did before pool commit 76723189.
    #[derive(CandidType)]
    struct AmountsBefore {
        debt_repaid: Nat,
        collateral_received: Nat,
    }

    // Matches the liquidation amounts in lending.did at pool commit 76723189.
    #[derive(CandidType)]
    struct AmountsNow {
        debt_repaid: Nat,
        collateral_received: Nat,
        collateral_received_as_shares_native: Option<Nat>,
    }

    #[test]
    fn share_value_comes_from_the_new_field_or_from_collateral_received_on_older_canisters() {
        let now = AmountsNow {
            debt_repaid: Nat::from(7u8),
            collateral_received: Nat::from(0u8),
            collateral_received_as_shares_native: Some(Nat::from(1_926u32)),
        };
        let decoded = Decode!(&Encode!(&now).unwrap(), LiquidationAmounts).unwrap();
        assert_eq!(decoded.share_payout_native(), Nat::from(1_926u32));
        assert!(!decoded.paid_nothing());

        let before = AmountsBefore {
            debt_repaid: Nat::from(7u8),
            collateral_received: Nat::from(1_926u32),
        };
        let decoded = Decode!(&Encode!(&before).unwrap(), LiquidationAmounts).unwrap();
        assert_eq!(decoded.collateral_received_as_shares_native, None);
        assert_eq!(decoded.share_payout_native(), Nat::from(1_926u32));
    }

    #[test]
    fn paid_nothing_needs_zero_tokens_and_zero_or_no_shares() {
        let amounts = |tokens: u32, shares: Option<u32>| LiquidationAmounts {
            collateral_received: Nat::from(tokens),
            debt_repaid: Nat::from(7u8),
            collateral_received_as_shares_native: shares.map(Nat::from),
        };
        assert!(amounts(0, None).paid_nothing());
        assert!(amounts(0, Some(0)).paid_nothing());
        assert!(!amounts(0, Some(5)).paid_nothing());
        assert!(!amounts(5, None).paid_nothing());
    }

    #[test]
    fn both_payout_modes_encode_the_explicit_optional_profile() {
        let profile = Principal::self_authenticating(b"lending profile");
        let receiver = Principal::self_authenticating(b"token receiver");
        for payout in [None, Some(profile)] {
            let request = LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::management_canister(),
                collateral_pool_id: Principal::management_canister(),
                debt_amount: Nat::from(7u8),
                receiver_address: receiver,
                buy_bad_debt: false,
                collateral_share_receiver: payout,
            };
            let wire = Decode!(&Encode!(&request).unwrap(), LendingRequest).unwrap();
            assert_eq!(wire.collateral_share_receiver, payout);
            assert_eq!(wire.receiver_address, receiver);
            let decoded = Decode!(&Encode!(&wire).unwrap(), LiquidationRequest).unwrap();
            assert_eq!(decoded, request);
        }
    }
}

/// Returns the pool fields used for supply management.
#[derive(Debug, CandidType, Serialize, Deserialize, Clone)]
pub struct LendingSupplyPool {
    pub principal: Principal,
    pub asset_type: AssetType,
    pub frozen: bool,
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone)]
pub enum LendingInflowSubaccount {
    Deposit(Principal),
}

#[derive(Debug, CandidType, Serialize, Deserialize, Clone)]
pub enum LendingPoolError {
    Internal(String),
    InvalidAddress(String),
    WithdrawFailed(String),
    AlreadyProcessed,
    InvalidSubaccount,
    InsufficientBalance,
    NotFound,
    BroadcastFailure(String),
    MalformedDepositTransaction(String),
    Unauthorized,
    RefundUnrecoverable(String),
    InvalidArgument(String),
    CouldNotDeserialize(String),
    DestinationMismatch,
    AmountBelowLedgerFee { ledger_fee: Nat },
    TransactionAlreadyParsed,
    AmountTooSmall,
    SigningFailed(String),
}
