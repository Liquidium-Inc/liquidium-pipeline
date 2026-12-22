use alloy::{
    network::{AnyNetwork, ReceiptResponse},
    primitives::{Address, FixedBytes, TxHash, U256},
    providers::{Provider, WalletProvider},
    sol,
};
use async_trait::async_trait;
use candid::{CandidType, Encode, Nat, Principal};
use serde::de::DeserializeOwned;
use icrc_ledger_types::icrc1::account::Account;
use std::collections::HashSet;
use std::sync::Arc;

use super::{
    ckerc20_bridge_utils::{
        destination_to_bytes32, ensure_source_matches_signer, expect_evm_destination, expect_icp_destination,
        minter_withdrawal_id, parse_ckerc20_ledger_id, parse_evm_token_address, recovered_bridge_id,
        resolve_cketh_route_for_request,
    },
    types::{
        BridgeError, CkEthMinterInfo, Eip1559TransactionPrice, Eip1559TransactionPriceArg, EvmReceiptStatus,
        TransactionPayment,
        HelperContract, LedgerError, MinterWithdrawalStatus, TxFinalizedStatus, WithdrawErc20Arg, WithdrawErc20Error,
        WithdrawErc20Ret, WithdrawalArg, WithdrawalDetail, WithdrawalError, WithdrawalProgress, WithdrawalRet,
        WithdrawalSearchParameter,
    },
    utils::{ensure_source_matches_bridge_owner, parse_source_icp_account},
};
use liquidium_pipeline_core::outbound::SendOutcome;
use liquidium_pipeline_core::types::side_cost::SideCost;
use crate::{
    backend::{
        amount_utils::{
            amount_to_base_units_strict, amount_to_nat_units_strict, base_units_to_amount_via_core,
            nat_units_to_amount_via_core,
        },
        bridge_backend::{
            BridgeBackend, BridgeDestination, BridgeFeeBudget, BridgeRequest, BridgeRouteKind, BridgeRouteSpec,
            BridgeSend, BridgeStatus, BridgeSubmission, BridgeSubmissionCandidate, DepositNotice,
            resolve_cketh_forward_route_by_source, resolve_cketh_reverse_route_by_source,
        },
        evm_backend::{Broadcast, ERC20_APPROVE_GAS_LIMIT, EvmBackendImpl, EvmPayment, SignedEvmTx},
        icp_backend::IcpBackend,
        icp_backend_helpers::{
            MinterBurn, ensure_icrc2_allowance, icrc1_balance_with_context, icrc1_decimals_with_context,
            icrc1_fee_with_context,
        },
    },
    outbound::evm_prepared_send,
    pipeline_agent::PipelineAgent,
};

sol! {
    #[sol(rpc)]
    interface ICkErc20HelperNative {
        function deposit(bytes32 principal) external payable;
        function deposit(address token, uint256 amount, bytes32 principal) external;
    }
}

sol! {
    #[sol(rpc)]
    interface ICkErc20HelperWithSubaccount {
        function depositErc20(address erc20Address, uint256 amount, bytes32 principal, bytes32 subaccount) external;
    }
}

sol! {
    #[sol(rpc)]
    interface ICkEthHelperWithSubaccount {
        function depositEth(bytes32 principal, bytes32 subaccount) external payable;
    }
}

const ETH_DECIMALS: u8 = 18;
const MIN_ETH_FORWARD_GAS_RESERVE_WEI: u128 = 5_000_000_000_000_000;
const ETH_FORWARD_HELPER_GAS_LIMIT: u128 = 150_000;
const ETH_FORWARD_GAS_RESERVE_MULTIPLIER: u128 = 2;
const DEFAULT_CKETH_MIN_WITHDRAWAL_WEI: u128 = 5_000_000_000_000_000;

fn eth_forward_gas_reserve_from_price(gas_price_wei: u128, gas_limit: u128) -> U256 {
    let dynamic_reserve = U256::from(gas_price_wei)
        .saturating_mul(U256::from(gas_limit))
        .saturating_mul(U256::from(ETH_FORWARD_GAS_RESERVE_MULTIPLIER));
    dynamic_reserve.max(U256::from(MIN_ETH_FORWARD_GAS_RESERVE_WEI))
}

/// The minter's certified answer to `withdraw_erc20`: no ckERC20 left the
/// account. A ckETH fee it burned is reimbursed, so a new call is safe.
impl From<WithdrawErc20Error> for BridgeError {
    fn from(error: WithdrawErc20Error) -> Self {
        let message = format!("withdraw_erc20 error: {error:?}");
        match error {
            WithdrawErc20Error::TemporarilyUnavailable(_)
            | WithdrawErc20Error::CkErc20LedgerError {
                error: LedgerError::TemporarilyUnavailable(_),
                ..
            }
            | WithdrawErc20Error::CkEthLedgerError {
                error: LedgerError::TemporarilyUnavailable(_),
            } => BridgeError::Deferred(message),
            WithdrawErc20Error::CkErc20LedgerError {
                error: LedgerError::AmountTooLow { .. },
                ..
            }
            | WithdrawErc20Error::CkEthLedgerError {
                error: LedgerError::AmountTooLow { .. },
            } => BridgeError::BelowMinimum(message),
            _ => BridgeError::Refused(message),
        }
    }
}

/// The minter's certified answer to `withdraw_eth`: no ckETH left the account.
impl From<WithdrawalError> for BridgeError {
    fn from(error: WithdrawalError) -> Self {
        let message = format!("withdraw_eth error: {error:?}");
        match error {
            WithdrawalError::TemporarilyUnavailable(_) => BridgeError::Deferred(message),
            WithdrawalError::AmountTooLow { .. } => BridgeError::BelowMinimum(message),
            _ => BridgeError::Refused(message),
        }
    }
}

#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait BridgeEvmBackend: Send + Sync {
    fn signer_address(&self) -> Address;

    async fn has_pending_transactions(&self) -> Result<bool, String>;

    async fn native_balance_of(&self, owner: Address) -> Result<U256, String>;
    async fn native_tx_gas_reserve(&self, gas_limit: u128) -> Result<U256, String>;
    /// The current gas price, for cost estimates.
    async fn gas_price_wei(&self) -> Result<u128, String>;
    async fn erc20_balance_of(&self, token: Address, owner: Address) -> Result<U256, String>;
    async fn erc20_allowance_of(&self, token: Address, owner: Address, spender: Address) -> Result<U256, String>;
    async fn erc20_decimals_of(&self, token: Address) -> Result<u8, String>;
    async fn erc20_approve_and_wait(&self, token: Address, spender: Address, amount: U256) -> Result<TxHash, String>;

    // The helper calls are signed for the wallet's next nonce and not sent,
    // so the caller can save each one before it reaches the network.
    async fn sign_helper_deposit_native(
        &self,
        helper: Address,
        token: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String>;

    async fn sign_helper_deposit_with_subaccount(
        &self,
        helper: Address,
        token: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
        recipient_subaccount: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String>;

    async fn sign_helper_deposit_eth_native(
        &self,
        helper: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String>;

    async fn sign_helper_deposit_eth_with_subaccount(
        &self,
        helper: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
        recipient_subaccount: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String>;

    async fn broadcast(&self, tx: &SignedEvmTx) -> Broadcast;

    /// Decides a saved transaction from the chain.
    async fn signed_outcome(&self, tx: &SignedEvmTx) -> SendOutcome;

    async fn receipt_status(&self, tx_hash: TxHash) -> Result<Option<EvmReceiptStatus>, String>;

    /// Returns what the transaction paid to `recipient`: in `token`, or in native ETH when `token` is `None`.
    async fn transaction_payment(
        &self,
        tx_hash: TxHash,
        token: Option<Address>,
        recipient: Address,
    ) -> Result<EvmPayment, String>;
}

#[async_trait]
impl<P> BridgeEvmBackend for EvmBackendImpl<P>
where
    P: Provider<AnyNetwork> + WalletProvider<AnyNetwork> + Send + Sync + Clone + 'static,
{
    fn signer_address(&self) -> Address {
        self.provider.default_signer_address()
    }

    async fn native_balance_of(&self, owner: Address) -> Result<U256, String> {
        self.provider
            .get_balance(owner)
            .await
            .map_err(|e| format!("native get_balance(owner={owner}) failed: {e}"))
    }

    async fn native_tx_gas_reserve(&self, gas_limit: u128) -> Result<U256, String> {
        Ok(eth_forward_gas_reserve_from_price(
            self.gas_price_wei().await?,
            gas_limit,
        ))
    }

    async fn gas_price_wei(&self) -> Result<u128, String> {
        self.provider
            .get_gas_price()
            .await
            .map_err(|e| format!("native gas price fetch failed: {e}"))
    }

    async fn erc20_balance_of(&self, token: Address, owner: Address) -> Result<U256, String> {
        self.erc20_balance_of_raw(token, owner).await
    }

    async fn erc20_allowance_of(&self, token: Address, owner: Address, spender: Address) -> Result<U256, String> {
        self.erc20_allowance_raw(token, owner, spender).await
    }

    async fn erc20_decimals_of(&self, token: Address) -> Result<u8, String> {
        self.erc20_decimals_raw(token).await
    }

    async fn erc20_approve_and_wait(&self, token: Address, spender: Address, amount: U256) -> Result<TxHash, String> {
        self.erc20_approve_and_wait_raw(token, spender, amount).await
    }

    async fn has_pending_transactions(&self) -> Result<bool, String> {
        self.has_pending_nonce_gap(self.signer_address()).await
    }

    async fn sign_helper_deposit_native(
        &self,
        helper: Address,
        token: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String> {
        let helper_contract = ICkErc20HelperNative::new(helper, self.provider.clone());
        let request = helper_contract
            .deposit_1(token, amount, recipient_principal)
            .into_transaction_request();
        self.sign_request(request)
            .await
            .map_err(|e| format!("native helper deposit signing failed (helper={helper}, token={token}): {e}"))
    }

    async fn sign_helper_deposit_with_subaccount(
        &self,
        helper: Address,
        token: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
        recipient_subaccount: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String> {
        let helper_contract = ICkErc20HelperWithSubaccount::new(helper, self.provider.clone());
        let request = helper_contract
            .depositErc20(token, amount, recipient_principal, recipient_subaccount)
            .into_transaction_request();
        self.sign_request(request)
            .await
            .map_err(|e| format!("helper depositErc20 signing failed (helper={helper}, token={token}): {e}"))
    }

    async fn sign_helper_deposit_eth_native(
        &self,
        helper: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String> {
        let helper_contract = ICkErc20HelperNative::new(helper, self.provider.clone());
        let request = helper_contract
            .deposit_0(recipient_principal)
            .value(amount)
            .into_transaction_request();
        self.sign_request(request)
            .await
            .map_err(|e| format!("native ETH helper deposit signing failed (helper={helper}): {e}"))
    }

    async fn sign_helper_deposit_eth_with_subaccount(
        &self,
        helper: Address,
        amount: U256,
        recipient_principal: FixedBytes<32>,
        recipient_subaccount: FixedBytes<32>,
    ) -> Result<SignedEvmTx, String> {
        let helper_contract = ICkEthHelperWithSubaccount::new(helper, self.provider.clone());
        let request = helper_contract
            .depositEth(recipient_principal, recipient_subaccount)
            .value(amount)
            .into_transaction_request();
        self.sign_request(request)
            .await
            .map_err(|e| format!("ETH helper depositEth signing failed (helper={helper}): {e}"))
    }

    async fn broadcast(&self, tx: &SignedEvmTx) -> Broadcast {
        self.broadcast_signed(tx).await
    }

    async fn signed_outcome(&self, tx: &SignedEvmTx) -> SendOutcome {
        EvmBackendImpl::signed_outcome(self, tx).await
    }

    async fn receipt_status(&self, tx_hash: TxHash) -> Result<Option<EvmReceiptStatus>, String> {
        let receipt = self
            .provider
            .get_transaction_receipt(tx_hash)
            .await
            .map_err(|e| format!("transaction receipt fetch failed for {tx_hash:#x}: {e}"))?;

        Ok(receipt.map(|receipt| EvmReceiptStatus {
            success: receipt.status(),
            block_number: receipt.block_number,
        }))
    }

    async fn transaction_payment(
        &self,
        tx_hash: TxHash,
        token: Option<Address>,
        recipient: Address,
    ) -> Result<EvmPayment, String> {
        self.transaction_payment_raw(tx_hash, token, recipient).await
    }
}

/// Bridge backend for native ETH/ckETH and `ERC20@ETH -> ckERC20` routes via ckETH minter helper contracts.
///
/// Token and route selection are resolved from bridge route metadata.
pub struct CkErc20BridgeBackend<A, B, E>
where
    A: PipelineAgent,
    B: IcpBackend,
    E: BridgeEvmBackend,
{
    pub agent: Arc<A>,
    pub icp_backend: Arc<B>,
    pub evm_backend: Arc<E>,
    pub cketh_minter_canister: Principal,
    pub bridge_ic_owner_principal: Principal,
    forward_submission: tokio::sync::Mutex<()>,
    /// One reverse submission at a time: the minter's ICRC-2 allowances are
    /// account-wide, and one withdraw spends both the ckERC20 and the ckETH one.
    reverse_submission: tokio::sync::Mutex<()>,
}

impl<A, B, E> CkErc20BridgeBackend<A, B, E>
where
    A: PipelineAgent,
    B: IcpBackend,
    E: BridgeEvmBackend,
{
    pub fn new(
        agent: Arc<A>,
        icp_backend: Arc<B>,
        evm_backend: Arc<E>,
        cketh_minter_canister: Principal,
        bridge_ic_owner_principal: Principal,
    ) -> Self {
        Self {
            agent,
            icp_backend,
            evm_backend,
            cketh_minter_canister,
            bridge_ic_owner_principal,
            forward_submission: tokio::sync::Mutex::new(()),
            reverse_submission: tokio::sync::Mutex::new(()),
        }
    }

    async fn minter_info(&self) -> Result<CkEthMinterInfo, String> {
        let args = Encode!(&()).map_err(|e| format!("encode get_minter_info args failed: {e}"))?;
        match self
            .agent
            .call_query::<CkEthMinterInfo>(&self.cketh_minter_canister, "get_minter_info", args.clone())
            .await
        {
            Ok(v) => Ok(v),
            Err(query_err) => self
                .agent
                .call_update::<CkEthMinterInfo>(&self.cketh_minter_canister, "get_minter_info", args)
                .await
                .map_err(|update_err| {
                    format!(
                        "get_minter_info failed (query: {query_err}; update: {update_err}) for canister {}",
                        self.cketh_minter_canister
                    )
                }),
        }
    }

    async fn helper_contract(&self) -> Result<HelperContract, String> {
        let info = self.minter_info().await?;

        if let Some(addr) = info.deposit_with_subaccount_helper_contract_address {
            let parsed = addr
                .parse::<Address>()
                .map_err(|e| format!("invalid deposit_with_subaccount helper address '{addr}': {e}"))?;
            return Ok(HelperContract::WithSubaccount(parsed));
        }

        if let Some(addr) = info.erc20_helper_contract_address {
            let parsed = addr
                .parse::<Address>()
                .map_err(|e| format!("invalid erc20 helper address '{addr}': {e}"))?;
            return Ok(HelperContract::Native(parsed));
        }

        Err(format!(
            "minter {} returned no helper contract address in get_minter_info",
            self.cketh_minter_canister
        ))
    }

    async fn eth_helper_contract(&self) -> Result<HelperContract, String> {
        let info = self.minter_info().await?;

        if let Some(addr) = info.deposit_with_subaccount_helper_contract_address {
            let parsed = addr
                .parse::<Address>()
                .map_err(|e| format!("invalid deposit_with_subaccount helper address '{addr}': {e}"))?;
            return Ok(HelperContract::WithSubaccount(parsed));
        }

        if let Some(addr) = info.eth_helper_contract_address {
            let parsed = addr
                .parse::<Address>()
                .map_err(|e| format!("invalid eth helper address '{addr}': {e}"))?;
            return Ok(HelperContract::Native(parsed));
        }

        Err(format!(
            "minter {} returned no ETH helper contract address in get_minter_info",
            self.cketh_minter_canister
        ))
    }

    async fn eip_1559_transaction_price(
        &self,
        ckerc20_ledger_id: Option<Principal>,
    ) -> Result<Eip1559TransactionPrice, String> {
        let args =
            Encode!(&ckerc20_ledger_id.map(|ckerc20_ledger_id| Eip1559TransactionPriceArg { ckerc20_ledger_id }))
                .map_err(|e| format!("encode eip_1559_transaction_price args failed: {e}"))?;
        self.agent
            .call_query::<Eip1559TransactionPrice>(&self.cketh_minter_canister, "eip_1559_transaction_price", args)
            .await
            .map_err(|e| {
                format!(
                    "eip_1559_transaction_price failed for minter {}: {}",
                    self.cketh_minter_canister, e
                )
            })
    }

    async fn cketh_ledger_id(&self) -> Result<Principal, String> {
        let minter_info = self.minter_info().await?;
        minter_info.cketh_ledger_id.ok_or_else(|| {
            format!(
                "minter {} returned no cketh_ledger_id in get_minter_info",
                self.cketh_minter_canister
            )
        })
    }

    async fn token_decimals(&self, token: Address) -> Result<u8, String> {
        self.evm_backend.erc20_decimals_of(token).await
    }

    async fn ensure_minter_allowance(
        &self,
        source_account: &Account,
        ledger: Principal,
        required_allowance: Nat,
    ) -> Result<(), String> {
        let spender = Account {
            owner: self.cketh_minter_canister,
            subaccount: None,
        };
        ensure_icrc2_allowance(
            self.icp_backend.as_ref(),
            ledger,
            source_account,
            spender,
            required_allowance,
            "ckerc20 bridge",
        )
        .await
    }

    /// A burn of `source_account`'s tokens on `ledger` through the minter.
    fn burn_from(&self, source_account: Account, ledger: Principal) -> MinterBurn<'_, B> {
        MinterBurn {
            backend: self.icp_backend.as_ref(),
            ledger,
            account: source_account,
            minter: self.cketh_minter_canister,
            context: "ckerc20 bridge",
        }
    }

    fn with_fee_headroom(amount: &Nat) -> Nat {
        // Keep a modest buffer for quote drift between preflight and withdraw burn.
        amount.clone() + (amount.clone() / Nat::from(5u8))
    }

    /// A return to ICP pays gas from the bridge wallet: one helper call, plus
    /// an approve when the token is an ERC-20. The limits are the ones execution budgets.
    async fn forward_fee_budget(&self, route: &BridgeRouteSpec) -> Result<BridgeFeeBudget, String> {
        let gas_limit = match route.route_kind {
            BridgeRouteKind::EthToCkEth => ETH_FORWARD_HELPER_GAS_LIMIT,
            _ => ETH_FORWARD_HELPER_GAS_LIMIT + u128::from(ERC20_APPROVE_GAS_LIMIT),
        };
        let gas_cost = self.evm_backend.gas_price_wei().await?.saturating_mul(gas_limit);
        Ok(BridgeFeeBudget {
            side_costs: vec![SideCost::new(
                format!("ETH gas for the {} helper deposit", route.source_asset),
                "ETH",
                ETH_DECIMALS,
                Nat::from(gas_cost),
            )],
            ..BridgeFeeBudget::default()
        })
    }

    /// The ckETH a ckERC20 withdrawal needs in the bridge account: the burn
    /// that pays gas, plus the fee of the approve that allows that burn.
    async fn cketh_side_budget(&self, ckerc20_ledger: Principal, cketh_ledger_id: Principal) -> Result<Nat, String> {
        let (burn_budget, approve_fee) = tokio::try_join!(
            self.quoted_cketh_fee_budget(Some(ckerc20_ledger)),
            icrc1_fee_with_context(self.icp_backend.as_ref(), cketh_ledger_id, "ckerc20 bridge")
        )?;
        Ok(burn_budget + approve_fee)
    }

    async fn quoted_cketh_fee_budget(&self, quote_for_ledger: Option<Principal>) -> Result<Nat, String> {
        let fee_quote = self.eip_1559_transaction_price(quote_for_ledger).await?;
        Ok(Self::with_fee_headroom(&fee_quote.max_transaction_fee))
    }

    fn native_cketh_minimum_withdrawal_amount() -> Nat {
        Nat::from(DEFAULT_CKETH_MIN_WITHDRAWAL_WEI)
    }

    fn ensure_native_cketh_withdrawal_minimum(
        route: &BridgeRouteSpec,
        amount_native: &Nat,
        amount: f64,
    ) -> Result<(), BridgeError> {
        let minimum_native = Self::native_cketh_minimum_withdrawal_amount();
        if amount_native < &minimum_native {
            let minimum = nat_units_to_amount_via_core(&minimum_native, ETH_DECIMALS)?;
            return Err(BridgeError::BelowMinimum(format!(
                "{}@{} -> {} amount below minimum withdrawal (amount={} minimum={})",
                route.source_asset, route.source_chain, route.target_asset, amount, minimum
            )));
        }
        Ok(())
    }

    async fn withdraw_erc20_call(&self, args: &WithdrawErc20Arg) -> Result<WithdrawErc20Ret, String> {
        let arg_blob = Encode!(args).map_err(|e| format!("encode withdraw_erc20 args failed: {e}"))?;
        self.agent
            .call_update::<WithdrawErc20Ret>(&self.cketh_minter_canister, "withdraw_erc20", arg_blob)
            .await
            .map_err(|e| {
                format!(
                    "withdraw_erc20 call failed for minter {}: {}",
                    self.cketh_minter_canister, e
                )
            })
    }

    async fn withdraw_eth_call(&self, args: &WithdrawalArg) -> Result<WithdrawalRet, String> {
        let arg_blob = Encode!(args).map_err(|e| format!("encode withdraw_eth args failed: {e}"))?;
        self.agent
            .call_update::<WithdrawalRet>(&self.cketh_minter_canister, "withdraw_eth", arg_blob)
            .await
            .map_err(|e| {
                format!(
                    "withdraw_eth call failed for minter {}: {}",
                    self.cketh_minter_canister, e
                )
            })
    }

    /// Checks a forward ERC20 request, sets the helper allowance and signs the
    /// helper call. The caller holds `forward_submission` until it sends.
    async fn sign_forward_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<(SignedEvmTx, super::mint_events::PendingMintHandle), BridgeError> {
        // Exact approvals replace the wallet's allowance. Defer while a helper
        // may still consume one in the mempool. The RPC nonce check also
        // applies after backend reconstruction.
        if self.evm_backend.has_pending_transactions().await? {
            return Err(BridgeError::Deferred(
                "bridge wallet has pending transactions; retry after inclusion".to_string(),
            ));
        }
        let token_address = parse_evm_token_address(route)?;

        let signer = self.evm_backend.signer_address();
        // Forward bridging spends from the connected EVM wallet only.
        ensure_source_matches_signer(&request.source_address, signer)?;

        let destination_account = expect_icp_destination(route, &request.destination)?;
        // ckETH helper contracts accept principal/subaccount as bytes32 values.
        let (recipient_principal_bytes32, recipient_subaccount_bytes32) = destination_to_bytes32(destination_account);

        // Prefer helper with subaccount support when minter exposes it; fall back to native helper otherwise.
        let helper = self.helper_contract().await?;
        if destination_account.subaccount.is_some() && matches!(helper, HelperContract::Native(_)) {
            return Err(format!(
                "destination {:?} includes an ICP subaccount, but native helper contract does not support subaccount destinations",
                request.destination
            ).into());
        }
        let helper_address = match helper {
            HelperContract::WithSubaccount(address) | HelperContract::Native(address) => address,
        };

        let decimals = self.token_decimals(token_address).await?;
        let amount_base_units = amount_to_base_units_strict(request.amount, decimals)?;
        let signer_balance = self
            .evm_backend
            .erc20_balance_of(token_address, signer)
            .await
            .map_err(|e| format!("ERC20 balanceOf(signer={signer}) failed for token {token_address}: {e}"))?;
        if signer_balance < amount_base_units {
            return Err(format!(
                "bridge amount preflight failed: ERC20 balance is below requested deposit amount (available={} required={} signer={} token={})",
                signer_balance, amount_base_units, signer, token_address
            ).into());
        }
        // Helper must be approved before deposit call can transfer ERC20 from signer.
        let helper_allowance = self
            .evm_backend
            .erc20_allowance_of(token_address, signer, helper_address)
            .await
            .map_err(|e| format!("ERC20 allowance(helper={helper_address}) failed: {e}"))?;
        // USDT refuses to change one non-zero allowance to another, so a leftover
        // allowance goes to zero first. That costs one more approve.
        let clears_allowance = !helper_allowance.is_zero() && helper_allowance < amount_base_units;
        let approves: u128 = if clears_allowance { 2 } else { 1 };

        // The approve and the helper call pay gas from the wallet's own ETH. A
        // short wallet waits for funding instead of failing at broadcast.
        let gas_limit = ETH_FORWARD_HELPER_GAS_LIMIT + approves * u128::from(ERC20_APPROVE_GAS_LIMIT);
        let gas_needed = U256::from(self.evm_backend.gas_price_wei().await?).saturating_mul(U256::from(gas_limit));
        let eth_balance = self.evm_backend.native_balance_of(signer).await?;
        if eth_balance < gas_needed {
            return Err(BridgeError::Deferred(format!(
                "bridge wallet holds {eth_balance} wei ETH, below the {gas_needed} wei of gas the {} return needs",
                route.source_asset
            )));
        }

        if helper_allowance < amount_base_units {
            if clears_allowance {
                self.evm_backend
                    .erc20_approve_and_wait(token_address, helper_address, U256::ZERO)
                    .await
                    .map_err(|e| format!("ERC20 approve(helper={helper_address}, 0) failed: {e}"))?;
            }
            self.evm_backend
                .erc20_approve_and_wait(token_address, helper_address, amount_base_units)
                .await
                .map_err(|e| format!("ERC20 approve(helper={helper_address}) failed: {e}"))?;
        }

        let handle = super::mint_events::PendingMintHandle::prepare(
            self.agent.as_ref(),
            &self.cketh_minter_canister,
            amount_base_units,
            *destination_account,
            route.target_asset,
        )
        .await?;
        let tx = match helper {
            HelperContract::WithSubaccount(address) => {
                self.evm_backend
                    .sign_helper_deposit_with_subaccount(
                        address,
                        token_address,
                        amount_base_units,
                        recipient_principal_bytes32,
                        recipient_subaccount_bytes32,
                    )
                    .await?
            }
            HelperContract::Native(address) => {
                self.evm_backend
                    .sign_helper_deposit_native(address, token_address, amount_base_units, recipient_principal_bytes32)
                    .await?
            }
        };
        Ok((tx, handle))
    }

    /// Submits native ETH forward bridge flow (`ETH@ETH -> ckETH@ICP`).
    ///
    /// Behavior:
    /// - Source must match the configured EVM signer.
    /// - Destination must be an ICP account.
    /// - If the minter exposes `deposit_with_subaccount_helper_contract_address`,
    ///   we call `depositEth(bytes32 principal, bytes32 subaccount)`.
    /// - Otherwise we fall back to `eth_helper_contract_address` and call
    ///   `deposit(bytes32 principal)`, which only supports owner-only destinations.
    ///
    /// Safety invariant:
    /// - Preflight requires `signer_balance >= amount + dynamic gas reserve`
    ///   so we never attempt to bridge the entire ETH balance and strand gas.
    async fn sign_native_forward_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<(SignedEvmTx, super::mint_events::PendingMintHandle), BridgeError> {
        if self.evm_backend.has_pending_transactions().await? {
            return Err(BridgeError::Deferred(
                "bridge wallet has pending transactions; retry after inclusion".to_string(),
            ));
        }
        let signer = self.evm_backend.signer_address();
        ensure_source_matches_signer(&request.source_address, signer)?;

        let destination_account = expect_icp_destination(route, &request.destination)?;
        let (recipient_principal_bytes32, recipient_subaccount_bytes32) = destination_to_bytes32(destination_account);

        let helper = self.eth_helper_contract().await?;
        if destination_account.subaccount.is_some() && matches!(helper, HelperContract::Native(_)) {
            return Err(format!(
                "destination {:?} includes an ICP subaccount, but native ETH helper contract does not support subaccount destinations",
                request.destination
            ).into());
        }

        let amount_wei = amount_to_base_units_strict(request.amount, ETH_DECIMALS)?;
        let gas_reserve = self
            .evm_backend
            .native_tx_gas_reserve(ETH_FORWARD_HELPER_GAS_LIMIT)
            .await?;
        let required_balance = amount_wei
            .checked_add(gas_reserve)
            .ok_or_else(|| "ETH bridge amount plus gas reserve overflowed U256".to_string())?;
        let signer_balance = self
            .evm_backend
            .native_balance_of(signer)
            .await
            .map_err(|e| format!("native ETH balance preflight failed for signer={signer}: {e}"))?;
        if signer_balance < required_balance {
            return Err(format!(
                "bridge amount preflight failed: ETH balance is below requested deposit amount plus gas reserve (available={} required={} amount={} gas_reserve={} signer={})",
                signer_balance, required_balance, amount_wei, gas_reserve, signer
            ).into());
        }

        let handle = super::mint_events::PendingMintHandle::prepare(
            self.agent.as_ref(),
            &self.cketh_minter_canister,
            amount_wei,
            *destination_account,
            route.target_asset,
        )
        .await?;
        let tx = match helper {
            HelperContract::WithSubaccount(address) => {
                self.evm_backend
                    .sign_helper_deposit_eth_with_subaccount(
                        address,
                        amount_wei,
                        recipient_principal_bytes32,
                        recipient_subaccount_bytes32,
                    )
                    .await?
            }
            HelperContract::Native(address) => {
                self.evm_backend
                    .sign_helper_deposit_eth_native(address, amount_wei, recipient_principal_bytes32)
                    .await?
            }
        };
        Ok((tx, handle))
    }

    /// Signs the helper call of a forward route. It sends nothing.
    async fn sign_forward(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<(SignedEvmTx, super::mint_events::PendingMintHandle), BridgeError> {
        match route.route_kind {
            BridgeRouteKind::CkEthErc20Forward => self.sign_forward_bridge(route, request).await,
            BridgeRouteKind::EthToCkEth => self.sign_native_forward_bridge(route, request).await,
            _ => Err(format!(
                "route {}@{} -> {} has no signed helper call",
                route.source_asset, route.source_chain, route.target_asset
            )
            .into()),
        }
    }

    /// The one-shot forward flow: sign, then broadcast at once.
    async fn submit_signed_forward(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<BridgeSubmission, BridgeError> {
        let _submission = self.forward_submission.lock().await;
        let (tx, handle) = self.sign_forward(route, request).await?;
        match self.evm_backend.broadcast(&tx).await {
            // Completion is tracked through get_bridge_status.
            Broadcast::Sent => Ok(BridgeSubmission {
                bridge_id: handle.bridge_id(tx.hash)?,
            }),
            // A send error does not prove the transaction stayed local. A
            // repeat after it lands would deposit the same funds twice.
            Broadcast::Unknown(error) => Err(BridgeError::Ambiguous(format!(
                "helper deposit {:#x} has no decided answer: {error}",
                tx.hash
            ))),
        }
    }

    async fn submit_reverse_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<BridgeSubmission, BridgeError> {
        // Held until the withdraw spends the allowances it reads and sets.
        let _submission = self.reverse_submission.lock().await;
        let (source_account, cketh_ledger_id, withdraw_args) = self
            .prepare_reverse_bridge(route, request)
            .await
            .map_err(BridgeError::before_call)?;

        let first_try = self.withdraw_erc20_call(&withdraw_args).await?;
        let result = match first_try {
            ok @ WithdrawErc20Ret::Ok(_) => ok,
            WithdrawErc20Ret::Err(WithdrawErc20Error::CkEthLedgerError {
                error: LedgerError::InsufficientAllowance { failed_burn_amount, .. },
            }) => {
                // If fee drift exceeded pre-approved allowance, re-approve based on the
                // failed burn amount and retry once.
                let retry_fee_budget = Self::with_fee_headroom(&failed_burn_amount);
                self.ensure_minter_allowance(&source_account, cketh_ledger_id, retry_fee_budget)
                    .await
                    .map_err(BridgeError::Refused)?;
                self.withdraw_erc20_call(&withdraw_args).await?
            }
            err @ WithdrawErc20Ret::Err(_) => err,
        };

        match result {
            // Both block indexes identify the ICP-side withdrawal request.
            WithdrawErc20Ret::Ok(request_id) => Ok(BridgeSubmission {
                bridge_id: format!(
                    "ic-withdraw:{}:{}",
                    request_id.ckerc20_block_index, request_id.cketh_block_index
                ),
            }),
            WithdrawErc20Ret::Err(err) => Err(err.into()),
        }
    }

    /// Checks the reverse ERC20 request and sets both minter allowances. It
    /// does not call the minter's withdraw.
    async fn prepare_reverse_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<(Account, Principal, WithdrawErc20Arg), String> {
        let source_account = parse_source_icp_account(&request.source_address)?;
        // Reverse flow is restricted to the configured bridge owner principal.
        ensure_source_matches_bridge_owner(&source_account, self.bridge_ic_owner_principal)?;

        let destination = expect_evm_destination(route, &request.destination)?;

        let ckerc20_ledger_id = parse_ckerc20_ledger_id(route)?;
        let ckusdc_decimals =
            icrc1_decimals_with_context(self.icp_backend.as_ref(), ckerc20_ledger_id, "ckerc20 bridge").await?;
        let amount_native = amount_to_nat_units_strict(request.amount, ckusdc_decimals)?;
        let cketh_ledger_id = self.cketh_ledger_id().await?;
        let required_fee_budget = match &request.provider_fee_budget_native_units {
            Some(quoted) => quoted.clone(),
            None => self.cketh_side_budget(ckerc20_ledger_id, cketh_ledger_id).await?,
        };

        // Minter withdraw burns ckERC20 and consumes ckETH for the EVM execution fee.
        let available_cketh = icrc1_balance_with_context(
            self.icp_backend.as_ref(),
            cketh_ledger_id,
            &source_account,
            "ckerc20 bridge",
        )
        .await?;
        if available_cketh < required_fee_budget {
            let cketh_decimals =
                icrc1_decimals_with_context(self.icp_backend.as_ref(), cketh_ledger_id, "ckerc20 bridge")
                    .await
                    .unwrap_or(18);
            let available_formatted = nat_units_to_amount_via_core(&available_cketh, cketh_decimals)?;
            let required_formatted = nat_units_to_amount_via_core(&required_fee_budget, cketh_decimals)?;
            return Err(format!(
                "bridge fee preflight failed: ckETH balance is below required transaction fee budget (available={} required={} source={})",
                available_formatted, required_formatted, request.source_address
            ));
        }

        // The ckERC20 burn: its balance check and its allowance.
        self.burn_from(source_account, ckerc20_ledger_id)
            .fund(&amount_native)
            .await?;
        // Approve ckETH fee budget quoted by minter.
        self.ensure_minter_allowance(&source_account, cketh_ledger_id, required_fee_budget)
            .await?;

        let withdraw_args = WithdrawErc20Arg {
            ckerc20_ledger_id,
            recipient: destination.to_string(),
            from_cketh_subaccount: None,
            from_ckerc20_subaccount: None,
            amount: amount_native,
        };
        Ok((source_account, cketh_ledger_id, withdraw_args))
    }

    /// Submits native reverse bridge flow (`ckETH@ICP -> ETH@ETH`).
    ///
    /// Behavior:
    /// - Source must be the configured bridge ICP owner account with `subaccount = None`.
    /// - Destination must be an EVM address.
    /// - Uses the ckETH ledger from route metadata and calls minter `withdraw_eth`.
    ///
    /// Preflight and approval:
    /// - Requires source ckETH balance to cover
    ///   `withdraw_amount + ICRC-1 approve fee + quoted minter tx fee budget`.
    /// - Ensures minter allowance for `withdraw_amount + quoted fee budget` before submission.
    ///
    /// Submission handle:
    /// - Returns bridge id in `ic-withdraw-eth:<block_index>` format for status tracking.
    async fn submit_native_reverse_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<BridgeSubmission, BridgeError> {
        // Held until the withdraw spends the allowances it reads and sets.
        let _submission = self.reverse_submission.lock().await;
        let withdraw_args = self
            .prepare_native_reverse_bridge(route, request)
            .await
            .map_err(BridgeError::before_call)?;

        match self.withdraw_eth_call(&withdraw_args).await? {
            WithdrawalRet::Ok(request_id) => Ok(BridgeSubmission {
                bridge_id: format!("ic-withdraw-eth:{}", request_id.block_index),
            }),
            WithdrawalRet::Err(err) => Err(err.into()),
        }
    }

    /// Checks the native reverse request and sets the minter allowance. It
    /// does not call the minter's withdraw.
    async fn prepare_native_reverse_bridge(
        &self,
        route: &BridgeRouteSpec,
        request: &BridgeRequest,
    ) -> Result<WithdrawalArg, BridgeError> {
        let source_account = parse_source_icp_account(&request.source_address)?;
        ensure_source_matches_bridge_owner(&source_account, self.bridge_ic_owner_principal)?;

        let destination = expect_evm_destination(route, &request.destination)?;
        let cketh_ledger_id = parse_ckerc20_ledger_id(route)?;
        let amount_native = amount_to_nat_units_strict(request.amount, ETH_DECIMALS)?;
        Self::ensure_native_cketh_withdrawal_minimum(route, &amount_native, request.amount)?;
        // The minter burns exactly `amount` and sends `amount - gas`.
        self.burn_from(source_account, cketh_ledger_id)
            .fund(&amount_native)
            .await?;

        Ok(WithdrawalArg {
            amount: amount_native,
            recipient: destination.to_string(),
            from_subaccount: None,
        })
    }
}

impl<A, B, E> CkErc20BridgeBackend<A, B, E>
where
    A: PipelineAgent,
    B: IcpBackend,
    E: BridgeEvmBackend,
{
    /// The reverse route and the account whose withdrawals the minter records.
    /// Forward routes leave no minter withdrawal, so they return `None`.
    fn reverse_route_source(request: &BridgeRequest) -> Result<Option<(&'static BridgeRouteSpec, Account)>, String> {
        let route = resolve_cketh_route_for_request(request)?;
        if !route.route_kind.is_cketh_reverse() {
            return Ok(None);
        }
        Ok(Some((route, parse_source_icp_account(&request.source_address)?)))
    }

    /// The minter's record of one withdrawal as a bridge status. Only a
    /// finalized, successful Ethereum transaction completes the bridge.
    async fn withdrawal_progress(&self, withdrawal_id: u64) -> Result<BridgeStatus, BridgeError> {
        let records: Vec<WithdrawalProgress> = self
            .withdrawal_records(WithdrawalSearchParameter::ByWithdrawalId(withdrawal_id), false)
            .await
            .map_err(BridgeError::Unreadable)?;
        let Some(record) = records.into_iter().find(|record| record.withdrawal_id == withdrawal_id) else {
            return Ok(BridgeStatus::Unknown);
        };
        Ok(match record.status {
            MinterWithdrawalStatus::Pending | MinterWithdrawalStatus::TxCreated => BridgeStatus::Pending,
            MinterWithdrawalStatus::TxSent(tx) => {
                log::debug!(
                    "[ckerc20 bridge] withdrawal {withdrawal_id} is on Ethereum in {}, not final yet",
                    tx.transaction_hash
                );
                BridgeStatus::Pending
            }
            MinterWithdrawalStatus::TxFinalized(TxFinalizedStatus::Success { transaction_hash, .. }) => {
                log::info!("[ckerc20 bridge] withdrawal {withdrawal_id} is final on Ethereum in {transaction_hash}");
                BridgeStatus::Completed
            }
            MinterWithdrawalStatus::TxFinalized(TxFinalizedStatus::PendingReimbursement(tx)) => {
                log::warn!(
                    "[ckerc20 bridge] withdrawal {withdrawal_id} failed on Ethereum in {} and waits for its reimbursement",
                    tx.transaction_hash
                );
                BridgeStatus::Pending
            }
            MinterWithdrawalStatus::TxFinalized(TxFinalizedStatus::Reimbursed {
                transaction_hash,
                reimbursed_amount,
                reimbursed_in_block,
            }) => BridgeStatus::Canceled {
                reason: Some(format!(
                    "the minter reimbursed withdrawal {withdrawal_id} ({reimbursed_amount} units in block {reimbursed_in_block}) after Ethereum transaction {transaction_hash} failed"
                )),
            },
        })
    }

    /// Every withdrawal the minter holds for `sender`. A certified read goes
    /// through consensus, so a negative answer is safe to act on.
    async fn minter_withdrawals(&self, sender: &Account, certified: bool) -> Result<Vec<WithdrawalDetail>, String> {
        self.withdrawal_records(WithdrawalSearchParameter::BySenderAccount(*sender), certified)
            .await
    }

    /// The minter's withdrawal records for one search, read as `T`.
    async fn withdrawal_records<T: CandidType + DeserializeOwned + Send + 'static>(
        &self,
        search: WithdrawalSearchParameter,
        certified: bool,
    ) -> Result<Vec<T>, String> {
        let arg = Encode!(&search).map_err(|e| format!("encode withdrawal_status args failed: {e}"))?;
        let minter = &self.cketh_minter_canister;
        let result = if certified {
            self.agent.call_update::<Vec<T>>(minter, "withdrawal_status", arg).await
        } else {
            self.agent.call_query::<Vec<T>>(minter, "withdrawal_status", arg).await
        };
        result.map_err(|e| format!("withdrawal_status call failed for minter {minter}: {e}"))
    }
}

#[async_trait]
impl<A, B, E> BridgeBackend for CkErc20BridgeBackend<A, B, E>
where
    A: PipelineAgent,
    B: IcpBackend,
    E: BridgeEvmBackend,
{
    async fn get_gas_balance(&self, chain: &str, address: &str) -> Result<f64, String> {
        if !chain.eq_ignore_ascii_case("ETH") {
            return Err(format!("the ckETH bridge holds no gas on chain '{chain}'"));
        }
        let owner = address
            .parse::<Address>()
            .map_err(|e| format!("invalid gas wallet address '{address}': {e}"))?;
        let balance = self
            .evm_backend
            .native_balance_of(owner)
            .await
            .map_err(|e| format!("native ETH balance failed for owner {owner}: {e}"))?;
        base_units_to_amount_via_core(balance, ETH_DECIMALS)
    }

    async fn payment_in_transaction(
        &self,
        asset: &str,
        chain: &str,
        address: &str,
        transaction: &str,
    ) -> Result<TransactionPayment, String> {
        let route = resolve_cketh_forward_route_by_source(asset, chain)
            .ok_or_else(|| format!("no payment read for {asset}@{chain} in the ckETH minter bridge backend"))?;
        let recipient = address
            .parse::<Address>()
            .map_err(|e| format!("invalid address '{address}': {e}"))?;
        let tx_hash = transaction
            .trim()
            .parse::<TxHash>()
            .map_err(|e| format!("invalid transaction hash '{transaction}': {e}"))?;
        let (token, decimals) = if route.route_kind == BridgeRouteKind::EthToCkEth {
            (None, ETH_DECIMALS)
        } else {
            let token = parse_evm_token_address(route)?;
            (Some(token), self.token_decimals(token).await?)
        };
        Ok(
            match self.evm_backend.transaction_payment(tx_hash, token, recipient).await? {
                EvmPayment::NotOnChain => TransactionPayment::NotOnChain,
                EvmPayment::Reverted => TransactionPayment::Reverted,
                EvmPayment::NotVisible => TransactionPayment::NotVisible,
                EvmPayment::Paid(base_units) => {
                    TransactionPayment::Paid(base_units_to_amount_via_core(base_units, decimals)?)
                }
            },
        )
    }

    async fn get_source_balance(&self, asset: &str, chain: &str, address: &str) -> Result<f64, String> {
        if let Some(route) = resolve_cketh_forward_route_by_source(asset, chain) {
            if route.route_kind == BridgeRouteKind::EthToCkEth {
                let owner = address
                    .parse::<Address>()
                    .map_err(|e| format!("invalid source address '{address}': {e}"))?;
                let balance = self
                    .evm_backend
                    .native_balance_of(owner)
                    .await
                    .map_err(|e| format!("native ETH balance failed for owner {owner}: {e}"))?;
                let gas_reserve = self
                    .evm_backend
                    .native_tx_gas_reserve(ETH_FORWARD_HELPER_GAS_LIMIT)
                    .await?;
                let bridgeable = balance.saturating_sub(gas_reserve);
                return base_units_to_amount_via_core(bridgeable, ETH_DECIMALS);
            }

            let token_address = parse_evm_token_address(route)?;
            let owner = address
                .parse::<Address>()
                .map_err(|e| format!("invalid source address '{address}': {e}"))?;

            let base_units = self
                .evm_backend
                .erc20_balance_of(token_address, owner)
                .await
                .map_err(|e| format!("ERC20 balanceOf failed for token {token_address}: {e}"))?;
            let decimals = self.token_decimals(token_address).await?;
            return base_units_to_amount_via_core(base_units, decimals);
        }

        if let Some(route) = resolve_cketh_reverse_route_by_source(asset, chain) {
            let ledger_id = parse_ckerc20_ledger_id(route)?;
            let source_account = parse_source_icp_account(address)?;
            let decimals = icrc1_decimals_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge").await?;
            let balance =
                icrc1_balance_with_context(self.icp_backend.as_ref(), ledger_id, &source_account, "ckerc20 bridge")
                    .await?;
            return nat_units_to_amount_via_core(&balance, decimals);
        }

        Err(format!(
            "unsupported source route {}@{} for ckETH minter bridge backend",
            asset, chain
        ))
    }

    async fn source_fee_due(
        &self,
        asset: &str,
        chain: &str,
        target_asset: &str,
        source_address: &str,
        amount: f64,
    ) -> Result<f64, String> {
        let burn = resolve_cketh_reverse_route_by_source(asset, chain).filter(|route| {
            route.target_asset.eq_ignore_ascii_case(target_asset)
                && matches!(
                    route.route_kind,
                    BridgeRouteKind::CkEthErc20Reverse | BridgeRouteKind::CkEthToEth
                )
        });
        let Some(route) = burn else {
            return Ok(self.get_fee_budget(asset, chain, target_asset).await?.source_fee_budget);
        };
        let source_account = parse_source_icp_account(source_address)?;
        let ledger_id = parse_ckerc20_ledger_id(route)?;
        let decimals = icrc1_decimals_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge").await?;
        let amount_native = amount_to_nat_units_strict(amount, decimals)?;
        let fee = self
            .burn_from(source_account, ledger_id)
            .approve_fee_due(&amount_native)
            .await?;
        nat_units_to_amount_via_core(&fee, decimals)
    }

    async fn get_source_fee_budget(&self, asset: &str, chain: &str, target_asset: &str) -> Result<f64, String> {
        // A native ETH return keeps its gas reserve in the wallet: the same
        // reserve `get_source_balance` takes off the bridgeable balance.
        if let Some(route) = resolve_cketh_forward_route_by_source(asset, chain)
            && route.route_kind == BridgeRouteKind::EthToCkEth
            && route.target_asset.eq_ignore_ascii_case(target_asset)
        {
            let gas_reserve = self
                .evm_backend
                .native_tx_gas_reserve(ETH_FORWARD_HELPER_GAS_LIMIT)
                .await?;
            return base_units_to_amount_via_core(gas_reserve, ETH_DECIMALS);
        }
        let Some(route) = resolve_cketh_reverse_route_by_source(asset, chain) else {
            return Ok(0.0);
        };

        if !route.target_asset.eq_ignore_ascii_case(target_asset) {
            return Ok(0.0);
        }

        match route.route_kind {
            BridgeRouteKind::CkEthErc20Reverse => {
                let ledger_id = parse_ckerc20_ledger_id(route)?;
                let (decimals, approve_fee) = tokio::try_join!(
                    icrc1_decimals_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge"),
                    icrc1_fee_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge")
                )?;
                nat_units_to_amount_via_core(&approve_fee, decimals)
            }
            BridgeRouteKind::CkEthToEth => {
                let ledger_id = parse_ckerc20_ledger_id(route)?;
                let (approve_fee, withdrawal_fee_budget) = tokio::try_join!(
                    icrc1_fee_with_context(self.icp_backend.as_ref(), ledger_id, "cketh bridge"),
                    self.quoted_cketh_fee_budget(None)
                )?;
                let total_budget = approve_fee + withdrawal_fee_budget;
                nat_units_to_amount_via_core(&total_budget, ETH_DECIMALS)
            }
            _ => Ok(0.0),
        }
    }

    async fn get_destination_fee_budget(&self, asset: &str, chain: &str, target_asset: &str) -> Result<f64, String> {
        let Some(route) = resolve_cketh_reverse_route_by_source(asset, chain) else {
            return Ok(0.0);
        };

        if !route.target_asset.eq_ignore_ascii_case(target_asset) {
            return Ok(0.0);
        }

        if route.route_kind != BridgeRouteKind::CkEthToEth {
            return Ok(0.0);
        }

        let withdrawal_fee_budget = self.quoted_cketh_fee_budget(None).await?;
        nat_units_to_amount_via_core(&withdrawal_fee_budget, ETH_DECIMALS)
    }

    async fn get_fee_budget(&self, asset: &str, chain: &str, target_asset: &str) -> Result<BridgeFeeBudget, String> {
        if let Some(route) = resolve_cketh_forward_route_by_source(asset, chain)
            && route.target_asset.eq_ignore_ascii_case(target_asset)
        {
            return self.forward_fee_budget(route).await;
        }
        let Some(route) = resolve_cketh_reverse_route_by_source(asset, chain) else {
            return Ok(BridgeFeeBudget::default());
        };

        if !route.target_asset.eq_ignore_ascii_case(target_asset) {
            return Ok(BridgeFeeBudget::default());
        }

        match route.route_kind {
            BridgeRouteKind::CkEthErc20Reverse => {
                let ledger_id = parse_ckerc20_ledger_id(route)?;
                let cketh_ledger_id = self.cketh_ledger_id().await?;
                let (decimals, approve_fee, withdrawal_fee_budget) = tokio::try_join!(
                    icrc1_decimals_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge"),
                    icrc1_fee_with_context(self.icp_backend.as_ref(), ledger_id, "ckerc20 bridge"),
                    self.cketh_side_budget(ledger_id, cketh_ledger_id)
                )?;
                Ok(BridgeFeeBudget {
                    source_fee_budget: nat_units_to_amount_via_core(&approve_fee, decimals)?,
                    destination_fee_budget: 0.0,
                    side_costs: vec![SideCost::new(
                        "ckETH for the ERC-20 withdrawal gas",
                        "ETH",
                        ETH_DECIMALS,
                        withdrawal_fee_budget.clone(),
                    )],
                    provider_fee_budget_native_units: Some(withdrawal_fee_budget),
                })
            }
            BridgeRouteKind::CkEthToEth => {
                let ledger_id = parse_ckerc20_ledger_id(route)?;
                let (approve_fee, withdrawal_fee_budget) = tokio::try_join!(
                    icrc1_fee_with_context(self.icp_backend.as_ref(), ledger_id, "cketh bridge"),
                    self.quoted_cketh_fee_budget(None)
                )?;
                // The minter burns exactly `amount` and takes the gas out of it,
                // so the bridge account keeps only the approve fee back.
                Ok(BridgeFeeBudget {
                    source_fee_budget: nat_units_to_amount_via_core(&approve_fee, ETH_DECIMALS)?,
                    destination_fee_budget: nat_units_to_amount_via_core(&withdrawal_fee_budget, ETH_DECIMALS)?,
                    provider_fee_budget_native_units: Some(withdrawal_fee_budget),
                    side_costs: Vec::new(),
                })
            }
            _ => Ok(BridgeFeeBudget::default()),
        }
    }

    async fn get_minimum_bridge_amount(&self, asset: &str, chain: &str, target_asset: &str) -> Result<f64, String> {
        let Some(route) = resolve_cketh_reverse_route_by_source(asset, chain) else {
            return Ok(0.0);
        };

        if !route.target_asset.eq_ignore_ascii_case(target_asset) {
            return Ok(0.0);
        }

        if route.route_kind != BridgeRouteKind::CkEthToEth {
            return Ok(0.0);
        }

        let minimum_native = Self::native_cketh_minimum_withdrawal_amount();
        nat_units_to_amount_via_core(&minimum_native, ETH_DECIMALS)
    }

    /// Executes a ckETH minter bridge submission for native ETH/ckETH and ckERC20 routes.
    ///
    /// Returns a [`BridgeSubmission`] with:
    /// - EVM tx hash for forward helper deposits.
    /// - `ic-withdraw:<ckerc20_block>:<cketh_block>` handle for reverse minter withdrawals.
    ///
    /// The method performs route validation and preflight checks before sending any
    /// on-chain/canister state-changing calls.
    async fn submit_bridge(&self, request: BridgeRequest) -> Result<BridgeSubmission, BridgeError> {
        // Resolve route metadata once; it validates asset/chain pair and destination kind.
        let route = resolve_cketh_route_for_request(&request)?;
        match route.route_kind {
            BridgeRouteKind::CkEthErc20Forward | BridgeRouteKind::EthToCkEth => {
                self.submit_signed_forward(route, &request).await
            }
            BridgeRouteKind::CkEthErc20Reverse => self.submit_reverse_bridge(route, &request).await,
            BridgeRouteKind::CkEthToEth => self.submit_native_reverse_bridge(route, &request).await,
            _ => Err(format!(
                "route {}@{} -> {} is not supported by CkErc20BridgeBackend",
                route.source_asset, route.source_chain, route.target_asset
            )
            .into()),
        }
    }

    async fn prepare_bridge_send(&self, request: &BridgeRequest) -> Result<BridgeSend, BridgeError> {
        let route = resolve_cketh_route_for_request(request)?;
        // Held until the send is signed, so two rows cannot sign one nonce.
        let _submission = self.forward_submission.lock().await;
        let (tx, handle) = self.sign_forward(route, request).await?;
        Ok(BridgeSend {
            send: evm_prepared_send(&tx)?,
            handle: handle.encode()?,
        })
    }

    async fn track_deposit(
        &self,
        _asset: &str,
        _chain: &str,
        _destination: &BridgeDestination,
        handle: &str,
        receipt: &str,
    ) -> Result<DepositNotice, String> {
        // The minter finds a helper deposit in its own logs; the saved
        // handle and the hash name it.
        let hash = receipt
            .parse::<TxHash>()
            .map_err(|e| format!("invalid helper deposit hash `{receipt}`: {e}"))?;
        let bridge_id = super::mint_events::PendingMintHandle::decode(handle)?.bridge_id(hash)?;
        Ok(DepositNotice::Accepted(BridgeSubmission { bridge_id }))
    }

    async fn prepare_submission(&self, request: &BridgeRequest) -> Result<Option<u64>, String> {
        let Some((_, source_account)) = Self::reverse_route_source(request)? else {
            return Ok(None);
        };
        // A stale cursor only widens the later search, so a plain query is enough.
        let withdrawals = self.minter_withdrawals(&source_account, false).await?;
        Ok(Some(withdrawals.iter().map(|w| w.withdrawal_id).max().unwrap_or(0)))
    }

    async fn find_submissions(
        &self,
        request: &BridgeRequest,
        cursor: u64,
        claimed_bridge_ids: &[String],
    ) -> Result<Vec<BridgeSubmissionCandidate>, String> {
        let Some((route, source_account)) = Self::reverse_route_source(request)? else {
            return Err(format!(
                "route {}@{} -> {} leaves no minter withdrawal record to look up",
                request.asset, request.source_chain, request.target_asset
            ));
        };
        let decimals = match route.route_kind {
            BridgeRouteKind::CkEthToEth => ETH_DECIMALS,
            _ => {
                let ledger = parse_ckerc20_ledger_id(route)?;
                icrc1_decimals_with_context(self.icp_backend.as_ref(), ledger, "ckerc20 bridge").await?
            }
        };
        let amount_native = amount_to_nat_units_strict(request.amount, decimals)?;
        let destination = expect_evm_destination(route, &request.destination)?.to_string();
        let claimed: HashSet<u64> = claimed_bridge_ids
            .iter()
            .filter_map(|id| minter_withdrawal_id(id))
            .collect();
        let subaccount = source_account.subaccount.as_ref().map(|bytes| bytes.as_slice());

        let mut candidates: Vec<BridgeSubmissionCandidate> = self
            .minter_withdrawals(&source_account, true)
            .await?
            .into_iter()
            .filter(|w| {
                w.withdrawal_id > cursor
                    && !claimed.contains(&w.withdrawal_id)
                    && w.from == source_account.owner
                    && w.from_subaccount.as_deref() == subaccount
                    && w.token_symbol.eq_ignore_ascii_case(route.source_asset)
                    && w.withdrawal_amount == amount_native
                    && w.recipient_address.eq_ignore_ascii_case(&destination)
            })
            .map(|w| BridgeSubmissionCandidate {
                bridge_id: recovered_bridge_id(route.route_kind, w.withdrawal_id),
                sequence: w.withdrawal_id,
            })
            .collect();
        candidates.sort_by_key(|candidate| candidate.sequence);
        Ok(candidates)
    }

    async fn get_bridge_status(&self, bridge_id: &str) -> Result<BridgeStatus, BridgeError> {
        if bridge_id.starts_with("ic-withdraw:") || bridge_id.starts_with("ic-withdraw-eth:") {
            let withdrawal_id = minter_withdrawal_id(bridge_id)
                .ok_or_else(|| BridgeError::Other(format!("bridge id {bridge_id} names no minter withdrawal")))?;
            return self.withdrawal_progress(withdrawal_id).await;
        }

        // New handles persist the audit-log boundary taken before submission.
        // Older WALs contain only a hash and must scan from genesis; never treat
        // those receipts as completed just because their helper call succeeded.
        let (event_start, transaction_hash, expectation) = super::mint_events::parse_bridge_id(bridge_id)?;
        let tx_hash = transaction_hash
            .parse::<TxHash>()
            .map_err(|e| format!("invalid bridge id '{}': expected EVM tx hash: {e}", bridge_id))?;

        let receipt = self.evm_backend.receipt_status(tx_hash).await.map_err(|e| {
            BridgeError::Unreadable(format!(
                "failed to fetch transaction receipt for bridge id '{bridge_id}': {e}"
            ))
        })?;

        let Some(receipt) = receipt else {
            return Ok(BridgeStatus::Pending);
        };

        if receipt.success {
            let status = super::mint_events::status(
                self.agent.as_ref(),
                &self.cketh_minter_canister,
                event_start,
                transaction_hash,
            )
            .await?;
            if let BridgeStatus::Minted(receipt) = &status {
                if expectation.as_ref().is_some_and(|expected| !expected.matches(receipt)) {
                    return Err("mint evidence does not match the submitted amount, token and destination".into());
                }
            }
            return Ok(status);
        }

        Ok(BridgeStatus::Failed {
            reason: Some(format!(
                "bridge transaction {} reverted in block {}",
                bridge_id,
                receipt.block_number.unwrap_or_default()
            )),
        })
    }
}

#[cfg(test)]
#[path = "ckerc20_bridge_tests.rs"]
mod ckerc20_bridge_tests;
