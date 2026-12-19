//! Calls for collateral that the bot holds as supply shares: pool liquidity, the position, the withdraw, and the ledger check for the payout.
use std::sync::Arc;

use async_trait::async_trait;
use candid::{Decode, Encode, Nat, Principal};
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::LedgerHistoryBackend;
use liquidium_pipeline_connectors::pipeline_agent::{PipelineAgent, UpdateFailure};
use liquidium_pipeline_core::ray_math::{RAY, WadRayMath};
use liquidium_pipeline_core::tokens::chain_token::ChainToken;
use liquidium_pipeline_core::types::protocol_types::{
    IcpCallerAuth, LendingOutflow, LendingPositionView, LendingSignature, LendingWithdrawRequest, ProtocolError,
    SignedLendingWithdraw, WithdrawDestination,
};

pub use super::withdrawal_payout::PayoutQuery;
use super::withdrawal_payout::{PayoutEvidence, find_payout};

/// The canister accepts an expiry of at most 300 s ahead, and refuses a withdraw after its expiry.
pub(crate) const WITHDRAW_EXPIRY_SECS: i64 = 60;

/// A withdraw that the canister accepted. The tokens arrive later, in a transfer that the pool sends.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WithdrawAccepted {
    pub accepted_at: Option<i64>,
    pub outflow_id: String,
    /// The amount that left the position. The destination receives this amount minus the ledger fees of the pool.
    pub amount: Nat,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WithdrawFailure {
    /// The canister rejected the call. The position did not change, for example when the pool has no liquidity.
    NotExecuted(String),
    /// The canister answered with an error before it changed the position.
    Refused(ProtocolError),
    /// The call possibly ran. The bot reads the position before a new withdraw.
    Ambiguous(String),
}

pub(crate) fn withdrawal_args(
    caller: Principal,
    profile: Principal,
    pool: Principal,
    amount: Nat,
    destination: Principal,
    expiry_timestamp: u64,
) -> Result<Vec<u8>, WithdrawFailure> {
    let request = SignedLendingWithdraw {
        data: LendingWithdrawRequest {
            expiry_timestamp,
            account: WithdrawDestination::Native(destination),
            pool_id: pool,
            amount,
        },
        signature_info: LendingSignature::IcpCaller(IcpCallerAuth {
            principal: caller,
            subaccount: None,
        }),
    };
    // The bot sends nothing when it cannot encode the request.
    Encode!(&profile, &request).map_err(|error| WithdrawFailure::NotExecuted(error.to_string()))
}

pub(crate) fn decode_withdrawal(reply: &[u8]) -> Result<WithdrawAccepted, WithdrawFailure> {
    match Decode!(reply, Result<LendingOutflow, ProtocolError>) {
        Ok(Ok(outflow)) => Ok(WithdrawAccepted {
            accepted_at: None,
            outflow_id: outflow.id,
            amount: outflow.amount,
        }),
        Ok(Err(error)) => Err(WithdrawFailure::Refused(error)),
        Err(error) => Err(WithdrawFailure::Ambiguous(format!(
            "withdraw reply not readable: {error}"
        ))),
    }
}

/// A supply position: its value now, and its share count.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SharePosition {
    /// Identifies the ledger from the caller's resolved pool or token metadata.
    pub ledger: Principal,
    pub native: Nat,
    /// Only a deposit, a share payout or a withdraw changes this number. Interest does not change it.
    pub shares: Nat,
    /// Returns the current lending index, or None for older canister responses.
    pub lending_index: Option<Nat>,
}

impl SharePosition {
    /// Returns the known lending index, treating a returned zero as one RAY.
    pub fn normalized_lending_index(&self) -> Option<Nat> {
        self.lending_index.as_ref().map(|index| {
            if *index == 0u8 {
                Nat::from(RAY)
            } else {
                index.clone()
            }
        })
    }

    /// Values the seized shares after Lending rounds them down, before token-transfer fees.
    pub(crate) fn rounded_collateral(&self, native: &Nat) -> Option<Nat> {
        let index = self.normalized_lending_index()?;
        let shares = if native >= &self.shares.ray_mul(&index) {
            self.shares.clone()
        } else {
            (native.clone() * RAY / index.clone()).min(self.shares.clone())
        };
        Some(shares * index / RAY)
    }
}

#[cfg_attr(test, mockall::automock)]
#[async_trait]
pub trait SharePositions: Send + Sync {
    /// Returns the tokens that the pool can pay now.
    async fn available_liquidity(&self, pool: Principal) -> Result<Nat, String>;
    /// Returns the supply position with the known ledger, or zeros when there is none, without another lookup.
    async fn position(&self, profile: Principal, pool: Principal, ledger: Principal) -> Result<SharePosition, String>;
    /// Reads the position through consensus for recovery based on a before-and-after share count.
    async fn confirmed_position(
        &self,
        profile: Principal,
        pool: Principal,
        ledger: Principal,
    ) -> Result<SharePosition, String>;
    /// Withdraws `amount` to `destination` with the exact saved expiry in Unix seconds.
    /// The canister pays at most the whole position.
    async fn withdraw(
        &self,
        profile: Principal,
        pool: Principal,
        amount: Nat,
        destination: Principal,
        expiry_timestamp: u64,
    ) -> Result<WithdrawAccepted, WithdrawFailure>;
    /// Returns the index of the newest transaction of `destination` on the token's ledger, or 0 when it has none.
    async fn newest_index(&self, token: ChainToken, destination: Principal) -> Result<u64, String>;
    /// Returns the amount that the payout put into the destination, or `None` while it has not arrived.
    async fn arrived(&self, query: PayoutQuery) -> Result<Option<Nat>, String>;
}

pub struct LendingSharePositions<A: PipelineAgent> {
    agent: Arc<A>,
    history: Arc<dyn LedgerHistoryBackend>,
    lending_canister: Principal,
    /// The principal that signs the calls. The canister requires it as the signer of a withdraw.
    caller: Principal,
}

impl<A: PipelineAgent> LendingSharePositions<A> {
    pub fn new(
        agent: Arc<A>,
        history: Arc<dyn LedgerHistoryBackend>,
        lending_canister: Principal,
        caller: Principal,
    ) -> Self {
        Self {
            agent,
            history,
            lending_canister,
            caller,
        }
    }

    /// Finds ledger evidence for a saved withdrawal without sending a transfer.
    pub(super) async fn payout_evidence(&self, query: &PayoutQuery) -> Result<PayoutEvidence, String> {
        find_payout(self.history.as_ref(), ledger_of(&query.token)?, query).await
    }
}

/// Returns the ICP ledger from an already resolved token.
pub(crate) fn ledger_of(token: &ChainToken) -> Result<Principal, String> {
    match token {
        ChainToken::Icp { ledger, .. } => Ok(*ledger),
        other => Err(format!("{} is not on an ICP ledger", other.symbol())),
    }
}

/// Reads the same position in query mode or through consensus when reconciling durable balances.
pub(crate) async fn read_share_position<A: PipelineAgent>(
    agent: &A,
    lending: Principal,
    profile: Principal,
    pool: Principal,
    ledger: Principal,
    replicated: bool,
) -> Result<SharePosition, String> {
    let arg = Encode!(&profile, &pool).map_err(|error| error.to_string())?;
    let view: Option<LendingPositionView> = if replicated {
        agent.call_update(&lending, "get_position", arg).await?
    } else {
        agent.call_query(&lending, "get_position", arg).await?
    };
    Ok(match view {
        Some(view) => SharePosition {
            ledger,
            native: view.deposited_native_now,
            shares: view.deposit_scaled,
            lending_index: view.lending_index_now,
        },
        None => SharePosition {
            ledger,
            native: Nat::from(0u8),
            shares: Nat::from(0u8),
            lending_index: None,
        },
    })
}

#[async_trait]
impl<A: PipelineAgent> SharePositions for LendingSharePositions<A> {
    async fn available_liquidity(&self, pool: Principal) -> Result<Nat, String> {
        let arg = Encode!(&pool).map_err(|error| error.to_string())?;
        let liquidity: Option<Nat> = self
            .agent
            .call_query(&self.lending_canister, "available_liquidity", arg)
            .await?;
        liquidity.ok_or_else(|| format!("the lending canister does not know pool {pool}"))
    }

    async fn position(&self, profile: Principal, pool: Principal, ledger: Principal) -> Result<SharePosition, String> {
        read_share_position(self.agent.as_ref(), self.lending_canister, profile, pool, ledger, false).await
    }

    async fn confirmed_position(
        &self,
        profile: Principal,
        pool: Principal,
        ledger: Principal,
    ) -> Result<SharePosition, String> {
        read_share_position(self.agent.as_ref(), self.lending_canister, profile, pool, ledger, true).await
    }

    async fn withdraw(
        &self,
        profile: Principal,
        pool: Principal,
        amount: Nat,
        destination: Principal,
        expiry_timestamp: u64,
    ) -> Result<WithdrawAccepted, WithdrawFailure> {
        let arg = withdrawal_args(self.caller, profile, pool, amount, destination, expiry_timestamp)?;
        let reply = self
            .agent
            .call_update_classified(&self.lending_canister, "withdraw", arg)
            .await
            .map_err(|failure| match failure {
                UpdateFailure::Rejected(message) => WithdrawFailure::NotExecuted(message),
                UpdateFailure::Ambiguous(message) => WithdrawFailure::Ambiguous(message),
            })?;
        // The call ran. A reply that the bot cannot read does not tell if the canister burned shares.
        decode_withdrawal(&reply)
    }

    async fn newest_index(&self, token: ChainToken, destination: Principal) -> Result<u64, String> {
        self.history
            .newest_index(ledger_of(&token)?, default_account(destination))
            .await
    }

    async fn arrived(&self, query: PayoutQuery) -> Result<Option<Nat>, String> {
        Ok(self
            .payout_evidence(&query)
            .await?
            .matched_transfer()
            .map(|transfer| transfer.amount))
    }
}

fn default_account(owner: Principal) -> Account {
    Account {
        owner,
        subaccount: None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use liquidium_pipeline_connectors::backend::ledger_history_backend::MockLedgerHistoryBackend;
    use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;

    const SIGNED_EXPIRY: u64 = 1_800_000_000;

    fn p(text: &str) -> Principal {
        Principal::from_text(text).unwrap()
    }

    fn token() -> ChainToken {
        ChainToken::Icp {
            ledger: p("mxzaz-hqaaa-aaaar-qaada-cai"),
            symbol: "ckBTC".to_string(),
            decimals: 8,
            fee: Nat::from(10u8),
        }
    }

    fn query() -> PayoutQuery {
        PayoutQuery {
            token: token(),
            pool: p("42svn-2yaaa-aaaae-qfcsq-cai"),
            destination: p("q4iil-7u3vj-sta62-rv37o-mquq5-bdnbh-lyw22-laizm-tirnp-2p7yo-dae"),
            outflow_id: "withdraw_7".to_string(),
            after_index: 500,
            min_amount: Nat::from(9_970u64),
            max_amount: Nat::from(10_000u64),
        }
    }

    fn positions(agent: MockPipelineAgent) -> LendingSharePositions<MockPipelineAgent> {
        LendingSharePositions::new(
            Arc::new(agent),
            Arc::new(MockLedgerHistoryBackend::new()),
            p("nja4y-2yaaa-aaaae-qddxa-cai"),
            Principal::anonymous(),
        )
    }

    #[tokio::test]
    async fn a_rejected_withdraw_is_known_not_to_have_run() {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update_classified()
            .returning(|_, _, _| Err(UpdateFailure::Rejected("canister trapped".to_string())));
        let failure = positions(agent)
            .withdraw(
                Principal::anonymous(),
                query().pool,
                Nat::from(1u8),
                query().destination,
                SIGNED_EXPIRY,
            )
            .await
            .unwrap_err();
        assert!(matches!(failure, WithdrawFailure::NotExecuted(_)));
    }

    #[tokio::test]
    async fn a_transport_error_leaves_the_withdraw_ambiguous() {
        let mut agent = MockPipelineAgent::new();
        agent
            .expect_call_update_classified()
            .returning(|_, _, _| Err(UpdateFailure::Ambiguous("timeout".to_string())));
        let failure = positions(agent)
            .withdraw(
                Principal::anonymous(),
                query().pool,
                Nat::from(1u8),
                query().destination,
                SIGNED_EXPIRY,
            )
            .await
            .unwrap_err();
        assert!(matches!(failure, WithdrawFailure::Ambiguous(_)));
    }

    #[tokio::test]
    async fn the_withdraw_request_names_the_caller_as_signer_and_the_destination() {
        let mut agent = MockPipelineAgent::new();
        agent.expect_call_update_classified().returning(|_, method, arg| {
            assert_eq!(method, "withdraw");
            let (profile, request) = Decode!(&arg, Principal, SignedLendingWithdraw).unwrap();
            assert_eq!(profile, Principal::management_canister());
            assert_eq!(request.data.account, WithdrawDestination::Native(query().destination));
            assert_eq!(request.data.amount, Nat::from(0u8));
            assert_eq!(request.data.expiry_timestamp, SIGNED_EXPIRY);
            assert_eq!(
                request.signature_info,
                LendingSignature::IcpCaller(IcpCallerAuth {
                    principal: Principal::anonymous(),
                    subaccount: None
                })
            );
            let reply: Result<LendingOutflow, ProtocolError> = Ok(LendingOutflow {
                id: "withdraw_7".to_string(),
                amount: Nat::from(10_000u64),
            });
            Ok(Encode!(&reply).unwrap())
        });
        let accepted = positions(agent)
            .withdraw(
                Principal::management_canister(),
                query().pool,
                Nat::from(0u8),
                query().destination,
                SIGNED_EXPIRY,
            )
            .await
            .unwrap();
        assert_eq!(accepted.outflow_id, "withdraw_7");
        assert_eq!(accepted.amount, Nat::from(10_000u64));
    }

    #[tokio::test]
    async fn a_typed_error_is_a_refusal() {
        let mut agent = MockPipelineAgent::new();
        agent.expect_call_update_classified().returning(|_, _, _| {
            let reply: Result<LendingOutflow, ProtocolError> = Err(ProtocolError::PoolFrozen);
            Ok(Encode!(&reply).unwrap())
        });
        let failure = positions(agent)
            .withdraw(
                Principal::anonymous(),
                query().pool,
                Nat::from(1u8),
                query().destination,
                SIGNED_EXPIRY,
            )
            .await
            .unwrap_err();
        assert_eq!(failure, WithdrawFailure::Refused(ProtocolError::PoolFrozen));
    }
}
