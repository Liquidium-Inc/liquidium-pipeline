//! Queues signed calls and keeps independent ledger balances, executions and certified replies.
use super::*;
use candid::CandidType;
use futures::channel::oneshot;
use ic_agent::{
    Agent, AgentError, RequestId,
    agent::{ReplyResponse, RequestStatusResponse, signed::SignedUpdate},
    identity::BasicIdentity,
};
use liquidium_pipeline_core::types::{
    lending_bindings::ProtocolError as SupplyError,
    protocol_types::{
        LendingPositionView, LiquidationSupplyFunding, SignedLiquidateFromSupplyRequest, SupplyFundedLiquidationResult,
    },
};
use serde::de::DeserializeOwned;
use std::{collections::HashSet, sync::Mutex};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Outcome {
    Paid,
    Refused,
    LostReply,
    FailedCollateral,
}

pub(super) struct Call {
    id: RequestId,
    pub request: LiquidationRequest,
    pub mode: Mode,
    minimum: Nat,
    reply: oneshot::Sender<Result<Vec<u8>, String>>,
}

#[derive(Default)]
struct State {
    balances: HashMap<Principal, u64>,
    calls: Vec<Call>,
    replies: HashMap<RequestId, Vec<u8>>,
    paid: HashSet<(Principal, Principal)>,
    stalled_pool: Option<Principal>,
    unavailable: Option<(Principal, &'static str, bool)>,
}

pub(super) struct Chain {
    signer: Agent,
    state: Mutex<State>,
}

impl Chain {
    pub fn new() -> Self {
        let signer = Agent::builder()
            .with_url("http://127.0.0.1:4943")
            .with_identity(BasicIdentity::from_raw_key(&[7; 32]))
            .build()
            .unwrap();
        Self {
            signer,
            state: Mutex::default(),
        }
    }

    pub fn owner(&self) -> Principal {
        self.signer.get_principal().unwrap()
    }

    pub fn set(&self, account: Principal, amount: u64) {
        self.state.lock().unwrap().balances.insert(account, amount);
    }

    pub fn balance(&self, account: Principal) -> u64 {
        *self.state.lock().unwrap().balances.get(&account).unwrap_or(&START)
    }

    pub fn stall(&self, pool: Principal) {
        self.state.lock().unwrap().stalled_pool = Some(pool);
    }

    pub fn interrupt_read(&self, ledger: Principal, method: &'static str, stall: bool) {
        self.state.lock().unwrap().unavailable = Some((ledger, method, stall));
    }

    pub fn take_calls(&self) -> Vec<Call> {
        std::mem::take(&mut self.state.lock().unwrap().calls)
    }

    pub fn payments(&self) -> usize {
        self.state.lock().unwrap().paid.len()
    }

    pub fn complete(&self, call: Call, outcome: Outcome) {
        let credit = CREDIT.max(call.minimum.0.to_u64().unwrap());
        self.complete_with_credit(call, outcome, credit);
    }

    pub fn complete_with_credit(&self, call: Call, outcome: Outcome, credit: u64) {
        let mut state = self.state.lock().unwrap();
        let request = call.request;
        let reply = if outcome == Outcome::Refused {
            if call.mode.supply() {
                Encode!(&Err::<SupplyFundedLiquidationResult, _>(SupplyError::InsufficientFunds)).unwrap()
            } else {
                Encode!(&Err::<LiquidationResult, _>(ProtocolError::InsufficientFunds)).unwrap()
            }
        } else {
            assert!(
                state.paid.insert((request.borrower, request.debt_pool_id)),
                "duplicate repayment"
            );
            let mut result = make_liquidation_result(state.paid.len() as u128);
            let amount = request.debt_amount.0.to_u64().unwrap();
            let debt = request.debt_pool_id;
            let (source, debit) = if call.mode.supply() {
                (debt, amount)
            } else {
                (ledger(debt.as_slice()[1] as usize), amount + FEE)
            };
            let balance = state.balances.entry(source).or_insert(START);
            *balance = balance.checked_sub(debit).expect("admitted debit exceeds live funds");
            result.amounts.debt_repaid = request.debt_amount.clone();
            result.collateral_share_receiver = request.collateral_share_receiver;
            assert!(Nat::from(credit) >= call.minimum, "mock payout below signed minimum");
            if call.mode.shares() {
                *state.balances.entry(request.collateral_pool_id).or_insert(START) += credit;
                result.amounts.collateral_received_as_shares_native = Some(credit.into());
            } else {
                result.amounts.collateral_received = credit.into();
                if outcome == Outcome::FailedCollateral {
                    result.collateral_tx.status = TransferStatus::Failed("delivery delayed".into());
                    result.status = LiquidationStatus::CollateralTransferFailed("delivery delayed".into());
                }
            }
            if call.mode.supply() {
                let funded = SupplyFundedLiquidationResult {
                    liquidation: result,
                    funding: LiquidationSupplyFunding {
                        funding_profile: funding_profile(),
                        burned_supply_shares: request.debt_amount,
                    },
                };
                Encode!(&Ok::<_, SupplyError>(funded)).unwrap()
            } else {
                Encode!(&Ok::<_, ProtocolError>(result)).unwrap()
            }
        };
        assert!(state.replies.insert(call.id, reply.clone()).is_none(), "ingress replay");
        let delivery = if outcome == Outcome::LostReply {
            Err("simulated lost reply".into())
        } else {
            Ok(reply)
        };
        let _ = call.reply.send(delivery);
    }
}

#[async_trait]
impl PipelineAgent for Chain {
    fn agent(&self) -> Agent {
        self.signer.clone()
    }

    async fn call_query_raw(&self, _: &Principal, method: &str, _: Vec<u8>) -> Result<Vec<u8>, String> {
        match method {
            "get_emergency_pause" => Ok(Encode!(&false).unwrap()),
            "get_wallet_profile" => Ok(Encode!(&Some(funding_profile())).unwrap()),
            _ => panic!("unexpected query {method}"),
        }
    }

    async fn call_query<R: CandidType + DeserializeOwned + 'static>(
        &self,
        canister: &Principal,
        method: &str,
        arg: Vec<u8>,
    ) -> Result<R, String> {
        let bytes = self.call_query_raw(canister, method, arg).await?;
        Ok(Decode!(&bytes, R).unwrap())
    }

    async fn call_query_tuple<R: CandidType + DeserializeOwned + 'static>(
        &self,
        _: &Principal,
        method: &str,
        _: Vec<u8>,
    ) -> Result<R, String> {
        panic!("unexpected tuple query {method}")
    }

    async fn call_update_via_proxy_raw(
        &self,
        _: &Principal,
        _: &Principal,
        method: &str,
        _: Vec<u8>,
        _: Nat,
    ) -> Result<Vec<u8>, String> {
        panic!("unexpected proxy call {method}")
    }

    async fn call_update_raw(&self, canister: &Principal, method: &str, arg: Vec<u8>) -> Result<Vec<u8>, String> {
        let unavailable = self.state.lock().unwrap().unavailable;
        if let Some((ledger, interrupted, stall)) = unavailable
            && *canister == ledger
            && method == interrupted
        {
            if stall {
                return std::future::pending().await;
            }
            return Err("unavailable".into());
        }
        match method {
            "icrc1_fee" => Ok(Encode!(&Nat::from(FEE)).unwrap()),
            "icrc1_balance_of" => {
                assert_eq!(Decode!(&arg, Account).unwrap(), Account::from(self.owner()));
                Ok(Encode!(&Nat::from(self.balance(*canister))).unwrap())
            }
            "get_position" => {
                let (profile, pool) = Decode!(&arg, Principal, Principal).unwrap();
                assert_eq!(profile, funding_profile());
                if self.state.lock().unwrap().stalled_pool == Some(pool) {
                    return std::future::pending().await;
                }
                let amount = Nat::from(self.balance(pool));
                let view = LendingPositionView {
                    deposit_scaled: amount.clone(),
                    deposited_native_now: amount,
                    lending_index_now: Some(RAY.into()),
                };
                Ok(Encode!(&Some(view)).unwrap())
            }
            _ => panic!("unexpected update {method}"),
        }
    }

    async fn call_signed_update(&self, update: &SignedUpdate) -> Result<Vec<u8>, String> {
        assert_eq!(update.sender, self.owner());
        assert_eq!(update.canister_id, lending_canister());
        let (supply, request, minimum) = match update.method_name.as_str() {
            "liquidate_with_slippage" => {
                let (request, minimum) = Decode!(&update.arg, LiquidationRequest, Nat).unwrap();
                (false, request, minimum)
            }
            "liquidate_from_supply" => {
                let (profile, signed) = Decode!(&update.arg, Principal, SignedLiquidateFromSupplyRequest).unwrap();
                assert_eq!(profile, funding_profile());
                assert_eq!(signed.data.funding_profile, profile);
                (true, signed.data.liquidation, signed.data.min_collateral_amount)
            }
            method => panic!("unexpected signed method {method}"),
        };
        let mode = match (supply, request.collateral_share_receiver) {
            (false, None) => Mode::WalletTokens,
            (false, Some(_)) => Mode::WalletShares,
            (true, None) => Mode::SupplyTokens,
            (true, Some(_)) => Mode::SupplyShares,
        };
        let (reply, response) = oneshot::channel();
        self.state.lock().unwrap().calls.push(Call {
            request,
            mode,
            minimum,
            id: update.request_id,
            reply,
        });
        response.await.expect("test dropped a pending signed call")
    }

    async fn read_ingress_status(&self, _: Principal, id: &RequestId) -> Result<RequestStatusResponse, AgentError> {
        let arg = self.state.lock().unwrap().replies[id].clone();
        Ok(RequestStatusResponse::Replied(ReplyResponse { arg }))
    }

    async fn timed_ingress_status(
        &self,
        canister: Principal,
        id: &RequestId,
    ) -> Result<(RequestStatusResponse, Nat), AgentError> {
        Ok((self.read_ingress_status(canister, id).await?, Nat::default()))
    }
}
