use candid::{CandidType, Decode, Encode, Nat, Principal};
use std::collections::HashMap;
use std::sync::Arc;

use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
use liquidium_pipeline_core::{
    ray_math::RAY,
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::protocol_types::{AssetType, LendingPositionView, LendingSupplyPool},
};

use crate::liquidation::payout_policy::{CollateralBudget, PayoutSelection, PayoutSelectionError, PoolLiquidity};
use crate::liquidation::share_position_adapter::{
    LendingSharePositions, MockSharePositions, SharePosition, SharePositions,
};

use super::{
    eligibility::{FundingDebtPosition, FundingProfileStats},
    *,
};

mod config;
mod eligibility;
mod funding;
mod payout;
mod position_reader;
mod supply_reader;

fn principal(seed: u8) -> Principal {
    Principal::self_authenticating([seed])
}

fn profile() -> Principal {
    principal(1)
}

fn pool() -> Principal {
    principal(2)
}

fn ledger() -> Principal {
    principal(3)
}

fn caller() -> Principal {
    principal(4)
}

fn lending() -> Principal {
    principal(5)
}

fn token() -> ChainToken {
    ChainToken::Icp {
        ledger: ledger(),
        symbol: "ckUSDC".into(),
        decimals: 6,
        fee: Nat::from(2u8),
    }
}

fn candidate() -> FundingCandidate {
    FundingCandidate {
        borrower: principal(8),
        debt_pool: pool(),
        debt_asset: token(),
        target: Nat::from(100u32),
        wallet_fee_budget: Nat::from(2u8),
    }
}

fn config(preference: &str) -> FundingConfig {
    FundingConfig::parse(Some(preference), None, None, None).unwrap()
}

fn supply(native: u32) -> SupplyEligibility {
    SupplyEligibility {
        profile: Ok(profile()),
        pools: HashMap::from([(
            pool(),
            Ok(SharePosition {
                ledger: ledger(),
                native: Nat::from(native),
                shares: Nat::from(native),
                lending_index: Some(Nat::from(RAY)),
            }),
        )]),
    }
}

fn budget(preference: &str, wallet: u32, supplied: u32) -> FundingBudget {
    FundingBudget::new(
        config(preference),
        HashMap::from([(ledger(), Nat::from(wallet))]),
        supply(supplied),
    )
}

fn collateral(liquidity: u32) -> CollateralBudget {
    CollateralBudget::new(HashMap::from([(
        pool(),
        PoolLiquidity::Available {
            remaining: Nat::from(liquidity),
        },
    )]))
}

#[derive(Default)]
struct Reservations {
    busy: bool,
    failed: bool,
}

impl FundingReservations for Reservations {
    fn available_position(
        &self,
        _profile: Principal,
        _pool: Principal,
        position: SharePosition,
    ) -> Result<SharePosition, SupplyBlock> {
        if self.failed {
            Err(SupplyBlock::Unavailable("reservation storage unavailable".into()))
        } else if self.busy {
            Err(SupplyBlock::Unavailable(
                "pool supply is reserved by another operation".into(),
            ))
        } else {
            Ok(position)
        }
    }
}

fn profile_agent(linked: Option<Principal>) -> MockPipelineAgent {
    let mut agent = MockPipelineAgent::new();
    agent
        .expect_call_query::<Option<Principal>>()
        .times(1)
        .returning(move |canister, method, args| {
            assert_eq!(*canister, lending());
            assert_eq!(method, "get_wallet_profile");
            let address = icrc_ledger_types::icrc1::account::Account::from(caller()).to_string();
            assert_eq!(Decode!(&args, String).unwrap(), address);
            Ok(linked)
        });
    agent
}

fn expect_debts(agent: &mut MockPipelineAgent, debts: Vec<u32>) {
    agent
        .expect_call_query::<FundingProfileStats>()
        .times(1)
        .returning(move |canister, method, args| {
            assert_eq!(*canister, lending());
            assert_eq!(method, "get_profile_stats");
            assert_eq!(Decode!(&args, Principal).unwrap(), profile());
            Ok(FundingProfileStats {
                positions: debts
                    .iter()
                    .map(|value| FundingDebtPosition {
                        debt_scaled: Nat::from(*value),
                    })
                    .collect(),
            })
        });
}

fn expect_pool(agent: &mut MockPipelineAgent, registered: bool, frozen: bool) {
    agent
        .expect_call_query::<Vec<LendingSupplyPool>>()
        .times(1)
        .returning(move |_, method, _| {
            assert_eq!(method, "list_pools");
            Ok(if registered {
                vec![LendingSupplyPool {
                    principal: pool(),
                    asset_type: AssetType::CkAsset(ledger()),
                    frozen,
                }]
            } else {
                Vec::new()
            })
        });
}

fn expect_position(agent: &mut MockPipelineAgent, shares: u32, index: u128) {
    agent
        .expect_call_query::<Option<LendingPositionView>>()
        .times(1)
        .returning(move |_, method, args| {
            assert_eq!(method, "get_position");
            assert_eq!(Decode!(&args, Principal, Principal).unwrap(), (profile(), pool()));
            let wire = Some(PositionWire {
                deposited_native_now: Nat::from(shares) * Nat::from(if index == 0 { RAY } else { index })
                    / Nat::from(RAY),
                deposit_scaled: Nat::from(shares),
                lending_index_now: Nat::from(index),
            });
            Ok(Decode!(&Encode!(&wire).unwrap(), Option<LendingPositionView>).unwrap())
        });
}

#[derive(CandidType)]
struct PositionWire {
    deposited_native_now: Nat,
    deposit_scaled: Nat,
    lending_index_now: Nat,
}

#[derive(CandidType)]
struct LegacyPositionWire {
    deposited_native_now: Nat,
    deposit_scaled: Nat,
}

fn expect_legacy_position(agent: &mut MockPipelineAgent) {
    agent
        .expect_call_query::<Option<LendingPositionView>>()
        .times(1)
        .returning(|_, method, _| {
            assert_eq!(method, "get_position");
            let wire = Some(LegacyPositionWire {
                deposited_native_now: Nat::from(150u32),
                deposit_scaled: Nat::from(100u32),
            });
            Ok(Decode!(&Encode!(&wire).unwrap(), Option<LendingPositionView>).unwrap())
        });
}

fn position_reader(agent: Arc<MockPipelineAgent>) -> LendingSharePositions<MockPipelineAgent> {
    LendingSharePositions::new(
        agent,
        Arc::new(liquidium_pipeline_connectors::backend::ledger_history_backend::MockLedgerHistoryBackend::new()),
        lending(),
        caller(),
    )
}

async fn read_position(agent: MockPipelineAgent) -> SharePosition {
    position_reader(Arc::new(agent))
        .position(profile(), pool(), ledger())
        .await
        .unwrap()
}

async fn read_eligibility(
    agent: MockPipelineAgent,
    reservations: &Reservations,
    expected_profile: Option<Principal>,
    pools: &[Principal],
) -> SupplyEligibility {
    let agent = Arc::new(agent);
    let positions = position_reader(agent.clone());
    read_supply_eligibility(
        agent.as_ref(),
        &positions,
        reservations,
        lending(),
        caller(),
        expected_profile,
        pools,
    )
    .await
}
