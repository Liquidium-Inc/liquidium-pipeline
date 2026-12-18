//! Sends quotes from the production strategy through the signed executor.
use super::*;
use crate::{
    liquidation::{
        funding_policy::{SupplyEligibility, SupplyEligibilityReader},
        payout_policy::LiquidityPayoutPolicy,
    },
    stages::simple_strategy::swap_case,
};

struct Eligibility(Arc<Fixture>);

#[async_trait]
impl SupplyEligibilityReader for Eligibility {
    async fn read(&self, pools: &[Principal]) -> SupplyEligibility {
        assert_eq!(pools, &[pool(0)]);
        SupplyEligibility {
            profile: Ok(funding_profile()),
            pools: HashMap::from([(pool(0), Ok(shares(0, self.0.supply(0))))]),
        }
    }

    async fn wallet_capacity(&self, asset: Principal) -> Option<Result<Nat, String>> {
        assert_eq!(asset, ledger(0));
        Some(Ok(self.0.main(0).available()))
    }
}

async fn plan(fixture: &Arc<Fixture>, mode: Mode) -> Vec<ExecutorRequest> {
    let (strategy, user) = swap_case();
    let mut positions = MockSharePositions::new();
    let liquidity = if mode.shares() { 0u64 } else { 10_000_000_000 };
    positions
        .expect_available_liquidity()
        .returning(move |_| Ok(liquidity.into()));
    positions.expect_position().returning(|_, _, ledger| {
        Ok(SharePosition {
            ledger,
            native: 200_000_000u64.into(),
            shares: 200_000_000u64.into(),
            lending_index: Some(RAY.into()),
        })
    });
    let positions = Arc::new(positions);
    let preference = if mode.supply() {
        "supply,wallet"
    } else {
        "wallet,supply"
    };
    let strategy = strategy
        .with_funding(
            FundingConfig::parse(Some(preference), None, None, None).unwrap(),
            Arc::new(Eligibility(fixture.clone())),
            LiquidityPayoutPolicy::new(positions.clone(), 0),
        )
        .with_share_payout(funding_profile(), LiquidityPayoutPolicy::new(positions, 0));
    let users = (0..5)
        .map(|id| {
            let mut user = user.clone();
            user.account = Principal::self_authenticating([id, mode as u8]);
            for position in &mut user.positions {
                position.account = user.account;
            }
            user.positions[0].pool_id = pool(0);
            user.positions[1].pool_id = pool(1);
            user
        })
        .collect();
    let plans = strategy.process(&users).await.unwrap();
    assert_eq!(plans.len(), users.len());
    for req in &plans {
        let owner = if mode.supply() {
            Principal::from_slice(&[21])
        } else {
            Principal::anonymous()
        };
        assert_eq!(req.swap_args.as_ref().unwrap().receive_address, Some(owner.to_text()));
        assert_eq!(req.liquidation.collateral_share_receiver.is_some(), mode.shares());
        assert_eq!(matches!(req.funding, SelectedFunding::Supply { .. }), mode.supply());
    }
    plans
}

#[tokio::test]
async fn execute_all_four_planned_routes_in_one_batch() {
    let fixture = Arc::new(Fixture::new());
    let mut requests = Vec::new();
    for mode in Mode::ALL {
        requests.extend(plan(&fixture, mode).await);
    }
    fixture.accepted(requests, 20).await;
    assert_eq!(fixture.supply(1), START);
    let counts = fixture.wal.status_counts().unwrap();
    assert_eq!(counts[&ResultStatus::HeldAsShares], 10);
    assert_eq!(counts[&ResultStatus::Enqueued], 10);
}
