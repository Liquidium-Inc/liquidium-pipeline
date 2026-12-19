use std::{
    collections::{HashMap, HashSet},
    sync::Arc,
};

use crate::config::ConfigTrait;
use crate::constants::repay_buffer_native_units;
use crate::executors::executor::ExecutorRequest;
use crate::liquidation::funding_policy::{
    FundingBudget, FundingCandidate, FundingConfig, FundingSource, SelectedFunding, SupplyBlock, SupplyEligibility,
    SupplyEligibilityReader,
};
use crate::liquidation::payout_policy::{CollateralBudget, LiquidityPayoutPolicy, PayoutSelectionError};

use crate::approval_state::ApprovalState;
use crate::liquidation::collateral_service::CollateralServiceTrait;
use crate::liquidation::settlement_speed::{SettlementSpeed, debt_return_speed, pair_speeds};
use crate::stage::PipelineStage;

use candid::{Int, Nat, Principal};
use liquidium_pipeline_core::{
    balance_service::BalanceService,
    tokens::{
        asset_id::AssetId, chain_token::ChainToken, chain_token_amount::ChainTokenAmount,
        token_registry::TokenRegistryTrait,
    },
    types::protocol_types::{Asset, AssetType, Assets, LiquidateblePosition, LiquidatebleUser, LiquidationRequest},
};
use log::{debug, info, warn};

use num_traits::ToPrimitive;

use crate::liquidation::liquidation_math::{BPS_ONE, close_cap, oracle_implied_output, seize_denominator_bps};
use crate::swappers::model::{BASIS_POINTS_DENOMINATOR, SwapRequest, amount_after_bps_haircut};
use crate::utils::{ICP_LEDGER_PRINCIPAL, approval_threshold, now_ts};
use crate::watchdog::{Watchdog, WatchdogEvent, noop_watchdog};
use async_trait::async_trait;

use itertools::Itertools;

#[cfg(test)]
const WIPEOUT_THRESHOLD: u32 = 975;

fn position_asset_id(pos: &LiquidateblePosition) -> Option<AssetId> {
    if pos.asset.symbol().eq_ignore_ascii_case("ICP") {
        return Some(AssetId {
            chain: "icp".to_string(),
            address: ICP_LEDGER_PRINCIPAL.to_string(),
            symbol: "ICP".to_string(),
        });
    }

    match pos.asset_type {
        AssetType::CkAsset(principal) => Some(AssetId {
            chain: "icp".to_string(),
            address: principal.to_text(),
            symbol: pos.asset.symbol(),
        }),
        _ => None,
    }
}

fn resolve_token_for_position(registry: &dyn TokenRegistryTrait, pos: &LiquidateblePosition) -> Option<ChainToken> {
    registry.get(&position_asset_id(pos)?)
}

/// The same position in the borrower's working state, with the amounts left
/// after the requests accepted earlier in this cycle.
fn current_position(user: &LiquidatebleUser, pos: &LiquidateblePosition) -> Option<LiquidateblePosition> {
    user.positions
        .iter()
        .find(|p| p.pool_id == pos.pool_id && p.asset == pos.asset && p.account == pos.account)
        .cloned()
}

/// One (debt, collateral) pair and the values that rank it.
struct RankedCombo {
    user_idx: usize,
    debt_position: LiquidateblePosition,
    collateral_position: LiquidateblePosition,
    debt_value: Nat,
    collateral_value: Nat,
    /// How the seized collateral reaches a venue.
    settlement: SettlementSpeed,
    /// How the proceeds come back as the debt asset.
    repayment_settlement: SettlementSpeed,
    /// `debt_value` after the haircut for a debt whose proceeds bridge home.
    ranked_debt_value: Nat,
    /// Whether this collateral can back the largest repay that one call allows.
    covers_debt: bool,
}

/// The ranking weight that a debt loses when its proceeds bridge home.
/// At 25%, a bridged debt must be a third larger to win, so speed never costs a much bigger liquidation.
const RETURN_LEG_HAIRCUT_BPS: u32 = 2_500;

/// Whether collateral worth `collateral_value` can back a repay worth `repay_value`, both in RAY.
/// Out-of-range bps count as not covering, because the estimator refuses that pair too.
fn collateral_covers_repay(
    repay_value: &Nat,
    collateral_value: &Nat,
    collateral_position: &LiquidateblePosition,
) -> bool {
    seize_denominator_bps(collateral_position.liquidation_bonus, collateral_position.protocol_fee)
        .is_ok_and(|denom_bps| collateral_value.clone() * Nat::from(BPS_ONE) >= repay_value.clone() * denom_bps)
}

struct SharePayoutConfig {
    profile: Principal,
    policy: LiquidityPayoutPolicy,
}

pub struct SimpleLiquidationStrategy<C, R, U>
where
    C: ConfigTrait,
    R: TokenRegistryTrait,
    U: CollateralServiceTrait,
{
    pub config: Arc<C>,
    pub registry: Arc<R>,
    pub collateral_service: Arc<U>,
    pub account_service: Arc<BalanceService>,
    pub approval_state: Arc<ApprovalState>,
    pub watchdog: Arc<dyn Watchdog>,
    /// ICP assets that an enabled exchange lists itself. Empty makes every venue leg slow, but
    /// coverage and same-asset pairs still shape the ranking.
    venue_native_symbols: Vec<String>,
    /// Decides when a liquidation takes the collateral as supply shares. `None` keeps every payout in tokens.
    share_payout: Option<SharePayoutConfig>,
    funding: FundingConfig,
    supply_eligibility: Option<Arc<dyn SupplyEligibilityReader>>,
    token_payout: Option<LiquidityPayoutPolicy>,
}

impl<C, R, U> SimpleLiquidationStrategy<C, R, U>
where
    C: ConfigTrait,
    R: TokenRegistryTrait,
    U: CollateralServiceTrait,
{
    /// Returns the account that receives the debt asset after liquidation.
    fn proceeds_owner(&self, funding: SelectedFunding) -> Principal {
        match funding {
            SelectedFunding::Wallet => self.config.get_liquidator_principal(),
            SelectedFunding::Supply { .. } => self.config.get_resupply_principal(),
        }
    }

    pub fn new(
        config: Arc<C>,
        registry: Arc<R>,
        collateral_service: Arc<U>,
        balance_service: Arc<BalanceService>,
        approval_state: Arc<ApprovalState>,
    ) -> Self {
        Self {
            config,
            registry,
            collateral_service,
            account_service: balance_service,
            approval_state,
            watchdog: noop_watchdog(),
            venue_native_symbols: Vec::new(),
            share_payout: None,
            funding: FundingConfig::parse(Some("wallet"), None, None, None).expect("wallet funding is valid"),
            supply_eligibility: None,
            token_payout: None,
        }
    }

    /// Turns on the share payout for pools that cannot pay the seized collateral.
    pub fn with_share_payout(mut self, profile: Principal, policy: LiquidityPayoutPolicy) -> Self {
        self.share_payout = Some(SharePayoutConfig { profile, policy });
        self
    }

    pub fn with_funding(
        mut self,
        config: FundingConfig,
        eligibility: Arc<dyn SupplyEligibilityReader>,
        token_payout: LiquidityPayoutPolicy,
    ) -> Self {
        self.funding = config;
        self.supply_eligibility = Some(eligibility);
        self.token_payout = Some(token_payout);
        self
    }

    pub fn with_watchdog(mut self, wd: Arc<dyn Watchdog>) -> Self {
        self.watchdog = wd;
        self
    }

    /// Sets the assets that reach an exchange without a bridge.
    pub fn with_venue_native_symbols(mut self, symbols: Vec<String>) -> Self {
        self.venue_native_symbols = symbols;
        self
    }

    /// Rounds the borrower's collateral to the shares Lending would debit for a supply repayment.
    async fn supply_collateral(
        &self,
        borrower: Principal,
        pool: Principal,
        token: &ChainToken,
        seized: &Nat,
    ) -> Option<Nat> {
        let ChainToken::Icp { ledger, .. } = token else {
            return None;
        };
        self.token_payout
            .as_ref()?
            .rounded_collateral(borrower, pool, *ledger, seized)
            .await
            .inspect_err(|error| debug!("Supply collateral quote failed: {error}"))
            .ok()
    }

    /// Selects collateral payout and reserves token liquidity for the accepted candidate.
    async fn plan_collateral_payout(
        &self,
        budget: &mut CollateralBudget,
        pool: Principal,
        token: &ChainToken,
        seized: &Nat,
        funding: SelectedFunding,
    ) -> Result<Option<Principal>, PayoutSelectionError> {
        if *seized == 0u8 {
            return Ok(None);
        }
        let (policy, share_receiver) = match &self.share_payout {
            Some(payout) => (&payout.policy, funding.payout_profile(Some(payout.profile))),
            None if matches!(funding, SelectedFunding::Supply { .. }) => (
                self.token_payout
                    .as_ref()
                    .ok_or(PayoutSelectionError::InsufficientLiquidity)?,
                None,
            ),
            None => return Ok(None),
        };
        let Some(selection) = policy
            .select_for_funding(budget, pool, seized, share_receiver, funding)
            .await?
        else {
            return Ok(None);
        };
        budget.reserve(pool, seized, selection)?;
        let receiver = selection.share_receiver();
        if receiver.is_some() {
            let amount = ChainTokenAmount::from_raw(token.clone(), seized.clone());
            info!("🧾 Share payout: pool {pool} cannot pay {} now", amount.formatted());
        }
        Ok(receiver)
    }

    fn debt_approval_needed(&self, token: &ChainToken) -> bool {
        let ChainToken::Icp { ledger, .. } = token else {
            return false;
        };

        let threshold = approval_threshold(ledger);
        self.approval_state
            .needs_approval(*ledger, self.config.get_lending_canister(), &threshold)
    }

    fn funding_candidate(&self, debt: &LiquidateblePosition, token: &ChainToken) -> FundingCandidate {
        let buffer = Nat::from(repay_buffer_native_units(&token.symbol(), token.decimals()));
        let mut wallet_fee_budget = token.fee();
        if self.debt_approval_needed(token) {
            wallet_fee_budget += token.fee();
        }
        FundingCandidate {
            borrower: debt.account,
            debt_pool: debt.pool_id,
            debt_asset: token.clone(),
            target: debt.debt_amount.clone() + buffer,
            wallet_fee_budget,
        }
    }

    /// Both legs of this pair, and the return speed of its debt alone.
    /// A token the registry cannot name counts as slow, because the loop skips that pair anyway.
    fn combo_speeds(
        &self,
        debt_position: &LiquidateblePosition,
        collateral_position: &LiquidateblePosition,
    ) -> (SettlementSpeed, SettlementSpeed, SettlementSpeed) {
        let (Some(collateral), Some(repayment)) = (
            resolve_token_for_position(self.registry.as_ref(), collateral_position),
            resolve_token_for_position(self.registry.as_ref(), debt_position),
        ) else {
            return (
                SettlementSpeed::Delayed,
                SettlementSpeed::Delayed,
                SettlementSpeed::Delayed,
            );
        };

        let (out, back) = pair_speeds(&collateral, &repayment, &self.venue_native_symbols);
        (out, back, debt_return_speed(&repayment, &self.venue_native_symbols))
    }

    /// Ranking weight for one leg of a combo.
    ///
    /// Ranking now consults the oracle for combos the main loop may never
    /// evaluate -- an unsupported asset, a position with no balance to fund it.
    /// A price we cannot fetch must therefore never sink the cycle, or one
    /// borrower holding an unknown asset would block every liquidation in it.
    /// The combo sorts last instead, and the loop's own gates handle it exactly
    /// as they did before ranking consulted prices at all.
    async fn ranking_value(&self, asset: &Assets, native_amount: &Nat, prices: &mut HashMap<String, Nat>) -> Nat {
        match self.quote_value_ray(asset, native_amount, prices).await {
            Ok(value) => value,
            Err(err) => {
                warn!(
                    "Could not price {} for ranking; sorting this position last: {}",
                    asset.symbol(),
                    err
                );
                Nat::from(0u8)
            }
        }
    }

    /// Worth of `native_amount` of `asset`, in RAY, so positions denominated in
    /// different tokens can be compared against each other.
    ///
    /// Prices are cached for the caller's cycle because the same handful of
    /// assets recurs across every combo and each miss is a canister query.
    async fn quote_value_ray(
        &self,
        asset: &Assets,
        native_amount: &Nat,
        prices: &mut HashMap<String, Nat>,
    ) -> Result<Nat, String> {
        let symbol = asset.symbol();
        let price_ray = match prices.get(&symbol) {
            Some(price) => price.clone(),
            None => {
                let price = self.collateral_service.price_ray(asset).await?;
                prices.insert(symbol, price.clone());
                price
            }
        };

        // Dividing a RAY price by the token scale leaves the result in RAY,
        // matching the convention `calculate_liquidation_amounts` uses.
        Ok((price_ray * native_amount.clone()) / Nat::from(10u128.pow(asset.decimals())))
    }

    fn min_collateral_for_bad_debt(gross_collateral: Nat, slippage_bps: u32) -> Nat {
        amount_after_bps_haircut(&gross_collateral, slippage_bps.min(BASIS_POINTS_DENOMINATOR))
            .unwrap_or_else(|_| Nat::from(0u8))
    }

    fn native_to_units(amount: &Nat, decimals: u8) -> f64 {
        let scale = 10f64.powi(decimals as i32);
        if scale > 0.0 {
            amount.0.to_f64().unwrap_or(f64::MAX) / scale
        } else {
            0.0
        }
    }

    fn signed_native_to_units(amount: &Int, decimals: u8) -> f64 {
        let scale = 10f64.powi(decimals as i32);
        if scale > 0.0 {
            amount.0.to_f64().unwrap_or(0.0) / scale
        } else {
            0.0
        }
    }

    /// Builds the cycle's funding budget from the configured sources.
    async fn funding_budget_for_users(&self, users: &[LiquidatebleUser]) -> Result<FundingBudget, String> {
        let preference = self.funding.preference();

        let wallet = async {
            if preference.contains(&FundingSource::Wallet) {
                self.prefetch_balances_for_users(users).await
            } else {
                Ok(HashMap::new())
            }
        };
        let supply = async {
            match &self.supply_eligibility {
                Some(reader) if preference.contains(&FundingSource::Supply) => {
                    // Collects each pool once across borrowers with outstanding debt in supported assets.
                    let pools = users
                        .iter()
                        .flat_map(|user| self.supported_debt_positions(user))
                        .map(|position| position.pool_id)
                        .unique()
                        .collect::<Vec<_>>();
                    // Checks the bot's linked profile and its spendable supply in those pools.
                    tokio::time::timeout(std::time::Duration::from_secs(15), reader.read(&pools))
                        .await
                        .unwrap_or_else(|_| {
                            SupplyEligibility::blocked(SupplyBlock::Unavailable(
                                "funding profile read timed out".into(),
                            ))
                        })
                }
                // Blocks supply funding for this cycle when it is disabled or has no reader.
                _ => SupplyEligibility::blocked(SupplyBlock::ProfileMissing),
            }
        };
        let (balances, supply) = tokio::join!(wallet, supply);
        Ok(FundingBudget::new(self.funding.clone(), balances?, supply))
    }

    // Helper: Prefetch balances for all debt assets we might need
    async fn prefetch_balances_for_users(&self, users: &[LiquidatebleUser]) -> Result<HashMap<Principal, Nat>, String> {
        let debt_assets = users
            .iter()
            .flat_map(|user| self.supported_debt_positions(user))
            .filter_map(|position| resolve_token_for_position(self.registry.as_ref(), position))
            .collect::<HashSet<_>>();

        use futures::{stream, StreamExt};
        let reads = stream::iter(debt_assets)
            .map(|asset| async move {
                let ChainToken::Icp { ledger, .. } = asset else {
                    return None;
                };
                let read = async {
                    if let Some(reader) = &self.supply_eligibility
                        && let Some(capacity) = reader.wallet_capacity(ledger).await
                    {
                        return capacity;
                    }
                    self.account_service
                        .get_balance(&asset.asset_id())
                        .await
                        .map(|balance| balance.value)
                        .map_err(|error| error.to_string())
                };
                let result = tokio::time::timeout(std::time::Duration::from_secs(10), read)
                    .await
                    .unwrap_or_else(|_| Err("balance read timed out".into()));
                Some((ledger, asset, result))
            })
            .buffer_unordered(8);
        futures::pin_mut!(reads);
        let mut balances = HashMap::new();
        let mut missing = false;
        while let Some(entry) = reads.next().await {
            let Some((ledger, asset, result)) = entry else { continue };
            match result {
                Ok(available) => {
                    balances.insert(ledger, available);
                }
                Err(error) => {
                    missing = true;
                    warn!("Wallet balance for {ledger} unavailable: {error}");
                    self.watchdog
                        .notify(WatchdogEvent::BalanceMissing { asset: &asset.symbol() })
                        .await;
                }
            }
        }
        if missing && balances.is_empty() && !self.funding.preference().contains(&FundingSource::Supply) {
            return Err("Could not get balance".into());
        }
        Ok(balances)
    }

    fn sort_users_by_health(&self, users: &[LiquidatebleUser]) -> Vec<LiquidatebleUser> {
        users
            .iter()
            .sorted_by(|a, b| a.health_factor.cmp(&b.health_factor))
            .cloned()
            .collect()
    }

    /// Yields positions with outstanding debt in assets enabled for repayment.
    fn supported_debt_positions<'a>(
        &'a self,
        user: &'a LiquidatebleUser,
    ) -> impl Iterator<Item = &'a LiquidateblePosition> {
        user.positions.iter().filter(move |position| {
            position.debt_amount > 0u8
                && position_asset_id(position).is_some_and(|id| self.registry.is_debt_asset(&id))
        })
    }

    fn has_collateral_role(&self, pos: &LiquidateblePosition) -> bool {
        position_asset_id(pos).is_some_and(|id| self.registry.is_collateral_asset(&id))
    }

    #[allow(clippy::type_complexity)]
    fn build_combos(
        &self,
        work_users: &[LiquidatebleUser],
    ) -> (
        Vec<(usize, LiquidateblePosition, LiquidateblePosition)>,
        Vec<(usize, LiquidateblePosition)>,
    ) {
        let mut combos: Vec<(usize, LiquidateblePosition, LiquidateblePosition)> = Vec::new();
        let mut bad_debts: Vec<(usize, LiquidateblePosition)> = Vec::new();

        for (idx, user) in work_users.iter().enumerate() {
            let debts: Vec<_> = self.supported_debt_positions(user).cloned().collect();
            if debts.is_empty() {
                continue;
            }

            // Bad debt is judged on the whole portfolio. Collateral that the bot
            // may not seize still backs the debt, so repaying it would donate.
            if user.positions.iter().all(|p| p.collateral_amount == 0u8) {
                debug!("Bad debt detected: user has no collateral; queueing debt positions.");
                for d in debts {
                    bad_debts.push((idx, d));
                }
                continue;
            }

            let colls: Vec<_> = user
                .positions
                .iter()
                .filter(|p| p.collateral_amount > 0u8 && self.has_collateral_role(p))
                .cloned()
                .collect();

            for d in &debts {
                for c in &colls {
                    combos.push((idx, d.clone(), c.clone()));
                }
            }
        }

        (combos, bad_debts)
    }

    async fn handle_bad_debt_positions(
        &self,
        bad_debts: Vec<(usize, LiquidateblePosition)>,
        funding_budget: &mut FundingBudget,
        work_users: &mut [LiquidatebleUser],
        result: &mut Vec<ExecutorRequest>,
        cleared_debts: &HashSet<(Principal, Principal)>,
    ) -> Result<(), String> {
        if bad_debts.is_empty() {
            return Ok(());
        }

        if !self.config.should_buy_bad_debt() {
            // Config says we should not buy bad debt; just log and skip.
            for (_idx, pos) in bad_debts {
                debug!(
                    "Skip bad debt (disabled): pool={:?} debt={}",
                    pos.pool_id, pos.debt_amount,
                );
            }
            return Ok(());
        }

        for (user_idx, debt_position) in bad_debts {
            let debt_key = (debt_position.account, debt_position.pool_id);
            if cleared_debts.contains(&debt_key) {
                continue;
            }

            if work_users[user_idx].health_factor >= 1000u32 {
                continue;
            }

            let repayment_token = if let Some(tok) = resolve_token_for_position(self.registry.as_ref(), &debt_position)
            {
                tok
            } else {
                debug!(
                    "Skipping bad-debt position due to unknown debt asset {:?}",
                    debt_position.asset
                );
                continue;
            };

            let candidate = self.funding_candidate(&debt_position, &repayment_token);
            let selection = match funding_budget.select(&candidate) {
                Ok(selection) => selection,
                Err(error) => {
                    debug!("Skipping bad debt in {}: {error}", candidate.debt_pool);
                    continue;
                }
            };
            let repay_amount = selection.repayment.value.clone();
            let expected_repaid = debt_position.debt_amount.clone().min(repay_amount.clone());
            let debt_approval_needed =
                selection.funding == SelectedFunding::Wallet && self.debt_approval_needed(&repayment_token);
            let debt_fee_total = selection.funding_fee.clone();

            // No collateral to seize, so amount_received is zero and profit is strictly negative.
            let amount_received: Nat = Nat::from(0u64);
            let profit = Int::from(amount_received.clone())
                - Int::from(expected_repaid.clone())
                - Int::from(debt_fee_total.clone());

            info!(
                "🧯 Bad debt buy: repay={} {} | profit={} {}",
                Self::native_to_units(&expected_repaid, repayment_token.decimals()),
                repayment_token.symbol(),
                Self::signed_native_to_units(&profit, repayment_token.decimals()),
                repayment_token.symbol()
            );

            if profit <= 0 && !self.config.should_buy_bad_debt() {
                continue;
            }

            funding_budget
                .reserve(&candidate, &selection)
                .map_err(|error| error.to_string())?;
            result.push(ExecutorRequest {
                funding: selection.funding,
                debt_asset: repayment_token.clone(),
                collateral_asset: repayment_token.clone(),
                liquidation: LiquidationRequest {
                    borrower: debt_position.account,
                    debt_pool_id: debt_position.pool_id,
                    collateral_pool_id: debt_position.pool_id,
                    debt_amount: repay_amount.clone(),
                    receiver_address: self.proceeds_owner(selection.funding),
                    buy_bad_debt: true,
                    collateral_share_receiver: None,
                },
                ref_price: 0u32.into(),
                debt_ref_price: 0u32.into(),
                ref_price_at: now_ts(),
                swap_args: None,
                expected_profit: profit.0.to_i128().unwrap_or(i128::MAX),
                debt_approval_needed,
                min_collateral_amount: Nat::from(0u8),
            });
        }

        Ok(())
    }
}

#[async_trait]
impl<'a, C, R, U> PipelineStage<'a, Vec<LiquidatebleUser>, Vec<ExecutorRequest>> for SimpleLiquidationStrategy<C, R, U>
where
    C: ConfigTrait,
    R: TokenRegistryTrait + 'static,
    U: CollateralServiceTrait,
{
    async fn process(&self, users: &'a Vec<LiquidatebleUser>) -> Result<Vec<ExecutorRequest>, String> {
        let mut result: Vec<ExecutorRequest> = Vec::new();
        // The liquidations of the last pass ran before this one, so this budget starts from the chain.
        let mut pool_liquidity = CollateralBudget::default();

        let mut funding_budget = self.funding_budget_for_users(users).await?;

        // Take smallest hf first
        let users_sorted: Vec<LiquidatebleUser> = self.sort_users_by_health(users);

        // Working copy of users for in-loop mutation
        let mut work_users: Vec<LiquidatebleUser> = users_sorted.clone();

        // Build all candidate (user_idx, debt_position, collateral_position) combinations,
        // and collect pure bad-debt positions.
        let (combos, bad_debts) = self.build_combos(&work_users);
        let mut cleared_debts = match &self.supply_eligibility {
            Some(reader) => reader.pending_debts()?,
            None => HashSet::new(),
        };

        // Price every combo before ranking. Comparing `debt_amount` directly
        // compares raw ledger integers across tokens with different decimals,
        // so an 18-decimal dust position outranks an 8-decimal position worth
        // twenty times more purely on scale -- which is how a $2.50 ckETH
        // position got liquidated ahead of a $50 ICP one on the same borrower.
        let mut prices: HashMap<String, Nat> = HashMap::new();
        let mut priced = Vec::with_capacity(combos.len());
        for (user_idx, debt_position, collateral_position) in combos {
            let debt_value = self
                .ranking_value(&debt_position.asset, &debt_position.debt_amount, &mut prices)
                .await;
            let collateral_value = self
                .ranking_value(
                    &collateral_position.asset,
                    &collateral_position.collateral_amount,
                    &mut prices,
                )
                .await;
            let (settlement, repayment_settlement, debt_return) =
                self.combo_speeds(&debt_position, &collateral_position);
            // Coverage is against what one call may repay, so the close factor counts.
            let allowed_repay_value = close_cap(&debt_value, &work_users[user_idx].health_factor);
            let covers_debt = collateral_covers_repay(&allowed_repay_value, &collateral_value, &collateral_position);
            // The weight comes from the debt alone, so every pair on one debt ranks with the same weight.
            let ranked_debt_value = match debt_return {
                SettlementSpeed::Direct => debt_value.clone(),
                SettlementSpeed::Delayed => {
                    amount_after_bps_haircut(&debt_value, RETURN_LEG_HAIRCUT_BPS).unwrap_or_else(|_| Nat::from(0u8))
                }
            };
            priced.push(RankedCombo {
                user_idx,
                debt_position,
                collateral_position,
                debt_value,
                collateral_value,
                settlement,
                repayment_settlement,
                ranked_debt_value,
                covers_debt,
            });
        }

        // Order: lowest health factor, largest weighted debt, collateral that covers the repay,
        // fastest legs, largest collateral. Coverage comes before speed, so fast dust cannot spend the budget of a liquidation it cannot back.
        priced.sort_by(|a, b| {
            work_users[a.user_idx]
                .health_factor
                .cmp(&work_users[b.user_idx].health_factor)
                .then(b.ranked_debt_value.cmp(&a.ranked_debt_value))
                .then(b.covers_debt.cmp(&a.covers_debt))
                .then((a.settlement, a.repayment_settlement).cmp(&(b.settlement, b.repayment_settlement)))
                .then(b.collateral_value.cmp(&a.collateral_value))
        });

        // Logs the order the loop walks, so a live run shows why a pair came first.
        // Enable it with `RUST_LOG=liquidator::stages::simple_strategy=debug`.
        for (rank, combo) in priced.iter().enumerate() {
            debug!(
                "Ranked #{}: borrower={} hf={} | debt={} (${:.2} -> ranked ${:.2}) | collateral={} (${:.2}) | covers={} out={:?} back={:?}",
                rank,
                combo.debt_position.account,
                work_users[combo.user_idx].health_factor,
                combo.debt_position.asset.symbol(),
                Self::native_to_units(&combo.debt_value, 27),
                Self::native_to_units(&combo.ranked_debt_value, 27),
                combo.collateral_position.asset.symbol(),
                Self::native_to_units(&combo.collateral_value, 27),
                combo.covers_debt,
                combo.settlement,
                combo.repayment_settlement,
            );
        }

        for RankedCombo {
            user_idx,
            debt_position: debt_ref,
            collateral_position: collateral_ref,
            settlement,
            repayment_settlement,
            covers_debt,
            ..
        } in priced
        {
            let debt_key = (debt_ref.account, debt_ref.pool_id);
            if cleared_debts.contains(&debt_key) {
                continue;
            }

            if work_users[user_idx].health_factor >= 1000u32 {
                continue;
            }

            // Amounts come from the working state, so collateral that an earlier
            // request in this cycle already takes is not planned twice.
            let (Some(debt_position), Some(collateral_position)) = (
                current_position(&work_users[user_idx], &debt_ref),
                current_position(&work_users[user_idx], &collateral_ref),
            ) else {
                continue;
            };
            if debt_position.debt_amount == 0u8 || collateral_position.collateral_amount == 0u8 {
                continue;
            }

            let repayment_token = if let Some(tok) = resolve_token_for_position(self.registry.as_ref(), &debt_position)
            {
                tok
            } else {
                debug!("Skipping combo due to unknown debt asset {:?}", debt_position.asset);
                continue;
            };

            let collateral_token =
                if let Some(tok) = resolve_token_for_position(self.registry.as_ref(), &collateral_position) {
                    tok
                } else {
                    debug!(
                        "Skipping combo due to unknown collateral asset {:?}",
                        collateral_position.asset
                    );
                    continue;
                };

            let candidate = self.funding_candidate(&debt_position, &repayment_token);
            let primary = match funding_budget.select(&candidate) {
                Ok(selection) => selection,
                Err(error) => {
                    self.watchdog
                        .notify(WatchdogEvent::InsufficientFunds {
                            asset: &debt_position.asset.to_string(),
                            available: "no positive offer after fees or supply limits".to_string(),
                        })
                        .await;
                    debug!("Skipping debt in {}: {error}", candidate.debt_pool);
                    continue;
                }
            };
            // Starts each quote from the same borrower because a wallet offer can be smaller.
            let mut next_offer = Some(primary);
            while let Some(selection) = next_offer.take() {
                let mut candidate_user = work_users[user_idx].clone();
                let mut estimation = match self
                    .collateral_service
                    .calculate_liquidation_amounts(
                        selection.repayment.value.clone(),
                        &debt_position,
                        &collateral_position,
                        &mut candidate_user,
                    )
                    .await
                {
                    Ok(estimate) => estimate,
                    Err(error) => {
                        warn!(
                            "Skipping combo {} debt / {} collateral: estimation failed: {error}",
                            debt_position.asset, collateral_position.asset
                        );
                        break;
                    }
                };
                let gross_estimated_collateral = match selection.funding {
                    SelectedFunding::Wallet => estimation.received_collateral.clone(),
                    SelectedFunding::Supply { .. } => {
                        let Some(gross) = self
                            .supply_collateral(
                                debt_position.account,
                                collateral_position.pool_id,
                                &collateral_token,
                                &estimation.received_collateral,
                            )
                            .await
                        else {
                            next_offer = funding_budget.wallet_fallback(&candidate).ok();
                            continue;
                        };
                        gross
                    }
                };
                let debt_approval_needed =
                    selection.funding == SelectedFunding::Wallet && self.debt_approval_needed(&repayment_token);
                let debt_fee_total = selection.funding_fee.clone();
                let offered_repayment = selection.repayment.value.clone();

                estimation.received_collateral = if gross_estimated_collateral < collateral_token.fee() {
                    0u64.into()
                } else {
                    gross_estimated_collateral.clone() - collateral_token.fee()
                };

                if !self.config.should_buy_bad_debt() && estimation.received_collateral == 0u32 {
                    info!(
                        "⛔️ Skip liquidation: net collateral {} < fee {}",
                        estimation.received_collateral,
                        collateral_token.fee()
                    );
                    break;
                }

                // Prices the capped repayment because Lending returns the unused part of an oversized offer.
                let expected_repaid_debt = estimation.repaid_debt.clone();

                let amount_in = ChainTokenAmount {
                    token: collateral_token.clone(),
                    value: estimation.received_collateral.clone(),
                };

                let same_asset = collateral_token.asset_id().address == repayment_token.asset_id().address;
                let price_coll_ray = estimation.ref_price.clone();
                let price_debt_ray = estimation.debt_price.clone();
                let max_slippage_bps = self.config.get_max_allowed_dex_slippage();
                let proceeds_owner = self.proceeds_owner(selection.funding);
                let swap_needed = estimation.received_collateral != 0u32 && !same_asset;
                let (swap_args, amount_received, price) = if !swap_needed {
                    (None, amount_in.value.clone(), 1f64)
                } else {
                    let swap_request = SwapRequest {
                        pay_asset: collateral_token.asset_id(),
                        pay_amount: amount_in.clone(),
                        receive_asset: repayment_token.asset_id(),
                        receive_address: Some(proceeds_owner.to_text()),
                        max_slippage_bps: Some(max_slippage_bps),
                        venue_hint: None,
                    };
                    let price = if price_coll_ray == 0u8 || price_debt_ray == 0u8 {
                        0.0
                    } else {
                        let coll_f = price_coll_ray.0.to_f64().unwrap_or(0.0);
                        let debt_f = price_debt_ray.0.to_f64().unwrap_or(0.0);
                        if debt_f > 0.0 { coll_f / debt_f } else { 0.0 }
                    };

                    // The multi-venue quote guard compares against this same
                    // conversion, so both use one implementation.
                    let amount_received = oracle_implied_output(
                        &amount_in.value,
                        &price_coll_ray,
                        &price_debt_ray,
                        u64::from(collateral_token.decimals()),
                        u64::from(repayment_token.decimals()),
                    )
                    .unwrap_or_else(|_| Nat::from(0u8));

                    (Some(swap_request), amount_received, price)
                };

                let inverse_price = if price > 0.0 { 1.0 / price } else { 0.0 };
                info!(
                    "💱 Quote: repay_debt={} {} | seized_collateral={} {} | estimated_swap_out={} {} | price={} inverse_price={} | swap={} -> {} | ranked: covers={} out={:?} back={:?}",
                    Self::native_to_units(&expected_repaid_debt, repayment_token.decimals()),
                    repayment_token.symbol(),
                    Self::native_to_units(&estimation.received_collateral, collateral_token.decimals()),
                    collateral_token.symbol(),
                    Self::native_to_units(&amount_received, repayment_token.decimals()),
                    repayment_token.symbol(),
                    price,
                    inverse_price,
                    collateral_token.symbol(),
                    repayment_token.symbol(),
                    covers_debt,
                    settlement,
                    repayment_settlement,
                );

                let profit = Int::from(amount_received)
                    - Int::from(expected_repaid_debt.clone())
                    - Int::from(debt_fee_total.clone());
                let is_bad_debt = profit <= 0;
                let buy_bad_debt = is_bad_debt;

                let min_collateral_amount = match selection.funding {
                    SelectedFunding::Supply { .. } => {
                        self.funding
                            .minimum_collateral(&ChainTokenAmount::from_raw(
                                collateral_token.clone(),
                                gross_estimated_collateral.clone(),
                            ))
                            .map_err(|error| error.to_string())?
                            .value
                    }
                    SelectedFunding::Wallet if buy_bad_debt => Self::min_collateral_for_bad_debt(
                        gross_estimated_collateral.clone(),
                        self.config.get_bad_debt_collateral_slippage_bps(),
                    ),
                    SelectedFunding::Wallet => 0u8.into(),
                };

                info!(
                    "📊 Profit: {} {}",
                    Self::signed_native_to_units(&profit, repayment_token.decimals()),
                    repayment_token.symbol()
                );

                if is_bad_debt && !self.config.should_buy_bad_debt() {
                    break;
                }

                let collateral_share_receiver = match self
                    .plan_collateral_payout(
                        &mut pool_liquidity,
                        collateral_position.pool_id,
                        &collateral_token,
                        &gross_estimated_collateral,
                        selection.funding,
                    )
                    .await
                {
                    Ok(receiver) => receiver,
                    Err(error) if matches!(selection.funding, SelectedFunding::Supply { .. }) => {
                        debug!("Supply payout unavailable in {}: {error}", candidate.debt_pool);
                        next_offer = funding_budget.wallet_fallback(&candidate).ok();
                        continue;
                    }
                    Err(error) => return Err(format!("collateral payout planning failed: {error}")),
                };
                funding_budget
                    .reserve(&candidate, &selection)
                    .map_err(|error| error.to_string())?;

                // Sends unexpected token payouts to Trader even when the request asks for shares.
                let collateral_receiver = if swap_args.is_some() {
                    self.config.get_trader_principal()
                } else {
                    proceeds_owner
                };
                result.push(ExecutorRequest {
                    funding: selection.funding,
                    debt_asset: repayment_token.clone(),
                    collateral_asset: collateral_token.clone(),
                    liquidation: LiquidationRequest {
                        borrower: debt_position.account,
                        debt_pool_id: debt_position.pool_id,
                        collateral_pool_id: collateral_position.pool_id,
                        debt_amount: offered_repayment.clone(),
                        receiver_address: collateral_receiver,
                        buy_bad_debt,
                        collateral_share_receiver,
                    },
                    ref_price: estimation.ref_price,
                    debt_ref_price: estimation.debt_price,
                    // Our own clock, not the canister's: the finalizer uses this to
                    // decide whether these prices are still fresh.
                    ref_price_at: now_ts(),
                    swap_args,
                    expected_profit: profit.0.to_i128().unwrap_or(i128::MAX),
                    debt_approval_needed,
                    min_collateral_amount,
                });
                work_users[user_idx] = candidate_user;

                // Reprices partial repayments on the next scan after the first outcome is known.
                cleared_debts.insert(debt_key);

                if is_bad_debt && self.config.should_buy_bad_debt() {
                    // The request is oversized on purpose; the canister caps the
                    // settlement and returns the difference as change. Reporting the
                    // request alone reads as if we spent twice what we did.
                    info!(
                        "🧯 Buying bad debt: expected_repaid={} {} | requested={} {}",
                        Self::native_to_units(&expected_repaid_debt, repayment_token.decimals()),
                        repayment_token.symbol(),
                        Self::native_to_units(&offered_repayment, repayment_token.decimals()),
                        repayment_token.symbol()
                    );
                }
            }
        }

        // After handling normal collateral-backed combos, handle pure bad-debt positions.
        self.handle_bad_debt_positions(bad_debts, &mut funding_budget, &mut work_users, &mut result, &cleared_debts)
            .await?;

        Ok(result)
    }
}

#[cfg(test)]
pub(crate) use tests::swap_case;

#[cfg(test)]
mod tests {
    use super::*;
    use crate::approval_state::ApprovalState;
    use crate::config::MockConfigTrait;
    use crate::liquidation::collateral_service::{LiquidationEstimation, MockCollateralServiceTrait};
    use crate::liquidation::share_position_adapter::MockSharePositions;
    use candid::{Nat, Principal};
    use liquidium_pipeline_core::account::actions::MockAccountInfo;
    use liquidium_pipeline_core::tokens::token_registry::MockTokenRegistryTrait;
    use liquidium_pipeline_core::types::protocol_types::Assets;

    use std::sync::Arc;

    struct Eligible(SupplyEligibility);

    #[async_trait]
    impl SupplyEligibilityReader for Eligible {
        async fn read(&self, _: &[Principal]) -> SupplyEligibility {
            self.0.clone()
        }
    }

    fn eligible_supply(debt: &LiquidateblePosition, profile: Principal) -> Arc<Eligible> {
        let AssetType::CkAsset(ledger) = debt.asset_type else {
            panic!("expected ICP debt ledger");
        };
        let index = Nat::from(liquidium_pipeline_core::ray_math::RAY);
        let available = crate::liquidation::share_position_adapter::SharePosition {
            ledger,
            shares: 10_000_000u64.into(),
            native: 10_000_000u64.into(),
            lending_index: Some(index),
        };
        Arc::new(Eligible(SupplyEligibility {
            profile: Ok(profile),
            pools: HashMap::from([(debt.pool_id, Ok(available))]),
        }))
    }

    fn p(text: &str) -> Principal {
        Principal::from_text(text).unwrap_or_else(|_| Principal::management_canister())
    }

    fn mk_icp_token(symbol: &str, decimals: u8) -> ChainToken {
        // Fee comes from ChainToken impl, not from tests.
        //
        // The ledger is derived from the symbol because real ck-assets each
        // have their own. A shared principal made every token compare equal by
        // `asset_id`, which silently reads as "collateral is already the
        // repayment asset" and collapses settlement ranking to one class.
        ChainToken::Icp {
            ledger: Principal::from_slice(symbol.as_bytes()),
            symbol: symbol.to_string(),
            decimals,
            fee: 100u8.into(),
        }
    }

    fn mk_position(
        pool: Principal,
        account: Principal,
        ledger: Principal,
        debt: u64,
        coll: u64,
        asset: Assets,
    ) -> LiquidateblePosition {
        LiquidateblePosition {
            pool_id: pool,
            debt_amount: Nat::from(debt),
            collateral_amount: Nat::from(coll),
            asset,
            asset_type: AssetType::CkAsset(ledger),
            account,
            liquidation_bonus: 1000,
            liquidation_threshold: 8500,
            protocol_fee: 200,
        }
    }

    fn mk_unknown_native_icp_position(
        pool: Principal,
        account: Principal,
        debt: u64,
        coll: u64,
    ) -> LiquidateblePosition {
        LiquidateblePosition {
            pool_id: pool,
            debt_amount: Nat::from(debt),
            collateral_amount: Nat::from(coll),
            asset: Assets::ICP,
            asset_type: AssetType::Unknown,
            account,
            liquidation_bonus: 1000,
            liquidation_threshold: 8500,
            protocol_fee: 200,
        }
    }

    /// Every asset is both a debt and a collateral asset, as in the sample config.
    fn all_roles(registry: &mut MockTokenRegistryTrait) {
        registry.expect_is_debt_asset().return_const(true);
        registry.expect_is_collateral_asset().return_const(true);
    }

    fn mk_user(positions: Vec<LiquidateblePosition>, total_debt: u64, hf: u64) -> LiquidatebleUser {
        LiquidatebleUser {
            account: Principal::anonymous(),
            positions,
            total_debt: Nat::from(total_debt),
            health_factor: Nat::from(hf),
            weighted_liquidation_threshold: Nat::from(8500u64),
        }
    }

    /// Returns a policy that fails the test when it reads a pool.
    fn never_asked_policy() -> LiquidityPayoutPolicy {
        let mut positions = MockSharePositions::new();
        positions.expect_available_liquidity().times(0);
        LiquidityPayoutPolicy::new(Arc::new(positions), 500)
    }

    /// Returns a policy with no margin, whose collateral pool `en2mt` has `liquidity` in one chain read.
    fn policy_with_liquidity(liquidity: u64) -> LiquidityPayoutPolicy {
        let mut positions = MockSharePositions::new();
        positions.expect_available_liquidity().times(1).returning(move |pool| {
            assert_eq!(pool, p("en2mt-fyaaa-aaaae-qkefq-cai"));
            Ok(Nat::from(liquidity))
        });
        LiquidityPayoutPolicy::new(Arc::new(positions), 0)
    }

    // Happy path: same asset for debt and collateral, no swap needed, one ExecutorRequest emitted.
    #[tokio::test]
    async fn simple_strategy_happy_path_same_asset_no_swap() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        // Registry always resolves to the same token for this test.
        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        // Config
        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(p("2vxsx-fae"));
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        // Collateral service: repay 1_000, receive 4_000 collateral
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_000u64),
                    repaid_debt: Nat::from(1_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        // Account service: plenty of balance
        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-valid");
        let pos = mk_position(pool, borrower, ledger, 1_000, 4_000, Assets::USDC);
        let user = mk_user(vec![pos.clone()], 1_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res.len(), 1);
        let req = &res[0];
        assert_eq!(req.liquidation.borrower, pos.account);
        assert_eq!(req.liquidation.debt_amount, Nat::from(2_000u64));
        assert!(req.swap_args.is_none(), "no swap expected when assets match");
        assert_eq!(
            req.liquidation.receiver_address,
            p("2vxsx-fae"),
            "no swap, so the main account receives"
        );
        assert_eq!(req.min_collateral_amount, Nat::from(0u8));
    }

    // Fails fast when balance fetch errors.
    #[tokio::test]
    async fn simple_strategy_fails_on_missing_balance() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_, _, _, _| panic!("collateral should not be called when balance fetch fails"));

        let mut account = MockAccountInfo::new();
        account
            .expect_sync_balance()
            .returning(move |_t: &ChainToken| Err("boom".to_string()));
        account
            .expect_get_balance()
            .returning(|_t: &ChainToken| Err("boom".to_string()));

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-bad-balance");
        let pos = mk_position(pool, borrower, ledger, 1_000, 2_000, Assets::USDC);
        let user = mk_user(vec![pos], 1_000, 900);

        let res = strategy.process(&vec![user]).await;
        assert!(res.is_err());
        assert_eq!(res.unwrap_err(), "Could not get balance");
    }

    #[tokio::test]
    async fn simple_strategy_skips_an_unsupported_asset_type() {
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_, _, _, _| panic!("collateral should not be called for invalid asset type"));

        let mut account = MockAccountInfo::new();
        account
            .expect_sync_balance()
            .returning(|_t: &ChainToken| panic!("sync_balance should not be called for invalid asset type"));
        account
            .expect_get_balance()
            .returning(|_t: &ChainToken| panic!("balance should not be fetched for invalid asset type"));

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-invalid-asset");
        let pos = LiquidateblePosition {
            pool_id: pool,
            debt_amount: Nat::from(1_000u64),
            collateral_amount: Nat::from(1_000u64),
            asset: Assets::USDC,
            asset_type: AssetType::Unknown,
            account: borrower,
            liquidation_bonus: 1000,
            liquidation_threshold: 8500,
            protocol_fee: 200,
        };

        let user = mk_user(vec![pos], 1_000, 900);
        // A position the bot cannot represent is skipped; it must not fail
        // the cycle for every other borrower.
        let res = strategy.process(&vec![user]).await.unwrap();
        assert!(res.is_empty());
    }

    #[tokio::test]
    async fn simple_strategy_allows_native_icp_unknown_collateral() {
        let ckusdc_ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let icp_ledger = p(ICP_LEDGER_PRINCIPAL);
        let icp_pool = p("en2mt-fyaaa-aaaae-qkefq-cai");
        let ckusdc_token = ChainToken::Icp {
            ledger: ckusdc_ledger,
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(10_000u64),
        };
        let icp_token = ChainToken::Icp {
            ledger: icp_ledger,
            symbol: "ICP".to_string(),
            decimals: 8,
            fee: Nat::from(10_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning({
            let ckusdc_token = ckusdc_token.clone();
            let icp_token = icp_token.clone();
            move |id: &AssetId| {
                if id.address == ckusdc_ledger.to_text() {
                    Some(ckusdc_token.clone())
                } else if id.address == ICP_LEDGER_PRINCIPAL {
                    Some(icp_token.clone())
                } else {
                    None
                }
            }
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(p("2vxsx-fae"));
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, coll_pos, _user| {
                assert_eq!(coll_pos.asset, Assets::ICP);
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(200_000_000u64),
                    repaid_debt: Nat::from(1_000_000u64),
                    ref_price: Nat::from(10_000_000_000_000_000_000_000_000_000u128),
                    debt_price: Nat::from(1_000_000_000_000_000_000_000_000_000u128),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let debt_pool = p("rw6tq-vyaaa-aaaae-qjx5a-cai");
        let borrower = p("aaaaa-aa");
        let debt_pos = mk_position(debt_pool, borrower, ckusdc_ledger, 1_000_000, 0, Assets::USDC);
        let collateral_pos = mk_unknown_native_icp_position(icp_pool, borrower, 0, 200_000_000);
        let user = mk_user(vec![debt_pos, collateral_pos], 1_000_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(res.len(), 1);
        let req = &res[0];
        assert_eq!(req.debt_asset.symbol(), "ckUSDC");
        assert_eq!(req.collateral_asset.symbol(), "ICP");
        assert_eq!(req.liquidation.collateral_pool_id, icp_pool);
        assert!(!req.liquidation.buy_bad_debt);
        assert!(req.swap_args.is_some());
        assert_eq!(
            req.liquidation.receiver_address,
            p("aaaaa-aa"),
            "a swap runs from the trader account"
        );
    }

    /// A ckUSDC debt with ICP collateral, which needs a swap. The trader and the liquidator are different accounts.
    pub(crate) fn swap_case() -> (
        SimpleLiquidationStrategy<MockConfigTrait, MockTokenRegistryTrait, MockCollateralServiceTrait>,
        LiquidatebleUser,
    ) {
        let ckusdc_ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let icp_pool = p("en2mt-fyaaa-aaaae-qkefq-cai");
        let ckusdc_token = ChainToken::Icp {
            ledger: ckusdc_ledger,
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(10_000u64),
        };
        let icp_token = ChainToken::Icp {
            ledger: p(ICP_LEDGER_PRINCIPAL),
            symbol: "ICP".to_string(),
            decimals: 8,
            fee: Nat::from(10_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning(move |id: &AssetId| {
            if id.address == ckusdc_ledger.to_text() {
                Some(ckusdc_token.clone())
            } else if id.address == ICP_LEDGER_PRINCIPAL {
                Some(icp_token.clone())
            } else {
                None
            }
        });

        let mut cfg = MockConfigTrait::new();
        cfg.expect_get_trader_principal().return_const(p("aaaaa-aa"));
        cfg.expect_get_liquidator_principal().return_const(p("2vxsx-fae"));
        cfg.expect_get_resupply_principal()
            .return_const(Principal::from_slice(&[21]));
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_, _, _, _| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(200_000_000u64),
                    repaid_debt: Nat::from(1_000_000u64),
                    ref_price: Nat::from(10_000_000_000_000_000_000_000_000_000u128),
                    debt_price: Nat::from(1_000_000_000_000_000_000_000_000_000u128),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(|token: &ChainToken| {
            Ok(ChainTokenAmount {
                token: token.clone(),
                value: Nat::from(10_000_000u64),
            })
        });
        account.expect_get_balance().returning(|token: &ChainToken| {
            Ok(ChainTokenAmount {
                token: token.clone(),
                value: Nat::from(10_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), Arc::new(account)));
        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry,
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let borrower = p("aaaaa-aa");
        let debt_pos = mk_position(
            p("rw6tq-vyaaa-aaaae-qjx5a-cai"),
            borrower,
            ckusdc_ledger,
            1_000_000,
            0,
            Assets::USDC,
        );
        let collateral_pos = mk_unknown_native_icp_position(icp_pool, borrower, 0, 200_000_000);
        (strategy, mk_user(vec![debt_pos, collateral_pos], 1_000_000, 900))
    }

    /// Requests shares for the profile and routes any token fallback to Trader.
    #[tokio::test]
    async fn a_share_payout_request_names_the_resolved_profile() {
        let (strategy, user) = swap_case();
        // The pool is 1 unit short of the seized amount before the ledger fee.
        let policy = policy_with_liquidity(199_999_999);

        let res = strategy
            .with_share_payout(Principal::management_canister(), policy)
            .process(&vec![user])
            .await
            .unwrap();

        assert_eq!(res.len(), 1);
        let req = &res[0];
        assert_eq!(
            req.liquidation.collateral_share_receiver,
            Some(Principal::management_canister())
        );
        assert_eq!(req.liquidation.receiver_address, p("aaaaa-aa"));
        // The swap runs after the withdraw.
        assert!(req.swap_args.is_some());
    }

    #[tokio::test]
    async fn wallet_token_payout_reaches_the_trader_with_known_or_unknown_liquidity() {
        for liquidity in [Ok(Nat::from(200_000_000u64)), Err("query failed".to_string())] {
            let (strategy, user) = swap_case();
            let mut positions = MockSharePositions::new();
            positions.expect_available_liquidity().times(1).returning(move |_| liquidity.clone());
            let policy = LiquidityPayoutPolicy::new(Arc::new(positions), 0);

            let res = strategy
                .with_share_payout(Principal::management_canister(), policy)
                .process(&vec![user])
                .await
                .unwrap();

            assert_eq!(res.len(), 1);
            assert_eq!(res[0].liquidation.collateral_share_receiver, None);
            assert_eq!(res[0].liquidation.receiver_address, p("aaaaa-aa"));
        }
    }

    #[tokio::test]
    async fn without_the_feature_no_request_asks_for_shares() {
        let (strategy, user) = swap_case();
        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res[0].liquidation.collateral_share_receiver, None);
        assert_eq!(res[0].liquidation.receiver_address, p("aaaaa-aa"));
    }

    #[tokio::test]
    async fn unavailable_supply_quote_only_falls_back_to_an_enabled_wallet() {
        let profile = Principal::self_authenticating(b"strategy funding profile");
        for preference in ["supply,wallet", "supply"] {
            let (strategy, mut user) = swap_case();
            user.positions[0].debt_amount = 20_000_000u64.into();
            let mut positions = MockSharePositions::new();
            positions
                .expect_position()
                .once()
                .returning(|_, _, _| Err("position unavailable".into()));
            let strategy = strategy.with_funding(
                FundingConfig::parse(Some(preference), None, None, None).unwrap(),
                eligible_supply(&user.positions[0], profile),
                LiquidityPayoutPolicy::new(Arc::new(positions), 0),
            );
            let planned = strategy.process(&vec![user]).await.unwrap();
            if preference == "supply" {
                assert!(planned.is_empty());
            } else {
                assert_eq!(planned.len(), 1);
                assert_eq!(planned[0].funding, SelectedFunding::Wallet);
                assert_eq!(planned[0].liquidation.debt_amount, 9_980_000u64);
                assert_eq!(planned[0].min_collateral_amount, 0u8);
                assert!(planned[0].debt_approval_needed);
            }
        }
    }

    #[tokio::test]
    async fn a_failed_supply_payout_requotes_only_an_enabled_wallet_from_the_original_borrower() {
        let profile = Principal::self_authenticating(b"strategy funding profile");
        for (preference, wallet_liquidity) in [
            ("wallet,supply", None),
            ("supply,wallet", Some(Ok(0u8.into()))),
            ("supply,wallet", Some(Err("still unavailable".into()))),
            ("supply", None),
        ] {
            let shares_enabled = wallet_liquidity.is_some();
            let expect_shares = matches!(wallet_liquidity, Some(Ok(_)));
            let (mut strategy, mut user) = swap_case();
            user.positions[0].debt_amount = 20_000_000u64.into();
            let wallet_enabled = preference != "supply";
            let mut collateral = MockCollateralServiceTrait::new();
            collateral
                .expect_price_ray()
                .returning(|_| Ok(liquidium_pipeline_core::ray_math::RAY.into()));
            collateral
                .expect_calculate_liquidation_amounts()
                .times(if wallet_enabled { 2 } else { 1 })
                .returning(|repay, _, _, borrower| {
                    assert_eq!(borrower.positions[0].debt_amount, 20_000_000u64);
                    borrower.positions[0].debt_amount -= repay.clone();
                    let ray = Nat::from(liquidium_pipeline_core::ray_math::RAY);
                    Ok(LiquidationEstimation {
                        received_collateral: repay.clone() * 20u8,
                        repaid_debt: repay,
                        ref_price: ray.clone() * 10u8,
                        debt_price: ray,
                    })
                });
            strategy.collateral_service = Arc::new(collateral);
            let mut positions = MockSharePositions::new();
            positions.expect_position().once().returning(|_, _, ledger| {
                Ok(crate::liquidation::share_position_adapter::SharePosition {
                    ledger,
                    shares: 200_000_000u64.into(),
                    native: 200_000_000u64.into(),
                    lending_index: Some(liquidium_pipeline_core::ray_math::RAY.into()),
                })
            });
            positions.expect_available_liquidity().once().return_once(move |_| {
                if shares_enabled {
                    Err("liquidity unavailable".into())
                } else {
                    Ok(199_600_000u64.into())
                }
            });
            if let Some(result) = wallet_liquidity {
                positions
                    .expect_available_liquidity()
                    .once()
                    .return_once(move |_| result);
            }
            let positions = Arc::new(positions);
            let mut strategy = strategy.with_funding(
                FundingConfig::parse(Some(preference), None, None, None).unwrap(),
                eligible_supply(&user.positions[0], profile),
                LiquidityPayoutPolicy::new(positions.clone(), 0),
            );
            if shares_enabled {
                strategy = strategy.with_share_payout(profile, LiquidityPayoutPolicy::new(positions, 0));
            }
            let planned = strategy.process(&vec![user]).await.unwrap();
            if !wallet_enabled {
                assert!(planned.is_empty());
                continue;
            }
            assert_eq!(planned.len(), 1);
            let request = &planned[0];
            assert_eq!(request.funding, SelectedFunding::Wallet);
            assert_eq!(request.liquidation.debt_amount, 9_980_000u64);
            assert_eq!(
                request.liquidation.collateral_share_receiver,
                expect_shares.then_some(profile)
            );
            assert_eq!(request.min_collateral_amount, 0u8);
            assert!(request.debt_approval_needed);
            let swap = request.swap_args.as_ref().unwrap();
            assert_eq!(swap.pay_amount.value, 199_590_000u64);
            assert_eq!(swap.receive_address.as_deref(), Some("2vxsx-fae"));
            assert_eq!(request.expected_profit, 9_959_000);
        }
    }

    #[tokio::test]
    async fn strategy_supports_all_funding_and_payout_combinations() {
        let profile = Principal::self_authenticating(b"strategy funding profile");
        for (preference, expected) in [
            ("wallet,supply", SelectedFunding::Wallet),
            ("supply,wallet", SelectedFunding::Supply { profile }),
        ] {
            for liquidity in [0u64, 200_000_000] {
                let (strategy, mut user) = swap_case();
                let AssetType::CkAsset(ledger) = user.positions[0].asset_type else {
                    panic!("expected ICP debt ledger");
                };
                let eligible = eligible_supply(&user.positions[0], profile);
                let index = Nat::from(liquidium_pipeline_core::ray_math::RAY);
                let mut positions = MockSharePositions::new();
                positions
                    .expect_available_liquidity()
                    .times(2)
                    .returning(move |_| Ok(liquidity.into()));
                positions
                    .expect_position()
                    .times(2 * usize::from(expected != SelectedFunding::Wallet))
                    .returning(move |_, _, ledger| {
                        Ok(crate::liquidation::share_position_adapter::SharePosition {
                            ledger,
                            shares: 200_000_000u64.into(),
                            native: 200_000_000u64.into(),
                            lending_index: Some(index.clone()),
                        })
                    });
                let positions = Arc::new(positions);
                let strategy = strategy
                    .with_funding(
                        FundingConfig::parse(Some(preference), None, None, None).unwrap(),
                        eligible,
                        LiquidityPayoutPolicy::new(positions.clone(), 0),
                    )
                    .with_share_payout(profile, LiquidityPayoutPolicy::new(positions, 0));
                let planned = strategy.process(&vec![user.clone()]).await.unwrap();
                assert_eq!(planned.len(), 1);
                assert_eq!(planned[0].funding, expected);
                let main = p("2vxsx-fae");
                let trader = p("aaaaa-aa");
                let owner = if expected == SelectedFunding::Wallet {
                    main
                } else {
                    Principal::from_slice(&[21])
                };
                let request = &planned[0];
                assert_eq!(
                    request.swap_args.as_ref().unwrap().receive_address,
                    Some(owner.to_text())
                );
                assert_eq!(request.share_withdrawal_destination(main, trader), trader);
                assert_eq!(request.liquidation.receiver_address, trader);
                assert_eq!(
                    planned[0].liquidation.collateral_share_receiver,
                    (liquidity == 0).then_some(profile)
                );
                if expected != SelectedFunding::Wallet {
                    assert!(!planned[0].debt_approval_needed);
                    assert_eq!(planned[0].min_collateral_amount, Nat::from(190_000_000u64));
                }

                user.positions[1] = mk_position(
                    user.positions[1].pool_id,
                    user.account,
                    ledger,
                    0,
                    200_000_000,
                    Assets::USDC,
                );
                let direct = strategy.process(&vec![user]).await.unwrap();
                assert_eq!(direct.len(), 1);
                assert_eq!(direct[0].funding, expected);
                assert_eq!(
                    direct[0].liquidation.collateral_share_receiver,
                    (liquidity == 0).then_some(profile)
                );
                assert!(direct[0].swap_args.is_none());
                assert_eq!(direct[0].liquidation.receiver_address, owner);
                assert_eq!(direct[0].share_withdrawal_destination(main, trader), owner);
            }
        }
    }

    // HF at or above 1000: no liquidation attempts.
    #[tokio::test]
    async fn simple_strategy_skips_when_hf_at_threshold() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_, _, _, _| panic!("collateral should not be called when HF >= 1000"));

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-healthy");
        let pos = mk_position(pool, borrower, ledger, 1_000, 2_000, Assets::USDC);
        let user = mk_user(vec![pos], 1_000, 1_000); // HF == 1000

        let res = strategy.process(&vec![user]).await.unwrap();
        assert!(res.is_empty(), "expected no requests when HF >= 1000");
    }

    // When should_buy_bad_debt is true: allow negative profit and zero collateral, still produce a request.
    #[tokio::test]
    async fn simple_strategy_should_buy_bad_debt_allows_negative_profit_and_zero_collateral() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = ChainToken::Icp {
            ledger,
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(1_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(true);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(500u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(1_000u64), // equals fee, nets to zero
                    repaid_debt: Nat::from(500u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-bad-debt");
        let pos = mk_position(pool, borrower, ledger, 1_000, 2_000, Assets::USDC);
        let user = mk_user(vec![pos], 1_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(
            res.len(),
            1,
            "expected a request even with zero net collateral and negative profit"
        );
        assert!(res[0].swap_args.is_none(), "no swap expected when assets match");
        assert!(res[0].expected_profit < 0, "profit should be negative in this setup");
        assert!(
            res[0].liquidation.buy_bad_debt,
            "negative-profit liquidation should be marked as bad debt"
        );
        assert_eq!(
            res[0].min_collateral_amount,
            Nat::from(950u64),
            "bad debt min collateral should use gross estimate haircut"
        );
    }

    #[tokio::test]
    async fn simple_strategy_wipeout_full_close_adds_18_decimal_repay_buffer() {
        let ledger = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let token = ChainToken::Icp {
            ledger,
            symbol: "ckETH".to_string(),
            decimals: 18,
            fee: Nat::from(1_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(true);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let scanned_debt = Nat::from(5_000_000_000u64);
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral.expect_calculate_liquidation_amounts().returning(
            move |_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(400_000_000_000u64),
                    repaid_debt: scanned_debt.clone(),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            },
        );

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("jrgdg-siaaa-aaaae-qkfmq-cai");
        let borrower = p("user-wipeout-buffer");
        let pos = mk_position(pool, borrower, ledger, 5_000_000_000, 400_000_000_000, Assets::ETH);
        let user = mk_user(vec![pos], 5_000_000_000, WIPEOUT_THRESHOLD as u64);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res.len(), 1);
        assert_eq!(
            res[0].liquidation.debt_amount,
            Nat::from(305_000_000_000u64),
            "wipeout full-close offer should add a 300 gwei buffer for 18-decimal debt"
        );
    }

    /// The canister settles at most the liquidation-ratio cap and returns the
    /// rest as change, so the request is deliberately oversized. Profit must
    /// still be charged against the repay the estimator paired the collateral
    /// with -- billing the oversized request instead turned profitable
    /// liquidations into bad debt and dropped them.
    #[tokio::test]
    async fn profit_basis_uses_the_expected_settlement_not_the_oversized_request() {
        let ledger = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let token = mk_icp_token("ckBTC", 8);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        // Bad-debt buying is off, so a mislabelled liquidation is dropped
        // outright -- which is exactly what used to happen here.
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));
        // Only reached if this gets misclassified as bad debt; stubbed so the
        // regression surfaces as a failed assertion rather than a mock panic.
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(100u32);

        // The estimator caps the repay and sizes the seized collateral to that
        // capped figure -- the pairing the profit basis has to respect.
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(1_100_000u64),
                    repaid_debt: Nat::from(1_000_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-capped-repay");
        // Position debt is double what the estimator will settle, so the repay
        // buffer override doubles the request.
        let pos = mk_position(pool, borrower, ledger, 2_000_000, 4_000_000, Assets::BTC);
        let user = mk_user(vec![pos], 2_000_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            res.len(),
            1,
            "a profitable liquidation must survive even though the request is oversized"
        );
        assert_eq!(
            res[0].liquidation.debt_amount,
            Nat::from(2_000_010u64),
            "the request stays oversized on purpose; the canister returns the change"
        );
        assert!(
            !res[0].liquidation.buy_bad_debt,
            "profitable at the settled repay, so it is not bad debt"
        );
        // collateral 1_100_000 - 100 fee, less the 1_000_000 settled repay and
        // two 100-unit debt fees (transfer + approval).
        assert_eq!(
            res[0].expected_profit, 99_700i128,
            "profit is charged against the settled repay, not the oversized request"
        );
    }

    #[tokio::test]
    async fn simple_strategy_leaves_cketh_bridge_viability_to_the_venue_planner() {
        let ckusdc_ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let cketh_ledger = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let ckusdc_token = ChainToken::Icp {
            ledger: ckusdc_ledger,
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(1_000u64),
        };
        let cketh_token = ChainToken::Icp {
            ledger: cketh_ledger,
            symbol: "ckETH".to_string(),
            decimals: 18,
            fee: Nat::from(1_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning({
            let ckusdc_token = ckusdc_token.clone();
            let cketh_token = cketh_token.clone();
            move |id: &AssetId| {
                if id.address == ckusdc_ledger.to_text() {
                    Some(ckusdc_token.clone())
                } else if id.address == cketh_ledger.to_text() {
                    Some(cketh_token.clone())
                } else {
                    None
                }
            }
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_900_000_000_000_000u64),
                    repaid_debt: Nat::from(1_000_000u64),
                    ref_price: Nat::from(2_000_000_000_000_000_000_000_000_000_000u128),
                    debt_price: Nat::from(1_000_000_000_000_000_000_000_000_000u128),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));
        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-sub-bridge");
        let debt_pos = mk_position(pool, borrower, ckusdc_ledger, 1_000_000, 0, Assets::USDC);
        let collateral_pos = mk_position(pool, borrower, cketh_ledger, 0, 4_900_000_000_000_000, Assets::ETH);
        let user = mk_user(vec![debt_pos, collateral_pos], 1_000_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(
            res.len(),
            1,
            "venue-neutral strategy should not apply a MEXC bridge floor"
        );
        assert!(!res[0].liquidation.buy_bad_debt);
    }

    #[tokio::test]
    async fn profitable_cketh_is_not_marked_bad_debt_by_venue_specific_costs() {
        let ckusdc_ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let cketh_ledger = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let ckusdc_token = ChainToken::Icp {
            ledger: ckusdc_ledger,
            symbol: "ckUSDC".to_string(),
            decimals: 6,
            fee: Nat::from(1_000u64),
        };
        let cketh_token = ChainToken::Icp {
            ledger: cketh_ledger,
            symbol: "ckETH".to_string(),
            decimals: 18,
            fee: Nat::from(1_000u64),
        };

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning({
            let ckusdc_token = ckusdc_token.clone();
            let cketh_token = cketh_token.clone();
            move |id: &AssetId| {
                if id.address == ckusdc_ledger.to_text() {
                    Some(ckusdc_token.clone())
                } else if id.address == cketh_ledger.to_text() {
                    Some(cketh_token.clone())
                } else {
                    None
                }
            }
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(true);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(500u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_900_000_000_000_000u64),
                    repaid_debt: Nat::from(1_000_000u64),
                    ref_price: Nat::from(2_000_000_000_000_000_000_000_000_000_000u128),
                    debt_price: Nat::from(1_000_000_000_000_000_000_000_000_000u128),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(10_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));
        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-sub-bridge");
        let debt_pos = mk_position(pool, borrower, ckusdc_ledger, 1_000_000, 0, Assets::USDC);
        let collateral_pos = mk_position(pool, borrower, cketh_ledger, 0, 4_900_000_000_000_000, Assets::ETH);
        let user = mk_user(vec![debt_pos, collateral_pos], 1_000_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res.len(), 1);
        assert!(!res[0].liquidation.buy_bad_debt);
        assert!(
            res[0].expected_profit > 0,
            "paper profit should still be positive in this setup"
        );
        assert_eq!(res[0].min_collateral_amount, Nat::from(0u8));
    }

    #[tokio::test]
    async fn simple_strategy_pure_bad_debt_keeps_min_collateral_zero() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(true);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_, _, _, _| panic!("collateral estimation should not run for pure bad debt"));

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        )
        .with_share_payout(Principal::management_canister(), never_asked_policy());

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-pure-bad-debt");
        let debt_pos = mk_position(pool, borrower, ledger, 1_000, 0, Assets::USDC);
        let user = mk_user(vec![debt_pos], 1_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res.len(), 1);
        assert!(res[0].liquidation.buy_bad_debt);
        assert_eq!(res[0].min_collateral_amount, Nat::from(0u8));
        // A purchase of bad debt seizes nothing. Thus it never asks for shares.
        assert_eq!(res[0].liquidation.collateral_share_receiver, None);
        // The offer is the debt plus the ckUSDC buffer. An offer of exactly the debt can be 1 unit short.
        assert_eq!(res[0].liquidation.debt_amount, Nat::from(2_000u64));
        // The expected loss is the debt plus two ledger fees. The buffer is not in it, because it comes back as change.
        assert_eq!(res[0].expected_profit, -1_200);
    }

    // Balance budgeting across multiple combos uses one wallet and skips when funds fall below fee threshold.
    #[tokio::test]
    async fn simple_strategy_balance_budgeting_skips_followup_combo() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6); // fee = 100

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        // Collateral service returns fixed repay so we can control budgeting
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_000u64),
                    repaid_debt: Nat::from(1_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        // Initial available balance B = R + 4F - 1 = 1000 + 400 - 1 = 1399
        // After first request, new balance = B - R - 2F = 199 < 2F, so next combo is skipped.
        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_399u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_399u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        // One user with one debt and two collateral positions produces two combos against same repay token
        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-budget");
        let debt_pos = mk_position(pool, borrower, ledger, 1_000, 0, Assets::USDC);
        let coll_pos1 = mk_position(
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            borrower,
            ledger,
            0,
            3_000,
            Assets::USDC,
        );
        let coll_pos2 = mk_position(
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            borrower,
            ledger,
            0,
            2_500,
            Assets::USDC,
        );
        let user = mk_user(vec![debt_pos, coll_pos1, coll_pos2], 1_000, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(res.len(), 1, "expected only one request due to balance budgeting");
    }

    // After first liquidation, HF bumps to threshold and remaining combos for that user are skipped.
    #[tokio::test]
    async fn simple_strategy_hf_bump_stops_followup_combos_for_same_user() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut calls = 0u32;
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral.expect_calculate_liquidation_amounts().returning(
            move |_max_balance, _debt_pos, _coll_pos, user: &mut LiquidatebleUser| {
                calls += 1;
                if calls == 1 {
                    user.health_factor = Nat::from(1_000u64);
                    Ok(LiquidationEstimation {
                        received_collateral: Nat::from(4_000u64),
                        repaid_debt: Nat::from(1_000u64),
                        ref_price: Nat::from(0u8),
                        debt_price: Nat::from(0u8),
                    })
                } else {
                    panic!("collateral service should not be called after HF bump");
                }
            },
        );

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower = p("user-hf-bump");
        let coll_pos = mk_position(pool, borrower, ledger, 0, 3_000, Assets::USDC);
        let debt_pos1 = mk_position(
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            borrower,
            ledger,
            1_000,
            0,
            Assets::USDC,
        );
        let debt_pos2 = mk_position(p("cngnf-vqaaa-aaaar-qag4q-cai"), borrower, ledger, 500, 0, Assets::USDC);
        let user = mk_user(vec![coll_pos, debt_pos1, debt_pos2], 1_500, 900);

        let res = strategy.process(&vec![user]).await.unwrap();
        assert_eq!(
            res.len(),
            1,
            "expected only one request; followup combos were skipped after HF bump"
        );
    }

    // Ordering: lower HF is processed first.
    #[tokio::test]
    async fn simple_strategy_orders_by_health_factor() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut first_called_for_low_hf = true;
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral.expect_calculate_liquidation_amounts().returning(
            move |_max_balance, _debt_pos, _coll_pos, user: &mut LiquidatebleUser| {
                if first_called_for_low_hf {
                    assert_eq!(
                        user.health_factor,
                        Nat::from(900u64),
                        "expected lower HF to be processed first"
                    );
                    first_called_for_low_hf = false;
                }
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_000u64),
                    repaid_debt: Nat::from(1_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            },
        );

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower_low = p("user-low-hf");
        let borrower_high = p("user-high-hf");

        let debt_pos = mk_position(pool, borrower_low, ledger, 1_000, 0, Assets::USDC);
        let coll_pos = mk_position(pool, borrower_low, ledger, 0, 2_000, Assets::USDC);
        let low_hf_user = mk_user(vec![debt_pos.clone(), coll_pos.clone()], 1_000, 900);

        let debt_pos2 = mk_position(pool, borrower_high, ledger, 1_000, 0, Assets::USDC);
        let coll_pos2 = mk_position(pool, borrower_high, ledger, 0, 2_000, Assets::USDC);
        let high_hf_user = mk_user(vec![debt_pos2, coll_pos2], 1_000, 950);

        let _ = strategy.process(&vec![high_hf_user, low_hf_user]).await.unwrap();
    }

    /// Reproduces liquidations 1559-1561: one borrower with a dust ckETH debt
    /// (18 decimals) and a far more valuable ICP debt (8 decimals). Comparing
    /// `debt_amount` as raw ledger integers made 878_385_217_534_923 outrank
    /// 1_095_934_098 by ~800_000x, so ~$2.50 of ckETH was liquidated ahead of
    /// ~$50 of ICP -- and the ckETH collateral was too small to sell.
    #[tokio::test]
    async fn ranks_debt_positions_by_value_not_by_raw_ledger_units() {
        let cketh_ledger = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let icp_ledger = p(ICP_LEDGER_PRINCIPAL);
        let ckbtc_ledger = p("mxzaz-hqaaa-aaaar-qaada-cai");

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning(move |id: &AssetId| {
            Some(match id.symbol.as_str() {
                "ETH" | "ckETH" => mk_icp_token("ckETH", 18),
                "ICP" => mk_icp_token("ICP", 8),
                _ => mk_icp_token("ckBTC", 8),
            })
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(100u32);

        // Records which debt asset the estimator is asked about first.
        let first_priced = Arc::new(std::sync::Mutex::new(None::<String>));
        let sink = first_priced.clone();

        let mut collateral = MockCollateralServiceTrait::new();
        // ETH ~$3000, ICP ~$4.60, BTC ~$100k, all in RAY.
        collateral.expect_price_ray().returning(|asset| {
            Ok(match asset {
                Assets::ETH => Nat::from(3_000_000_000_000_000_000_000_000_000_000u128),
                Assets::ICP => Nat::from(4_600_000_000_000_000_000_000_000_000u128),
                _ => Nat::from(100_000_000_000_000_000_000_000_000_000_000u128),
            })
        });
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(move |_max_balance, debt_pos, _coll_pos, _user| {
                sink.lock().unwrap().get_or_insert_with(|| debt_pos.asset.symbol());
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(47_058u64),
                    repaid_debt: debt_pos.debt_amount.clone(),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(100_000_000_000_000_000_000u128),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(100_000_000_000_000_000_000u128),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 0.000878 ckETH -- a huge integer, a trivial amount of money.
        let cketh_debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            cketh_ledger,
            878_385_217_534_923,
            0,
            Assets::ETH,
        );
        // 10.96 ICP -- a far smaller integer, twenty times the value.
        let icp_debt = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            icp_ledger,
            1_095_934_098,
            0,
            Assets::ICP,
        );
        let ckbtc_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            ckbtc_ledger,
            0,
            47_058,
            Assets::BTC,
        );
        let user = mk_user(vec![cketh_debt, icp_debt, ckbtc_collateral], 1_095_934_098, 900);

        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            first_priced.lock().unwrap().as_deref(),
            Some("ICP"),
            "the $50 ICP position must be evaluated before the $2.50 ckETH one"
        );
    }

    /// Ranking by value alone gave the larger USDT debt the ckETH, which waits 15-20 minutes on the minter.
    /// The ckBTC reaches MEXC in one transfer, so it must back the first debt.
    #[tokio::test]
    async fn pairs_the_largest_debt_with_the_collateral_that_recycles_fastest() {
        let ckusdt_ledger = p("cngnf-vqaaa-aaaar-qag4q-cai");
        let ckusdc_ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let cketh_ledger = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let ckbtc_ledger = p("mxzaz-hqaaa-aaaar-qaada-cai");

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning(move |id: &AssetId| {
            Some(match id.symbol.as_str() {
                "USDT" => mk_icp_token("ckUSDT", 6),
                "USDC" => mk_icp_token("ckUSDC", 6),
                "ETH" => mk_icp_token("ckETH", 18),
                _ => mk_icp_token("ckBTC", 8),
            })
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(100u32);

        // The (debt, collateral) pair the loop evaluates first.
        let first_pair = Arc::new(std::sync::Mutex::new(None::<(String, String)>));
        let sink = first_pair.clone();

        let mut collateral = MockCollateralServiceTrait::new();
        // BTC ~$100k, ETH ~$3k, both stables $1, all in RAY.
        collateral.expect_price_ray().returning(|asset| {
            Ok(match asset {
                Assets::BTC => Nat::from(100_000_000_000_000_000_000_000_000_000_000u128),
                Assets::ETH => Nat::from(3_000_000_000_000_000_000_000_000_000_000u128),
                _ => Nat::from(1_000_000_000_000_000_000_000_000_000u128),
            })
        });
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(move |_max_balance, debt_pos, coll_pos, _user| {
                sink.lock()
                    .unwrap()
                    .get_or_insert_with(|| (debt_pos.asset.symbol(), coll_pos.asset.symbol()));
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(1_000u64),
                    repaid_debt: debt_pos.debt_amount.clone(),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: t.clone(),
                value: Nat::from(100_000_000_000u128),
            })
        });
        account.expect_get_balance().returning(move |t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: t.clone(),
                value: Nat::from(100_000_000_000u128),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        )
        // What MEXC lists on the ICP network. ckETH is absent on purpose.
        .with_venue_native_symbols(vec!["ckUSDT".to_string(), "ckBTC".to_string(), "ICP".to_string()]);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 600 USDT, the larger debt, so it is paired first either way.
        let usdt_debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            ckusdt_ledger,
            600_000_000,
            0,
            Assets::USDT,
        );
        // 500 USDC.
        let usdc_debt = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            ckusdc_ledger,
            500_000_000,
            0,
            Assets::USDC,
        );
        // 1 ckETH -- $3000, the more valuable collateral, but it has to bridge.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            cketh_ledger,
            0,
            1_000_000_000_000_000_000,
            Assets::ETH,
        );
        // 0.02 ckBTC -- $2000, worth less, but tradeable seconds after the seize.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            ckbtc_ledger,
            0,
            2_000_000,
            Assets::BTC,
        );

        let user = mk_user(
            vec![usdt_debt, usdc_debt, cketh_collateral, ckbtc_collateral],
            1_100_000_000,
            900,
        );

        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            first_pair.lock().unwrap().clone(),
            Some(("USDT".to_string(), "BTC".to_string())),
            "the most urgent debt must take the collateral that recycles in seconds, not the largest one"
        );
    }

    /// A strategy whose estimator records each pair it is asked about and repays `repaid_fraction_bps` of the debt.
    fn ranking_probe(
        repaid_fraction_bps: u64,
        received_collateral: u64,
    ) -> (
        SimpleLiquidationStrategy<MockConfigTrait, MockTokenRegistryTrait, MockCollateralServiceTrait>,
        Arc<std::sync::Mutex<Vec<(String, String)>>>,
    ) {
        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry.expect_get().returning(move |id: &AssetId| {
            Some(match id.symbol.as_str() {
                "USDT" => mk_icp_token("ckUSDT", 6),
                "USDC" => mk_icp_token("ckUSDC", 6),
                "ETH" => mk_icp_token("ckETH", 18),
                "ICP" => mk_icp_token("ICP", 8),
                _ => mk_icp_token("ckBTC", 8),
            })
        });

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));
        cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(100u32);

        let pairs = Arc::new(std::sync::Mutex::new(Vec::<(String, String)>::new()));
        let sink = pairs.clone();

        let mut collateral = MockCollateralServiceTrait::new();
        // BTC ~$100k, ETH ~$3k, both stables $1, all in RAY.
        collateral.expect_price_ray().returning(|asset| {
            Ok(match asset {
                Assets::BTC => Nat::from(100_000_000_000_000_000_000_000_000_000_000u128),
                Assets::ETH => Nat::from(3_000_000_000_000_000_000_000_000_000_000u128),
                Assets::ICP => Nat::from(5_000_000_000_000_000_000_000_000_000u128),
                _ => Nat::from(1_000_000_000_000_000_000_000_000_000u128),
            })
        });
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(move |_max_balance, debt_pos, coll_pos, _user| {
                sink.lock()
                    .unwrap()
                    .push((debt_pos.asset.symbol(), coll_pos.asset.symbol()));
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(received_collateral),
                    repaid_debt: (debt_pos.debt_amount.clone() * Nat::from(repaid_fraction_bps))
                        / Nat::from(BASIS_POINTS_DENOMINATOR),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: t.clone(),
                value: Nat::from(1_000_000_000_000u128),
            })
        });
        account.expect_get_balance().returning(move |t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: t.clone(),
                value: Nat::from(1_000_000_000_000u128),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry,
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        )
        // What MEXC lists on the ICP network. ckETH is absent on purpose.
        .with_venue_native_symbols(vec!["ckUSDT".to_string(), "ckBTC".to_string(), "ICP".to_string()]);

        (strategy, pairs)
    }

    /// Fast dust must not outrank collateral that can close the debt.
    /// The buffer override pads the dust request to the full debt, which spends the budget of a liquidation it cannot back.
    #[tokio::test]
    async fn a_dust_position_that_settles_fast_does_not_outrank_collateral_that_covers_the_debt() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 5,000 ckUSDT.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            5_000_000_000,
            0,
            Assets::USDT,
        );
        // 3 ckETH -- $9,000, slow, and the only position that can close the debt.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            0,
            3_000_000_000_000_000_000,
            Assets::ETH,
        );
        // 0.0002 ckBTC -- $20, fast, and nowhere near enough.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            0,
            20_000,
            Assets::BTC,
        );

        let user = mk_user(vec![debt, cketh_collateral, ckbtc_collateral], 5_000_000_000, 900);
        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDT".to_string(), "ETH".to_string())),
            "the collateral that can close the debt must be paired first, however slowly it settles"
        );
    }

    /// Same-asset collateral needs no venue, so it beats collateral whose proceeds bridge home.
    /// The ckBTC is worth more here, so only the return leg can decide.
    #[tokio::test]
    async fn collateral_that_is_already_the_repayment_asset_wins_the_pairing() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 1,000 ckUSDC.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("xevnm-gaaaa-aaaar-qafnq-cai"),
            1_000_000_000,
            0,
            Assets::USDC,
        );
        // 5,000 ckUSDC -- needs no swap whatsoever.
        let ckusdc_collateral = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            p("xevnm-gaaaa-aaaar-qafnq-cai"),
            0,
            5_000_000_000,
            Assets::USDC,
        );
        // 0.06 ckBTC -- $6,000: reaches MEXC fast, but MEXC returns ckUSDC through the bridge.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            0,
            6_000_000,
            Assets::BTC,
        );

        let user = mk_user(vec![debt, ckusdc_collateral, ckbtc_collateral], 1_000_000_000, 900);
        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDC".to_string(), "USDC".to_string())),
            "same-asset collateral skips the swap entirely and must rank ahead of a venue round trip"
        );
    }

    #[tokio::test]
    async fn a_partially_repaid_debt_uses_fresh_state_for_the_next_collateral() {
        // The estimator settles half of whatever it is asked to repay, and
        // seizes enough for the combo to be profitable.
        let (strategy, pairs) = ranking_probe(5_000, 2_000_000_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 1,000 ckUSDT.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            1_000_000_000,
            0,
            Assets::USDT,
        );
        // 5,000 ckUSDT -- same asset, so no swap and a clean profit.
        let ckusdt_collateral = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            0,
            5_000_000_000,
            Assets::USDT,
        );
        // 3 ckETH -- $9,000, the collateral that should still get its turn.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            0,
            3_000_000_000_000_000_000,
            Assets::ETH,
        );

        let user = mk_user(
            vec![debt.clone(), ckusdt_collateral, cketh_collateral.clone()],
            1_000_000_000,
            900,
        );
        assert_eq!(strategy.process(&vec![user]).await.unwrap().len(), 1);
        assert_eq!(pairs.lock().unwrap().len(), 1);
        let mut remaining = debt;
        remaining.debt_amount = Nat::from(500_000_000u64);
        let refreshed = mk_user(vec![remaining, cketh_collateral], 500_000_000, 900);
        let _ = strategy.process(&vec![refreshed]).await.unwrap();
        assert_eq!(pairs.lock().unwrap().last().unwrap().1, "ETH");
    }

    /// Above HF 975 one call repays at most half the debt, so a half repay reaches the close cap.
    /// The debt then gets one request in this cycle, not a second padded one.
    #[tokio::test]
    async fn a_repay_at_the_close_cap_clears_the_debt_for_the_cycle() {
        let (strategy, pairs) = ranking_probe(5_000, 2_000_000_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 1,000 ckUSDT.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            1_000_000_000,
            0,
            Assets::USDT,
        );
        // 5,000 ckUSDT -- same asset, so no swap and a clean profit.
        let ckusdt_collateral = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            0,
            5_000_000_000,
            Assets::USDT,
        );
        // 3 ckETH -- $9,000.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            0,
            3_000_000_000_000_000_000,
            Assets::ETH,
        );

        let user = mk_user(vec![debt, ckusdt_collateral, cketh_collateral], 1_000_000_000, 990);
        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().clone(),
            vec![("USDT".to_string(), "USDT".to_string())],
            "a repay at the close cap must not be followed by a second request on the same debt"
        );
    }

    /// Above HF 975 coverage is against the half that one call may repay, not the full debt.
    /// $600 of fast ckBTC backs that $500, so it wins over $3,000 of slow ckETH.
    #[tokio::test]
    async fn fast_collateral_that_backs_the_close_capped_repay_wins_over_slow_collateral() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 1,000 ckUSDT.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            1_000_000_000,
            0,
            Assets::USDT,
        );
        // 0.006 ckBTC -- $600, fast.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            0,
            600_000,
            Assets::BTC,
        );
        // 1 ckETH -- $3,000, slow.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            0,
            1_000_000_000_000_000_000,
            Assets::ETH,
        );

        let user = mk_user(vec![debt, ckbtc_collateral, cketh_collateral], 1_000_000_000, 990);
        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDT".to_string(), "BTC".to_string())),
            "collateral that backs the close-capped repay must win on speed"
        );
    }

    /// Same-asset dust must not outrank collateral that covers the debt.
    /// The haircut comes from the debt alone, so both pairs carry the same weight and coverage decides.
    #[tokio::test]
    async fn same_asset_dust_does_not_outrank_collateral_that_covers_the_debt() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        // 1,000 ckUSDC.
        let debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("xevnm-gaaaa-aaaar-qafnq-cai"),
            1_000_000_000,
            0,
            Assets::USDC,
        );
        // 1 ckUSDC -- same asset, but dust.
        let ckusdc_dust = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            p("xevnm-gaaaa-aaaar-qafnq-cai"),
            0,
            1_000_000,
            Assets::USDC,
        );
        // 0.05 ckBTC -- $5,000, covers the debt.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            0,
            5_000_000,
            Assets::BTC,
        );

        let user = mk_user(vec![debt, ckusdc_dust, ckbtc_collateral], 1_000_000_000, 900);
        let _ = strategy.process(&vec![user]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDC".to_string(), "BTC".to_string())),
            "the collateral that covers the debt must be paired first"
        );
    }

    /// The borrower from the first live run: ckUSDC debt of `ckusdc_debt` and $40 of ckUSDT debt,
    /// against ckBTC and ckETH collateral.
    fn mixed_debt_borrower(ckusdc_debt: u64) -> LiquidatebleUser {
        let borrower = p("4awtt-aaaaa-aaaaa-aaaaa-aaaaa-aaaaa-cvai");
        let usdc_debt = mk_position(
            p("jrgdg-siaaa-aaaae-qkfmq-cai"),
            borrower,
            p("xevnm-gaaaa-aaaar-qafnq-cai"),
            ckusdc_debt,
            0,
            Assets::USDC,
        );
        // 40 ckUSDT.
        let usdt_debt = mk_position(
            p("en2mt-fyaaa-aaaae-qkefq-cai"),
            borrower,
            p("cngnf-vqaaa-aaaar-qag4q-cai"),
            40_000_000,
            0,
            Assets::USDT,
        );
        // 0.02 ckBTC -- $2,000, covers either debt.
        let ckbtc_collateral = mk_position(
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            borrower,
            p("mxzaz-hqaaa-aaaar-qaada-cai"),
            0,
            2_000_000,
            Assets::BTC,
        );
        // 1 ckETH -- $3,000, also covers either debt.
        let cketh_collateral = mk_position(
            p("42svn-2yaaa-aaaae-qfcsq-cai"),
            borrower,
            p("ss2fx-dyaaa-aaaar-qacoq-cai"),
            0,
            1_000_000_000_000_000_000,
            Assets::ETH,
        );

        mk_user(
            vec![usdc_debt, usdt_debt, ckbtc_collateral, cketh_collateral],
            ckusdc_debt + 40_000_000,
            900,
        )
    }

    /// MEXC returns ckUSDT on ICP but ckUSDC through the bridge, which costs 15-20 minutes.
    /// Raw size sent a $51 ckUSDC debt ahead of a $40 ckUSDT one.
    #[tokio::test]
    async fn a_debt_whose_proceeds_come_straight_home_beats_a_slightly_larger_bridged_one() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        // $51.35 ckUSDC against $40 ckUSDT: bigger, but its proceeds bridge.
        let _ = strategy.process(&vec![mixed_debt_borrower(51_350_000)]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDT".to_string(), "BTC".to_string())),
            "the debt that comes home in seconds must be repaid first when the two are comparable"
        );
    }

    /// Speed must not cost a much bigger liquidation, because liquidations are contested.
    /// Taking the small one first can lift the borrower's health factor out of range.
    #[tokio::test]
    async fn a_materially_larger_bridged_debt_still_outranks_a_fast_small_one() {
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);

        // $500 ckUSDC against $40 ckUSDT: far past the 25% haircut.
        let _ = strategy.process(&vec![mixed_debt_borrower(500_000_000)]).await.unwrap();

        assert_eq!(
            pairs.lock().unwrap().first().cloned(),
            Some(("USDC".to_string(), "BTC".to_string())),
            "a debt worth an order more must win despite its slower return leg"
        );
    }

    /// The haircut is 25%, so a bridged debt wins once it is a third larger than a fast one.
    #[tokio::test]
    async fn the_return_leg_haircut_turns_over_at_a_third_larger() {
        // $53 ckUSDC vs $40 ckUSDT: 53 * 0.75 = 39.75, still short of 40.
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);
        let _ = strategy.process(&vec![mixed_debt_borrower(53_000_000)]).await.unwrap();
        assert_eq!(
            pairs.lock().unwrap().first().cloned().map(|pair| pair.0),
            Some("USDT".to_string()),
            "just under a third larger, the fast debt still wins"
        );

        // $54 ckUSDC vs $40 ckUSDT: 54 * 0.75 = 40.5, now ahead.
        let (strategy, pairs) = ranking_probe(BASIS_POINTS_DENOMINATOR as u64, 1_000);
        let _ = strategy.process(&vec![mixed_debt_borrower(54_000_000)]).await.unwrap();
        assert_eq!(
            pairs.lock().unwrap().first().cloned().map(|pair| pair.0),
            Some("USDC".to_string()),
            "just over a third larger, the bigger debt wins despite bridging"
        );
    }

    /// Ranking asks the oracle about combos the main loop may never reach, so a
    /// single unpriceable asset must not cost us every other liquidation in the
    /// cycle.
    #[tokio::test]
    async fn an_unpriceable_asset_does_not_block_the_rest_of_the_cycle() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut collateral = MockCollateralServiceTrait::new();
        // The oracle has no feed for SOL; USDC prices fine.
        collateral.expect_price_ray().returning(|asset| match asset {
            Assets::SOL => Err("no price feed for SOL".to_string()),
            _ => Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)),
        });
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(|_max_balance, _debt_pos, _coll_pos, _user| {
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_000u64),
                    repaid_debt: Nat::from(1_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });
        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let unpriceable_borrower = p("user-with-sol");
        let healthy_borrower = p("user-with-usdc");

        let collateral_pool = p("ss2fx-dyaaa-aaaar-qacoq-cai");
        let sol_debt = mk_position(pool, unpriceable_borrower, ledger, 1_000, 0, Assets::SOL);
        let sol_collateral = mk_position(collateral_pool, unpriceable_borrower, ledger, 0, 4_000, Assets::SOL);
        let usdc_debt = mk_position(pool, healthy_borrower, ledger, 1_000, 0, Assets::USDC);
        let usdc_collateral = mk_position(collateral_pool, healthy_borrower, ledger, 0, 4_000, Assets::USDC);

        let sol_user = mk_user(vec![sol_debt, sol_collateral], 1_000, 900);
        let usdc_user = mk_user(vec![usdc_debt, usdc_collateral], 1_000, 900);

        let res = strategy
            .process(&vec![sol_user, usdc_user])
            .await
            .expect("an unpriceable asset must not fail the whole cycle");

        assert!(!res.is_empty(), "the priceable liquidation must still be produced");
    }

    // Ordering tie: for equal HF, larger debt is processed first.
    #[tokio::test]
    async fn simple_strategy_orders_by_debt_when_hf_equal() {
        let ledger = p("xevnm-gaaaa-aaaar-qafnq-cai");
        let token = mk_icp_token("ckUSDC", 6);

        let mut registry = MockTokenRegistryTrait::new();
        all_roles(&mut registry);
        registry
            .expect_get()
            .returning(move |_id: &AssetId| Some(token.clone()));

        let mut cfg = MockConfigTrait::new();
        let trader = p("aaaaa-aa");
        cfg.expect_get_trader_principal().return_const(trader);
        cfg.expect_get_liquidator_principal().return_const(trader);
        cfg.expect_should_buy_bad_debt().return_const(false);
        cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
        cfg.expect_get_lending_canister()
            .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));

        let mut first_checked = true;
        let mut collateral = MockCollateralServiceTrait::new();
        // Flat RAY price: these tests compare same-asset positions, so the
        // value ranking reduces to the raw amounts they already assert on.
        collateral
            .expect_price_ray()
            .returning(|_| Ok(Nat::from(1_000_000_000_000_000_000_000_000_000u128)));
        collateral
            .expect_calculate_liquidation_amounts()
            .returning(move |_max_balance, debt_pos, _coll_pos, _user| {
                if first_checked {
                    assert_eq!(
                        debt_pos.debt_amount,
                        Nat::from(2_000u64),
                        "expected larger debt first on HF tie"
                    );
                    first_checked = false;
                }
                Ok(LiquidationEstimation {
                    received_collateral: Nat::from(4_000u64),
                    repaid_debt: Nat::from(1_000u64),
                    ref_price: Nat::from(0u8),
                    debt_price: Nat::from(0u8),
                })
            });

        let mut account = MockAccountInfo::new();
        account.expect_sync_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        account.expect_get_balance().returning(move |_t: &ChainToken| {
            Ok(ChainTokenAmount {
                token: _t.clone(),
                value: Nat::from(1_000_000u64),
            })
        });

        let registry = Arc::new(registry);
        let account = Arc::new(account);
        let balance_service = Arc::new(BalanceService::new(registry.clone(), account.clone()));

        let strategy = SimpleLiquidationStrategy::new(
            Arc::new(cfg),
            registry.clone(),
            Arc::new(collateral),
            balance_service,
            Arc::new(ApprovalState::new()),
        );

        let pool = p("mxzaz-hqaaa-aaaar-qaada-cai");
        let borrower1 = p("user-small-debt");
        let borrower2 = p("user-large-debt");

        let coll_pos = mk_position(pool, borrower1, ledger, 0, 2_000, Assets::USDC);
        let debt_small = mk_position(pool, borrower1, ledger, 1_000, 0, Assets::USDC);
        let debt_large = mk_position(pool, borrower2, ledger, 2_000, 0, Assets::USDC);

        let user_small = mk_user(vec![coll_pos.clone(), debt_small], 1_000, 900);
        let user_large = mk_user(vec![coll_pos, debt_large], 2_000, 900);

        let _ = strategy.process(&vec![user_small, user_large]).await.unwrap();
    }

    mod candidate_selection {
        //! Audit S4, L05, L07 and L08: discovery and candidate selection.
        use super::*;
        use crate::liquidation::collateral_service::CollateralService;
        use crate::price_oracle::price_oracle::MockPriceOracle;

        const RAY: u128 = 1_000_000_000_000_000_000_000_000_000;

        fn token(ledger: &str, symbol: &str, decimals: u8) -> ChainToken {
            ChainToken::Icp {
                ledger: p(ledger),
                symbol: symbol.to_string(),
                decimals,
                fee: 100u8.into(),
            }
        }

        fn tokens() -> Vec<ChainToken> {
            vec![
                token("xevnm-gaaaa-aaaar-qafnq-cai", "USDC", 6),
                token("cngnf-vqaaa-aaaar-qag4q-cai", "USDT", 6),
                token("mxzaz-hqaaa-aaaar-qaada-cai", "BTC", 8),
                token("la34w-haaaa-aaaar-qb5na-cai", "SOL", 9),
                token("ss2fx-dyaaa-aaaar-qacoq-cai", "ETH", 18),
            ]
        }

        /// A registry with each token on its own ledger and the given roles.
        fn registry(debt: &'static [&'static str], collateral: &'static [&'static str]) -> MockTokenRegistryTrait {
            let tokens = tokens();
            let mut registry = MockTokenRegistryTrait::new();
            registry
                .expect_get()
                .returning(move |id: &AssetId| tokens.iter().find(|t| t.symbol() == id.symbol).cloned());
            registry
                .expect_is_debt_asset()
                .returning(move |id: &AssetId| debt.contains(&id.symbol.as_str()));
            registry
                .expect_is_collateral_asset()
                .returning(move |id: &AssetId| collateral.contains(&id.symbol.as_str()));
            registry
        }

        fn strategy<U: CollateralServiceTrait>(
            registry: MockTokenRegistryTrait,
            collateral: U,
            buy_bad_debt: bool,
        ) -> SimpleLiquidationStrategy<MockConfigTrait, MockTokenRegistryTrait, U> {
            let mut cfg = MockConfigTrait::new();
            let trader = p("aaaaa-aa");
            cfg.expect_get_trader_principal().return_const(trader);
            cfg.expect_get_liquidator_principal().return_const(trader);
            cfg.expect_should_buy_bad_debt().return_const(buy_bad_debt);
            cfg.expect_get_max_allowed_dex_slippage().return_const(2000u32);
            cfg.expect_get_bad_debt_collateral_slippage_bps().return_const(500u32);
            cfg.expect_get_lending_canister()
                .return_const(p("mxzaz-hqaaa-aaaar-qaada-cai"));
            let mut account = MockAccountInfo::new();
            let funded = |t: &ChainToken| {
                Ok(ChainTokenAmount {
                    token: t.clone(),
                    value: Nat::from(1_000_000_000_000u64),
                })
            };
            account.expect_get_balance().returning(funded);
            account.expect_sync_balance().returning(funded);
            let registry = Arc::new(registry);
            let balance_service = Arc::new(BalanceService::new(registry.clone(), Arc::new(account)));
            SimpleLiquidationStrategy::new(
                Arc::new(cfg),
                registry,
                Arc::new(collateral),
                balance_service,
                Arc::new(ApprovalState::new()),
            )
        }

        fn position(
            pool: &str,
            borrower: Principal,
            debt: u128,
            collateral: u128,
            asset: Assets,
        ) -> LiquidateblePosition {
            LiquidateblePosition {
                pool_id: p(pool),
                debt_amount: Nat::from(debt),
                collateral_amount: Nat::from(collateral),
                asset,
                asset_type: AssetType::CkAsset(p(pool)),
                account: borrower,
                liquidation_bonus: 1000,
                liquidation_threshold: 8500,
                protocol_fee: 0,
            }
        }

        fn borrower(positions: Vec<LiquidateblePosition>, hf: u64) -> LiquidatebleUser {
            LiquidatebleUser {
                account: positions[0].account,
                positions,
                total_debt: Nat::from(0u8),
                health_factor: Nat::from(hf),
                weighted_liquidation_threshold: Nat::from(8500u64),
            }
        }

        /// Real estimator over fixed USD prices; SOL has no feed.
        fn estimator() -> CollateralService<MockPriceOracle> {
            let mut oracle = MockPriceOracle::new();
            oracle.expect_get_price().returning(|asset, _| match asset {
                "USDT" | "USDC" => Ok((Nat::from(RAY), 27)),
                "BTC" => Ok((Nat::from(100_000 * RAY), 27)),
                _ => Err(format!("no price feed for {asset}")),
            });
            CollateralService::new(Arc::new(oracle))
        }

        const USDC_POOL: &str = "xevnm-gaaaa-aaaar-qafnq-cai";
        const USDT_POOL: &str = "cngnf-vqaaa-aaaar-qag4q-cai";
        const BTC_POOL: &str = "mxzaz-hqaaa-aaaar-qaada-cai";
        const SOL_POOL: &str = "la34w-haaaa-aaaar-qb5na-cai";
        const ETH_POOL: &str = "ss2fx-dyaaa-aaaar-qacoq-cai";

        /// S4: ckUSDC is debt only and ckSOL collateral only. The borrower's
        /// ckSOL backs the debt, so it is liquidated, never bought as bad debt.
        #[tokio::test]
        async fn collateral_outside_the_debt_list_is_seized_not_donated() {
            let user = Principal::from_slice(&[1]);
            let unseizable = Principal::from_slice(&[2]);
            for buy_bad_debt in [true, false] {
                let mut collateral = MockCollateralServiceTrait::new();
                collateral.expect_price_ray().returning(|_| Ok(Nat::from(RAY)));
                collateral
                    .expect_calculate_liquidation_amounts()
                    .returning(|_, _, _, _| {
                        Ok(LiquidationEstimation {
                            received_collateral: Nat::from(4_000_000_000u64),
                            repaid_debt: Nat::from(1_000_000u64),
                            ref_price: Nat::from(RAY),
                            debt_price: Nat::from(RAY),
                        })
                    });
                let strategy = strategy(registry(&["USDC"], &["SOL"]), collateral, buy_bad_debt);
                let backed = borrower(
                    vec![
                        position(USDC_POOL, user, 1_000_000, 0, Assets::USDC),
                        position(SOL_POOL, user, 0, 4_000_000_000, Assets::SOL),
                    ],
                    900,
                );
                // ETH has no role: the bot may not seize it, and it still backs the debt.
                let backed_by_unseizable = borrower(
                    vec![
                        position(USDC_POOL, unseizable, 1_000_000, 0, Assets::USDC),
                        position(ETH_POOL, unseizable, 0, 4_000_000_000_000_000_000, Assets::ETH),
                    ],
                    900,
                );

                let requests = strategy.process(&vec![backed, backed_by_unseizable]).await.unwrap();

                assert_eq!(requests.len(), 1, "buy_bad_debt={buy_bad_debt}");
                let liquidation = &requests[0].liquidation;
                assert_eq!(liquidation.borrower, user);
                assert_eq!(
                    (liquidation.debt_pool_id, liquidation.collateral_pool_id),
                    (p(USDC_POOL), p(SOL_POOL))
                );
                assert!(!liquidation.buy_bad_debt);
            }
        }

        /// L05: two debts share one collateral that the first request takes
        /// whole. The second must not be planned from the old amount.
        #[tokio::test]
        async fn collateral_taken_by_an_accepted_request_is_not_planned_again() {
            let user = Principal::from_slice(&[3]);
            let strategy = strategy(registry(&["USDT", "USDC"], &["BTC"]), estimator(), false);
            let shared = borrower(
                vec![
                    position(USDT_POOL, user, 110_000_000, 0, Assets::USDT),
                    position(USDC_POOL, user, 100_000_000, 0, Assets::USDC),
                    position(BTC_POOL, user, 0, 110_000, Assets::BTC),
                ],
                900,
            );

            let requests = strategy.process(&vec![shared]).await.unwrap();

            assert_eq!(requests.len(), 1, "{requests:?}");
            assert_eq!(requests[0].liquidation.debt_pool_id, p(USDT_POOL));
        }

        /// L07: an estimate that is then rejected must leave the borrower as it
        /// was, so the next collateral is planned from the real health factor.
        #[tokio::test]
        async fn a_rejected_estimate_leaves_the_borrower_unchanged() {
            let user = Principal::from_slice(&[4]);
            let mut collateral = MockCollateralServiceTrait::new();
            collateral.expect_price_ray().returning(|_| Ok(Nat::from(RAY)));
            collateral.expect_calculate_liquidation_amounts().returning(
                |_, _, coll: &LiquidateblePosition, borrower: &mut LiquidatebleUser| {
                    if coll.pool_id == p(BTC_POOL) {
                        // The estimate projects a healthy borrower, then fails the fee gate.
                        borrower.health_factor = Nat::from(1_000u64);
                        return Ok(LiquidationEstimation {
                            received_collateral: Nat::from(50u64),
                            repaid_debt: Nat::from(1_000u64),
                            ref_price: Nat::from(RAY),
                            debt_price: Nat::from(RAY),
                        });
                    }
                    assert_eq!(
                        borrower.health_factor,
                        Nat::from(900u64),
                        "the rejected estimate leaked"
                    );
                    Ok(LiquidationEstimation {
                        received_collateral: Nat::from(4_000_000_000_000_000_000u128),
                        repaid_debt: Nat::from(1_000u64),
                        ref_price: Nat::from(RAY),
                        debt_price: Nat::from(RAY),
                    })
                },
            );
            let strategy = strategy(registry(&["USDC"], &["BTC", "ETH"]), collateral, false);
            let user = borrower(
                vec![
                    position(USDC_POOL, user, 1_000, 0, Assets::USDC),
                    // Worth more than the ETH, so the ranking estimates it first.
                    position(BTC_POOL, user, 0, 5_000_000_000, Assets::BTC),
                    position(ETH_POOL, user, 0, 4_000_000_000_000_000_000, Assets::ETH),
                ],
                900,
            );

            let requests = strategy.process(&vec![user]).await.unwrap();

            assert_eq!(requests.len(), 1, "{requests:?}");
            assert_eq!(requests[0].liquidation.collateral_pool_id, p(ETH_POOL));
        }

        /// L08: an estimate that fails on a missing price drops only its own
        /// candidate; the rest of the cycle still produces its requests.
        #[tokio::test]
        async fn a_failed_estimate_drops_only_its_own_candidate() {
            let unpriceable = Principal::from_slice(&[5]);
            let valid = Principal::from_slice(&[6]);
            let strategy = strategy(registry(&["USDT", "SOL"], &["BTC"]), estimator(), false);
            // The lower health factor puts the unpriceable borrower first.
            let sol_debt = borrower(
                vec![
                    position(SOL_POOL, unpriceable, 1_000_000_000, 0, Assets::SOL),
                    position(BTC_POOL, unpriceable, 0, 110_000, Assets::BTC),
                ],
                800,
            );
            let usdt_debt = borrower(
                vec![
                    position(USDT_POOL, valid, 50_000_000, 0, Assets::USDT),
                    position(BTC_POOL, valid, 0, 110_000, Assets::BTC),
                ],
                900,
            );

            let requests = strategy.process(&vec![sol_debt, usdt_debt]).await.unwrap();

            assert_eq!(requests.len(), 1, "{requests:?}");
            assert_eq!(requests[0].liquidation.borrower, valid);
        }
    }
}
