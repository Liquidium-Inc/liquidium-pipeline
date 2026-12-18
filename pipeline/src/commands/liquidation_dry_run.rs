use std::{env, sync::Arc, time::Duration};

use anyhow::{Context, Result, ensure};
use candid::{Decode, Encode, Nat, Principal};
use ic_agent::{Agent, Identity, identity::AnonymousIdentity};
use icrc_ledger_types::{
    icrc1::account::Account,
    icrc2::allowance::{Allowance, AllowanceArgs},
};
use liquidium_pipeline_commons::env::config_dir;
use liquidium_pipeline_connectors::{
    account::icp_account::derive_icp_identity,
    backend::ledger_history_backend::IndexLedgerHistory,
    lending::{get_emergency_pause, get_liquidators},
    pipeline_agent::PipelineAgent,
};
use liquidium_pipeline_core::{
    tokens::{chain_token::ChainToken, chain_token_amount::ChainTokenAmount},
    types::lending_bindings::{AssetType, Pool, PositionView, UserStats},
};

use crate::{
    config::{expand_tilde, parse_share_payout_enabled_from_env, parse_share_payout_margin_bps_from_env},
    context::build_ic_agent,
    liquidation::{
        funding_policy::{
            FundingBudget, FundingCandidate, FundingConfig, FundingReservations, FundingSource, SelectedFunding,
            SupplyBlock, SupplyEligibility, read_supply_eligibility,
        },
        liquidation_math::{close_cap, compute_liquidation_amounts, max_repay_from_collateral},
        payout_policy::{CollateralBudget, LiquidityPayoutPolicy, PayoutSelection},
        share_position_adapter::{LendingSharePositions, SharePosition, ledger_of},
        supply_adapter::read_supply_profile,
        supply_reservations::SupplyPositionKey,
    },
    persistance::sqlite::SqliteWalStore,
    price_oracle::price_oracle::{LiquidationPriceOracle, PriceOracle},
    utils::{approval_threshold, now_ts},
};

struct ReadOnlyReservations(Option<SqliteWalStore>);

impl FundingReservations for ReadOnlyReservations {
    fn available_position(
        &self,
        profile: Principal,
        pool: Principal,
        position: SharePosition,
    ) -> std::result::Result<SharePosition, SupplyBlock> {
        match &self.0 {
            Some(store) => store
                .funding_position_snapshot(SupplyPositionKey { profile, pool }, position)
                .map_err(|error| SupplyBlock::Unavailable(error.to_string())),
            None => Ok(position),
        }
    }
}

fn caller_or_configured(caller: Option<Principal>) -> Result<Principal> {
    if let Some(caller) = caller {
        return Ok(caller);
    }
    let path = env::var("MNEMONIC_FILE").context("set MNEMONIC_FILE or pass --caller")?;
    let mnemonic = std::fs::read_to_string(expand_tilde(&path)).context("read MNEMONIC_FILE")?;
    let identity = derive_icp_identity(mnemonic.trim(), 0, 0).map_err(anyhow::Error::msg)?;
    identity.sender().map_err(anyhow::Error::msg)
}

async fn pool_and_token(agent: &Agent, lending: Principal, id: Principal) -> Result<(Pool, ChainToken)> {
    let pool: Option<Pool> = agent
        .call_query(&lending, "get_pool", Encode!(&id)?)
        .await
        .map_err(anyhow::Error::msg)?;
    let pool = pool.with_context(|| format!("unknown lending pool {id}"))?;
    let AssetType::CkAsset(ledger) = pool.asset_type else {
        anyhow::bail!("pool {id} has no supported ICP ledger");
    };
    let (symbol, decimals, fee) = tokio::try_join!(
        agent.call_query::<String>(&ledger, "icrc1_symbol", Encode!()?),
        agent.call_query::<u8>(&ledger, "icrc1_decimals", Encode!()?),
        agent.call_query::<Nat>(&ledger, "icrc1_fee", Encode!()?),
    )
    .map_err(anyhow::Error::msg)?;
    Ok((
        pool,
        ChainToken::Icp {
            ledger,
            symbol,
            decimals,
            fee,
        },
    ))
}

pub(crate) async fn run(
    borrower: Principal,
    debt_pool: Principal,
    collateral_pool: Principal,
    target: Nat,
    caller: Option<Principal>,
) -> Result<()> {
    ensure!(target > 0u8, "--repayment-native must be positive");
    tokio::time::timeout(
        Duration::from_secs(30),
        quote(borrower, debt_pool, collateral_pool, target, caller),
    )
    .await
    .context("read-only quote timed out")?
}

async fn quote(
    borrower: Principal,
    debt_pool: Principal,
    collateral_pool: Principal,
    target: Nat,
    caller: Option<Principal>,
) -> Result<()> {
    let caller = caller_or_configured(caller)?;
    ensure!(
        caller != Principal::anonymous(),
        "specify the actual bot caller principal"
    );
    let lending = Principal::from_text(env::var("LENDING_CANISTER").context("set LENDING_CANISTER")?)?;
    let endpoint = env::var("IC_URL").context("set IC_URL")?;
    let agent = Arc::new(build_ic_agent(&endpoint, Arc::new(AnonymousIdentity)).map_err(anyhow::Error::msg)?);
    let config = FundingConfig::from_env()?;
    let db_path = expand_tilde(&env::var("DB_PATH").unwrap_or_else(|_| format!("{}/wal.db", config_dir())));
    let wal = if db_path.exists() {
        let wal =
            SqliteWalStore::new_read_only_with_busy_timeout(db_path.to_str().context("DB_PATH must be UTF-8")?, 5_000)?;
        wal.require_funding_schema()?;
        Some(wal)
    } else {
        None
    };
    let reservations = ReadOnlyReservations(wal);
    println!(
        "{}",
        if reservations.0.is_some() {
            "Reservation journal opened read-only"
        } else {
            "No local reservation journal found. Capacity reflects the canister read."
        }
    );
    println!("Lending {lending}, caller {caller}, borrower {borrower}");

    let (paused, profile) = tokio::try_join!(
        async {
            get_emergency_pause(agent.as_ref(), &lending)
                .await
                .map_err(anyhow::Error::msg)
        },
        async {
            read_supply_profile(agent.as_ref(), lending, caller)
                .await
                .map_err(anyhow::Error::from)
        },
    )?;
    println!(
        "Emergency pause {paused}, linked funding profile {}",
        profile.map_or_else(|| "unregistered".into(), |id| id.to_text())
    );
    if paused {
        ensure!(
            get_liquidators(agent.as_ref(), &lending)
                .await
                .map_err(anyhow::Error::msg)?
                .contains(&caller),
            "emergency pause rejects this caller"
        );
    }

    let ((debt, debt_token), (collateral, collateral_token)) = tokio::try_join!(
        pool_and_token(agent.as_ref(), lending, debt_pool),
        pool_and_token(agent.as_ref(), lending, collateral_pool),
    )?;
    let ledger = ledger_of(&debt_token).map_err(anyhow::Error::msg)?;
    let mut wallet = std::collections::HashMap::new();
    let mut wallet_fee = debt_token.fee();
    if config.preference().contains(&FundingSource::Wallet) {
        let account = Account::from(caller);
        let (balance, allowance) = tokio::try_join!(
            agent.call_query::<Nat>(&ledger, "icrc1_balance_of", Encode!(&account)?),
            agent.call_query::<Allowance>(
                &ledger,
                "icrc2_allowance",
                Encode!(&AllowanceArgs {
                    account,
                    spender: Account::from(lending)
                })?
            ),
        )
        .map_err(anyhow::Error::msg)?;
        if allowance.allowance < approval_threshold(&ledger) {
            wallet_fee += debt_token.fee();
        }
        let available = match &reservations.0 {
            Some(wal) => {
                crate::liquidation::funding_policy::WalletFunds::preview(wal, caller, ledger, balance)?.available()
            }
            None => balance,
        };
        wallet.insert(ledger, available);
    }
    let positions = Arc::new(LendingSharePositions::new(
        agent.clone(),
        Arc::new(IndexLedgerHistory::new(agent.clone())),
        lending,
        caller,
    ));
    let supply = if config.preference().contains(&FundingSource::Supply) {
        read_supply_eligibility(
            agent.as_ref(),
            positions.as_ref(),
            &reservations,
            lending,
            caller,
            config.expected_profile,
            &[debt_pool],
        )
        .await
    } else {
        SupplyEligibility::blocked(SupplyBlock::ProfileMissing)
    };
    if config.preference().contains(&FundingSource::Supply) {
        match (&supply.profile, supply.pools.get(&debt_pool)) {
            (Err(reason), _) | (_, Some(Err(reason))) => println!("Supply funding blocked: {reason}"),
            (_, Some(Ok(position))) => println!("Supply funding position has {} available shares", position.shares),
            _ => println!("Supply funding position is unavailable"),
        }
    }
    let budget = FundingBudget::new(config.clone(), wallet, supply);
    let candidate = FundingCandidate {
        borrower,
        debt_pool,
        debt_asset: debt_token.clone(),
        target,
        wallet_fee_budget: wallet_fee,
    };
    let offer = budget.select(&candidate)?;
    println!(
        "Funding {:?}, offer {} native, funding fees {} native, partial {}",
        offer.funding, offer.repayment.value, offer.funding_fee, offer.partial
    );

    let response = agent
        .call_query_raw(&lending, "get_health_factor", Encode!(&borrower)?)
        .await
        .map_err(anyhow::Error::msg)?;
    let (health, _) = Decode!(&response, Nat, UserStats)?;
    ensure!(
        health < 1000u32,
        "borrower health factor {health} is above the liquidation threshold"
    );
    let borrower_debt: Option<PositionView> = agent
        .call_query(&lending, "get_position", Encode!(&borrower, &debt_pool)?)
        .await
        .map_err(anyhow::Error::msg)?;
    let borrower_debt = borrower_debt.context("borrower has no position in the debt pool")?;
    let collateral_ledger = ledger_of(&collateral_token).map_err(anyhow::Error::msg)?;
    let borrower_collateral = crate::liquidation::share_position_adapter::read_share_position(
        agent.as_ref(),
        lending,
        borrower,
        collateral_pool,
        collateral_ledger,
        false,
    )
    .await
    .map_err(anyhow::Error::msg)?;
    let oracle = LiquidationPriceOracle::new(agent.clone(), lending);
    let (debt_symbol, collateral_symbol) = (format!("{:?}", debt.asset), format!("{:?}", collateral.asset));
    let ((debt_price, _), (collateral_price, _)) = tokio::try_join!(
        oracle.get_price(&debt_symbol, "USD"),
        oracle.get_price(&collateral_symbol, "USD")
    )
    .map_err(anyhow::Error::msg)?;
    let (debt_decimals, collateral_decimals) =
        (u64::from(debt_token.decimals()), u64::from(collateral_token.decimals()));
    let cap = max_repay_from_collateral(
        &borrower_collateral.native,
        &collateral_price,
        &debt_price,
        debt_decimals,
        collateral_decimals,
        collateral.liquidation_bonus,
        collateral.protocol_liquidation_fee,
    )
    .map_err(anyhow::Error::msg)?;
    let repayment = offer
        .repayment
        .value
        .clone()
        .min(close_cap(&borrower_debt.debt_native_now, &health))
        .min(cap);
    ensure!(
        repayment != 0u8,
        "no collateral-backed repayment is available for this pair"
    );
    let (seized, _) = compute_liquidation_amounts(
        &repayment,
        &debt_price,
        &collateral_price,
        debt_decimals,
        collateral_decimals,
        collateral.liquidation_bonus,
        collateral.protocol_liquidation_fee,
    )
    .map_err(anyhow::Error::msg)?;
    let gross = match offer.funding {
        SelectedFunding::Wallet => seized,
        SelectedFunding::Supply { .. } => borrower_collateral
            .rounded_collateral(&seized)
            .context("collateral lending index unavailable")?,
    };
    let shares_enabled = parse_share_payout_enabled_from_env().map_err(anyhow::Error::msg)?;
    let margin = parse_share_payout_margin_bps_from_env().map_err(anyhow::Error::msg)?;
    let receiver = shares_enabled.then(|| offer.funding.payout_profile(profile)).flatten();
    let payout = LiquidityPayoutPolicy::new(positions, margin)
        .select_for_funding(
            &mut CollateralBudget::default(),
            collateral_pool,
            &gross,
            receiver,
            offer.funding,
        )
        .await?
        .unwrap_or(PayoutSelection::Tokens);
    let min_collateral = if matches!(offer.funding, SelectedFunding::Supply { .. }) {
        config
            .minimum_collateral(&ChainTokenAmount::from_raw(collateral_token.clone(), gross.clone()))?
            .value
    } else {
        0u8.into()
    };
    println!(
        "Estimated repayment {repayment} native, gross collateral {gross} native, minimum collateral {min_collateral} native"
    );
    println!(
        "Payout {payout:?}, collateral ledger fee {} native",
        collateral_token.fee()
    );
    if matches!(offer.funding, SelectedFunding::Supply { .. }) {
        println!("Supply collateral slippage {} bps", config.collateral_slippage_bps());
        println!(
            "Authorization lifetime {} seconds, simulated expiry timestamp {}",
            config.supply_expiry_secs(),
            now_ts() as u64 + config.supply_expiry_secs()
        );
        println!("Confirmed debt-token proceeds, including profit, are resupplied after fees");
    }
    Ok(())
}
