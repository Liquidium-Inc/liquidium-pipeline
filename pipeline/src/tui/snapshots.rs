use std::collections::HashMap;
use std::sync::Arc;

use candid::Principal;
use chrono::Local;
use icrc_ledger_types::icrc1::account::Account;
use liquidium_pipeline_connectors::backend::ledger_history_backend::IndexLedgerHistory;
use liquidium_pipeline_core::{
    tokens::{
        asset_id::AssetId,
        chain_token_amount::ChainTokenAmount,
        token_registry::{TokenRegistry, TokenRegistryTrait},
    },
    types::protocol_types::AssetType,
};

use crate::context::PipelineContext;
use crate::liquidation::{
    share_position_adapter::LendingSharePositions,
    supply_adapter::{read_supply_account, read_supply_profile, token_for_ledger},
};

use super::app::{
    App, BalanceRowData, BalancesSnapshot, ProfitBySymbol, ProfitsSnapshot, SuppliesSnapshot,
    SupplyBalance, SupplyDepositAddress, SupplyQueryError, SupplySnapshotError,
};
use super::events::UiEvent;
use super::format;

/// Returns the liquidator's linked share profile without registering one.
pub(super) async fn fetch_share_profile(ctx: &PipelineContext) -> Result<Option<Principal>, String> {
    let caller = ctx.agent.get_principal().map_err(|error| error.to_string())?;
    read_supply_profile(ctx.agent.as_ref(), ctx.config.lending_canister, caller)
        .await
        .map_err(|error| error.to_string())
}

pub(super) async fn fetch_balances_snapshot(
    ctx: Arc<PipelineContext>,
) -> Result<BalancesSnapshot, String> {
    let mut asset_ids: Vec<AssetId> = ctx.registry.all().into_iter().map(|(id, _)| id).collect();
    asset_ids.sort_by(|a, b| {
        a.chain
            .cmp(&b.chain)
            .then(a.symbol.cmp(&b.symbol))
            .then(a.address.cmp(&b.address))
    });

    let (main_results, trader_results, recovery_results, bridge_results) = tokio::join!(
        ctx.main_service.sync_assets(&asset_ids),
        ctx.trader_service.sync_assets(&asset_ids),
        ctx.recovery_service.sync_assets(&asset_ids),
        ctx.bridge_service.sync_assets(&asset_ids),
    );

    let wallet =
        crate::persistance::sqlite::SqliteWalStore::new_read_only_with_busy_timeout(&ctx.config.db_path, 500).ok();
    let mut rows = Vec::with_capacity(asset_ids.len());
    for (idx, asset_id) in asset_ids.iter().enumerate() {
        let main_cell = format::format_balance_result(main_results.get(idx));
        let trader_cell = format::format_balance_result(trader_results.get(idx));
        let recovery_cell = format::format_balance_result(recovery_results.get(idx));
        let bridge_cell = format::format_balance_result(bridge_results.get(idx));

        rows.push(BalanceRowData {
            asset: asset_id.clone(),
            main: main_cell,
            funding: wallet.as_ref().and_then(|store| {
                let ledger = Principal::from_text(&asset_id.address).ok()?;
                let journal = store.main_obligations(ctx.config.liquidator_principal, ledger).ok()?;
                let mut details = format!("Main reserved for resupply {} raw", journal.reserved);
                if journal.incoming.collateral != 0u8 {
                    details.push_str(&format!(" · pending collateral {} raw", journal.incoming.collateral));
                }
                for (id, claim) in journal.incoming.swaps {
                    let expected = claim
                        .expected
                        .map_or_else(|| "unknown".into(), |amount| amount.to_string());
                    details.push_str(&format!(" · expected {expected} by {id} · verify top-ups"));
                }
                for debit in journal.debits {
                    details.push_str(&format!(" · claimed {} by {}", debit.amount, debit.id.id()));
                }
                Some(details)
            }),
            trader: trader_cell,
            recovery: recovery_cell,
            bridge: bridge_cell,
        });
    }

    Ok(BalancesSnapshot { rows, at: Local::now() })
}

/// Starts an independent supply refresh unless one is already running.
pub(super) fn refresh_supplies(
    app: &mut App,
    ctx: Arc<PipelineContext>,
    ui_tx: &tokio::sync::mpsc::UnboundedSender<UiEvent>,
) {
    if app.supplies_loading {
        return;
    }
    app.supplies_loading = true;
    let ui_tx = ui_tx.clone();
    tokio::spawn(async move {
        let result = fetch_supplies_snapshot(ctx).await;
        let _ = ui_tx.send(UiEvent::Supplies(result));
    });
}

pub(super) async fn fetch_supplies_snapshot(
    ctx: Arc<PipelineContext>,
) -> Result<SuppliesSnapshot, SupplySnapshotError> {
    let caller = ctx
        .agent
        .get_principal()
        .map_err(|error| SupplySnapshotError::Profile(error.to_string()))?;
    let account = read_supply_account(ctx.agent.as_ref(), ctx.config.lending_canister, caller).await?;
    let profile = account.profile;
    let positions = LendingSharePositions::new(
        ctx.agent.clone(),
        Arc::new(IndexLedgerHistory::new(ctx.agent.clone())),
        ctx.config.lending_canister,
        ctx.config.liquidator_principal,
    );
    let journal =
        crate::persistance::sqlite::SqliteWalStore::new_read_only_with_busy_timeout(&ctx.config.db_path, 500).ok();
    let pool_tokens = account.pools.iter().filter_map(|pool| {
        let AssetType::CkAsset(ledger) = &pool.asset_type else { return None; };
        let token = token_for_ledger(&ctx.registry, *ledger)?;
        Some((pool.clone(), *ledger, token))
    });
    let mut entries = futures::future::join_all(pool_tokens.map(|(pool, ledger, token)| {
        let journal = journal.as_ref();
        let positions = &positions;
        let account = &account;
        let ctx = &ctx;
        async move {
            let deposit_address = async {
                let Some(profile) = profile else {
                    return SupplyDepositAddress::ProfileMissing;
                };
                match tokio::time::timeout(
                    std::time::Duration::from_secs(10),
                    crate::liquidation::supply_adapter::deposit_subaccount(ctx.agent.as_ref(), profile, pool.principal),
                )
                .await
                {
                    Ok(Ok(subaccount)) => SupplyDepositAddress::Available(Account {
                        owner: pool.principal,
                        subaccount: Some(subaccount),
                    }),
                    Ok(Err(error)) => SupplyDepositAddress::Failed(SupplyQueryError::Query(error)),
                    Err(_) => SupplyDepositAddress::Failed(SupplyQueryError::Timeout),
                }
            };
            let native = async {
                account.position(positions, pool.principal, ledger).await.map(|position| position.native)
            };
            let (native, deposit_address) = tokio::join!(native, deposit_address);
            let supplied = native.map(|raw| ChainTokenAmount::from_raw(token.clone(), raw));
            SupplyBalance {
                claims: profile.and_then(|profile| {
                    journal?
                        .position_details(crate::liquidation::supply_reservations::SupplyPositionKey {
                            profile,
                            pool: pool.principal,
                        })
                        .ok()
                }),
                asset: token.asset_id(),
                pool,
                supplied,
                deposit_address,
            }
        }
    }))
    .await;
    entries.sort_by_key(|entry| entry.pool.principal.to_text());
    Ok(SuppliesSnapshot {
        profile,
        positions: entries,
        at: Local::now(),
    })
}

#[derive(serde::Deserialize)]
struct ExecutionCsvRow {
    #[serde(default)]
    receive_symbol: Option<String>,
    expected_profit: i128,
    realized_profit: i128,
    #[serde(default)]
    status: Option<crate::stages::export::ExportKind>,
}

pub(super) fn compute_profits_snapshot(export_path: &str, registry: &TokenRegistry) -> Result<ProfitsSnapshot, String> {
    let mut totals: HashMap<String, (usize, i128, i128)> = HashMap::new();

    let mut rdr = match csv::ReaderBuilder::new().from_path(export_path) {
        Ok(r) => r,
        Err(e) => {
            // Missing file is common on a fresh install.
            if let csv::ErrorKind::Io(io_err) = e.kind()
                && io_err.kind() == std::io::ErrorKind::NotFound
            {
                return Ok(ProfitsSnapshot {
                    rows: vec![],
                    at: Local::now(),
                });
            }
            return Err(format!("csv open failed: {e}"));
        }
    };

    for rec in rdr.deserialize::<ExecutionCsvRow>() {
        let row = rec.map_err(|e| format!("csv parse failed: {e}"))?;
        let Some(sym) = row
            .receive_symbol
            .map(|value| value.trim().to_string())
            .filter(|value| !value.is_empty())
        else {
            continue;
        };
        let entry = totals.entry(sym).or_insert((0, 0, 0));
        if row.status != Some(crate::stages::export::ExportKind::ResupplyFee) {
            entry.0 += 1;
        }
        entry.1 += row.realized_profit;
        entry.2 += row.expected_profit;
    }

    let mut rows: Vec<ProfitBySymbol> = totals
        .into_iter()
        .map(|(symbol, (count, realized, expected))| ProfitBySymbol {
            decimals: registry
                .tokens
                .values()
                .find(|t| t.symbol() == symbol)
                .map(|t| t.decimals()),
            symbol,
            count,
            realized,
            expected,
        })
        .collect();

    rows.sort_by(|a, b| b.realized.cmp(&a.realized));

    Ok(ProfitsSnapshot { rows, at: Local::now() })
}

#[cfg(test)]
#[path = "tests/profits.rs"]
mod profit_tests;
