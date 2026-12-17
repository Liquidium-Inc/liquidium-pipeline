//! Links confirmed refill proceeds to their original Main ledger credits.
use std::collections::HashMap;

use super::*;
use crate::{
    finalizers::{
        bridge_legs::BridgeInState,
        cex::state::CexWithdrawState,
        icpswap::settlement_block,
        multi_venue::{ICPSWAP_VENUE_ID, KRAKEN_VENUE_ID, MEXC_VENUE_ID, RIFT_VENUE_ID},
    },
    persistance::{FinalizerMetaPayload, VenueLegState, VenueLegStatus},
};
use icrc_ledger_types::icrc1::account::Account;

#[derive(Serialize, Deserialize)]
pub(super) struct Credit {
    block: u64,
    amount: Nat,
    #[serde(default)]
    shared: bool,
}

/// Reads a receipt only from the completed leg that paid the requested debt asset.
fn leg_credit(leg: &VenueLegState, proceeds: &DebtProceeds) -> Option<Credit> {
    let result = leg.result.as_ref()?;
    if leg.status != VenueLegStatus::Completed
        || result.receive_asset != proceeds.token.asset_id()
        || !leg.execution.is_venue(&leg.venue_id)
    {
        return None;
    }
    let amount = result.receive_amount.clone();
    let mint = |bridge: BridgeInState| {
        let receipt = bridge.withdraw_bridge_mint_receipt?;
        if receipt.recipient != Account::from(proceeds.owner) || receipt.amount != amount {
            return None;
        }
        u64::try_from(&receipt.mint_block_index.0).ok()
    };
    let state = &leg.execution.state;
    let block = match leg.venue_id.as_str() {
        ICPSWAP_VENUE_ID => settlement_block(&leg.execution, proceeds.owner)?,
        MEXC_VENUE_ID | KRAKEN_VENUE_ID => {
            let withdrawal: CexWithdrawState = serde_json::from_value(state.get("cex")?.clone()).ok()?;
            if withdrawal.withdraw_asset.asset_id() != result.receive_asset {
                return None;
            }
            if withdrawal.bridge.withdraw_bridge_required {
                mint(withdrawal.bridge)?
            } else {
                if withdrawal.withdraw_address != proceeds.owner.to_text()
                    && withdrawal.withdraw_address
                        != crate::liquidation::ledger_party_utils::default_account_id_hex(proceeds.owner)
                {
                    return None;
                }
                let id = withdrawal.withdraw_txid.as_deref()?;
                id.strip_prefix("ledger:").unwrap_or(id).parse().ok()?
            }
        }
        RIFT_VENUE_ID => mint(serde_json::from_value(state.pointer("/rift/bridge_in")?.clone()).ok()?)?,
        _ => return None,
    };
    Some(Credit {
        block,
        amount,
        shared: false,
    })
}

/// Saves only identified credits. An opaque exchange hash cannot identify a ledger block.
pub(super) fn settled_credits(
    conn: &mut SqliteConnection,
    id: &str,
    meta: &LiqMetaWrapper,
    proceeds: &DebtProceeds,
) -> Result<Vec<Credit>> {
    let mut credits = Vec::new();
    if let Some(FinalizerMetaPayload::MultiVenueSwap(swap)) = meta.meta_v2.as_ref().map(|meta| &meta.payload) {
        credits.extend(swap.legs.iter().filter_map(|leg| leg_credit(leg, proceeds)));
    } else if meta.receipt.request.swap_args.is_none()
        && meta.receipt.request.liquidation.receiver_address == proceeds.owner
    {
        if let Some(holding) = &meta.share_holding {
            #[derive(QueryableByName)]
            struct Member {
                #[diesel(sql_type = Text)]
                block: String,
                #[diesel(sql_type = Text)]
                net: String,
            }
            let ledger = ledger_of(&proceeds.token).map_err(anyhow::Error::msg)?;
            let members = diesel::sql_query(
                "SELECT block, net FROM payout_members WHERE owner_id = ? AND ledger = ? AND pool = ?",
            )
            .bind::<Text, _>(id)
            .bind::<Text, _>(ledger.to_text())
            .bind::<Text, _>(holding.pool.to_text())
            .load::<Member>(conn)?;
            for member in members {
                credits.push(Credit {
                    block: member.block.parse()?,
                    amount: Nat::parse(member.net.as_bytes())?,
                    shared: true,
                });
            }
        } else if let Some(result) = &meta.receipt.liquidation_result
            && matches!(
                result.collateral_tx.status,
                liquidium_pipeline_core::types::protocol_types::TransferStatus::Success
            )
            && result.amounts.collateral_received == proceeds.received
            && let Some(block) = result
                .collateral_tx
                .tx_id
                .as_deref()
                .and_then(|id| id.replace('_', "").parse().ok())
        {
            credits.push(Credit {
                block,
                amount: proceeds.received.clone(),
                shared: false,
            });
        }
    }
    let total = credits
        .iter()
        .fold(Nat::default(), |sum, credit| sum + credit.amount.clone());
    if total > proceeds.received {
        credits.clear();
    }
    Ok(credits)
}

#[derive(Default)]
pub(crate) struct RefillCredits {
    blocks: HashMap<u64, Option<Credit>>,
}

impl RefillCredits {
    /// Deducts only the settled members of a combined payout from the unverified remainder.
    pub(crate) fn unmatched(&self, block: u64, amount: Nat) -> Nat {
        match self.blocks.get(&block).and_then(Option::as_ref) {
            Some(known) if known.amount == amount => Nat::default(),
            Some(known) if known.shared && known.amount < amount => amount - known.amount.clone(),
            _ => amount,
        }
    }
}

impl SqliteWalStore {
    /// Includes refills that already sent their proceeds, even after a restart.
    pub(crate) fn refill_credits_since(
        &self,
        owner: Principal,
        ledger: Principal,
        since: i64,
    ) -> Result<RefillCredits> {
        let rows = diesel::sql_query(
            "SELECT resupply_json FROM liquidation_results WHERE resupply_json IS NOT NULL AND updated_at >= ?
             AND json_extract(resupply_json, '$.proceeds.token.Icp.ledger') = ?",
        )
        .bind::<BigInt, _>(since)
        .bind::<Text, _>(ledger.to_text())
        .load::<SavedRefill>(&mut self.get_conn()?)?;
        let mut result = RefillCredits::default();
        for row in rows {
            let refill: Refill = serde_json::from_str(&row.resupply_json)?;
            if refill.proceeds.owner == owner {
                for credit in refill.credits {
                    result
                        .blocks
                        .entry(credit.block)
                        .and_modify(|saved| {
                            if let Some(previous) = saved
                                && previous.shared
                                && credit.shared
                            {
                                previous.amount += credit.amount.clone();
                            } else {
                                *saved = None;
                            }
                        })
                        .or_insert(Some(credit));
                }
            }
        }
        Ok(result)
    }
}
