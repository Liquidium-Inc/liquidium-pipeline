use std::sync::{Arc, Mutex};

use candid::Principal;
use tracing::instrument;
use tracing::{info, warn};

use crate::liquidation::lending_queries::refresh_liquidation_receipt;
use crate::persistance::{LiqResultRecord, ResultStatus, WalStore};
use crate::stages::executor::ExecutionReceipt;
use crate::wal::{decode_receipt_wrapper, wal_save_receipt};
use liquidium_pipeline_connectors::pipeline_agent::PipelineAgent;
use liquidium_pipeline_core::types::protocol_types::TransferStatus;

/// Rows checked per status in one tick. The watcher walks all rows in pages,
/// so rows that never settle cannot hide newer ones (audit L09).
const SETTLEMENT_PAGE_SIZE: usize = 100;

/// Flags a failed supply payout for review while the watcher keeps checking for late delivery.
fn failed_payout_due(row: &LiqResultRecord, receipt: &ExecutionReceipt) -> bool {
    row.status == ResultStatus::WaitingCollateral
        && crate::utils::now_ts().saturating_sub(row.created_at) >= 3_600
        && matches!(
            receipt.request.funding,
            crate::liquidation::funding_policy::SelectedFunding::Supply { .. }
        )
        && receipt.request.liquidation.collateral_share_receiver.is_none()
        && receipt.liquidation_result.as_ref().is_some_and(|result| {
            result.collateral_share_receiver.is_none()
                && result.collateral_tx.tx_id.is_none()
                && matches!(result.collateral_tx.status, TransferStatus::Failed(_))
        })
}

/// Records an operator's evidence of terminal failure without changing the accepted repayment.
pub(crate) async fn record_collateral_absence(
    wal: &dyn WalStore,
    id: u128,
    lending_evidence: &str,
    ledger_evidence: &str,
) -> anyhow::Result<()> {
    use anyhow::{Context, ensure};
    ensure!(
        !lending_evidence.trim().is_empty() && !ledger_evidence.trim().is_empty(),
        "both evidence references are required"
    );
    let mut row = wal.get_result(&id.to_string()).await?.context("missing liquidation")?;
    let meta = decode_receipt_wrapper(&row)
        .map_err(anyhow::Error::msg)?
        .context("missing receipt")?;
    ensure!(
        failed_payout_due(&row, &meta.receipt)
            && meta
                .receipt
                .liquidation_result
                .as_ref()
                .is_some_and(|r| r.id == id && r.supply_funding.is_some())
            && meta.share_holding.is_none()
            && meta.meta_v2.is_none()
            && meta.venue_execution.is_none()
            && meta.meta.is_empty(),
        "expected an hour-old failed supply collateral delivery without an active swap"
    );
    row.status = ResultStatus::FailedPermanent;
    row.last_error = Some(format!(
        "Operator confirmed terminal collateral failure. Lending {lending_evidence}, ledger {ledger_evidence}"
    ));
    row.updated_at = crate::utils::now_ts();
    wal.upsert_result(row).await
}

pub struct SettlementWatcher<A, D>
where
    A: PipelineAgent,
    D: WalStore,
{
    pub wal: Arc<D>,
    pub agent: Arc<A>,
    pub lending_canister: Principal,
    /// The last row id each walk reached. `None` starts from the first row.
    collateral_cursor: Mutex<Option<String>>,
    profit_cursor: Mutex<Option<String>>,
}

#[allow(dead_code)]
impl<A, D> SettlementWatcher<A, D>
where
    A: PipelineAgent + Send + Sync,
    D: WalStore + Send + Sync,
{
    pub fn new(wal: Arc<D>, agent: Arc<A>, lending_canister: Principal) -> Self {
        Self {
            wal,
            agent,
            lending_canister,
            collateral_cursor: Mutex::new(None),
            profit_cursor: Mutex::new(None),
        }
    }

    pub(crate) async fn tick(&self) -> Result<(), String> {
        let mut rows = self
            .next_page(ResultStatus::WaitingCollateral, &self.collateral_cursor)
            .await?;
        let mut profit_rows = self.next_page(ResultStatus::WaitingProfit, &self.profit_cursor).await?;
        rows.append(&mut profit_rows);

        for row in rows {
            if let Err(err) = self.process_row(row).await {
                warn!("[settlement] row processing failed: {}", err);
            }
        }
        Ok(())
    }

    /// The next page of one status, continuing where the last tick stopped.
    async fn next_page(
        &self,
        status: ResultStatus,
        cursor: &Mutex<Option<String>>,
    ) -> Result<Vec<LiqResultRecord>, String> {
        let after_id = cursor.lock().expect("settlement cursor").clone();
        let rows = self
            .wal
            .list_by_status_after(status, after_id, SETTLEMENT_PAGE_SIZE)
            .await
            .map_err(|e| e.to_string())?;
        // A short page ends the walk, so the next tick starts from the first row again.
        *cursor.lock().expect("settlement cursor") = if rows.len() < SETTLEMENT_PAGE_SIZE {
            None
        } else {
            rows.last().map(|row| row.id.clone())
        };
        Ok(rows)
    }

    #[instrument(name = "settlement.process_row", skip_all, err, fields(row_id = %row.id))]
    async fn process_row(&self, mut row: LiqResultRecord) -> Result<(), String> {
        let meta = decode_receipt_wrapper(&row)?
            .ok_or_else(|| format!("receipt not found in WAL meta_json for {}", row.id))?;
        let mut receipt: ExecutionReceipt = meta.receipt;

        let liq_id = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| format!("missing liquidation_result for WAL id {}", row.id))?
            .id;

        let changed = match refresh_liquidation_receipt(self.agent.as_ref(), &self.lending_canister, &mut receipt).await
        {
            Ok(changed) => changed,
            Err(err) => {
                warn!("[settlement] liquidation refresh failed liq_id={} err={}", liq_id, err);
                return Ok(());
            }
        };

        let review = row.last_error.is_none() && failed_payout_due(&row, &receipt);
        if review {
            warn!(
                liq_id,
                "Collateral delivery still failed after one hour. Check Lending retries and the ledger"
            );
            row.last_error =
                Some("Collateral delivery failed. Verify Lending retries and the ledger before closing".into());
        }
        if changed || review {
            let touch_meta = row.status != ResultStatus::WaitingProfit;
            self.update_receipt_meta(&row, &receipt, touch_meta).await?;
        }

        let liq = receipt
            .liquidation_result
            .as_ref()
            .ok_or_else(|| format!("missing liquidation_result for WAL id {}", row.id))?;

        if !matches!(liq.collateral_tx.status, TransferStatus::Success) {
            if row.status != ResultStatus::WaitingCollateral {
                self.wal
                    .update_status(&row.id, ResultStatus::WaitingCollateral, false)
                    .await
                    .map_err(|e| e.to_string())?;
            }
            return Ok(());
        }

        // A row without a swap is enqueued too: the finalize stage records its
        // profit, export and notification (audit L03).
        self.wal
            .update_status(&row.id, ResultStatus::Enqueued, true)
            .await
            .map_err(|e| e.to_string())?;
        info!("[settlement] ✅ liq_id={} -> enqueued for finalization", liq.id);
        Ok(())
    }

    async fn update_receipt_meta(
        &self,
        row: &LiqResultRecord,
        receipt: &ExecutionReceipt,
        touch: bool,
    ) -> Result<(), String> {
        wal_save_receipt(&*self.wal, row.clone(), receipt, touch).await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    use crate::executors::executor::ExecutorRequest;
    use crate::liquidation::funding_policy::SelectedFunding;
    use crate::persistance::{
        FinalizerDecisionSnapshot, LiqMetaWrapper, MockWalStore, ResultStatus, WalProfitSnapshot,
    };
    use crate::stages::executor::ExecutionStatus;
    use crate::swappers::model::SwapRequest;
    use crate::utils::now_ts;
    use crate::wal::encode_meta;
    use candid::{Encode, Nat};
    use liquidium_pipeline_connectors::pipeline_agent::MockPipelineAgent;
    use liquidium_pipeline_core::tokens::asset_id::AssetId;
    use liquidium_pipeline_core::tokens::chain_token::ChainToken;
    use liquidium_pipeline_core::tokens::chain_token_amount::ChainTokenAmount;
    use liquidium_pipeline_core::types::{
        lending_bindings::ProtocolError as SupplyProtocolError,
        protocol_types::{
            AssetType, LiquidationAmounts, LiquidationRequest, LiquidationResult, LiquidationStatus,
            LiquidationSupplyFunding, ProtocolError, SupplyFundedLiquidationResult, TransferStatus, TxStatus,
        },
    };
    use mockall::predicate::eq;

    fn make_request(buy_bad_debt: bool, swap_args: Option<SwapRequest>) -> ExecutorRequest {
        let debt_asset = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckBTC".to_string(),
            decimals: 8,
            fee: Nat::from(1_000u64),
        };
        let collateral_asset = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckUSDT".to_string(),
            decimals: 6,
            fee: Nat::from(1_000u64),
        };
        ExecutorRequest {
            funding: Default::default(),
            liquidation: LiquidationRequest {
                borrower: Principal::anonymous(),
                debt_pool_id: Principal::anonymous(),
                collateral_pool_id: Principal::anonymous(),
                debt_amount: Nat::from(0u32),
                receiver_address: Principal::anonymous(),
                buy_bad_debt,
                collateral_share_receiver: None,
            },
            swap_args,
            debt_asset,
            collateral_asset,
            expected_profit: 0,
            ref_price: Nat::from(0u8),
            debt_ref_price: Nat::from(0u8),
            ref_price_at: 0,
            debt_approval_needed: false,
            min_collateral_amount: Nat::from(0u8),
        }
    }

    fn make_swap_args() -> SwapRequest {
        let pay_token = ChainToken::Icp {
            ledger: Principal::anonymous(),
            symbol: "ckBTC".to_string(),
            decimals: 8,
            fee: Nat::from(1_000u64),
        };
        let pay_amount = ChainTokenAmount::from_raw(pay_token.clone(), Nat::from(1_000_000u64));
        SwapRequest {
            pay_asset: pay_token.asset_id(),
            pay_amount,
            receive_asset: AssetId {
                chain: "icp".to_string(),
                address: "ledger-usdt".to_string(),
                symbol: "ckUSDT".to_string(),
            },
            receive_address: Some("test-address".to_string()),
            max_slippage_bps: Some(100),
            venue_hint: Some("kong".to_string()),
        }
    }

    fn make_liq_result(liq_id: u128, collateral_status: TransferStatus) -> LiquidationResult {
        LiquidationResult {
            supply_funding: None,
            id: liq_id,
            amounts: LiquidationAmounts {
                collateral_received: Nat::from(0u32),
                debt_repaid: Nat::from(1_000_000u64),
                collateral_received_as_shares_native: None,
            },
            collateral_asset: AssetType::Unknown,
            debt_asset: AssetType::Unknown,
            status: LiquidationStatus::Success,
            timestamp: 0,
            // Settled, to match the receipts' `change_received: true`.
            change_tx: TxStatus {
                tx_id: None,
                status: TransferStatus::Success,
            },
            collateral_tx: TxStatus {
                tx_id: None,
                status: collateral_status,
            },
            collateral_share_receiver: None,
        }
    }

    /// One tick's first pages: these collateral rows and these profit rows.
    fn expect_pages(wal: &mut MockWalStore, collateral: Vec<LiqResultRecord>, profit: Vec<LiqResultRecord>) {
        wal.expect_list_by_status_after()
            .with(eq(ResultStatus::WaitingCollateral), eq(None), eq(SETTLEMENT_PAGE_SIZE))
            .times(1)
            .return_once(move |_, _, _| Ok(collateral));
        wal.expect_list_by_status_after()
            .with(eq(ResultStatus::WaitingProfit), eq(None), eq(SETTLEMENT_PAGE_SIZE))
            .times(1)
            .return_once(move |_, _, _| Ok(profit));
    }

    fn make_row(status: ResultStatus, receipt: ExecutionReceipt) -> LiqResultRecord {
        let mut row = LiqResultRecord {
            id: receipt.liquidation_result.as_ref().unwrap().id.to_string(),
            status,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: now_ts(),
            updated_at: now_ts(),
            meta_json: "{}".to_string(),
        };
        let wrapper = LiqMetaWrapper::new(receipt);
        encode_meta(&mut row, &wrapper).expect("encode_meta should succeed");
        row
    }

    fn supply_receipt(status: TransferStatus) -> ExecutionReceipt {
        let profile = Principal::self_authenticating(b"supply funding profile");
        let mut request = make_request(false, None);
        request.funding = SelectedFunding::Supply { profile };
        request.liquidation.debt_amount = Nat::from(1_500_000u64);
        let mut liquidation = make_liq_result(42, status);
        liquidation.status = LiquidationStatus::CoreExecuted;
        liquidation.amounts.collateral_received = Nat::from(2_000_000u64);
        liquidation.supply_funding = Some(LiquidationSupplyFunding {
            funding_profile: profile,
            burned_supply_shares: Nat::from(850u64),
        });
        ExecutionReceipt::from_result(request, liquidation)
    }

    #[tokio::test]
    async fn closing_failed_collateral_requires_terminal_evidence_and_preserves_the_repayment() {
        let receipt = supply_receipt(TransferStatus::Failed("delivery".into()));
        let mut row = make_row(ResultStatus::WaitingCollateral, receipt.clone());
        assert!(!failed_payout_due(&row, &receipt));
        row.created_at = 0;
        assert!(!failed_payout_due(&row, &supply_receipt(TransferStatus::Pending)));
        assert!(!failed_payout_due(&row, &supply_receipt(TransferStatus::Success)));
        let file = tempfile::NamedTempFile::new().unwrap();
        let db = crate::persistance::sqlite::SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        let id = row.id.parse().unwrap();
        db.upsert_result(row.clone()).await.unwrap();
        assert!(record_collateral_absence(&db, id, "", "blocks").await.is_err());
        record_collateral_absence(&db, id, "terminal job", "blocks")
            .await
            .unwrap();
        let closed = db.get_result(&row.id).await.unwrap().unwrap();
        assert_eq!(closed.status, ResultStatus::FailedPermanent);
        assert_eq!(closed.meta_json, row.meta_json);
        assert!(record_collateral_absence(&db, id, "job", "blocks").await.is_err());
    }

    #[tokio::test]
    async fn supply_payout_refresh_enqueues_settled_receipts_with_their_funding_details() {
        for (use_fallback, old_status) in [
            (false, TransferStatus::Pending),
            (true, TransferStatus::Failed("delivery delayed".into())),
        ] {
            let receipt = supply_receipt(old_status);
            let mut fresh = receipt.liquidation_result.clone().unwrap();
            let funding = fresh.supply_funding.take().unwrap();
            let repayment = fresh.amounts.debt_repaid.clone();
            fresh.collateral_tx.status = TransferStatus::Success;
            fresh.status = LiquidationStatus::Success;
            let row = make_row(ResultStatus::WaitingCollateral, receipt);
            let mut wal = MockWalStore::new();
            expect_pages(&mut wal, vec![row], vec![]);
            let saved_funding = funding.clone();
            wal.expect_upsert_result().once().returning(move |row| {
                let receipt = decode_receipt_wrapper(&row).unwrap().unwrap().receipt;
                let liquidation = receipt.liquidation_result.unwrap();
                assert_eq!(liquidation.supply_funding.as_ref(), Some(&saved_funding));
                assert_eq!(liquidation.amounts.debt_repaid, repayment);
                assert_eq!(liquidation.collateral_tx.status, TransferStatus::Success);
                assert!(matches!(receipt.status, ExecutionStatus::Success));
                Ok(())
            });
            wal.expect_update_status()
                .with(eq("42"), eq(ResultStatus::Enqueued), eq(true))
                .once()
                .returning(|_, _, _| Ok(()));

            let mut agent = MockPipelineAgent::new();
            let args = Encode!(&42u128).unwrap();
            let result = SupplyFundedLiquidationResult {
                liquidation: fresh.clone(),
                funding,
            };
            agent
                .expect_call_query::<Result<SupplyFundedLiquidationResult, SupplyProtocolError>>()
                .with(
                    eq(Principal::anonymous()),
                    eq("get_supply_funded_liquidation"),
                    eq(args.clone()),
                )
                .once()
                .returning(move |_, _, _| {
                    if use_fallback {
                        Err("supply lookup unavailable".into())
                    } else {
                        Ok(Ok(result.clone()))
                    }
                });
            if use_fallback {
                agent
                    .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
                    .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
                    .once()
                    .returning(move |_, _, _| Ok(Ok(fresh.clone())));
            }
            let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());
            watcher.tick().await.unwrap();
        }
    }

    #[tokio::test]
    async fn supply_payout_waits_when_the_transfer_failed_or_the_refreshed_funding_conflicts() {
        for conflicts in [false, true] {
            let receipt = supply_receipt(TransferStatus::Pending);
            let mut fresh = receipt.liquidation_result.clone().unwrap();
            let mut funding = fresh.supply_funding.take().unwrap();
            if conflicts {
                funding.burned_supply_shares += Nat::from(1u8);
                fresh.collateral_tx.status = TransferStatus::Success;
                fresh.status = LiquidationStatus::Success;
            } else {
                fresh.collateral_tx.status = TransferStatus::Failed("delivery delayed".into());
                fresh.status = LiquidationStatus::CollateralTransferFailed("delivery delayed".into());
            }
            let result = SupplyFundedLiquidationResult {
                liquidation: fresh,
                funding,
            };
            let mut agent = MockPipelineAgent::new();
            agent
                .expect_call_query::<Result<SupplyFundedLiquidationResult, SupplyProtocolError>>()
                .once()
                .returning(move |_, _, _| Ok(Ok(result.clone())));

            let mut wal = MockWalStore::new();
            expect_pages(
                &mut wal,
                vec![make_row(ResultStatus::WaitingCollateral, receipt)],
                vec![],
            );
            wal.expect_update_status().never();
            if !conflicts {
                wal.expect_upsert_result().once().returning(|row| {
                    let receipt = decode_receipt_wrapper(&row).unwrap().unwrap().receipt;
                    let liquidation = receipt.liquidation_result.unwrap();
                    assert_eq!(row.status, ResultStatus::WaitingCollateral);
                    assert!(matches!(liquidation.collateral_tx.status, TransferStatus::Failed(_)));
                    assert_eq!(liquidation.amounts.debt_repaid, Nat::from(1_000_000u64));
                    Ok(())
                });
            }
            let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());
            watcher.tick().await.unwrap();
        }
    }

    #[tokio::test]
    async fn watcher_enqueues_for_multi_venue_planning() {
        let liq_id = 9u128;
        let swap_args = make_swap_args();
        let receipt = ExecutionReceipt {
            request: make_request(false, Some(swap_args.clone())),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(ResultStatus::WaitingCollateral, receipt.clone());
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        expect_pages(&mut wal, vec![row], vec![]);
        wal.expect_upsert_result().times(0);
        wal.expect_update_status()
            .with(eq(row_id.clone()), eq(ResultStatus::Enqueued), eq(true))
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut agent = MockPipelineAgent::new();
        let args = Encode!(&liq_id).unwrap();
        let fresh = make_liq_result(liq_id, TransferStatus::Success);
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh.clone())));

        let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());

        watcher.tick().await.expect("tick should succeed");
    }

    #[tokio::test]
    async fn watcher_enqueues_settled_swap_rows_without_a_quote_dependency() {
        let liq_id = 10u128;
        let swap_args = make_swap_args();
        let receipt = ExecutionReceipt {
            request: make_request(false, Some(swap_args.clone())),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(ResultStatus::WaitingCollateral, receipt.clone());
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        expect_pages(&mut wal, vec![row], vec![]);
        wal.expect_upsert_result().times(0);
        wal.expect_update_status()
            .with(eq(row_id.clone()), eq(ResultStatus::Enqueued), eq(true))
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut agent = MockPipelineAgent::new();
        let args = Encode!(&liq_id).unwrap();
        let fresh = make_liq_result(liq_id, TransferStatus::Success);
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh.clone())));

        let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());

        watcher.tick().await.expect("tick should succeed");
    }

    /// Audit L03: a row without a swap also goes to the finalize stage, which
    /// records its profit, export and notification.
    #[tokio::test]
    async fn watcher_enqueues_settled_rows_without_a_swap() {
        let liq_id = 12u128;
        let receipt = ExecutionReceipt {
            request: make_request(false, None),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(ResultStatus::WaitingCollateral, receipt);
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        expect_pages(&mut wal, vec![row], vec![]);
        wal.expect_update_status()
            .with(eq(row_id), eq(ResultStatus::Enqueued), eq(true))
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut agent = MockPipelineAgent::new();
        let fresh = make_liq_result(liq_id, TransferStatus::Success);
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh.clone())));

        let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());
        watcher.tick().await.expect("tick should succeed");
    }

    /// Audit L09: rows that never settle must not hide newer ones. Each tick
    /// continues after the last row it saw, and a short page starts over.
    #[tokio::test]
    async fn watcher_walks_every_waiting_row_in_pages() {
        let page = |ids: std::ops::Range<usize>| {
            ids.map(|i| LiqResultRecord {
                id: format!("row-{i:03}"),
                status: ResultStatus::WaitingCollateral,
                attempt: 0,
                error_count: 0,
                last_error: None,
                created_at: 0,
                updated_at: 0,
                meta_json: "{}".to_string(),
            })
            .collect::<Vec<_>>()
        };
        let full_page = page(0..SETTLEMENT_PAGE_SIZE);
        let last_id = full_page.last().unwrap().id.clone();
        let mut sequence = mockall::Sequence::new();
        let mut wal = MockWalStore::new();
        wal.expect_list_by_status_after()
            .with(eq(ResultStatus::WaitingCollateral), eq(None), eq(SETTLEMENT_PAGE_SIZE))
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |_, _, _| Ok(full_page));
        wal.expect_list_by_status_after()
            .with(
                eq(ResultStatus::WaitingCollateral),
                eq(Some(last_id)),
                eq(SETTLEMENT_PAGE_SIZE),
            )
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(move |_, _, _| Ok(page(SETTLEMENT_PAGE_SIZE..SETTLEMENT_PAGE_SIZE + 1)));
        wal.expect_list_by_status_after()
            .with(eq(ResultStatus::WaitingCollateral), eq(None), eq(SETTLEMENT_PAGE_SIZE))
            .times(1)
            .in_sequence(&mut sequence)
            .return_once(|_, _, _| Ok(vec![]));
        let watcher = SettlementWatcher::new(
            Arc::new(wal),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
        );

        for expected in [SETTLEMENT_PAGE_SIZE, 1, 0] {
            let rows = watcher
                .next_page(ResultStatus::WaitingCollateral, &watcher.collateral_cursor)
                .await
                .expect("page");
            assert_eq!(rows.len(), expected);
        }
    }

    /// A ready settled row is handed to the finalizer without venue-specific routing.
    #[tokio::test]
    async fn watcher_enqueue_behavior_is_independent_of_venue_selection() {
        // given
        const LIQUIDATION_ID: u128 = 11;
        let liq_id = LIQUIDATION_ID;
        let swap_args = make_swap_args();
        let receipt = ExecutionReceipt {
            request: make_request(false, Some(swap_args.clone())),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
            status: ExecutionStatus::Success,
            change_received: true,
        };
        let row = make_row(ResultStatus::WaitingCollateral, receipt.clone());
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        expect_pages(&mut wal, vec![row], vec![]);
        wal.expect_upsert_result().times(0);
        wal.expect_update_status()
            .with(eq(row_id.clone()), eq(ResultStatus::Enqueued), eq(true))
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut agent = MockPipelineAgent::new();
        let args = Encode!(&liq_id).unwrap();
        let fresh = make_liq_result(liq_id, TransferStatus::Success);
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh.clone())));

        let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());

        // when
        watcher.tick().await.expect("tick should succeed");

        // Expectations above assert the Enqueued transition.
    }

    #[tokio::test]
    async fn watcher_reenqueues_legacy_waiting_profit_rows() {
        let liq_id = 12u128;
        let swap_args = make_swap_args();
        let row = make_row(
            ResultStatus::WaitingProfit,
            ExecutionReceipt {
                request: make_request(false, Some(swap_args.clone())),
                liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
                status: ExecutionStatus::Success,
                change_received: true,
            },
        );
        let row_id = row.id.clone();

        let mut wal = MockWalStore::new();
        expect_pages(&mut wal, vec![], vec![row]);
        wal.expect_update_status()
            .with(eq(row_id.clone()), eq(ResultStatus::Enqueued), eq(true))
            .times(1)
            .returning(|_, _, _| Ok(()));

        let mut agent = MockPipelineAgent::new();
        let args = Encode!(&liq_id).unwrap();
        let fresh = make_liq_result(liq_id, TransferStatus::Success);
        agent
            .expect_call_query::<Result<LiquidationResult, ProtocolError>>()
            .with(eq(Principal::anonymous()), eq("get_liquidation"), eq(args))
            .times(1)
            .returning(move |_, _, _| Ok(Ok(fresh.clone())));

        let watcher = SettlementWatcher::new(Arc::new(wal), Arc::new(agent), Principal::anonymous());

        watcher.tick().await.expect("tick should succeed");
    }

    #[tokio::test]
    async fn update_receipt_meta_preserves_wrapper_extensions() {
        let liq_id = 13u128;
        let old_receipt = ExecutionReceipt {
            request: make_request(false, Some(make_swap_args())),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Pending)),
            status: ExecutionStatus::CollateralTransferFailed("pending".to_string()),
            change_received: true,
        };
        let new_receipt = ExecutionReceipt {
            request: make_request(false, Some(make_swap_args())),
            liquidation_result: Some(make_liq_result(liq_id, TransferStatus::Success)),
            status: ExecutionStatus::Success,
            change_received: true,
        };

        let mut row = make_row(ResultStatus::WaitingCollateral, old_receipt.clone());
        let wrapper = LiqMetaWrapper {
            receipt: old_receipt,
            meta: vec![7, 8, 9],
            finalizer_decision: Some(FinalizerDecisionSnapshot {
                mode: "hybrid".to_string(),
                chosen: "cex".to_string(),
                reason: "test".to_string(),
                min_required_bps: 25.0,
                dex_preview_gross_bps: Some(40.0),
                dex_preview_net_bps: Some(28.0),
                cex_preview_gross_bps: Some(33.0),
                cex_preview_net_bps: Some(26.0),
                ts: 123,
                multi_venue_allocation: None,
            }),
            profit_snapshot: Some(WalProfitSnapshot {
                expected_profit_raw: "1000".to_string(),
                realized_profit_raw: Some("900".to_string()),
                estimated_profit_raw: None,
                debt_symbol: "ckBTC".to_string(),
                debt_decimals: 8,
                updated_at: 123,
            }),
            venue_execution: None,
            meta_v2: None,
            share_holding: None,
            shortfall_since: None,
            no_route_since: None,
            recovery_preparation_failures: 0,
            last_retry_reason: None,
        };
        encode_meta(&mut row, &wrapper).expect("encode wrapper");

        let mut wal = MockWalStore::new();
        wal.expect_upsert_result().times(1).returning(move |updated_row| {
            let updated_wrapper = decode_receipt_wrapper(&updated_row)
                .expect("decode wrapper")
                .expect("wrapper exists");
            assert_eq!(updated_wrapper.meta, vec![7, 8, 9]);
            assert!(updated_wrapper.finalizer_decision.is_some());
            assert!(updated_wrapper.profit_snapshot.is_some());
            assert!(
                matches!(updated_wrapper.receipt.status, ExecutionStatus::Success),
                "receipt status should be updated"
            );
            Ok(())
        });

        let watcher = SettlementWatcher::new(
            Arc::new(wal),
            Arc::new(MockPipelineAgent::new()),
            Principal::anonymous(),
        );

        watcher
            .update_receipt_meta(&row, &new_receipt, true)
            .await
            .expect("receipt meta update should succeed");
    }
}
