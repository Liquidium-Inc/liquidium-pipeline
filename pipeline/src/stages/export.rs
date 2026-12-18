use std::fs::OpenOptions;
use std::path::Path;

use async_trait::async_trait;
use csv::WriterBuilder;
use serde::{Deserialize, Serialize};

use crate::{finalizers::liquidation_outcome::LiquidationOutcome, stage::PipelineStage};

static CSV_APPEND: std::sync::Mutex<()> = std::sync::Mutex::new(());

pub struct ExportStage {
    pub path: String,
}

#[derive(Default, Serialize)]
struct ExecutionAnalyticsRow {
    status: String,
    swapper: String,
    expected_profit: i128,
    realized_profit: i128,
    liquidation_tx_id: Option<String>,
    swap_tx_id: Option<u64>,
    pay_chain: Option<String>,
    pay_symbol: Option<String>,
    pay_amount: Option<String>,
    receive_chain: Option<String>,
    receive_symbol: Option<String>,
    receive_amount: Option<String>,
    price: Option<f64>,
    slippage: Option<f64>,
    swap_ts: Option<u64>,
}

#[derive(Debug, Deserialize, PartialEq, Eq)]
pub(crate) enum ExportKind {
    ResupplyFee,
    #[serde(other)]
    Execution,
}

#[derive(Deserialize)]
struct ExportedFee {
    status: ExportKind,
    liquidation_tx_id: Option<String>,
}

impl ExportStage {
    /// Appends each refill expense once even when funding and sweep receipts arrive in different cycles.
    pub(crate) fn export_refill_fees(&self, wal: &crate::persistance::sqlite::SqliteWalStore) -> anyhow::Result<()> {
        let refills = wal.funded_refills()?;
        if refills.is_empty() {
            return Ok(());
        }
        let _guard = CSV_APPEND.lock().unwrap_or_else(|error| error.into_inner());
        let path = Path::new(&self.path);
        if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).append(true).open(path)?;
        let mut recorded = std::collections::HashSet::new();
        let mut reader = csv::Reader::from_path(&self.path)?;
        for row in reader.deserialize::<ExportedFee>() {
            let row = row?;
            if row.status == ExportKind::ResupplyFee
                && let Some(id) = row.liquidation_tx_id
            {
                recorded.insert(id);
            }
        }
        let mut writer = WriterBuilder::new()
            .has_headers(file.metadata()?.len() == 0)
            .from_writer(file);
        for operation in refills {
            let Some(token) = operation.token.as_ref() else {
                continue;
            };
            let fee = token.fee();
            for leg in ["transfer", "sweep"]
                .into_iter()
                .take(usize::from(operation.refill_fee_count()))
            {
                let id = format!("resupply:{}:{leg}", operation.request.id);
                if fee == 0u8 || !recorded.insert(id.clone()) {
                    continue;
                }
                writer.serialize(ExecutionAnalyticsRow {
                    status: "ResupplyFee".into(),
                    liquidation_tx_id: Some(id),
                    realized_profit: -i128::try_from(&fee.0)?,
                    receive_symbol: Some(token.symbol()),
                    ..Default::default()
                })?;
            }
        }
        writer.flush()?;
        Ok(())
    }
}

#[async_trait]
impl<'a> PipelineStage<'a, Vec<LiquidationOutcome>, ()> for ExportStage {
    async fn process(&self, input: &'a Vec<LiquidationOutcome>) -> Result<(), String> {
        let path = Path::new(&self.path);
        if let Some(parent) = path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .map_err(|e| format_file_error("create export parent directory", path, &e))?;
        }

        let _guard = CSV_APPEND.lock().unwrap_or_else(|error| error.into_inner());
        let file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(path)
            .map_err(|e| format_file_error("open export file", path, &e))?;

        let is_empty = file
            .metadata()
            .map(|m| m.len() == 0)
            .map_err(|e| format_file_error("read export file metadata", path, &e))?;
        let mut wtr = WriterBuilder::new();
        if !is_empty {
            wtr.has_headers(false);
        }

        let mut wtr = wtr.from_writer(file);

        for r in input {
            let row = ExecutionAnalyticsRow {
                status: r.status.description(),
                swapper: r.formatted_swapper(),
                expected_profit: r.request.expected_profit,
                realized_profit: r.realized_profit,
                liquidation_tx_id: r
                    .execution_receipt
                    .liquidation_result
                    .as_ref()
                    .and_then(|lr| lr.collateral_tx.tx_id.clone()),
                swap_tx_id: r.finalizer_result.swap_result.as_ref().map(|s| s.swap_id),
                pay_chain: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.pay_asset.chain.clone()),
                pay_symbol: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.pay_asset.symbol.clone()),
                pay_amount: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.pay_amount.to_string()),
                receive_chain: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.receive_asset.chain.clone()),
                receive_symbol: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.receive_asset.symbol.clone())
                    .or_else(|| {
                        matches!(
                            r.request.funding,
                            crate::liquidation::funding_policy::SelectedFunding::Supply { .. }
                        )
                        .then(|| r.request.debt_asset.symbol())
                    }),
                receive_amount: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.receive_amount.to_string()),
                price: r.finalizer_result.swap_result.as_ref().map(|s| s.exec_price),
                slippage: r
                    .finalizer_result
                    .swap_result
                    .as_ref()
                    .map(|s| s.realized_slippage_bps),
                swap_ts: r.finalizer_result.swap_result.as_ref().map(|s| s.ts),
            };
            wtr.serialize(row).map_err(|e| format!("CSV serialize error: {}", e))?;
        }

        wtr.flush().map_err(|e| format!("CSV flush error: {}", e))?;
        Ok(())
    }
}

fn format_file_error(action: &str, path: &Path, err: &std::io::Error) -> String {
    if err.kind() == std::io::ErrorKind::PermissionDenied {
        format!(
            "{action} '{}' failed: permission denied (check owner/group/mode and parent directory permissions)",
            path.display()
        )
    } else {
        format!("{action} '{}' failed: {err}", path.display())
    }
}
