use std::collections::{HashMap, HashSet};
use std::fs::{File, Metadata, OpenOptions};
use std::os::unix::fs::MetadataExt;
use std::path::{Path, PathBuf};
use std::sync::{Arc, LazyLock, Mutex};

use async_trait::async_trait;
use csv::WriterBuilder;
use serde::{Deserialize, Serialize};

use crate::{finalizers::liquidation_outcome::LiquidationOutcome, stage::PipelineStage};

static CSV_APPEND: LazyLock<Mutex<HashMap<PathBuf, FeeIndex>>> = LazyLock::new(Mutex::default);

struct FeeIndex {
    file: Metadata,
    batch: Arc<()>,
    ids: Option<HashSet<String>>,
}

struct FeeBatch {
    batch: Arc<()>,
    ids: HashSet<String>,
}

impl FeeIndex {
    fn matches(&self, current: &Metadata) -> bool {
        self.file.dev() == current.dev()
            && self.file.ino() == current.ino()
            && self.file.len() == current.len()
            && self.file.mtime() == current.mtime()
            && self.file.mtime_nsec() == current.mtime_nsec()
    }
}

impl FeeBatch {
    /// Leaves the file metadata available for execution writes during a fee scan.
    fn begin(path: &Path, file: &File) -> anyhow::Result<Self> {
        let batch = Arc::new(());
        let mut cache = CSV_APPEND.lock().unwrap_or_else(|error| error.into_inner());
        let metadata = file.metadata()?;
        let length = metadata.len();
        let cached = cache.remove(path).filter(|index| index.matches(&metadata));
        cache.insert(
            path.to_owned(),
            FeeIndex {
                file: metadata,
                batch: batch.clone(),
                ids: None,
            },
        );
        drop(cache);
        if let Some(ids) = cached.and_then(|index| index.ids) {
            return Ok(Self { batch, ids });
        }

        let mut ids = HashSet::new();
        let mut reader = csv::Reader::from_reader(std::io::Read::take(file, length));
        for row in reader.deserialize::<ExportedFee>() {
            let row = row?;
            if row.status == ExportKind::ResupplyFee
                && let Some(id) = row.liquidation_tx_id
            {
                ids.insert(id);
            }
        }
        Ok(Self { batch, ids })
    }
}

/// Publishes fee IDs only after appending every row to the expected file.
fn append_rows(
    path: &Path,
    rows: impl IntoIterator<Item = ExecutionAnalyticsRow>,
    fees: Option<(File, FeeBatch)>,
) -> anyhow::Result<()> {
    let mut cache = CSV_APPEND.lock().unwrap_or_else(|error| error.into_inner());
    let (mut file, fees) = match fees {
        Some((file, batch)) => (file, Some(batch)),
        None => {
            let file = OpenOptions::new()
                .create(true)
                .append(true)
                .open(path)
                .map_err(|e| anyhow::anyhow!(format_file_error("open export file", path, &e)))?;
            (file, None)
        }
    };
    let metadata = file.metadata()?;
    if let Some(fees) = &fees {
        let index = cache
            .get(path)
            .filter(|index| Arc::ptr_eq(&index.batch, &fees.batch) && index.matches(&metadata));
        let Some(index) = index else {
            anyhow::bail!("export file changed while preparing refill fees");
        };
        if !index.matches(&path.metadata()?) {
            anyhow::bail!("export file was replaced while preparing refill fees");
        }
    }
    let cached = cache.remove(path).filter(|index| index.matches(&metadata));
    let mut writer = WriterBuilder::new()
        .has_headers(metadata.len() == 0)
        .from_writer(Vec::new());
    for row in rows {
        writer.serialize(row)?;
    }
    let bytes = writer.into_inner()?;
    std::io::Write::write_all(&mut file, &bytes)?;
    if let Some(mut index) = cached
        && let Ok(after) = file.metadata()
        && after.len() == metadata.len() + bytes.len() as u64
    {
        if let Some(fees) = fees {
            index.ids = Some(fees.ids);
        }
        index.file = after;
        cache.insert(path.to_owned(), index);
    }
    Ok(())
}

pub struct ExportStage {
    pub path: String,
}

#[derive(Default, Serialize)]
struct ExecutionAnalyticsRow {
    status: String,
    swapper: String,
    expected_profit: i128,
    realized_profit: Option<i128>,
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
    Estimated,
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
        let path = Path::new(&self.path);
        if let Some(parent) = path.parent().filter(|parent| !parent.as_os_str().is_empty()) {
            std::fs::create_dir_all(parent)?;
        }
        let file = OpenOptions::new().create(true).read(true).append(true).open(path)?;
        let mut index = FeeBatch::begin(path, &file)?;
        let mut rows = Vec::new();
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
                if fee == 0u8 || !index.ids.insert(id.clone()) {
                    continue;
                }
                rows.push(ExecutionAnalyticsRow {
                    status: "ResupplyFee".into(),
                    liquidation_tx_id: Some(id),
                    realized_profit: Some(-i128::try_from(&fee.0)?),
                    receive_symbol: Some(token.symbol()),
                    ..Default::default()
                });
            }
        }
        append_rows(path, rows, Some((file, index)))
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

        let mut rows = Vec::with_capacity(input.len());
        for r in input {
            rows.push(ExecutionAnalyticsRow {
                status: if r.profit.estimated().is_some() {
                    "Estimated".into()
                } else {
                    r.status.description()
                },
                swapper: r.formatted_swapper(),
                // Keeps the CSV shape and writes provisional proceeds only in the estimate column.
                expected_profit: r.profit.estimated().unwrap_or(r.expected_profit),
                realized_profit: r.profit.realized(),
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
                        (r.profit.estimated().is_some() || matches!(
                            r.request.funding,
                            crate::liquidation::funding_policy::SelectedFunding::Supply { .. }
                        ))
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
            });
        }
        append_rows(path, rows, None).map_err(|error| format!("CSV export error: {error}"))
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

#[cfg(test)]
#[path = "export/tests/mod.rs"]
mod tests;
