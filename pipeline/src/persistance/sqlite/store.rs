//! The SQLite WAL: the row store, its schema setup and the database role check.
use anyhow::{Context as _, Result};
use async_trait::async_trait;
use diesel::{
    connection::SimpleConnection,
    dsl::count_star,
    prelude::*,
    r2d2::{ConnectionManager, Pool},
    sql_types::{BigInt, Integer, Text},
};
use std::collections::HashMap;

use crate::persistance::{LiqResultRecord, ResultStatus, WalStore, now_secs};

use super::models::LiquidationResultRow as Row;
use super::schema::liquidation_results as tbl;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DatabaseRole {
    ExecutionWal,
}

impl DatabaseRole {
    fn as_str(self) -> &'static str {
        match self {
            Self::ExecutionWal => "execution_wal",
        }
    }
}

#[derive(Clone)]
pub struct SqliteWalStore {
    pool: Pool<ConnectionManager<SqliteConnection>>,
    busy_timeout_ms: i64,
    read_only: bool,
    db_path: String,
}

impl SqliteWalStore {
    /// Returns true for a journal opened without schema initialization.
    pub(in crate::persistance) fn is_read_only(&self) -> bool {
        self.read_only
    }

    /// Checks the dry-run journal before quoting either funding source.
    pub(crate) fn require_funding_schema(&self) -> Result<()> {
        let mut conn = self.get_conn()?;
        check_funding_columns(&mut conn)
    }

    pub fn new(path: &str) -> Result<Self> {
        Self::new_with_busy_timeout(path, 5_000)
    }

    pub fn new_with_busy_timeout(path: &str, busy_timeout_ms: i64) -> Result<Self> {
        let manager = ConnectionManager::<SqliteConnection>::new(path);
        let pool = Pool::builder()
            .max_size(2)
            .build(manager)
            .with_context(|| format!("open sqlite pool (mode=rw path={path})"))?;
        let mut conn = pool
            .get()
            .with_context(|| format!("open sqlite connection (mode=rw path={path})"))?;
        // Control-plane setup can overlap execution writes to this same file.
        conn.batch_execute(&format!("PRAGMA busy_timeout = {busy_timeout_ms};"))?;
        initialize_role_and_schema(&mut conn, DatabaseRole::ExecutionWal, initialize_schema)
            .with_context(|| format!("initialize sqlite schema (path={path})"))?;
        apply_pragmas(&mut conn, busy_timeout_ms)
            .with_context(|| format!("apply sqlite pragmas (mode=rw path={path})"))?;
        Ok(Self {
            pool,
            busy_timeout_ms,
            read_only: false,
            db_path: path.to_string(),
        })
    }

    pub fn new_read_only_with_busy_timeout(path: &str, busy_timeout_ms: i64) -> Result<Self> {
        let manager = ConnectionManager::<SqliteConnection>::new(read_only_dsn(path));
        let pool = Pool::builder()
            .max_size(2)
            .build(manager)
            .with_context(|| format!("open sqlite pool (mode=ro path={path})"))?;
        let mut conn = pool
            .get()
            .with_context(|| format!("open sqlite connection (mode=ro path={path})"))?;
        apply_read_only_pragmas(&mut conn, busy_timeout_ms)
            .with_context(|| format!("apply sqlite pragmas (mode=ro path={path})"))?;
        validate_database_role(&mut conn, DatabaseRole::ExecutionWal)
            .with_context(|| format!("validate sqlite database role (mode=ro path={path})"))?;
        Ok(Self {
            pool,
            busy_timeout_ms,
            read_only: true,
            db_path: path.to_string(),
        })
    }

    pub(in crate::persistance) fn get_conn(&self) -> Result<r2d2::PooledConnection<ConnectionManager<SqliteConnection>>> {
        let mode = if self.read_only { "ro" } else { "rw" };
        let mut conn = self
            .pool
            .get()
            .with_context(|| format!("open sqlite connection (mode={mode} path={})", self.db_path))?;
        if self.read_only {
            apply_read_only_pragmas(&mut conn, self.busy_timeout_ms)
                .with_context(|| format!("apply sqlite pragmas (mode=ro path={})", self.db_path))?;
        } else {
            apply_connection_pragmas(&mut conn, self.busy_timeout_ms)
                .with_context(|| format!("apply sqlite pragmas (mode=rw path={})", self.db_path))?;
        }
        Ok(conn)
    }

    pub(in crate::persistance) fn ensure_writable(&self) -> Result<()> {
        if self.read_only {
            anyhow::bail!("wal store opened read-only");
        }
        Ok(())
    }

    fn to_row(r: &LiqResultRecord) -> Row {
        Row {
            liq_id: r.id.clone(),
            status: r.status as i32,
            attempt: r.attempt,
            error_count: r.error_count,
            last_error: r.last_error.clone(),
            created_at: r.created_at,
            updated_at: r.updated_at,
            meta_json: r.meta_json.clone(),
        }
    }

    pub(super) fn from_row(r: Row) -> LiqResultRecord {
        LiqResultRecord {
            id: r.liq_id,
            status: r.status.into(),
            attempt: r.attempt,
            error_count: r.error_count,
            last_error: r.last_error,
            created_at: r.created_at,
            updated_at: r.updated_at,
            meta_json: r.meta_json,
        }
    }

    pub fn status_counts(&self) -> Result<HashMap<ResultStatus, i64>> {
        let mut conn = self.get_conn()?;
        let rows: Vec<(i32, i64)> = tbl::table
            .group_by(tbl::status)
            .select((tbl::status, count_star()))
            .load(&mut conn)?;

        let mut out: HashMap<ResultStatus, i64> = HashMap::new();
        for (status, count) in rows {
            *out.entry(ResultStatus::from(status)).or_insert(0) += count;
        }
        Ok(out)
    }

    /// Returns the newest IDs and all rows that need operator action.
    /// Sorts decimal IDs by length and digits to preserve numeric order for u128 values.
    pub fn list_recent(&self, limit: usize) -> Result<Vec<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let history = diesel::alias!(super::schema::liquidation_results as history);
        let id = history.field(tbl::liq_id);
        let length = diesel::dsl::sql::<Integer>("length(liq_id)").desc();
        let recent = history
            .select(id)
            .order((length.clone(), id.desc()))
            .limit(limit as i64);
        let rows = tbl::table
            .filter(
                tbl::liq_id
                    .eq_any(recent)
                    .or(tbl::status.eq(ResultStatus::OperatorRequired as i32)),
            )
            .order((length, tbl::liq_id.desc()))
            .load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

    /// Returns rows whose committed venue work may still require execution or
    /// reconciliation. Startup inspects these rows and parks incompatible ones
    /// as `Unresumable` before normal polling begins.
    pub fn list_unfinished_execution_rows(&self) -> Result<Vec<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let statuses = [
            ResultStatus::Enqueued as i32,
            ResultStatus::InFlight as i32,
            ResultStatus::FailedRetryable as i32,
            ResultStatus::OperatorRequired as i32,
        ];
        let rows = tbl::table
            .filter(tbl::status.eq_any(statuses))
            .order(tbl::created_at.asc())
            .load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

}

#[async_trait]
impl WalStore for SqliteWalStore {
    async fn pending_supply_share_change(&self, pool: candid::Principal) -> anyhow::Result<bool> {
        SqliteWalStore::pending_supply_share_change(self, pool)
    }

    async fn guarded_share_pools(&self) -> Result<std::collections::HashSet<candid::Principal>> {
        let rows = tbl::table
            .filter(tbl::status.eq_any([ResultStatus::HeldAsShares as i32, ResultStatus::OperatorRequired as i32]))
            .filter(diesel::dsl::sql::<diesel::sql_types::Bool>(
                "CASE WHEN json_valid(meta_json) THEN json_type(meta_json, '$.share_holding.open.Submitting') = 'object' END",
            ))
            .select(tbl::meta_json)
            .load::<String>(&mut self.get_conn()?)?;
        Ok(rows.into_iter()
            .filter_map(|json| serde_json::from_str::<crate::persistance::LiqMetaWrapper>(&json).ok()?.share_holding)
            .filter(|holding| holding.needs_pool_guard())
            .map(|holding| holding.pool)
            .collect())
    }

    async fn get_pending(&self, limit: usize) -> Result<Vec<LiqResultRecord>> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        let now = now_secs();
        let inflight_stale_cutoff = now.saturating_sub(240);

        // Requeue stale in-flight rows so they can be retried.
        diesel::update(
            tbl::table.filter(
                tbl::status
                    .eq(ResultStatus::InFlight as i32)
                    .and(tbl::updated_at.le(inflight_stale_cutoff)),
            ),
        )
        .set((tbl::status.eq(ResultStatus::Enqueued as i32), tbl::updated_at.eq(now)))
        .execute(&mut conn)?;

        // New work first, then retries that waited longest. Rows that retry for
        // a long time (audit L17) must never fill the batch and starve new rows.
        let rows = tbl::table
            .filter(
                tbl::status
                    .eq(ResultStatus::Enqueued as i32)
                    .or(tbl::status.eq(ResultStatus::FailedRetryable as i32)),
            )
            .order((tbl::status.asc(), tbl::updated_at.asc()))
            .limit(limit as i64)
            .load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

    async fn save_holding(
        &self,
        prior: &LiqResultRecord,
        next: &LiqResultRecord,
        attempt: Option<crate::persistance::HoldingAttempt>,
    ) -> Result<()> {
        self.ensure_writable()?;
        anyhow::ensure!(
            prior.id == next.id
                && matches!(
                    prior.status,
                    ResultStatus::HeldAsShares | ResultStatus::OperatorRequired
                ),
            "invalid holding transition"
        );
        self.get_conn()?.immediate_transaction(|conn| {
            let current = tbl::table
                .find(&prior.id)
                .filter(tbl::status.eq(prior.status as i32))
                .filter(tbl::meta_json.eq(&prior.meta_json));
            let changed = diesel::update(current)
                .set((
                    tbl::status.eq(next.status as i32),
                    tbl::attempt.eq(next.attempt),
                    tbl::error_count.eq(next.error_count),
                    tbl::last_error.eq(&next.last_error),
                    tbl::updated_at.eq(next.updated_at),
                    tbl::meta_json.eq(&next.meta_json),
                ))
                .execute(conn)?;
            anyhow::ensure!(changed == 1, "holding changed during recovery");
            crate::persistance::supply_records::recovery::record_holding(conn, prior, next)?;
            use crate::persistance::{HoldingAttempt, supply_records};
            match attempt {
                Some(HoldingAttempt::Signed {
                    id,
                    profile,
                    pool,
                    destination,
                    expiry,
                    network,
                }) => {
                    supply_records::record_attempt(
                        conn,
                        id,
                        crate::liquidation::supply_reservations::SupplyPositionKey { profile, pool },
                        destination,
                        expiry,
                        &network,
                    )?;
                }
                Some(HoldingAttempt::Imported(network)) => {
                    supply_records::recovery::record_import(conn, next, &network)?
                }
                None => {}
            }
            Ok(())
        })
    }

    async fn upsert_result(&self, row: LiqResultRecord) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        diesel::insert_into(tbl::table)
            .values(&Self::to_row(&row))
            .on_conflict(tbl::liq_id)
            .do_update()
            .set((
                tbl::status.eq(row.status as i32),
                tbl::attempt.eq(row.attempt),
                tbl::error_count.eq(row.error_count),
                tbl::last_error.eq(row.last_error.clone()),
                tbl::updated_at.eq(row.updated_at),
                tbl::meta_json.eq(row.meta_json.clone()),
            ))
            .execute(&mut conn)?;
        Ok(())
    }

    async fn get_result(&self, liq_id: &str) -> Result<Option<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let res = tbl::table.find(liq_id.to_string()).first::<Row>(&mut conn).optional()?;
        Ok(res.map(Self::from_row))
    }

    async fn list_by_status(&self, status: ResultStatus, limit: usize) -> Result<Vec<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let rows = tbl::table
            .filter(tbl::status.eq(status as i32))
            .order(tbl::created_at.asc())
            .limit(limit as i64)
            .load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

    async fn list_by_status_after(
        &self,
        status: ResultStatus,
        after_id: Option<String>,
        limit: usize,
    ) -> Result<Vec<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let mut query = tbl::table
            .filter(tbl::status.eq(status as i32))
            .order(tbl::liq_id.asc())
            .limit(limit as i64)
            .into_boxed();
        if let Some(after_id) = after_id {
            query = query.filter(tbl::liq_id.gt(after_id));
        }
        let rows = query.load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

    async fn list_updated_since(&self, since_ts: i64, limit: usize) -> Result<Vec<LiqResultRecord>> {
        let mut conn = self.get_conn()?;
        let rows = tbl::table
            .filter(tbl::updated_at.ge(since_ts))
            .order(tbl::updated_at.desc())
            .limit(limit as i64)
            .load::<Row>(&mut conn)?;
        Ok(rows.into_iter().map(Self::from_row).collect())
    }

    async fn update_status(&self, liq_id: &str, next: ResultStatus, bump_attempt: bool) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        let now = now_secs();
        let new_attempt = tbl::attempt + i32::from(bump_attempt);

        // A row that reaches these without an error is moving again, so its
        // strikes restart. A claim (`InFlight`) proves nothing.
        if matches!(next, ResultStatus::Enqueued | ResultStatus::Succeeded) {
            diesel::update(tbl::table.find(liq_id.to_string()))
                .set((
                    tbl::status.eq(next as i32),
                    tbl::attempt.eq(new_attempt),
                    tbl::error_count.eq(0),
                    tbl::last_error.eq(None::<String>),
                    tbl::updated_at.eq(now),
                ))
                .execute(&mut conn)?;
        } else {
            diesel::update(tbl::table.find(liq_id.to_string()))
                .set((
                    tbl::status.eq(next as i32),
                    tbl::attempt.eq(new_attempt),
                    tbl::updated_at.eq(now),
                ))
                .execute(&mut conn)?;
        }
        Ok(())
    }

    async fn update_failure(
        &self,
        liq_id: &str,
        next: ResultStatus,
        last_error: String,
        bump_attempt: bool,
    ) -> Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        let now = now_secs();

        // The counters change in the statement itself, so two writers cannot lose one.
        diesel::update(tbl::table.find(liq_id.to_string()))
            .set((
                tbl::status.eq(next as i32),
                tbl::attempt.eq(tbl::attempt + i32::from(bump_attempt)),
                tbl::error_count.eq(tbl::error_count + 1),
                tbl::last_error.eq(Some(last_error)),
                tbl::updated_at.eq(now),
            ))
            .execute(&mut conn)?;
        Ok(())
    }

    async fn delete(&self, liq_id: &str) -> anyhow::Result<()> {
        self.ensure_writable()?;
        let mut conn = self.get_conn()?;
        diesel::delete(tbl::table.find(liq_id.to_string())).execute(&mut conn)?;
        Ok(())
    }
}

pub(crate) fn initialize_role_and_schema(
    conn: &mut SqliteConnection,
    expected_role: DatabaseRole,
    initialize_schema: fn(&mut SqliteConnection) -> Result<()>,
) -> Result<()> {
    if metadata_table_exists(conn)? {
        validate_database_role(conn, expected_role)?;
        initialize_schema(conn)?;
        return Ok(());
    }

    let user_tables = user_table_names(conn)?;
    if !user_tables.is_empty() {
        if expected_role == DatabaseRole::ExecutionWal && is_known_legacy_execution_wal(conn, &user_tables)? {
            return tag_database_and_initialize(conn, expected_role, initialize_schema);
        }
        anyhow::bail!(
            "database is untagged and does not match the supported legacy execution WAL schema ({}); move or remove it before startup",
            user_tables.join(", ")
        );
    }

    tag_database_and_initialize(conn, expected_role, initialize_schema)
}

fn tag_database_and_initialize(
    conn: &mut SqliteConnection,
    role: DatabaseRole,
    initialize_schema: fn(&mut SqliteConnection) -> Result<()>,
) -> Result<()> {
    conn.transaction::<_, anyhow::Error, _>(|conn| {
        conn.batch_execute(
            "CREATE TABLE database_metadata (metadata_key TEXT PRIMARY KEY NOT NULL, metadata_value TEXT NOT NULL);",
        )?;
        diesel::sql_query("INSERT INTO database_metadata (metadata_key, metadata_value) VALUES ('role', ?)")
            .bind::<Text, _>(role.as_str())
            .execute(conn)?;
        initialize_schema(conn)?;
        Ok(())
    })
}

fn is_known_legacy_execution_wal(conn: &mut SqliteConnection, user_tables: &[String]) -> Result<bool> {
    const ALLOWED_TABLES: &[&str] = &["daemon_control_state", "icpswap_execution_locks", "liquidation_results"];

    if !user_tables.iter().any(|table| table == "liquidation_results")
        || user_tables
            .iter()
            .any(|table| !ALLOWED_TABLES.contains(&table.as_str()))
    {
        return Ok(false);
    }

    #[derive(QueryableByName, PartialEq, Eq)]
    struct ColumnRow {
        #[diesel(sql_type = Text)]
        name: String,
        #[diesel(sql_type = Text)]
        column_type: String,
        #[diesel(sql_type = Integer)]
        not_null: i32,
        #[diesel(sql_type = Integer)]
        primary_key: i32,
    }

    let columns = diesel::sql_query(
        r#"
        SELECT name, type AS column_type, "notnull" AS not_null, pk AS primary_key
        FROM pragma_table_info('liquidation_results')
        ORDER BY cid
        "#,
    )
    .load::<ColumnRow>(conn)?;
    let actual = columns
        .into_iter()
        .map(|column| {
            (
                column.name,
                column.column_type.to_ascii_uppercase(),
                column.not_null,
                column.primary_key,
            )
        })
        .collect::<Vec<_>>();
    let expected = vec![
        ("liq_id".to_string(), "TEXT".to_string(), 1, 1),
        ("status".to_string(), "INTEGER".to_string(), 1, 0),
        ("attempt".to_string(), "INTEGER".to_string(), 1, 0),
        ("error_count".to_string(), "INTEGER".to_string(), 1, 0),
        ("last_error".to_string(), "TEXT".to_string(), 0, 0),
        ("created_at".to_string(), "BIGINT".to_string(), 1, 0),
        ("updated_at".to_string(), "BIGINT".to_string(), 1, 0),
        ("meta_json".to_string(), "TEXT".to_string(), 1, 0),
    ];
    Ok(actual == expected)
}

pub(crate) fn validate_database_role(conn: &mut SqliteConnection, expected_role: DatabaseRole) -> Result<()> {
    #[derive(QueryableByName)]
    struct RoleRow {
        #[diesel(sql_type = Text)]
        metadata_value: String,
    }

    if !metadata_table_exists(conn)? {
        anyhow::bail!("database is missing role metadata; move or remove this legacy database before startup");
    }
    let role = diesel::sql_query("SELECT metadata_value FROM database_metadata WHERE metadata_key = 'role' LIMIT 1")
        .get_result::<RoleRow>(conn)
        .optional()?
        .ok_or_else(|| anyhow::anyhow!("database role metadata is missing the role value"))?;
    if role.metadata_value != expected_role.as_str() {
        anyhow::bail!(
            "database role mismatch: expected {}, found {}",
            expected_role.as_str(),
            role.metadata_value
        );
    }
    Ok(())
}

fn metadata_table_exists(conn: &mut SqliteConnection) -> Result<bool> {
    #[derive(QueryableByName)]
    struct CountRow {
        #[diesel(sql_type = BigInt)]
        count: i64,
    }
    let row = diesel::sql_query(
        "SELECT COUNT(*) AS count FROM sqlite_master WHERE type = 'table' AND name = 'database_metadata'",
    )
    .get_result::<CountRow>(conn)?;
    Ok(row.count != 0)
}

fn user_table_names(conn: &mut SqliteConnection) -> Result<Vec<String>> {
    #[derive(QueryableByName)]
    struct TableRow {
        #[diesel(sql_type = Text)]
        name: String,
    }
    Ok(diesel::sql_query(
        "SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name",
    )
    .load::<TableRow>(conn)?
    .into_iter()
    .map(|row| row.name)
    .collect())
}

/// Checks that a read-only quote can see both wallet and supply reservations.
fn check_funding_columns(conn: &mut SqliteConnection) -> Result<()> {
    let ready: bool = diesel::select(diesel::dsl::sql::<diesel::sql_types::Bool>(
        "EXISTS (SELECT 1 FROM pragma_table_info('liquidation_intents') WHERE name = 'scope_json')
         AND (SELECT COUNT(*) FROM pragma_table_info('liquidation_holding_scope')
              WHERE name IN ('evidence', 'recorded_at')) = 2",
    ))
    .get_result(conn)?;
    anyhow::ensure!(
        ready,
        "incomplete funding journal. Open a released journal with the current daemon before quoting"
    );
    Ok(())
}

const DEVELOPMENT_TABLES: &[&str] = &[
    "liquidation_holding_scope_evidence",
    "liquidation_supply_ingress",
    "liquidation_supply_reservations",
    "main_claims",
    "main_wallet_withdrawals",
    "liquidation_resupply",
];

pub fn initialize_schema(conn: &mut SqliteConnection) -> Result<()> {
    // That layout may still have accepted work in a separate intake file.
    // Opening only its WAL would silently omit those obligations.
    let tables = user_table_names(conn)?;
    if tables.iter().any(|name| name == "intake_import_state") {
        anyhow::bail!("two-database execution layout requires reconciliation of the old intake before migration");
    }
    // Refuses unreleased supply layouts before adding empty columns could hide their pending claims.
    if let Some(table) = tables.iter().find(|name| DEVELOPMENT_TABLES.contains(&name.as_str())) {
        anyhow::bail!(
            "unsupported development journal contains {table}. Reconcile pending work with the original build before switching versions"
        );
    }
    conn.batch_execute(
        r#"
        CREATE TABLE IF NOT EXISTS liquidation_results (
            liq_id TEXT NOT NULL,
            status INTEGER NOT NULL,
            attempt INTEGER NOT NULL DEFAULT 0,
            error_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            created_at BIGINT NOT NULL,
            updated_at BIGINT NOT NULL,
            meta_json TEXT NOT NULL,
            PRIMARY KEY (liq_id)
        );
        CREATE INDEX IF NOT EXISTS idx_liq_status ON liquidation_results(status);
        CREATE TABLE IF NOT EXISTS supply_operations (
            operation_id TEXT PRIMARY KEY NOT NULL,
            pool TEXT NOT NULL,
            active INTEGER NOT NULL,
            state_json TEXT NOT NULL
        );
    "#,
    )?;
    restart_open_attempt_counts_once(conn)?;
    super::super::liquidation_intake::initialize_schema(conn)?;
    super::super::supply_records::initialize_supply_records(conn)?;
    super::super::supply_records::initialize_holding_index(conn)?;
    Ok(())
}

/// Older builds added to `attempt` on every claim and release, so an open row
/// would meet the attempt cap at once. Open rows restart from zero, once.
fn restart_open_attempt_counts_once(conn: &mut SqliteConnection) -> Result<()> {
    conn.transaction::<_, anyhow::Error, _>(|conn| {
        // The marker claims the step, so a second process opening the file skips it.
        let claimed = diesel::sql_query(
            "INSERT OR IGNORE INTO database_metadata (metadata_key, metadata_value) VALUES ('attempt_counts_work', '1')",
        )
        .execute(conn)?;
        if claimed == 1 {
            diesel::sql_query(format!(
                "UPDATE liquidation_results SET attempt = 0 WHERE status NOT IN ({}, {})",
                ResultStatus::Succeeded as i32,
                ResultStatus::FailedPermanent as i32
            ))
            .execute(conn)?;
        }
        Ok(())
    })
}

pub fn apply_pragmas(conn: &mut SqliteConnection, busy_timeout_ms: i64) -> Result<()> {
    // Sets database-wide pragmas at open so competing checkouts can enter their transactions.
    conn.batch_execute("PRAGMA journal_mode=DELETE; PRAGMA auto_vacuum=FULL;")?;
    apply_connection_pragmas(conn, busy_timeout_ms)
}

fn apply_connection_pragmas(conn: &mut SqliteConnection, busy_timeout_ms: i64) -> Result<()> {
    conn.batch_execute(&format!(
        r#"
        PRAGMA busy_timeout={};
        PRAGMA synchronous=FULL;
        PRAGMA fullfsync=ON;
        PRAGMA temp_store=FILE;
        PRAGMA cache_size=1000;
        PRAGMA mmap_size=0;
        PRAGMA secure_delete=ON;
    "#,
        busy_timeout_ms
    ))?;
    Ok(())
}

fn read_only_dsn(path: &str) -> String {
    format!("file:{}?mode=ro", path)
}

fn apply_read_only_pragmas(conn: &mut SqliteConnection, busy_timeout_ms: i64) -> Result<()> {
    conn.batch_execute(&format!(
        r#"
        PRAGMA query_only=ON;
        PRAGMA temp_store=FILE;
        PRAGMA cache_size=1000;
        PRAGMA mmap_size=0;
        PRAGMA busy_timeout={};
    "#,
        busy_timeout_ms
    ))?;
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn startup_schema_waits_for_existing_writer() {
        use diesel::Connection;
        use diesel::connection::SimpleConnection;

        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap().to_owned();
        let _store = super::SqliteWalStore::new(&path).unwrap();
        let mut writer = diesel::SqliteConnection::establish(&path).unwrap();
        writer.batch_execute("BEGIN IMMEDIATE;").unwrap();
        // Keep the writer locked for the entire constructor call. Releasing it
        // after a sleep could let a delayed opener miss the contention entirely.
        let started = std::time::Instant::now();
        let error = super::SqliteWalStore::new_with_busy_timeout(&path, 200)
            .err()
            .expect("startup must not complete while another connection holds the write lock");
        assert!(format!("{error:#}").contains("database is locked"), "{error:#}");
        assert!(
            started.elapsed() >= std::time::Duration::from_millis(200),
            "schema initialisation must honour the configured busy timeout"
        );
        writer.batch_execute("COMMIT;").unwrap();
        assert!(super::SqliteWalStore::new_with_busy_timeout(&path, 200).is_ok());
    }

    use std::sync::Arc;

    use diesel::{Connection, connection::SimpleConnection};

    use crate::persistance::{LiqResultRecord, ResultStatus, WalStore, now_secs};

    use super::SqliteWalStore;

    #[test]
    fn recent_rows_follow_liquidation_id_before_limiting_even_after_a_retry() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        let mut conn = store.get_conn().unwrap();
        conn.batch_execute(
            "INSERT INTO liquidation_results (liq_id, status, created_at, updated_at, meta_json) VALUES
                ('9', 0, 1, 1, '{}'), ('10', 0, 2, 2, '{}'), ('11', 0, 3, 3, '{}'),
                ('18446744073709551616', 0, 4, 4, '{}'), ('18446744073709551617', 0, 5, 5, '{}');",
        )
        .unwrap();
        let check_order = || {
            let rows = store.list_recent(4).unwrap();
            let ids: Vec<_> = rows.iter().map(|row| row.id.as_str()).collect();
            assert_eq!(ids, ["18446744073709551617", "18446744073709551616", "11", "10"]);
        };
        check_order();
        conn.batch_execute("UPDATE liquidation_results SET updated_at = 99 WHERE liq_id = '9'")
            .unwrap();
        check_order();
    }

    #[test]
    fn older_operator_rows_remain_selectable_without_duplicating_recent_rows() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let store = SqliteWalStore::new(file.path().to_str().unwrap()).unwrap();
        let mut conn = store.get_conn().unwrap();
        let parked = ResultStatus::OperatorRequired as i32;
        conn.batch_execute(&format!(
            "INSERT INTO liquidation_results (liq_id, status, created_at, updated_at, meta_json) VALUES
                ('8', {parked}, 1, 1, '{{}}'), ('9', 0, 2, 2, '{{}}'),
                ('10', 0, 3, 3, '{{}}'), ('11', {parked}, 4, 4, '{{}}');"
        ))
        .unwrap();
        let rows = store.list_recent(2).unwrap();
        let ids: Vec<_> = rows.iter().map(|row| row.id.as_str()).collect();
        assert_eq!(ids, ["11", "10", "8"]);
    }

    #[test]
    fn read_only_store_can_read_counts_and_rows() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();

        let writer = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("writer");
        let now = now_secs();
        let row = LiqResultRecord {
            id: "liq-1".to_string(),
            status: ResultStatus::Enqueued,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: now,
            updated_at: now,
            meta_json: "{}".to_string(),
        };
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            writer.upsert_result(row).await.expect("upsert");
        });

        let reader = SqliteWalStore::new_read_only_with_busy_timeout(&path, 5_000).expect("reader");
        let counts = reader.status_counts().expect("counts");
        assert_eq!(*counts.get(&ResultStatus::Enqueued).unwrap_or(&0), 1);
        let rows = reader.list_recent(10).expect("rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "liq-1");
    }

    #[test]
    fn read_only_store_blocks_writes() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let writer = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("writer");
        let rt = tokio::runtime::Runtime::new().expect("runtime");

        // Ensure schema exists.
        rt.block_on(async {
            writer
                .upsert_result(LiqResultRecord {
                    id: "liq-1".to_string(),
                    status: ResultStatus::Enqueued,
                    attempt: 0,
                    error_count: 0,
                    last_error: None,
                    created_at: now_secs(),
                    updated_at: now_secs(),
                    meta_json: "{}".to_string(),
                })
                .await
                .expect("seed");
        });

        let reader = Arc::new(SqliteWalStore::new_read_only_with_busy_timeout(&path, 5_000).expect("reader"));
        let err = rt
            .block_on(async { reader.delete("liq-1").await })
            .expect_err("write should fail");
        assert!(err.to_string().contains("read-only"));
    }

    /// A writable store in a temporary file and a runtime for its calls. Keep
    /// the file handle alive for the whole test.
    fn temp_store() -> (tempfile::NamedTempFile, SqliteWalStore, tokio::runtime::Runtime) {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let store = SqliteWalStore::new_with_busy_timeout(&temp.path().display().to_string(), 5_000).expect("store");
        (temp, store, tokio::runtime::Runtime::new().expect("runtime"))
    }

    fn record(id: &str, status: ResultStatus, created_at: i64, updated_at: i64) -> LiqResultRecord {
        LiqResultRecord {
            id: id.to_string(),
            status,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at,
            updated_at,
            meta_json: "{}".to_string(),
        }
    }

    fn ids(rows: Vec<LiqResultRecord>) -> Vec<String> {
        rows.into_iter().map(|row| row.id).collect()
    }

    #[test]
    fn rows_of_one_status_can_be_walked_in_pages() {
        let (_temp, store, rt) = temp_store();
        let now = now_secs();

        rt.block_on(async {
            for id in ["c", "a", "b"] {
                store
                    .upsert_result(record(id, ResultStatus::WaitingCollateral, now, now))
                    .await
                    .expect("seed waiting row");
            }
            store
                .upsert_result(record("other", ResultStatus::Enqueued, now, now))
                .await
                .expect("seed other row");

            let first = store
                .list_by_status_after(ResultStatus::WaitingCollateral, None, 2)
                .await
                .unwrap();
            assert_eq!(ids(first), ["a", "b"]);
            let rest = store
                .list_by_status_after(ResultStatus::WaitingCollateral, Some("b".to_string()), 2)
                .await
                .unwrap();
            assert_eq!(ids(rest), ["c"]);
        });
    }

    /// Audit L17: rows that retry for a long time must not fill the batch, or
    /// a new liquidation would wait behind them.
    #[test]
    fn pending_rows_put_new_work_before_long_retries() {
        let (_temp, store, rt) = temp_store();
        let now = now_secs();

        rt.block_on(async {
            for (id, updated_at) in [("retry-recent", now - 60), ("retry-oldest", now - 3_600)] {
                store
                    .upsert_result(record(id, ResultStatus::FailedRetryable, now - 86_400, updated_at))
                    .await
                    .expect("seed retrying row");
            }
            store
                .upsert_result(record("new", ResultStatus::Enqueued, now, now))
                .await
                .expect("seed new row");

            let pending = store.get_pending(10).await.expect("pending rows");
            assert_eq!(ids(pending), ["new", "retry-oldest", "retry-recent"]);
            assert_eq!(store.get_pending(1).await.expect("one row")[0].id, "new");
        });
    }

    /// Strikes restart once a row moves again without an error; a claim alone
    /// proves nothing.
    #[test]
    fn a_cycle_without_errors_clears_the_strike_count() {
        let (_temp, store, rt) = temp_store();
        let now = now_secs();

        rt.block_on(async {
            store
                .upsert_result(record("liq", ResultStatus::Enqueued, now, now))
                .await
                .expect("seed row");
            for _ in 0..3 {
                store
                    .update_failure("liq", ResultStatus::FailedRetryable, "venue said no".to_string(), true)
                    .await
                    .expect("record failure");
            }
            async fn strikes(store: &SqliteWalStore) -> i32 {
                store.get_result("liq").await.expect("read").expect("row").error_count
            }
            assert_eq!(strikes(&store).await, 3);

            store
                .update_status("liq", ResultStatus::InFlight, false)
                .await
                .expect("claim row");
            assert_eq!(strikes(&store).await, 3, "a claim keeps the strikes");

            store
                .update_status("liq", ResultStatus::Enqueued, false)
                .await
                .expect("release row");
            let row = store.get_result("liq").await.expect("read").expect("row");
            assert_eq!((row.error_count, row.last_error), (0, None));

            store
                .update_failure("liq", ResultStatus::FailedRetryable, "venue said no".to_string(), true)
                .await
                .expect("record failure");
            assert_eq!(strikes(&store).await, 1, "the count restarts rather than resuming");
        });
    }

    /// Older builds counted every claim and release as an attempt. Open rows
    /// restart from their strikes once, so the new cap does not park them at once.
    #[test]
    fn open_rows_restart_their_attempt_count_once() {
        use diesel::{Connection as _, connection::SimpleConnection as _, sqlite::SqliteConnection};
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        let now = now_secs();
        let with_counts = |id: &str, status, attempt, error_count| LiqResultRecord {
            attempt,
            error_count,
            ..record(id, status, now, now)
        };

        let store = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("store");
        rt.block_on(async {
            store
                .upsert_result(with_counts("open", ResultStatus::Enqueued, 400, 2))
                .await
                .expect("seed open row");
            store
                .upsert_result(with_counts("done", ResultStatus::Succeeded, 400, 0))
                .await
                .expect("seed finished row");
        });
        // A database written by an older build has no marker yet.
        SqliteConnection::establish(&path)
            .expect("raw connection")
            .batch_execute("DELETE FROM database_metadata WHERE metadata_key = 'attempt_counts_work';")
            .expect("drop marker");

        let attempts =
            |store: &SqliteWalStore, id: &str| rt.block_on(store.get_result(id)).expect("read").expect("row").attempt;
        let store = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("reopen");
        assert_eq!(attempts(&store, "open"), 0);
        assert_eq!(attempts(&store, "done"), 400, "a finished row keeps its history");

        rt.block_on(store.update_status("open", ResultStatus::FailedRetryable, true))
            .expect("one more attempt");
        let store = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("reopen again");
        assert_eq!(attempts(&store, "open"), 1, "the restart runs only once");
    }

    #[test]
    fn operator_required_rows_are_persisted_but_not_returned_as_pending() {
        let (_temp, store, rt) = temp_store();
        let now = now_secs();

        rt.block_on(async {
            store
                .upsert_result(record("runnable", ResultStatus::Enqueued, now, now))
                .await
                .expect("seed runnable row");
            store
                .upsert_result(record("parked", ResultStatus::OperatorRequired, now, now))
                .await
                .expect("seed operator-required row");

            let pending = store.get_pending(10).await.expect("pending rows");
            assert_eq!(pending.len(), 1);
            assert_eq!(pending[0].id, "runnable");

            let parked = store
                .list_by_status(ResultStatus::OperatorRequired, 10)
                .await
                .expect("operator-required rows");
            assert_eq!(parked.len(), 1);
            assert_eq!(parked[0].id, "parked");
            assert_eq!(parked[0].status, ResultStatus::OperatorRequired);
        });
    }

    #[test]
    fn unfinished_execution_scan_includes_only_resumable_or_operator_rows() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let store = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("store");
        let now = now_secs();
        let row = |id: &str, status| LiqResultRecord {
            id: id.to_string(),
            status,
            attempt: 0,
            error_count: 0,
            last_error: None,
            created_at: now,
            updated_at: now,
            meta_json: "{}".to_string(),
        };
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            for (id, status) in [
                ("enqueued", ResultStatus::Enqueued),
                ("in-flight", ResultStatus::InFlight),
                ("retryable", ResultStatus::FailedRetryable),
                ("operator", ResultStatus::OperatorRequired),
                ("unresumable", ResultStatus::Unresumable),
                ("waiting", ResultStatus::WaitingCollateral),
                ("succeeded", ResultStatus::Succeeded),
                ("permanent", ResultStatus::FailedPermanent),
            ] {
                store.upsert_result(row(id, status)).await.expect("seed row");
            }
        });

        let ids = store
            .list_unfinished_execution_rows()
            .expect("unfinished rows")
            .into_iter()
            .map(|row| row.id)
            .collect::<Vec<_>>();
        assert_eq!(ids, vec!["enqueued", "in-flight", "retryable", "operator"]);
    }

    #[test]
    fn unresumable_rows_round_trip_but_are_never_pending() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let store = SqliteWalStore::new_with_busy_timeout(&path, 5_000).expect("store");
        let rt = tokio::runtime::Runtime::new().expect("runtime");
        rt.block_on(async {
            store
                .upsert_result(LiqResultRecord {
                    id: "unresumable".to_string(),
                    status: ResultStatus::Unresumable,
                    attempt: 0,
                    error_count: 1,
                    last_error: Some("disabled venue".to_string()),
                    created_at: now_secs(),
                    updated_at: now_secs(),
                    meta_json: "{}".to_string(),
                })
                .await
                .expect("seed row");

            let stored = store.get_result("unresumable").await.expect("read").expect("row");
            assert_eq!(stored.status, ResultStatus::Unresumable);
            assert_eq!(stored.last_error.as_deref(), Some("disabled venue"));
            assert!(store.get_pending(10).await.expect("pending").is_empty());
        });
    }

    #[test]
    fn adopts_known_legacy_execution_wal_without_changing_existing_rows() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let mut conn = diesel::SqliteConnection::establish(&path).expect("legacy connection");
        conn.batch_execute(
            r#"
            CREATE TABLE liquidation_results (
                liq_id TEXT NOT NULL,
                status INTEGER NOT NULL,
                attempt INTEGER NOT NULL DEFAULT 0,
                error_count INTEGER NOT NULL DEFAULT 0,
                last_error TEXT,
                created_at BIGINT NOT NULL,
                updated_at BIGINT NOT NULL,
                meta_json TEXT NOT NULL,
                PRIMARY KEY (liq_id)
            );
            CREATE TABLE daemon_control_state (
                singleton_id INTEGER PRIMARY KEY CHECK (singleton_id = 1),
                paused INTEGER NOT NULL DEFAULT 0 CHECK (paused IN (0, 1)),
                updated_at BIGINT NOT NULL
            );
            CREATE TABLE icpswap_execution_locks (
                owner_principal TEXT NOT NULL PRIMARY KEY,
                execution_id TEXT NOT NULL,
                updated_at BIGINT NOT NULL
            );
            INSERT INTO liquidation_results
                (liq_id, status, attempt, error_count, last_error, created_at, updated_at, meta_json)
            VALUES ('legacy-liq', 1, 4, 2, 'checkpoint', 10, 20, '{"version":1}');
            "#,
        )
        .expect("legacy schema and row");
        drop(conn);

        let store = SqliteWalStore::new(&path).expect("adopt legacy WAL");
        let rows = store.list_recent(10).expect("legacy rows");
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].id, "legacy-liq");
        // Only the attempt count of the open row restarts.
        assert_eq!(rows[0].attempt, 0);
        assert_eq!(rows[0].error_count, 2);
        assert_eq!(rows[0].last_error.as_deref(), Some("checkpoint"));
        assert_eq!(rows[0].meta_json, r#"{"version":1}"#);
        SqliteWalStore::new_read_only_with_busy_timeout(&path, 5_000).expect("adopted WAL has execution role metadata");
    }

    #[test]
    fn rejects_unknown_untagged_database() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let mut conn = diesel::SqliteConnection::establish(&path).expect("legacy connection");
        conn.batch_execute("CREATE TABLE legacy_rows (id INTEGER PRIMARY KEY);")
            .expect("legacy schema");
        drop(conn);

        let error = SqliteWalStore::new(&path).err().expect("legacy database must fail");
        assert!(format!("{error:#}").contains("untagged"), "unexpected error: {error:#}");
    }

    #[test]
    fn rejects_database_tagged_for_the_other_role() {
        let temp = tempfile::NamedTempFile::new().expect("tmp db");
        let path = temp.path().display().to_string();
        let mut conn = diesel::SqliteConnection::establish(&path).unwrap();
        conn.batch_execute("CREATE TABLE database_metadata (metadata_key TEXT PRIMARY KEY, metadata_value TEXT); INSERT INTO database_metadata VALUES ('role', 'liquidation_intake');").unwrap();

        let error = SqliteWalStore::new(&path).err().expect("wrong database role must fail");
        assert!(
            format!("{error:#}").contains("role mismatch"),
            "unexpected error: {error:#}"
        );
    }

    #[test]
    fn incomplete_supply_journals_are_refused_before_quoting() {
        for (table, column) in [
            ("liquidation_intents", "scope_json"),
            ("liquidation_holding_scope", "evidence"),
            ("liquidation_holding_scope", "recorded_at"),
        ] {
            let file = tempfile::NamedTempFile::new().unwrap();
            let path = file.path().to_str().unwrap();
            let store = SqliteWalStore::new(path).unwrap();
            let reader = SqliteWalStore::new_read_only_with_busy_timeout(path, 500).unwrap();
            reader.require_funding_schema().unwrap();
            let mut conn = store.get_conn().unwrap();
            conn.batch_execute(&format!("ALTER TABLE {table} RENAME COLUMN {column} TO unavailable"))
                .unwrap();
            assert!(reader.require_funding_schema().is_err());
        }
    }

    #[test]
    fn refuses_unreleased_journals_before_ignoring_their_separate_claims() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let store = SqliteWalStore::new(path).unwrap();
        let mut conn = store.get_conn().unwrap();
        for table in super::DEVELOPMENT_TABLES {
            conn.batch_execute(&format!("CREATE TABLE {table} (id TEXT)")).unwrap();
            assert!(SqliteWalStore::new(path).is_err());
            conn.batch_execute(&format!("DROP TABLE {table}")).unwrap();
        }
    }

    #[test]
    fn rejects_old_two_database_layout_instead_of_losing_unimported_work() {
        let file = tempfile::NamedTempFile::new().unwrap();
        let path = file.path().to_str().unwrap();
        let _store = SqliteWalStore::new(path).unwrap();
        let mut conn = diesel::SqliteConnection::establish(path).unwrap();
        conn.batch_execute("CREATE TABLE intake_import_state (last_handoff_sequence BIGINT);").unwrap();
        assert!(SqliteWalStore::new(path).is_err());
    }
}
