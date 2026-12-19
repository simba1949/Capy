use crate::tokens::TokenRecord;
use capy_core::{
    AgentSessionRecord, AgentSessionStatus, CapyError, CapyResult, QuotaBucket, QuotaBucketKind,
    QuotaConfidence, QuotaUnit, TokenKind,
};
use chrono::{DateTime, Utc};
use rusqlite::{params, Connection, OptionalExtension};
use serde::{Deserialize, Serialize};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::mpsc;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageEvent {
    pub request_id: String,
    pub ts: DateTime<Utc>,
    pub provider_id: String,
    pub account_id: String,
    pub subscription_id: String,
    pub model_id: String,
    pub protocol_in: String,
    pub protocol_out: String,
    pub status_code: u16,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cache_write_tokens: u64,
    pub reasoning_tokens: u64,
    pub cost_usd: f64,
    pub latency_ms: u64,
    pub ttft_ms: Option<u64>,
    pub token_id: Option<String>,
    pub degraded_reason: Option<String>,
    pub confidence: QuotaConfidence,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct AuditEvent {
    pub ts: DateTime<Utc>,
    pub request_id: Option<String>,
    pub kind: String,
    pub subject: String,
    pub detail: String,
}

#[derive(Debug, Clone)]
pub enum LedgerEvent {
    Usage(UsageEvent),
    Audit(AuditEvent),
    QuotaExhausted {
        subscription_id: String,
        reset_at: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
    QuotaExactRemaining {
        subscription_id: String,
        remaining: f64,
        limit: Option<f64>,
        reset_at: Option<DateTime<Utc>>,
        at: DateTime<Utc>,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct UsageSummaryRow {
    pub provider_id: String,
    pub account_id: String,
    pub subscription_id: String,
    pub model_id: String,
    pub requests: u64,
    pub input_tokens: u64,
    pub output_tokens: u64,
    pub cache_read_tokens: u64,
    pub cost_usd: f64,
    pub confidence: String,
}

#[derive(Clone)]
pub struct Ledger {
    conn: Arc<Mutex<Connection>>,
    tx: mpsc::Sender<LedgerEvent>,
}

impl Ledger {
    /// Open (or create) SQLite database in WAL mode and start async bounded batch writer.
    pub fn open(
        path: &Path,
        flush_interval_ms: u64,
        batch_size: usize,
    ) -> CapyResult<Self> {
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let conn = Connection::open(path)
            .map_err(|e| CapyError::Ledger(format!("failed to open ledger DB: {e}")))?;
        Self::init_conn(conn, flush_interval_ms, batch_size)
    }

    pub fn open_in_memory(flush_interval_ms: u64, batch_size: usize) -> CapyResult<Self> {
        let conn = Connection::open_in_memory()
            .map_err(|e| CapyError::Ledger(format!("failed to open in-memory ledger: {e}")))?;
        Self::init_conn(conn, flush_interval_ms, batch_size)
    }

    fn init_conn(
        conn: Connection,
        flush_interval_ms: u64,
        batch_size: usize,
    ) -> CapyResult<Self> {
        conn.execute_batch(
            r#"
            PRAGMA journal_mode = WAL;
            PRAGMA synchronous = NORMAL;
            PRAGMA busy_timeout = 5000;
            PRAGMA foreign_keys = ON;

            CREATE TABLE IF NOT EXISTS usage_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                request_id TEXT NOT NULL,
                ts TEXT NOT NULL,
                provider_id TEXT NOT NULL,
                account_id TEXT NOT NULL,
                subscription_id TEXT NOT NULL,
                model_id TEXT NOT NULL,
                protocol_in TEXT NOT NULL,
                protocol_out TEXT NOT NULL,
                status_code INTEGER NOT NULL,
                input_tokens INTEGER NOT NULL,
                output_tokens INTEGER NOT NULL,
                cache_read_tokens INTEGER NOT NULL,
                cache_write_tokens INTEGER NOT NULL,
                reasoning_tokens INTEGER NOT NULL,
                cost_usd REAL NOT NULL,
                latency_ms INTEGER NOT NULL,
                ttft_ms INTEGER,
                token_id TEXT,
                degraded_reason TEXT,
                confidence TEXT NOT NULL
            );
            CREATE INDEX IF NOT EXISTS idx_usage_ts ON usage_events(ts);
            CREATE INDEX IF NOT EXISTS idx_usage_sub ON usage_events(subscription_id, ts);

            CREATE TABLE IF NOT EXISTS quota_buckets (
                id TEXT PRIMARY KEY,
                subscription_id TEXT NOT NULL,
                kind_json TEXT NOT NULL,
                limit_val REAL,
                used_val REAL NOT NULL,
                remaining_val REAL,
                unit TEXT NOT NULL,
                confidence TEXT NOT NULL,
                reset_at TEXT,
                updated_at TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS virtual_tokens (
                id TEXT PRIMARY KEY,
                label TEXT NOT NULL,
                kind TEXT NOT NULL,
                token_hash TEXT UNIQUE NOT NULL,
                prefix_hint TEXT NOT NULL,
                route_override TEXT,
                daily_budget_usd REAL,
                allowed_models_json TEXT NOT NULL,
                rpm_limit INTEGER,
                allow_agents INTEGER NOT NULL DEFAULT 1,
                revoked INTEGER NOT NULL DEFAULT 0,
                created_at TEXT NOT NULL,
                expires_at TEXT
            );

            CREATE TABLE IF NOT EXISTS audit_logs (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                ts TEXT NOT NULL,
                request_id TEXT,
                kind TEXT NOT NULL,
                subject TEXT NOT NULL,
                detail TEXT NOT NULL
            );

            CREATE TABLE IF NOT EXISTS agent_sessions (
                session_id TEXT PRIMARY KEY,
                agent_id TEXT NOT NULL,
                native_session_id TEXT NOT NULL,
                cwd TEXT,
                status TEXT NOT NULL DEFAULT 'active',
                created_at TEXT NOT NULL,
                updated_at TEXT NOT NULL
            );
            CREATE TABLE IF NOT EXISTS monitor_offsets (
                log_path TEXT PRIMARY KEY,
                byte_offset INTEGER NOT NULL,
                updated_at TEXT NOT NULL
            );
            "#,
        )
        .map_err(|e| CapyError::Ledger(format!("schema init failed: {e}")))?;

        // Best-effort schema migration for existing Phase 1/2 ledger DBs.
        let _ = conn.execute("ALTER TABLE virtual_tokens ADD COLUMN rpm_limit INTEGER", []);
        let _ = conn.execute(
            "ALTER TABLE virtual_tokens ADD COLUMN allow_agents INTEGER NOT NULL DEFAULT 1",
            [],
        );

        let conn = Arc::new(Mutex::new(conn));
        let (tx, rx) = mpsc::channel(4096);
        let writer_conn = conn.clone();
        let interval = Duration::from_millis(flush_interval_ms.max(10));
        let batch_limit = batch_size.max(1);

        tokio::spawn(async move {
            run_batch_writer(writer_conn, rx, interval, batch_limit).await;
        });

        Ok(Self { conn, tx })
    }

    /// Non-blocking enqueue into bounded channel so forwarding path is never stalled.
    pub fn record(&self, event: LedgerEvent) {
        if let Err(err) = self.tx.try_send(event) {
            tracing::warn!("ledger batch queue saturated or closed: {err}");
        }
    }

    /// Flush synchronously (used in tests and graceful shutdown).
    pub fn flush_events_sync(&self, events: &[LedgerEvent]) -> CapyResult<()> {
        flush_batch(&self.conn, events)
    }

    pub fn upsert_quota_buckets(&self, buckets: &[QuotaBucket]) -> CapyResult<()> {
        let conn = self.conn.lock().unwrap();
        for b in buckets {
            let kind_json = serde_json::to_string(&b.kind)
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            let unit = serde_json::to_string(&b.unit)
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            let conf = serde_json::to_string(&b.confidence)
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            conn.execute(
                r#"
                INSERT INTO quota_buckets
                  (id, subscription_id, kind_json, limit_val, used_val, remaining_val, unit, confidence, reset_at, updated_at)
                VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10)
                ON CONFLICT(id) DO UPDATE SET
                  kind_json = excluded.kind_json,
                  limit_val = excluded.limit_val,
                  unit = excluded.unit,
                  updated_at = excluded.updated_at
                "#,
                params![
                    b.id,
                    b.subscription_id,
                    kind_json,
                    b.limit,
                    b.used,
                    b.remaining,
                    unit,
                    conf,
                    b.reset_at.map(|d| d.to_rfc3339()),
                    b.updated_at.to_rfc3339(),
                ],
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        }
        Ok(())
    }

    pub fn list_quota_buckets(&self) -> CapyResult<Vec<QuotaBucket>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT id, subscription_id, kind_json, limit_val, used_val, remaining_val, unit, confidence, reset_at, updated_at FROM quota_buckets ORDER BY subscription_id, id",
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| {
                let kind_json: String = row.get(2)?;
                let unit_json: String = row.get(6)?;
                let conf_json: String = row.get(7)?;
                let reset_str: Option<String> = row.get(8)?;
                let updated_str: String = row.get(9)?;
                Ok(QuotaBucket {
                    id: row.get(0)?,
                    subscription_id: row.get(1)?,
                    kind: serde_json::from_str(&kind_json).unwrap_or(capy_core::QuotaBucketKind::Unlimited),
                    limit: row.get(3)?,
                    used: row.get(4)?,
                    remaining: row.get(5)?,
                    unit: serde_json::from_str(&unit_json).unwrap_or(capy_core::QuotaUnit::Usd),
                    confidence: serde_json::from_str(&conf_json).unwrap_or(QuotaConfidence::Estimated),
                    reset_at: reset_str.and_then(|s| DateTime::parse_from_rfc3339(&s).ok().map(|d| d.with_timezone(&Utc))),
                    updated_at: DateTime::parse_from_rfc3339(&updated_str)
                        .map(|d| d.with_timezone(&Utc))
                        .unwrap_or_else(|_| Utc::now()),
                })
            })
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CapyError::Ledger(e.to_string()))?);
        }
        Ok(out)
    }

    pub fn is_subscription_exhausted(&self, subscription_id: &str) -> bool {
        let conn = self.conn.lock().unwrap();
        let now = Utc::now().to_rfc3339();
        let mut stmt = match conn.prepare(
            "SELECT confidence, reset_at FROM quota_buckets WHERE subscription_id = ?1",
        ) {
            Ok(s) => s,
            Err(_) => return false,
        };
        let rows = stmt.query_map(params![subscription_id], |row| {
            let conf: String = row.get(0)?;
            let reset: Option<String> = row.get(1)?;
            Ok((conf, reset))
        });
        if let Ok(iter) = rows {
            for r in iter.flatten() {
                if r.0.contains("exhausted") {
                    if let Some(reset_str) = r.1 {
                        if reset_str > now {
                            return true;
                        }
                    } else {
                        return true;
                    }
                }
            }
        }
        false
    }

    pub fn spend_today_usd(&self, subscription_id: &str) -> CapyResult<f64> {
        let start_of_day = Utc::now().date_naive().and_hms_opt(0, 0, 0).unwrap();
        let cutoff = DateTime::<Utc>::from_naive_utc_and_offset(start_of_day, Utc).to_rfc3339();
        let conn = self.conn.lock().unwrap();
        let val: f64 = conn
            .query_row(
                "SELECT COALESCE(SUM(cost_usd), 0.0) FROM usage_events WHERE subscription_id = ?1 AND ts >= ?2",
                params![subscription_id, cutoff],
                |row| row.get(0),
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(val)
    }

    pub fn spend_month_usd(&self, subscription_id: &str) -> CapyResult<f64> {
        let now = Utc::now();
        let cutoff = format!("{:04}-{:02}-01T00:00:00+00:00", now.format("%Y"), now.format("%m"));
        let conn = self.conn.lock().unwrap();
        let val: f64 = conn
            .query_row(
                "SELECT COALESCE(SUM(cost_usd), 0.0) FROM usage_events WHERE subscription_id = ?1 AND ts >= ?2",
                params![subscription_id, cutoff],
                |row| row.get(0),
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(val)
    }

    pub fn usage_summary(&self, days: Option<i64>) -> CapyResult<Vec<UsageSummaryRow>> {
        let conn = self.conn.lock().unwrap();
        let cutoff = days.map(|d| (Utc::now() - chrono::Duration::days(d)).to_rfc3339());
        let sql = if cutoff.is_some() {
            r#"
            SELECT provider_id, account_id, subscription_id, model_id,
                   COUNT(*), SUM(input_tokens), SUM(output_tokens), SUM(cache_read_tokens),
                   SUM(cost_usd), MAX(confidence)
            FROM usage_events
            WHERE ts >= ?1
            GROUP BY provider_id, account_id, subscription_id, model_id
            ORDER BY SUM(cost_usd) DESC, COUNT(*) DESC
            "#
        } else {
            r#"
            SELECT provider_id, account_id, subscription_id, model_id,
                   COUNT(*), SUM(input_tokens), SUM(output_tokens), SUM(cache_read_tokens),
                   SUM(cost_usd), MAX(confidence)
            FROM usage_events
            GROUP BY provider_id, account_id, subscription_id, model_id
            ORDER BY SUM(cost_usd) DESC, COUNT(*) DESC
            "#
        };
        let mut stmt = conn.prepare(sql).map_err(|e| CapyError::Ledger(e.to_string()))?;
        let map_row = |row: &rusqlite::Row<'_>| {
            Ok(UsageSummaryRow {
                provider_id: row.get(0)?,
                account_id: row.get(1)?,
                subscription_id: row.get(2)?,
                model_id: row.get(3)?,
                requests: row.get::<_, i64>(4)? as u64,
                input_tokens: row.get::<_, i64>(5)? as u64,
                output_tokens: row.get::<_, i64>(6)? as u64,
                cache_read_tokens: row.get::<_, i64>(7)? as u64,
                cost_usd: row.get(8)?,
                confidence: row.get(9)?,
            })
        };
        let mut out = Vec::new();
        if let Some(c) = cutoff {
            let rows = stmt
                .query_map(params![c], map_row)
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            for r in rows {
                out.push(r.map_err(|e| CapyError::Ledger(e.to_string()))?);
            }
        } else {
            let rows = stmt
                .query_map([], map_row)
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            for r in rows {
                out.push(r.map_err(|e| CapyError::Ledger(e.to_string()))?);
            }
        }
        Ok(out)
    }

    pub fn token_spend_today_usd(&self, token_id: &str) -> CapyResult<f64> {
        let start_of_day = Utc::now().date_naive().and_hms_opt(0, 0, 0).unwrap();
        let cutoff = DateTime::<Utc>::from_naive_utc_and_offset(start_of_day, Utc).to_rfc3339();
        let conn = self.conn.lock().unwrap();
        let val: f64 = conn
            .query_row(
                "SELECT COALESCE(SUM(cost_usd), 0.0) FROM usage_events WHERE token_id = ?1 AND ts >= ?2",
                params![token_id, cutoff],
                |row| row.get(0),
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(val)
    }

    pub fn insert_token(&self, record: &TokenRecord) -> CapyResult<()> {
        let conn = self.conn.lock().unwrap();
        let kind = serde_json::to_string(&record.kind).map_err(|e| CapyError::Ledger(e.to_string()))?;
        let allowed = serde_json::to_string(&record.allowed_models)
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        conn.execute(
            r#"
            INSERT INTO virtual_tokens
              (id, label, kind, token_hash, prefix_hint, route_override, daily_budget_usd, allowed_models_json, rpm_limit, allow_agents, revoked, created_at, expires_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
            "#,
            params![
                record.id,
                record.label,
                kind,
                record.token_hash,
                record.prefix_hint,
                record.route_override,
                record.daily_budget_usd,
                allowed,
                record.rpm_limit.map(|v| v as i64),
                record.allow_agents as i32,
                record.revoked as i32,
                record.created_at.to_rfc3339(),
                record.expires_at.map(|d| d.to_rfc3339()),
            ],
        )
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(())
    }

    pub fn find_token_by_hash(&self, token_hash: &str) -> CapyResult<Option<TokenRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            r#"
            SELECT id, label, kind, token_hash, prefix_hint, route_override, daily_budget_usd,
                   allowed_models_json, rpm_limit, allow_agents, revoked, created_at, expires_at
            FROM virtual_tokens WHERE token_hash = ?1
            "#,
            params![token_hash],
            |row| Ok(map_token_row(row)),
        )
        .optional()
        .map_err(|e| CapyError::Ledger(e.to_string()))?
        .transpose()
        .map_err(|e| CapyError::Ledger(e.to_string()))
    }

    pub fn list_tokens(&self) -> CapyResult<Vec<TokenRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare(
                r#"
                SELECT id, label, kind, token_hash, prefix_hint, route_override, daily_budget_usd,
                       allowed_models_json, rpm_limit, allow_agents, revoked, created_at, expires_at
                FROM virtual_tokens ORDER BY created_at DESC
                "#,
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let rows = stmt
            .query_map([], |row| Ok(map_token_row(row)))
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CapyError::Ledger(e.to_string()))?.map_err(|e| CapyError::Ledger(e.to_string()))?);
        }
        Ok(out)
    }

    pub fn revoke_token(&self, id_or_prefix: &str) -> CapyResult<bool> {
        let conn = self.conn.lock().unwrap();
        let changed = conn
            .execute(
                "UPDATE virtual_tokens SET revoked = 1 WHERE id = ?1 OR prefix_hint = ?1 OR label = ?1",
                params![id_or_prefix],
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(changed > 0)
    }

    /// L1/L2/L3 rolling-window quota calibration:
    /// - Recovers L3 `Exhausted` buckets whose `reset_at` has passed
    /// - Aggregates `usage_events` over `[now - window_secs, now]` for `RollingWindow` / `FixedCycle`
    /// - Preserves `L1 Exact` readings when still within the active reset window
    pub fn calibrate_quota_buckets(&self) -> CapyResult<Vec<QuotaBucket>> {
        let mut buckets = self.list_quota_buckets()?;
        let now = Utc::now();
        let conn = self.conn.lock().unwrap();

        for b in &mut buckets {
            // Auto-recover expired L3 exhaustion locks.
            if b.confidence == QuotaConfidence::Exhausted {
                if let Some(reset_at) = b.reset_at {
                    if now >= reset_at {
                        b.confidence = QuotaConfidence::Estimated;
                        b.reset_at = None;
                    } else {
                        continue;
                    }
                } else {
                    continue;
                }
            }

            let cutoff = match b.kind {
                QuotaBucketKind::RollingWindow { window_secs } => {
                    Some((now - chrono::Duration::seconds(window_secs as i64)).to_rfc3339())
                }
                QuotaBucketKind::FixedCycle { cycle_secs } => {
                    Some((now - chrono::Duration::seconds(cycle_secs as i64)).to_rfc3339())
                }
                QuotaBucketKind::Balance => None,
                QuotaBucketKind::Unlimited => continue,
            };

            let metric_sql = match b.unit {
                QuotaUnit::Usd => "COALESCE(SUM(cost_usd), 0.0)",
                QuotaUnit::Tokens => "COALESCE(SUM(input_tokens + output_tokens), 0.0)",
                QuotaUnit::Requests => "COALESCE(COUNT(*), 0.0)",
            };

            let used: f64 = if let Some(c) = cutoff {
                let sql = format!(
                    "SELECT {metric_sql} FROM usage_events WHERE subscription_id = ?1 AND ts >= ?2"
                );
                conn.query_row(&sql, params![b.subscription_id, c], |r| r.get(0))
                    .unwrap_or(0.0)
            } else {
                let sql = format!(
                    "SELECT {metric_sql} FROM usage_events WHERE subscription_id = ?1"
                );
                conn.query_row(&sql, params![b.subscription_id], |r| r.get(0))
                    .unwrap_or(0.0)
            };

            b.used = used;
            if b.confidence != QuotaConfidence::Exact {
                if let Some(limit) = b.limit {
                    b.remaining = Some((limit - used).max(0.0));
                }
            }
            b.updated_at = now;

            let conf_json = serde_json::to_string(&b.confidence).unwrap_or_else(|_| "\"estimated\"".to_owned());
            let _ = conn.execute(
                "UPDATE quota_buckets SET used_val = ?1, remaining_val = ?2, confidence = ?3, reset_at = ?4, updated_at = ?5 WHERE id = ?6",
                params![
                    b.used,
                    b.remaining,
                    conf_json,
                    b.reset_at.map(|d| d.to_rfc3339()),
                    now.to_rfc3339(),
                    b.id,
                ],
            );
        }
        Ok(buckets)
    }

    pub fn upsert_agent_session(&self, rec: &AgentSessionRecord) -> CapyResult<()> {
        let status = serde_json::to_string(&rec.status).unwrap_or_else(|_| "\"active\"".to_owned());
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            INSERT INTO agent_sessions (session_id, agent_id, native_session_id, cwd, status, created_at, updated_at)
            VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)
            ON CONFLICT(session_id) DO UPDATE SET
              native_session_id = excluded.native_session_id,
              cwd = excluded.cwd,
              status = excluded.status,
              updated_at = excluded.updated_at
            "#,
            params![
                rec.session_id,
                rec.agent_id,
                rec.native_session_id,
                rec.cwd,
                status,
                rec.created_at.to_rfc3339(),
                rec.updated_at.to_rfc3339(),
            ],
        )
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(())
    }

    pub fn get_agent_session(&self, session_id: &str) -> CapyResult<Option<AgentSessionRecord>> {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT session_id, agent_id, native_session_id, cwd, status, created_at, updated_at FROM agent_sessions WHERE session_id = ?1",
            params![session_id],
            map_agent_session_row,
        )
        .optional()
        .map_err(|e| CapyError::Ledger(e.to_string()))
    }

    pub fn list_agent_sessions(&self) -> CapyResult<Vec<AgentSessionRecord>> {
        let conn = self.conn.lock().unwrap();
        let mut stmt = conn
            .prepare("SELECT session_id, agent_id, native_session_id, cwd, status, created_at, updated_at FROM agent_sessions ORDER BY updated_at DESC")
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let rows = stmt
            .query_map([], map_agent_session_row)
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        let mut out = Vec::new();
        for r in rows {
            out.push(r.map_err(|e| CapyError::Ledger(e.to_string()))?);
        }
        Ok(out)
    }

    pub fn update_agent_session_status(
        &self,
        session_id: &str,
        status: AgentSessionStatus,
    ) -> CapyResult<()> {
        let status_json = serde_json::to_string(&status).unwrap_or_else(|_| "\"closed\"".to_owned());
        let conn = self.conn.lock().unwrap();
        conn.execute(
            "UPDATE agent_sessions SET status = ?1, updated_at = ?2 WHERE session_id = ?3",
            params![status_json, Utc::now().to_rfc3339(), session_id],
        )
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(())
    }

    pub fn get_monitor_offset(&self, log_path: &str) -> u64 {
        let conn = self.conn.lock().unwrap();
        conn.query_row(
            "SELECT byte_offset FROM monitor_offsets WHERE log_path = ?1",
            params![log_path],
            |r| r.get::<_, i64>(0),
        )
        .ok()
        .map(|v| v.max(0) as u64)
        .unwrap_or(0)
    }

    pub fn set_monitor_offset(&self, log_path: &str, offset: u64) -> CapyResult<()> {
        let conn = self.conn.lock().unwrap();
        conn.execute(
            r#"
            INSERT INTO monitor_offsets (log_path, byte_offset, updated_at)
            VALUES (?1, ?2, ?3)
            ON CONFLICT(log_path) DO UPDATE SET
              byte_offset = excluded.byte_offset,
              updated_at = excluded.updated_at
            "#,
            params![log_path, offset as i64, Utc::now().to_rfc3339()],
        )
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(())
    }

    pub fn audit_count(&self, kind: &str) -> CapyResult<u64> {
        let conn = self.conn.lock().unwrap();
        let count: i64 = conn
            .query_row(
                "SELECT COUNT(*) FROM audit_logs WHERE kind = ?1",
                params![kind],
                |row| row.get(0),
            )
            .map_err(|e| CapyError::Ledger(e.to_string()))?;
        Ok(count as u64)
    }
}

fn map_agent_session_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<AgentSessionRecord> {
    let status_json: String = row.get(4)?;
    let created_str: String = row.get(5)?;
    let updated_str: String = row.get(6)?;
    Ok(AgentSessionRecord {
        session_id: row.get(0)?,
        agent_id: row.get(1)?,
        native_session_id: row.get(2)?,
        cwd: row.get(3)?,
        status: serde_json::from_str(&status_json).unwrap_or(AgentSessionStatus::Active),
        created_at: DateTime::parse_from_rfc3339(&created_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        updated_at: DateTime::parse_from_rfc3339(&updated_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
    })
}

fn map_token_row(row: &rusqlite::Row<'_>) -> rusqlite::Result<TokenRecord> {
    let kind_json: String = row.get(2)?;
    let allowed_json: String = row.get(7)?;
    let rpm_i: Option<i64> = row.get(8)?;
    let allow_agents_i: i32 = row.get(9)?;
    let revoked_i: i32 = row.get(10)?;
    let created_str: String = row.get(11)?;
    let expires_str: Option<String> = row.get(12)?;
    Ok(TokenRecord {
        id: row.get(0)?,
        label: row.get(1)?,
        kind: serde_json::from_str(&kind_json).unwrap_or(TokenKind::Local),
        token_hash: row.get(3)?,
        prefix_hint: row.get(4)?,
        route_override: row.get(5)?,
        daily_budget_usd: row.get(6)?,
        allowed_models: serde_json::from_str(&allowed_json).unwrap_or_default(),
        rpm_limit: rpm_i.map(|v| v.max(0) as u32),
        allow_agents: allow_agents_i != 0,
        revoked: revoked_i != 0,
        created_at: DateTime::parse_from_rfc3339(&created_str)
            .map(|d| d.with_timezone(&Utc))
            .unwrap_or_else(|_| Utc::now()),
        expires_at: expires_str
            .and_then(|s| DateTime::parse_from_rfc3339(&s).ok().map(|d| d.with_timezone(&Utc))),
    })
}

async fn run_batch_writer(
    conn: Arc<Mutex<Connection>>,
    mut rx: mpsc::Receiver<LedgerEvent>,
    flush_interval: Duration,
    batch_size: usize,
) {
    let mut buf = Vec::with_capacity(batch_size);
    let mut ticker = tokio::time::interval(flush_interval);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            maybe_ev = rx.recv() => {
                match maybe_ev {
                    Some(ev) => {
                        buf.push(ev);
                        if buf.len() >= batch_size {
                            if let Err(e) = flush_batch(&conn, &buf) {
                                tracing::error!("ledger batch flush failed: {e}");
                            }
                            buf.clear();
                        }
                    }
                    None => {
                        if !buf.is_empty() {
                            let _ = flush_batch(&conn, &buf);
                        }
                        break;
                    }
                }
            }
            _ = ticker.tick() => {
                if !buf.is_empty() {
                    if let Err(e) = flush_batch(&conn, &buf) {
                        tracing::error!("ledger periodic flush failed: {e}");
                    }
                    buf.clear();
                }
            }
        }
    }
}

fn flush_batch(conn: &Arc<Mutex<Connection>>, events: &[LedgerEvent]) -> CapyResult<()> {
    let mut guard = conn.lock().unwrap();
    let tx = guard
        .transaction()
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
    for ev in events {
        match ev {
            LedgerEvent::Usage(u) => {
                tx.execute(
                    r#"
                    INSERT INTO usage_events (
                        request_id, ts, provider_id, account_id, subscription_id, model_id,
                        protocol_in, protocol_out, status_code, input_tokens, output_tokens,
                        cache_read_tokens, cache_write_tokens, reasoning_tokens, cost_usd,
                        latency_ms, ttft_ms, token_id, degraded_reason, confidence
                    ) VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13, ?14, ?15, ?16, ?17, ?18, ?19, ?20)
                    "#,
                    params![
                        u.request_id,
                        u.ts.to_rfc3339(),
                        u.provider_id,
                        u.account_id,
                        u.subscription_id,
                        u.model_id,
                        u.protocol_in,
                        u.protocol_out,
                        u.status_code as i32,
                        u.input_tokens as i64,
                        u.output_tokens as i64,
                        u.cache_read_tokens as i64,
                        u.cache_write_tokens as i64,
                        u.reasoning_tokens as i64,
                        u.cost_usd,
                        u.latency_ms as i64,
                        u.ttft_ms.map(|v| v as i64),
                        u.token_id,
                        u.degraded_reason,
                        u.confidence.label(),
                    ],
                )
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            }
            LedgerEvent::Audit(a) => {
                tx.execute(
                    "INSERT INTO audit_logs (ts, request_id, kind, subject, detail) VALUES (?1, ?2, ?3, ?4, ?5)",
                    params![a.ts.to_rfc3339(), a.request_id, a.kind, a.subject, a.detail],
                )
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            }
            LedgerEvent::QuotaExhausted {
                subscription_id,
                reset_at,
                at,
            } => {
                let conf = serde_json::to_string(&QuotaConfidence::Exhausted).unwrap();
                tx.execute(
                    r#"
                    UPDATE quota_buckets
                    SET remaining_val = 0.0, confidence = ?1, reset_at = ?2, updated_at = ?3
                    WHERE subscription_id = ?4
                    "#,
                    params![
                        conf,
                        reset_at.map(|d| d.to_rfc3339()),
                        at.to_rfc3339(),
                        subscription_id,
                    ],
                )
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            }
            LedgerEvent::QuotaExactRemaining {
                subscription_id,
                remaining,
                limit,
                reset_at,
                at,
            } => {
                let conf = serde_json::to_string(&QuotaConfidence::Exact).unwrap();
                tx.execute(
                    r#"
                    UPDATE quota_buckets
                    SET remaining_val = ?1, limit_val = COALESCE(?2, limit_val),
                        confidence = ?3, reset_at = COALESCE(?4, reset_at), updated_at = ?5
                    WHERE subscription_id = ?6
                    "#,
                    params![
                        remaining,
                        limit,
                        conf,
                        reset_at.map(|d| d.to_rfc3339()),
                        at.to_rfc3339(),
                        subscription_id,
                    ],
                )
                .map_err(|e| CapyError::Ledger(e.to_string()))?;
            }
        }
    }
    tx.commit()
        .map_err(|e| CapyError::Ledger(e.to_string()))?;
    Ok(())
}
