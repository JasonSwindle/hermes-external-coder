//! SQLite ledger for the bridge — the only writer of job state.
//!
//! The schema and transitions are the TypeScript `ledger.ts` ones. Every mutation
//! runs inside `BEGIN IMMEDIATE`, so admission, claim and settlement are serialised
//! even if a second bridge is started by mistake. The `message` column holds the
//! original job document while a row is queued or running; after `finish` it holds
//! the human-readable message.

use std::io;
use std::path::{Path, PathBuf};
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension};
use serde_json::{Map, Value};

pub const STATES: [&str; 5] = ["queued", "running", "ok", "error", "dead"];
pub const TERMINAL: [&str; 3] = ["ok", "error", "dead"];

pub const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS jobs (
  job_id TEXT PRIMARY KEY, state TEXT NOT NULL, attempts INTEGER NOT NULL DEFAULT 0,
  created_at REAL NOT NULL, claimed_at REAL, lease_expires_at REAL, finished_at REAL,
  exit_code INTEGER, verdict INTEGER, cost_usd REAL DEFAULT 0, tokens_in INTEGER DEFAULT 0,
  tokens_out INTEGER DEFAULT 0, reason TEXT, workdir TEXT, message TEXT, receipt TEXT);
CREATE TABLE IF NOT EXISTS spend (day TEXT PRIMARY KEY, spent_usd REAL NOT NULL DEFAULT 0, reserved_usd REAL NOT NULL DEFAULT 0);
";

/// One ledger row.
#[derive(Debug, Clone, PartialEq)]
pub struct JobRow {
    pub job_id: String,
    pub state: String,
    pub attempts: i64,
    pub created_at: f64,
    pub claimed_at: Option<f64>,
    pub lease_expires_at: Option<f64>,
    pub finished_at: Option<f64>,
    pub exit_code: Option<i64>,
    pub verdict: Option<i64>,
    pub cost_usd: Option<f64>,
    pub tokens_in: Option<i64>,
    pub tokens_out: Option<i64>,
    pub reason: Option<String>,
    pub workdir: Option<String>,
    pub message: Option<String>,
    pub receipt: Option<String>,
}

/// Today's budget row.
#[derive(Debug, Clone, PartialEq)]
pub struct SpendRow {
    pub day: String,
    pub spent_usd: f64,
    pub reserved_usd: f64,
}

/// Options for [`Ledger::finish`]. Defaults mirror the TypeScript optional fields.
#[derive(Debug, Clone, Default)]
pub struct FinishOptions {
    pub reason: Option<String>,
    pub receipt: String,
    pub message: String,
    pub exit_code: Option<i64>,
    pub verdict: Option<i64>,
    pub cost_usd: Option<f64>,
    pub tokens_in: Option<i64>,
    pub tokens_out: Option<i64>,
    pub now: Option<f64>,
}

pub struct Ledger {
    path: PathBuf,
    conn: Connection,
}

impl Ledger {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if path != Path::new(":memory:") {
            if let Some(parent) = path.parent() {
                if !parent.as_os_str().is_empty() {
                    let _ = std::fs::create_dir_all(parent);
                }
            }
        }
        let conn = Connection::open(path)?;
        Self::with_connection(path.to_path_buf(), conn)
    }

    pub fn open_in_memory() -> rusqlite::Result<Self> {
        let conn = Connection::open_in_memory()?;
        Self::with_connection(PathBuf::from(":memory:"), conn)
    }

    fn with_connection(path: PathBuf, conn: Connection) -> rusqlite::Result<Self> {
        conn.execute_batch(
            "PRAGMA journal_mode=WAL;\nPRAGMA synchronous=NORMAL;\nPRAGMA busy_timeout=30000;\n",
        )?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self { path, conn })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    fn tx<T, F>(&self, operation: F) -> rusqlite::Result<T>
    where
        F: FnOnce(&Connection) -> rusqlite::Result<T>,
    {
        self.conn.execute_batch("BEGIN IMMEDIATE")?;
        match operation(&self.conn) {
            Ok(value) => match self.conn.execute_batch("COMMIT") {
                Ok(()) => Ok(value),
                Err(error) => {
                    let _ = self.conn.execute_batch("ROLLBACK");
                    Err(error)
                }
            },
            Err(error) => {
                let _ = self.conn.execute_batch("ROLLBACK");
                Err(error)
            }
        }
    }

    // -- lifecycle ---------------------------------------------------------

    /// Flush the database and its WAL to disk.
    ///
    /// `synchronous=NORMAL` is crash-safe but does not fsync on commit, and a QoS 1
    /// acknowledgement must not leave before the job row can survive a power cut.
    /// A missing `-wal` is normal when the transaction wrote nothing.
    pub fn sync(&self) -> io::Result<()> {
        if self.path == Path::new(":memory:") {
            return Ok(());
        }
        for file in [
            &self.path,
            &PathBuf::from(format!("{}-wal", self.path.display())),
        ] {
            if let Ok(handle) = std::fs::File::open(file) {
                let _ = handle.sync_all();
            }
        }
        Ok(())
    }

    /// Async spelling used by the acknowledgement path. The fsync itself is a
    /// blocking syscall; run B may move this to `spawn_blocking` when it owns the
    /// event loop.
    pub async fn sync_async(&self) -> io::Result<()> {
        self.sync()
    }

    // -- rows --------------------------------------------------------------

    pub fn get(&self, job_id: &str) -> rusqlite::Result<Option<JobRow>> {
        self.conn
            .query_row(
                "SELECT * FROM jobs WHERE job_id = ?1",
                params![job_id],
                row_from,
            )
            .optional()
    }

    pub fn rows(&self) -> rusqlite::Result<Vec<JobRow>> {
        let mut statement = self
            .conn
            .prepare("SELECT * FROM jobs ORDER BY created_at")?;
        let rows = statement.query_map([], row_from)?;
        rows.collect()
    }

    /// Rows in any of `states`, ordered by creation time.
    pub fn rows_in<S: AsRef<str>>(&self, states: &[S]) -> rusqlite::Result<Vec<JobRow>> {
        let names = states
            .iter()
            .map(|state| state.as_ref())
            .collect::<Vec<_>>();
        let encoded = serde_json::to_string(&names)
            .map_err(|error| rusqlite::Error::ToSqlConversionFailure(Box::new(error)))?;
        let mut statement = self.conn.prepare(
            "SELECT * FROM jobs \
             WHERE state IN (SELECT value FROM json_each(?1)) ORDER BY created_at",
        )?;
        let rows = statement.query_map(params![encoded], row_from)?;
        rows.collect()
    }

    pub fn receipt_of(&self, job_id: &str) -> rusqlite::Result<Option<String>> {
        let row = self.get(job_id)?;
        Ok(row
            .and_then(|row| row.receipt.clone())
            .filter(|text| !text.is_empty()))
    }

    // -- message metadata --------------------------------------------------

    pub fn message_meta(row: &JobRow) -> Value {
        message_meta(row)
    }

    pub fn job_of(row: &JobRow) -> Option<Value> {
        job_of(row)
    }

    pub fn pid_of(row: &JobRow) -> i64 {
        pid_of(row)
    }

    // -- intake ------------------------------------------------------------

    /// `INSERT OR IGNORE` by job id; true means this call created the row.
    pub fn insert_queued(
        &self,
        job_id: &str,
        job: &Value,
        workdir: &str,
        now: Option<f64>,
    ) -> rusqlite::Result<bool> {
        let ts = now_or_clock(now);
        let mut meta = Map::new();
        meta.insert("job".to_string(), job.clone());
        let message = Value::Object(meta).to_string();
        self.tx(|db| {
            let changed = db.execute(
                "INSERT OR IGNORE INTO jobs (job_id, state, attempts, created_at, message, workdir) \
                 VALUES (?1, 'queued', 0, ?2, ?3, ?4)",
                params![job_id, ts, message, workdir],
            )?;
            Ok(changed == 1)
        })
    }

    // -- spend -------------------------------------------------------------

    fn spend_row(db: &Connection, day: &str) -> rusqlite::Result<SpendRow> {
        db.execute(
            "INSERT OR IGNORE INTO spend (day, spent_usd, reserved_usd) VALUES (?1, 0, 0)",
            params![day],
        )?;
        db.query_row(
            "SELECT day, spent_usd, reserved_usd FROM spend WHERE day = ?1",
            params![day],
            |row| {
                Ok(SpendRow {
                    day: row.get(0)?,
                    spent_usd: row.get(1)?,
                    reserved_usd: row.get(2)?,
                })
            },
        )
    }

    pub fn remaining(&self, budget: f64, now: Option<f64>) -> rusqlite::Result<f64> {
        let day = day_key(now_or_clock(now));
        let row = self
            .conn
            .query_row(
                "SELECT day, spent_usd, reserved_usd FROM spend WHERE day = ?1",
                params![day],
                |row| {
                    Ok(SpendRow {
                        day: row.get(0)?,
                        spent_usd: row.get(1)?,
                        reserved_usd: row.get(2)?,
                    })
                },
            )
            .optional()?;
        let (spent, reserved) = row
            .map(|row| (row.spent_usd, row.reserved_usd))
            .unwrap_or((0.0, 0.0));
        Ok(budget - spent - reserved)
    }

    /// Reserve `cap` against today's budget. Returns `(admitted, remaining_before)`.
    pub fn reserve(
        &self,
        cap: f64,
        budget: f64,
        now: Option<f64>,
    ) -> rusqlite::Result<(bool, f64)> {
        let ts = now_or_clock(now);
        let day = day_key(ts);
        let amount = cap;
        self.tx(|db| {
            let row = Self::spend_row(db, &day)?;
            let remaining = budget - row.spent_usd - row.reserved_usd;
            if amount > remaining + 1e-9 {
                return Ok((false, remaining));
            }
            db.execute(
                "UPDATE spend SET reserved_usd = reserved_usd + ?1 WHERE day = ?2",
                params![amount, day],
            )?;
            Ok((true, remaining))
        })
    }

    /// Release the hold and book the real cost (which may exceed the cap slightly).
    pub fn settle(&self, cap: f64, actual: f64, now: Option<f64>) -> rusqlite::Result<()> {
        let day = day_key(now_or_clock(now));
        let hold = cap.max(0.0);
        let booked = actual.max(0.0);
        self.tx(|db| {
            Self::spend_row(db, &day)?;
            db.execute(
                "UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?1), \
                 spent_usd = spent_usd + ?2 WHERE day = ?3",
                params![hold, booked, day],
            )?;
            Ok(())
        })
    }

    /// Release a hold without booking spend (used when no run happened).
    pub fn release(&self, cap: f64, now: Option<f64>) -> rusqlite::Result<()> {
        let day = day_key(now_or_clock(now));
        self.tx(|db| {
            Self::spend_row(db, &day)?;
            db.execute(
                "UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?1) WHERE day = ?2",
                params![cap.max(0.0), day],
            )?;
            Ok(())
        })
    }

    /// Release the hold recorded on one job row, exactly once.
    ///
    /// An explicit zero marker means the hold was already released and must not be
    /// inferred again by [`Ledger::reconcile_reservations`].
    pub fn release_job(
        &self,
        job_id: &str,
        now: Option<f64>,
        fallback_hold: f64,
    ) -> rusqlite::Result<f64> {
        let ts = now_or_clock(now);
        self.tx(|db| {
            let message: Option<String> = db
                .query_row(
                    "SELECT message FROM jobs WHERE job_id = ?1",
                    params![job_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(message) = message else {
                return Ok(0.0);
            };
            let mut meta = message_meta_of(Some(&message));
            let marked = meta.contains_key("reserved_usd");
            let hold = if marked {
                numeric(meta.get("reserved_usd")).unwrap_or(0.0).max(0.0)
            } else {
                fallback_hold.max(0.0)
            };
            let day = meta
                .get("reservation_day")
                .and_then(Value::as_str)
                .filter(|day| !day.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| day_key(ts));
            if hold > 0.0 {
                Self::spend_row(db, &day)?;
                db.execute(
                    "UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?1) WHERE day = ?2",
                    params![hold, day],
                )?;
            }
            meta.insert("reserved_usd".to_string(), Value::from(0.0));
            meta.insert("reservation_day".to_string(), Value::String(day));
            db.execute(
                "UPDATE jobs SET message = ?1 WHERE job_id = ?2",
                params![Value::Object(meta).to_string(), job_id],
            )?;
            Ok(hold)
        })
    }

    /// Release a job's hold and book its real cost, exactly once.
    pub fn settle_job(
        &self,
        job_id: &str,
        fallback_hold: f64,
        actual: f64,
        now: Option<f64>,
    ) -> rusqlite::Result<()> {
        let ts = now_or_clock(now);
        let booking_day = day_key(ts);
        let booked = actual.max(0.0);
        self.tx(|db| {
            let message: Option<String> = db
                .query_row(
                    "SELECT message FROM jobs WHERE job_id = ?1",
                    params![job_id],
                    |row| row.get(0),
                )
                .optional()?;
            let mut meta = message_meta_of(message.as_deref());
            let marked = meta.contains_key("reserved_usd");
            let hold = if marked {
                numeric(meta.get("reserved_usd")).unwrap_or(0.0).max(0.0)
            } else {
                fallback_hold.max(0.0)
            };
            let hold_day = meta
                .get("reservation_day")
                .and_then(Value::as_str)
                .filter(|day| !day.is_empty())
                .map(str::to_string)
                .unwrap_or_else(|| booking_day.clone());
            if hold > 0.0 {
                Self::spend_row(db, &hold_day)?;
                db.execute(
                    "UPDATE spend SET reserved_usd = MAX(0, reserved_usd - ?1) WHERE day = ?2",
                    params![hold, hold_day],
                )?;
            }
            Self::spend_row(db, &booking_day)?;
            db.execute(
                "UPDATE spend SET spent_usd = spent_usd + ?1 WHERE day = ?2",
                params![booked, booking_day],
            )?;
            if message.is_some() {
                meta.insert("reserved_usd".to_string(), Value::from(0.0));
                meta.insert("reservation_day".to_string(), Value::String(hold_day));
                db.execute(
                    "UPDATE jobs SET message = ?1 WHERE job_id = ?2",
                    params![Value::Object(meta).to_string(), job_id],
                )?;
            }
            Ok(())
        })
    }

    /// Rebuild `reserved_usd` from rows that are actually running.
    ///
    /// A crash between reserve and claim leaves an ownerless hold with no running
    /// row, and a crash before settlement leaves a running row whose hold belongs to
    /// it. Recomputing from the rows repairs both at startup.
    pub fn reconcile_reservations(&self, now: Option<f64>) -> rusqlite::Result<()> {
        let ts = now_or_clock(now);
        self.tx(|db| {
            db.execute("UPDATE spend SET reserved_usd = 0", [])?;
            let mut statement = db.prepare("SELECT * FROM jobs WHERE state = 'running'")?;
            let rows = statement
                .query_map([], row_from)?
                .collect::<rusqlite::Result<Vec<_>>>()?;
            for row in rows {
                let mut meta = message_meta_of(row.message.as_deref());
                let marked = meta.contains_key("reserved_usd");
                let hold = if marked {
                    numeric(meta.get("reserved_usd")).unwrap_or(0.0).max(0.0)
                } else {
                    job_of(&row)
                        .and_then(|job| numeric(job.get("max_cost_usd")))
                        .filter(|cap| cap.is_finite())
                        .map(|cap| cap.max(0.0))
                        .unwrap_or(0.0)
                };
                let day = meta
                    .get("reservation_day")
                    .and_then(Value::as_str)
                    .filter(|day| !day.is_empty())
                    .map(str::to_string)
                    .unwrap_or_else(|| {
                        day_key(row.claimed_at.or(Some(row.created_at)).unwrap_or(ts))
                    });
                if hold > 0.0 {
                    Self::spend_row(db, &day)?;
                    db.execute(
                        "UPDATE spend SET reserved_usd = reserved_usd + ?1 WHERE day = ?2",
                        params![hold, day],
                    )?;
                }
                if !marked {
                    // Persist the inferred owner so a later release subtracts this
                    // row's hold, not whatever happens to be in the counter.
                    meta.insert("reserved_usd".to_string(), Value::from(hold));
                    meta.insert("reservation_day".to_string(), Value::String(day));
                    db.execute(
                        "UPDATE jobs SET message = ?1 WHERE job_id = ?2",
                        params![Value::Object(meta).to_string(), row.job_id],
                    )?;
                }
            }
            Ok(())
        })
    }

    pub fn spend_today(&self, now: Option<f64>) -> rusqlite::Result<SpendRow> {
        let day = day_key(now_or_clock(now));
        let row = self
            .conn
            .query_row(
                "SELECT day, spent_usd, reserved_usd FROM spend WHERE day = ?1",
                params![day],
                |row| {
                    Ok(SpendRow {
                        day: row.get(0)?,
                        spent_usd: row.get(1)?,
                        reserved_usd: row.get(2)?,
                    })
                },
            )
            .optional()?;
        Ok(row.unwrap_or(SpendRow {
            day,
            spent_usd: 0.0,
            reserved_usd: 0.0,
        }))
    }

    // -- job transitions ---------------------------------------------------

    /// queued -> running, attempts += 1, fresh lease. Clears any old receipt.
    pub fn claim(
        &self,
        job_id: &str,
        lease_expires_at: f64,
        now: Option<f64>,
        reservation: Option<(f64, String)>,
    ) -> rusqlite::Result<Option<JobRow>> {
        let ts = now_or_clock(now);
        let claimed = self.tx(|db| {
            let changed = db.execute(
                "UPDATE jobs SET state = 'running', attempts = attempts + 1, claimed_at = ?1, \
                 lease_expires_at = ?2, finished_at = NULL, exit_code = NULL, verdict = NULL, \
                 reason = NULL, receipt = NULL, cost_usd = 0, tokens_in = 0, tokens_out = 0 \
                 WHERE job_id = ?3 AND state = 'queued'",
                params![ts, lease_expires_at, job_id],
            )?;
            if changed != 1 {
                return Ok(false);
            }
            if let Some((hold, day)) = reservation {
                let message: Option<String> = db
                    .query_row(
                        "SELECT message FROM jobs WHERE job_id = ?1",
                        params![job_id],
                        |row| row.get(0),
                    )
                    .optional()?;
                if let Some(message) = message {
                    let mut meta = message_meta_of(Some(&message));
                    meta.insert("reserved_usd".to_string(), Value::from(hold.max(0.0)));
                    meta.insert("reservation_day".to_string(), Value::String(day));
                    db.execute(
                        "UPDATE jobs SET message = ?1 WHERE job_id = ?2",
                        params![Value::Object(meta).to_string(), job_id],
                    )?;
                }
            }
            Ok(true)
        })?;
        if claimed {
            self.get(job_id)
        } else {
            Ok(None)
        }
    }

    /// Record the spawned process pid without claiming identity evidence.
    pub fn set_pid(&self, job_id: &str, pid: i64) -> rusqlite::Result<()> {
        self.update_process(job_id, pid, None, None)
    }

    /// Record the spawned engine with the identity evidence reconcile uses later.
    pub fn set_process(
        &self,
        job_id: &str,
        pid: i64,
        start_time: Option<i64>,
        pgid: Option<i64>,
    ) -> rusqlite::Result<()> {
        self.update_process(job_id, pid, start_time, pgid)
    }

    fn update_process(
        &self,
        job_id: &str,
        pid: i64,
        start_time: Option<i64>,
        pgid: Option<i64>,
    ) -> rusqlite::Result<()> {
        self.tx(|db| {
            let message: Option<String> = db
                .query_row(
                    "SELECT message FROM jobs WHERE job_id = ?1",
                    params![job_id],
                    |row| row.get(0),
                )
                .optional()?;
            let Some(message) = message else {
                return Ok(());
            };
            let mut meta = message_meta_of(Some(&message));
            meta.insert("pid".to_string(), Value::from(pid));
            if let Some(start_time) = start_time {
                meta.insert("pid_start_time".to_string(), Value::from(start_time));
            }
            if let Some(pgid) = pgid {
                meta.insert("pgid".to_string(), Value::from(pgid));
            }
            db.execute(
                "UPDATE jobs SET message = ?1 WHERE job_id = ?2",
                params![Value::Object(meta).to_string(), job_id],
            )?;
            Ok(())
        })
    }

    pub fn progress(
        &self,
        job_id: &str,
        cost_usd: f64,
        tokens_in: i64,
        tokens_out: i64,
    ) -> rusqlite::Result<()> {
        self.tx(|db| {
            db.execute(
                "UPDATE jobs SET cost_usd = ?1, tokens_in = ?2, tokens_out = ?3 WHERE job_id = ?4",
                params![cost_usd.max(0.0), tokens_in, tokens_out, job_id],
            )?;
            Ok(())
        })
    }

    pub fn finish(
        &self,
        job_id: &str,
        state: &str,
        options: FinishOptions,
    ) -> rusqlite::Result<()> {
        if !STATES.contains(&state) {
            return Err(rusqlite::Error::InvalidParameterName(format!(
                "unknown job state {state:?}"
            )));
        }
        let ts = now_or_clock(options.now);
        self.tx(|db| {
            db.execute(
                "UPDATE jobs SET state = ?1, reason = ?2, receipt = ?3, message = ?4, \
                 finished_at = ?5, exit_code = ?6, verdict = ?7, cost_usd = ?8, \
                 tokens_in = ?9, tokens_out = ?10, lease_expires_at = NULL WHERE job_id = ?11",
                params![
                    state,
                    options.reason,
                    options.receipt,
                    options.message,
                    ts,
                    options.exit_code,
                    options.verdict.unwrap_or(0),
                    options.cost_usd.unwrap_or(0.0).max(0.0),
                    options.tokens_in.unwrap_or(0),
                    options.tokens_out.unwrap_or(0),
                    job_id,
                ],
            )?;
            Ok(())
        })
    }

    /// running -> queued. Keeps attempts; `claim()` increments on the retry.
    pub fn requeue(&self, job_id: &str) -> rusqlite::Result<()> {
        self.tx(|db| {
            db.execute(
                "UPDATE jobs SET state = 'queued', claimed_at = NULL, lease_expires_at = NULL, \
                 finished_at = NULL, exit_code = NULL, verdict = NULL, reason = NULL, \
                 receipt = NULL WHERE job_id = ?1 AND state = 'running'",
                params![job_id],
            )?;
            Ok(())
        })
    }

    pub fn running_expired(&self, now: Option<f64>) -> rusqlite::Result<Vec<JobRow>> {
        let ts = now_or_clock(now);
        let mut statement = self.conn.prepare(
            "SELECT * FROM jobs WHERE state = 'running' AND lease_expires_at IS NOT NULL \
             AND lease_expires_at <= ?1 ORDER BY claimed_at",
        )?;
        let rows = statement.query_map(params![ts], row_from)?;
        rows.collect()
    }

    pub fn queued(&self) -> rusqlite::Result<Vec<JobRow>> {
        self.rows_in(&["queued"])
    }
}

fn row_from(row: &rusqlite::Row<'_>) -> rusqlite::Result<JobRow> {
    Ok(JobRow {
        job_id: row.get(0)?,
        state: row.get(1)?,
        attempts: row.get(2)?,
        created_at: row.get(3)?,
        claimed_at: row.get(4)?,
        lease_expires_at: row.get(5)?,
        finished_at: row.get(6)?,
        exit_code: row.get(7)?,
        verdict: row.get(8)?,
        cost_usd: row.get(9)?,
        tokens_in: row.get(10)?,
        tokens_out: row.get(11)?,
        reason: row.get(12)?,
        workdir: row.get(13)?,
        message: row.get(14)?,
        receipt: row.get(15)?,
    })
}

/// UTC calendar day, the spend table's primary key.
pub fn day_key(ts: f64) -> String {
    let seconds = ts.floor() as i64;
    let days = seconds.div_euclid(86_400);
    let (year, month, day) = civil_from_days(days);
    format!("{year:04}-{month:02}-{day:02}")
}

fn civil_from_days(days: i64) -> (i64, i64, i64) {
    // Howard Hinnant's civil-from-days algorithm.
    let z = days + 719_468;
    let era = if z >= 0 { z } else { z - 146_096 } / 146_097;
    let doe = z - era * 146_097;
    let yoe = (doe - doe / 1_460 + doe / 36_524 - doe / 146_096) / 365;
    let year = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let day = doy - (153 * mp + 2) / 5 + 1;
    let month = mp + if mp < 10 { 3 } else { -9 };
    let year = year + i64::from(month <= 2);
    (year, month, day)
}

/// Parse a job row's `message` metadata without trusting its shape.
pub fn message_meta(row: &JobRow) -> Value {
    Value::Object(message_meta_of(row.message.as_deref()))
}

fn message_meta_of(message: Option<&str>) -> Map<String, Value> {
    let parsed = message
        .and_then(|text| serde_json::from_str::<Value>(text).ok())
        .unwrap_or(Value::Null);
    match parsed {
        Value::Object(meta) => meta,
        _ => Map::new(),
    }
}

pub fn job_of(row: &JobRow) -> Option<Value> {
    match message_meta(row).get("job").cloned() {
        Some(job @ Value::Object(_)) => Some(job),
        _ => None,
    }
}

pub fn pid_of(row: &JobRow) -> i64 {
    numeric(message_meta(row).get("pid"))
        .map(|pid| pid.trunc() as i64)
        .unwrap_or(0)
}

fn numeric(value: Option<&Value>) -> Option<f64> {
    match value {
        Some(Value::Number(number)) => number.as_f64(),
        Some(Value::String(text)) => parse_number(text),
        Some(Value::Bool(value)) => Some(if *value { 1.0 } else { 0.0 }),
        _ => None,
    }
}

fn parse_number(raw: &str) -> Option<f64> {
    let text = raw.trim();
    if text.is_empty() {
        return Some(0.0);
    }
    text.parse::<f64>().ok()
}

/// Current wall-clock time as fractional seconds.
pub fn now_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}

fn now_or_clock(now: Option<f64>) -> f64 {
    now.unwrap_or_else(now_seconds)
}
