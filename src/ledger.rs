//! The SQLite ledger: one row per job id, written before the engine starts.
//!
//! The row is the dedupe key. `claim_if_absent` is an `INSERT OR IGNORE`, so a
//! redelivered job loses the race and is answered from its existing receipt
//! instead of spawning a second process.

use std::path::Path;
use std::time::{SystemTime, UNIX_EPOCH};

use rusqlite::{params, Connection, OptionalExtension};

const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS jobs (
  job_id     TEXT PRIMARY KEY,
  state      TEXT NOT NULL,
  reason     TEXT,
  exit_code  INTEGER,
  receipt    TEXT,
  created_at REAL NOT NULL,
  updated_at REAL NOT NULL
);
";

/// One ledger row, enough to answer a redelivery.
#[derive(Debug, Clone, PartialEq)]
pub struct JobRow {
    pub job_id: String,
    pub state: String,
    pub reason: Option<String>,
    pub exit_code: Option<i32>,
    pub receipt: Option<String>,
    pub created_at: f64,
    pub updated_at: f64,
}

pub struct Ledger {
    conn: Connection,
}

impl Ledger {
    pub fn open(path: &Path) -> rusqlite::Result<Self> {
        if let Some(parent) = path.parent() {
            if !parent.as_os_str().is_empty() {
                let _ = std::fs::create_dir_all(parent);
            }
        }
        let conn = Connection::open(path)?;
        Self::with_connection(conn)
    }

    pub fn open_in_memory() -> rusqlite::Result<Self> {
        Self::with_connection(Connection::open_in_memory()?)
    }

    fn with_connection(conn: Connection) -> rusqlite::Result<Self> {
        conn.execute_batch("PRAGMA journal_mode=WAL; PRAGMA busy_timeout=5000;")?;
        conn.execute_batch(SCHEMA)?;
        Ok(Self { conn })
    }

    pub fn get(&self, job_id: &str) -> rusqlite::Result<Option<JobRow>> {
        self.conn
            .query_row(
                "SELECT job_id, state, reason, exit_code, receipt, created_at, updated_at
                 FROM jobs WHERE job_id = ?1",
                params![job_id],
                |row| {
                    Ok(JobRow {
                        job_id: row.get(0)?,
                        state: row.get(1)?,
                        reason: row.get(2)?,
                        exit_code: row.get(3)?,
                        receipt: row.get(4)?,
                        created_at: row.get(5)?,
                        updated_at: row.get(6)?,
                    })
                },
            )
            .optional()
    }

    /// Insert the running row. `false` means this job id already existed.
    pub fn claim_if_absent(&self, job_id: &str, receipt: &str) -> rusqlite::Result<bool> {
        let now = now_seconds();
        let inserted = self.conn.execute(
            "INSERT OR IGNORE INTO jobs
               (job_id, state, reason, exit_code, receipt, created_at, updated_at)
             VALUES (?1, 'running', NULL, NULL, ?2, ?3, ?3)",
            params![job_id, receipt, now],
        )?;
        Ok(inserted == 1)
    }

    /// Record a refusal without disturbing an existing row (including a dead one).
    pub fn record_refusal(
        &self,
        job_id: &str,
        reason: &str,
        receipt: &str,
    ) -> rusqlite::Result<()> {
        let now = now_seconds();
        self.conn.execute(
            "INSERT OR IGNORE INTO jobs
               (job_id, state, reason, exit_code, receipt, created_at, updated_at)
             VALUES (?1, 'error', ?2, 0, ?3, ?4, ?4)",
            params![job_id, reason, receipt, now],
        )?;
        Ok(())
    }

    /// Finish a claimed row. Returns an error if the job id was never claimed.
    pub fn finish(
        &self,
        job_id: &str,
        state: &str,
        reason: Option<&str>,
        exit_code: i32,
        receipt: &str,
    ) -> rusqlite::Result<()> {
        let now = now_seconds();
        let changed = self.conn.execute(
            "UPDATE jobs
                SET state = ?2, reason = ?3, exit_code = ?4, receipt = ?5, updated_at = ?6
              WHERE job_id = ?1",
            params![job_id, state, reason, exit_code, receipt, now],
        )?;
        if changed == 0 {
            return Err(rusqlite::Error::QueryReturnedNoRows);
        }
        Ok(())
    }
}

fn now_seconds() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|duration| duration.as_secs_f64())
        .unwrap_or(0.0)
}
