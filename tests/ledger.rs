//! Ledger schema and transition tests: no broker, no engine.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Barrier};
use std::time::{SystemTime, UNIX_EPOCH};

use serde_json::{json, Value};

use pi_mqtt_bridge::ledger::{
    day_key, job_of, message_meta, pid_of, FinishOptions, Ledger, TERMINAL,
};

const UUID4: &str = "3f8b6d2a-9c4e-4b1a-8f2d-1e2c3b4a5d6e";
const UUID4_B: &str = "0b9f7c2d-1a3e-4f5b-8c6d-2e4a6b8c0d1e";

struct TempRoot(PathBuf);

impl TempRoot {
    fn new(tag: &str) -> Self {
        let nanos = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|duration| duration.as_nanos())
            .unwrap_or(0);
        let path = std::env::temp_dir().join(format!(
            "pi-ledger-test-{}-{tag}-{nanos}",
            std::process::id()
        ));
        std::fs::create_dir_all(&path).expect("create temp root");
        Self(path)
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempRoot {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn job_doc(job_id: &str, cap: f64) -> Value {
    json!({
        "v": 1,
        "job_id": job_id,
        "project": "proj",
        "task": "do the thing",
        "tools": "read,bash",
        "timeout_s": 30,
        "max_cost_usd": cap,
        "task_path": "",
    })
}

fn finish_options(reason: Option<&str>, receipt: &str, message: &str) -> FinishOptions {
    FinishOptions {
        reason: reason.map(str::to_string),
        receipt: receipt.to_string(),
        message: message.to_string(),
        ..FinishOptions::default()
    }
}

#[test]
fn insert_or_ignore_dedupes_the_job_id() {
    let ledger = Ledger::open_in_memory().unwrap();
    let document = job_doc(UUID4, 1.0);
    assert!(ledger
        .insert_queued(UUID4, &document, "/work/proj", Some(10.0))
        .unwrap());
    assert!(!ledger
        .insert_queued(
            UUID4,
            &json!({"v": 1, "job_id": UUID4}),
            "/other",
            Some(11.0)
        )
        .unwrap());

    let row = ledger.get(UUID4).unwrap().expect("row exists");
    assert_eq!(row.state, "queued");
    assert_eq!(row.attempts, 0);
    assert_eq!(row.created_at, 10.0);
    assert_eq!(row.workdir.as_deref(), Some("/work/proj"));
    assert_eq!(job_of(&row), Some(document));
}

#[test]
fn claim_only_from_queued_and_increments_attempts() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", Some(10.0))
        .unwrap();

    let claimed = ledger
        .claim(UUID4, 120.0, Some(10.0), Some((1.0, day_key(10.0))))
        .unwrap()
        .expect("first claim succeeds");
    assert_eq!(claimed.state, "running");
    assert_eq!(claimed.attempts, 1);
    assert_eq!(claimed.claimed_at, Some(10.0));
    assert_eq!(claimed.lease_expires_at, Some(120.0));
    assert!(claimed.receipt.is_none());

    // A second claim of a running row loses.
    assert!(ledger
        .claim(UUID4, 130.0, Some(11.0), None)
        .unwrap()
        .is_none());
    assert_eq!(ledger.get(UUID4).unwrap().unwrap().attempts, 1);
}

#[test]
fn finish_clears_the_lease_and_stores_the_receipt() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", Some(10.0))
        .unwrap();
    ledger.claim(UUID4, 120.0, Some(10.0), None).unwrap();

    let mut options = finish_options(Some("pi_exit"), "{\"state\":\"error\"}", "failed");
    options.exit_code = Some(3);
    options.verdict = Some(2);
    options.cost_usd = Some(0.25);
    options.tokens_in = Some(11);
    options.tokens_out = Some(7);
    options.now = Some(20.0);
    ledger.finish(UUID4, "error", options).unwrap();

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "error");
    assert_eq!(row.reason.as_deref(), Some("pi_exit"));
    assert_eq!(row.receipt.as_deref(), Some("{\"state\":\"error\"}"));
    assert_eq!(row.message.as_deref(), Some("failed"));
    assert_eq!(row.finished_at, Some(20.0));
    assert_eq!(row.exit_code, Some(3));
    assert_eq!(row.verdict, Some(2));
    assert_eq!(row.cost_usd, Some(0.25));
    assert_eq!(row.tokens_in, Some(11));
    assert_eq!(row.tokens_out, Some(7));
    assert!(row.lease_expires_at.is_none());
}

#[test]
fn finish_rejects_an_unknown_state() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", None)
        .unwrap();
    let error = ledger
        .finish(UUID4, "claimed", finish_options(None, "receipt", "message"))
        .unwrap_err();
    assert!(error.to_string().contains("unknown job state"));
}

#[test]
fn requeue_only_running_to_queued_and_keeps_attempts() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", Some(1.0))
        .unwrap();
    ledger.claim(UUID4, 100.0, Some(1.0), None).unwrap();
    ledger.requeue(UUID4).unwrap();
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(row.state, "queued");
    assert_eq!(row.attempts, 1);
    assert!(row.claimed_at.is_none());
    assert!(row.lease_expires_at.is_none());

    // requeue is a no-op unless the row is running.
    ledger.requeue(UUID4).unwrap();
    assert_eq!(ledger.get(UUID4).unwrap().unwrap().state, "queued");

    let claimed = ledger
        .claim(UUID4, 200.0, Some(2.0), None)
        .unwrap()
        .unwrap();
    assert_eq!(claimed.attempts, 2);
}

#[test]
fn reserve_refuses_over_budget_and_tolerates_rounding() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    let (admitted, remaining) = ledger.reserve(0.75, 1.0, now).unwrap();
    assert!(admitted);
    assert!((remaining - 1.0).abs() < 1e-12);

    let (admitted, remaining) = ledger.reserve(0.75, 1.0, now).unwrap();
    assert!(!admitted);
    assert!((remaining - 0.25).abs() < 1e-9, "remaining was {remaining}");

    // The +1e-9 tolerance means a hair over the remaining budget is admitted.
    let tolerant = Ledger::open_in_memory().unwrap();
    assert!(tolerant.reserve(0.5, 1.0, now).unwrap().0);
    assert!(tolerant.reserve(0.5 + 5e-10, 1.0, now).unwrap().0);
}

#[test]
fn concurrent_reserves_against_each_other_admit_only_one() {
    let root = TempRoot::new("concurrent-reserve");
    let path = root.path().join("ledger.db");
    Ledger::open(&path).unwrap();

    let barrier = Arc::new(Barrier::new(2));
    let mut handles = Vec::new();
    for _ in 0..2 {
        let path = path.clone();
        let barrier = Arc::clone(&barrier);
        handles.push(std::thread::spawn(move || {
            let ledger = Ledger::open(&path).unwrap();
            barrier.wait();
            ledger.reserve(0.75, 1.0, Some(1_700_000_000.0)).unwrap().0
        }));
    }
    let admitted = handles
        .into_iter()
        .map(|handle| handle.join().unwrap())
        .filter(|admitted| *admitted)
        .count();
    assert_eq!(admitted, 1);

    let ledger = Ledger::open(&path).unwrap();
    let spend = ledger.spend_today(Some(1_700_000_000.0)).unwrap();
    assert!((spend.reserved_usd - 0.75).abs() < 1e-12);
}

#[test]
fn settle_releases_the_hold_and_books_actual_cost() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    ledger.reserve(0.5, 10.0, now).unwrap();
    ledger.settle(0.5, 0.7, now).unwrap();
    let spend = ledger.spend_today(now).unwrap();
    assert!((spend.spent_usd - 0.7).abs() < 1e-12);
    assert!(spend.reserved_usd.abs() < 1e-12);
}

#[test]
fn release_does_not_book_spend() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    ledger.reserve(0.5, 10.0, now).unwrap();
    ledger.release(0.5, now).unwrap();
    let spend = ledger.spend_today(now).unwrap();
    assert!(spend.spent_usd.abs() < 1e-12);
    assert!(spend.reserved_usd.abs() < 1e-12);
}

#[test]
fn release_job_releases_exactly_once() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 0.5), "/work", now)
        .unwrap();
    ledger.reserve(0.5, 10.0, now).unwrap();
    ledger
        .claim(UUID4, 100.0, now, Some((0.5, day_key(now_ts))))
        .unwrap();

    assert!((ledger.release_job(UUID4, now, 0.5).unwrap() - 0.5).abs() < 1e-12);
    // The explicit zero marker wins over the fallback hold: no second release.
    assert_eq!(ledger.release_job(UUID4, now, 0.5).unwrap(), 0.0);
    let spend = ledger.spend_today(now).unwrap();
    assert!(spend.reserved_usd.abs() < 1e-12);

    let row = ledger.get(UUID4).unwrap().unwrap();
    let meta = message_meta(&row);
    assert_eq!(meta["reserved_usd"], json!(0.0));
    assert_eq!(meta["reservation_day"], json!(day_key(now_ts)));
}

#[test]
fn settle_job_releases_the_hold_and_books_actual() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 0.5), "/work", now)
        .unwrap();
    ledger.reserve(0.5, 10.0, now).unwrap();
    ledger
        .claim(UUID4, 100.0, now, Some((0.5, day_key(now_ts))))
        .unwrap();

    ledger.settle_job(UUID4, 0.5, 0.7, now).unwrap();
    let spend = ledger.spend_today(now).unwrap();
    assert!((spend.spent_usd - 0.7).abs() < 1e-12);
    assert!(spend.reserved_usd.abs() < 1e-12);
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(message_meta(&row)["reserved_usd"], json!(0.0));
}

#[test]
fn reconcile_reservations_rebuilds_from_running_rows() {
    let ledger = Ledger::open_in_memory().unwrap();
    let now_ts = 1_700_000_000.0;
    let now = Some(now_ts);
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 2.0), "/work", now)
        .unwrap();
    // Claim without a reservation: reconcile must infer the cap and persist it.
    ledger.claim(UUID4, 100.0, now, None).unwrap();

    // An ownerless hold from a crash between reserve and claim is discarded.
    ledger.reserve(5.0, 20.0, now).unwrap();
    ledger.reconcile_reservations(now).unwrap();

    let spend = ledger.spend_today(now).unwrap();
    assert!((spend.reserved_usd - 2.0).abs() < 1e-12);
    let row = ledger.get(UUID4).unwrap().unwrap();
    let meta = message_meta(&row);
    assert_eq!(meta["reserved_usd"], json!(2.0));
    assert_eq!(meta["reservation_day"], json!(day_key(now_ts)));
}

#[test]
fn running_expired_respects_the_lease() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", Some(10.0))
        .unwrap();
    ledger.claim(UUID4, 100.0, Some(10.0), None).unwrap();
    assert!(ledger.running_expired(Some(99.0)).unwrap().is_empty());
    assert_eq!(ledger.running_expired(Some(100.0)).unwrap().len(), 1);
    assert_eq!(ledger.running_expired(Some(101.0)).unwrap().len(), 1);
}

#[test]
fn sync_is_a_noop_for_memory_and_flushes_a_file_ledger() {
    let memory = Ledger::open_in_memory().unwrap();
    memory.sync().unwrap();

    let root = TempRoot::new("sync");
    let path = root.path().join("ledger.db");
    let ledger = Ledger::open(&path).unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", None)
        .unwrap();
    ledger.sync().unwrap();
    assert!(path.is_file());
}

#[test]
fn message_metadata_job_and_pid_round_trip() {
    let ledger = Ledger::open_in_memory().unwrap();
    let document = job_doc(UUID4, 1.5);
    ledger
        .insert_queued(UUID4, &document, "/work/proj", Some(5.0))
        .unwrap();
    ledger
        .set_process(UUID4, 4321, Some(99), Some(4321))
        .unwrap();

    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(job_of(&row), Some(document));
    assert_eq!(pid_of(&row), 4321);
    let meta = message_meta(&row);
    assert_eq!(meta["pid"], json!(4321));
    assert_eq!(meta["pid_start_time"], json!(99));
    assert_eq!(meta["pgid"], json!(4321));

    ledger.set_pid(UUID4, 1234).unwrap();
    let row = ledger.get(UUID4).unwrap().unwrap();
    assert_eq!(pid_of(&row), 1234);
    assert_eq!(message_meta(&row)["pid_start_time"], json!(99));
}

#[test]
fn rows_in_and_queued_filter_by_state() {
    let ledger = Ledger::open_in_memory().unwrap();
    ledger
        .insert_queued(UUID4, &job_doc(UUID4, 1.0), "/work", Some(1.0))
        .unwrap();
    ledger
        .insert_queued(UUID4_B, &job_doc(UUID4_B, 1.0), "/work", Some(2.0))
        .unwrap();
    ledger.claim(UUID4_B, 100.0, Some(2.0), None).unwrap();

    let queued = ledger.queued().unwrap();
    assert_eq!(queued.len(), 1);
    assert_eq!(queued[0].job_id, UUID4);
    assert_eq!(ledger.rows_in(&["running"]).unwrap()[0].job_id, UUID4_B);
    assert_eq!(ledger.rows_in(&TERMINAL).unwrap().len(), 0);
}

#[test]
fn day_key_is_utc_calendar_day() {
    assert_eq!(day_key(0.0), "1970-01-01");
    assert_eq!(day_key(1_704_067_200.0), "2024-01-01");
    assert_eq!(day_key(1_704_067_199.0), "2023-12-31");
}
