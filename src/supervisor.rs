//! Process facts, the orphan sweep and signal plumbing.
//!
//! These are the Linux-only pieces of the TypeScript bridge: `/proc/<pid>/stat` is
//! the only source of truth for liveness, process groups and pid identity, and the
//! signal handler has to be installed with the C API because the daemon runs as
//! pid 1 in a container (where Node, and a Rust program, get no shell default
//! disposition for SIGTERM).

use std::collections::BTreeSet;
use std::collections::{HashMap, HashSet, VecDeque};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicI32, Ordering};
use std::sync::{Mutex, OnceLock};

use serde_json::Value;

/// The fields of `/proc/<pid>/stat` the bridge needs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProcStat {
    pub state: char,
    pub ppid: i32,
    pub pgid: i32,
    pub start_time: i64,
}

/// Parse `/proc/<pid>/stat`, fields 3.. after the final `)`.
pub fn stat(pid: i32) -> Option<ProcStat> {
    if pid <= 0 {
        return None;
    }
    let data = std::fs::read_to_string(format!("/proc/{pid}/stat")).ok()?;
    let rparen = data.rfind(')')?;
    if data.len() <= rparen + 2 {
        return None;
    }
    let fields: Vec<&str> = data[rparen + 2..].split_whitespace().collect();
    if fields.len() < 20 {
        return None;
    }
    Some(ProcStat {
        state: fields[0].chars().next()?,
        ppid: fields[1].parse().ok()?,
        pgid: fields[2].parse().ok()?,
        start_time: fields[19].parse().ok()?,
    })
}

/// A zombie is not alive: it has already exited and cannot hold a lease.
pub fn pid_alive(pid: i32) -> bool {
    match stat(pid) {
        Some(stat) => stat.state != 'Z',
        None => false,
    }
}

/// The kernel start time that proves a pid's identity (stat field 22).
pub fn process_start_time(pid: i32) -> Option<i64> {
    stat(pid).map(|stat| stat.start_time)
}

/// A pid's process group, or the pid itself when `/proc` has no answer.
pub fn pgid_of(pid: i32) -> i32 {
    stat(pid).map(|stat| stat.pgid).unwrap_or(pid)
}

fn process_children() -> HashMap<i32, Vec<i32>> {
    let mut children: HashMap<i32, Vec<i32>> = HashMap::new();
    let entries = match std::fs::read_dir("/proc") {
        Ok(entries) => entries,
        Err(_) => return children,
    };
    for entry in entries.flatten() {
        let name = entry.file_name();
        let Some(name) = name.to_str() else { continue };
        if name.is_empty() || !name.bytes().all(|byte| byte.is_ascii_digit()) {
            continue;
        }
        let Ok(pid) = name.parse::<i32>() else {
            continue;
        };
        if let Some(stat) = stat(pid) {
            children.entry(stat.ppid).or_default().push(pid);
        }
    }
    children
}

/// Every process below `root`, breadth-first, excluding `root` itself.
pub fn descendants(root: i32) -> Vec<i32> {
    let children = process_children();
    let mut seen: HashSet<i32> = HashSet::new();
    let mut found: Vec<i32> = Vec::new();
    let mut frontier: VecDeque<i32> = VecDeque::new();
    frontier.push_back(root);
    while let Some(parent) = frontier.pop_front() {
        for kid in children.get(&parent).cloned().unwrap_or_default() {
            if kid == root || !seen.insert(kid) {
                continue;
            }
            found.push(kid);
            frontier.push_back(kid);
        }
    }
    found
}

/// The parent chain of `pid`, stopping at pid 1 or a cycle.
pub fn ancestors(pid: i32) -> Vec<i32> {
    let mut chain: Vec<i32> = Vec::new();
    let mut current = pid;
    for _ in 0..64 {
        let Some(stat) = stat(current) else { break };
        if stat.ppid <= 1 || chain.contains(&stat.ppid) {
            break;
        }
        chain.push(stat.ppid);
        current = stat.ppid;
    }
    chain
}

/// `kill(-pgid, sig)`; a signal to a vanished group is not an error here.
pub fn signal_group(pgid: i32, signal: i32) {
    if pgid > 0 {
        unsafe {
            libc::kill(-pgid, signal);
        }
    }
}

/// `kill(pid, sig)`; a signal to a vanished pid is not an error here.
pub fn signal_pid(pid: i32, signal: i32) {
    if pid > 0 {
        unsafe {
            libc::kill(pid, signal);
        }
    }
}

/// True while any process remains in a process group.
pub fn group_alive(pgid: i32) -> bool {
    if pgid <= 0 {
        return false;
    }
    let result = unsafe { libc::kill(-pgid, 0) };
    if result == 0 {
        return true;
    }
    std::io::Error::last_os_error().raw_os_error() == Some(libc::EPERM)
}

// ---------------------------------------------------------------------------
// Status and run records
// ---------------------------------------------------------------------------

/// Parse a `/proc/<pid>/cmdline` into a NUL-joined string (used by tests too).
pub fn cmdline(pid: i32) -> String {
    std::fs::read(format!("/proc/{pid}/cmdline"))
        .map(|bytes| String::from_utf8_lossy(&bytes).replace('\0', " "))
        .unwrap_or_default()
}

/// The pid pi-run embeds in `pi-<stamp>-<pid>.status.json`.
pub fn status_file_pid(name: &str) -> Option<i32> {
    let trimmed = name.strip_suffix(".status.json")?;
    let tail = trimmed.rsplit('-').next()?;
    let pid = tail.parse::<i32>().ok()?;
    if pid > 0 {
        Some(pid)
    } else {
        None
    }
}

/// The set of status filenames already present before a job started.
pub fn status_file_names(project: &Path) -> BTreeSet<String> {
    let mut names = BTreeSet::new();
    let Ok(entries) = std::fs::read_dir(project.join("logs")) else {
        return names;
    };
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with("pi-") && name.ends_with(".status.json") {
            names.insert(name);
        }
    }
    names
}

/// Read a JSON object, returning `None` for a missing or malformed file.
pub fn read_json(path: &Path) -> Option<Value> {
    let text = std::fs::read_to_string(path).ok()?;
    match serde_json::from_str::<Value>(&text).ok()? {
        value @ Value::Object(_) => Some(value),
        _ => None,
    }
}

/// The newest new status file, optionally restricted to pids the job owns.
pub fn find_status(
    project: &Path,
    before: &BTreeSet<String>,
    known_pids: Option<&HashSet<i32>>,
) -> Option<PathBuf> {
    let folder = project.join("logs");
    let entries = std::fs::read_dir(&folder).ok()?;
    let mut latest: Option<(f64, PathBuf)> = None;
    for entry in entries.flatten() {
        let name = entry.file_name().to_string_lossy().into_owned();
        if before.contains(&name) || !name.starts_with("pi-") || !name.ends_with(".status.json") {
            continue;
        }
        if let Some(known) = known_pids {
            let owned = match status_file_pid(&name) {
                Some(pid) => known.contains(&pid),
                None => false,
            };
            if !owned {
                continue;
            }
        }
        let mtime = entry
            .metadata()
            .ok()
            .and_then(|meta| meta.modified().ok())
            .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
            .map(|duration| duration.as_secs_f64())
            .unwrap_or(0.0);
        let newer = match latest.as_ref() {
            Some((best, _)) => mtime > *best,
            None => true,
        };
        if newer {
            latest = Some((mtime, folder.join(&name)));
        }
    }
    latest.map(|(_, path)| path)
}

/// `_status_cost`: the running cost from a status document.
pub fn status_cost(doc: &Value) -> f64 {
    let usage = doc.get("usage").filter(|value| value.is_object());
    for source in [Some(doc), usage] {
        let Some(source) = source else { continue };
        for key in ["cost_usd", "cost"] {
            if let Some(value) = source
                .get(key)
                .and_then(Value::as_f64)
                .filter(|value| !value.is_nan())
            {
                return value.max(0.0);
            }
        }
    }
    0.0
}

/// `_usage_tokens`: `(input, output)` as truncated integers.
pub fn usage_tokens(doc: &Value) -> (i64, i64) {
    let usage = doc.get("usage").filter(|value| value.is_object());
    let number = |key: &str| -> i64 {
        usage
            .and_then(|usage| usage.get(key))
            .and_then(Value::as_f64)
            .filter(|value| value.is_finite())
            .map(|value| value.trunc() as i64)
            .unwrap_or(0)
    };
    (number("input"), number("output"))
}

/// Remove a per-project lock left behind by a SIGKILLed run.
///
/// The lock records no owner, so age against the job's own limit is the only
/// evidence: a live child is necessarily younger than its deadline plus the margin.
pub fn sweep_stale_lock(project: &Path, timeout_s: u64, stale_lock_s: f64, now: f64) {
    let lock = project.join(".pi-run.lock");
    let Ok(meta) = std::fs::metadata(&lock) else {
        return;
    };
    let mtime = meta
        .modified()
        .ok()
        .and_then(|time| time.duration_since(std::time::UNIX_EPOCH).ok())
        .map(|duration| duration.as_secs_f64());
    let Some(mtime) = mtime else { return };
    let age = now - mtime;
    let limit = stale_lock_s.max(timeout_s as f64 + 120.0);
    if age < limit {
        return;
    }
    let _ = std::fs::remove_dir(&lock);
}

// ---------------------------------------------------------------------------
// Signal plumbing
// ---------------------------------------------------------------------------

type SignalSender = tokio::sync::mpsc::UnboundedSender<i32>;

static SIGNAL_LISTENERS: OnceLock<Mutex<Vec<SignalSender>>> = OnceLock::new();
static SIGNAL_INIT: OnceLock<()> = OnceLock::new();
static SIGNAL_PIPE_WRITE: AtomicI32 = AtomicI32::new(-1);
static SIGNAL_LAST: AtomicI32 = AtomicI32::new(0);

extern "C" fn on_signal(signal: libc::c_int) {
    SIGNAL_LAST.store(signal, Ordering::SeqCst);
    let fd = SIGNAL_PIPE_WRITE.load(Ordering::SeqCst);
    if fd >= 0 {
        let byte = [1u8];
        // `write` is async-signal-safe.
        unsafe {
            libc::write(fd, byte.as_ptr().cast::<libc::c_void>(), 1);
        }
    }
}

/// A receiver for SIGTERM/SIGINT notifications.
pub struct SignalStream {
    pub rx: tokio::sync::mpsc::UnboundedReceiver<i32>,
}

/// Install the process-wide handlers (once) and register another listener.
///
/// The real handler only records the signal and writes one byte to a pipe; the
/// reader thread does the (non-async-signal-safe) fan-out into tokio channels.
#[allow(clippy::fn_to_numeric_cast)]
pub fn install_signals() -> SignalStream {
    let listeners = SIGNAL_LISTENERS.get_or_init(|| Mutex::new(Vec::new()));
    let (tx, rx) = tokio::sync::mpsc::unbounded_channel::<i32>();
    if let Ok(mut list) = listeners.lock() {
        list.push(tx);
    }

    SIGNAL_INIT.get_or_init(|| {
        let mut fds = [0i32; 2];
        let created = unsafe { libc::pipe(fds.as_mut_ptr()) };
        if created != 0 {
            return;
        }
        let (read_fd, write_fd) = (fds[0], fds[1]);
        SIGNAL_PIPE_WRITE.store(write_fd, Ordering::SeqCst);
        let spawned = std::thread::Builder::new()
            .name("pi-signals".to_string())
            .spawn(move || {
                let mut byte = [0u8; 1];
                loop {
                    let count = unsafe {
                        libc::read(read_fd, byte.as_mut_ptr().cast::<libc::c_void>(), 1)
                    };
                    if count <= 0 {
                        break;
                    }
                    let signal = SIGNAL_LAST.swap(0, Ordering::SeqCst);
                    if signal <= 0 {
                        continue;
                    }
                    if let Some(guard) = SIGNAL_LISTENERS
                        .get()
                        .and_then(|list| list.lock().ok())
                    {
                        for sender in guard.iter() {
                            let _ = sender.send(signal);
                        }
                    }
                }
            });
        if spawned.is_err() {
            return;
        }
        let handler: extern "C" fn(libc::c_int) = on_signal;
        unsafe {
            libc::signal(libc::SIGTERM, handler as libc::sighandler_t);
            libc::signal(libc::SIGINT, handler as libc::sighandler_t);
        }
    });

    SignalStream { rx }
}
