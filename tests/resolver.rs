//! Resolver behaviour from inside the shipped image.
//!
//! How to run in the built image:
//!
//! ```text
//! cargo test --release --target x86_64-unknown-linux-musl --test resolver --no-run
//! docker run --rm --entrypoint /probe/<test binary> <image> --ignored --nocapture --test-threads=1
//! ```

use std::net::ToSocketAddrs;
use std::process::Command;
use std::time::{Duration, Instant};

#[test]
#[ignore = "needs DNS; run inside the built image"]
fn broker_host_resolves() {
    let host = std::env::var("PI_RESOLVE_HOST")
        .unwrap_or_else(|_| "mqtt.intra.swindle.casa".to_string());
    let addrs: Vec<_> = (host.as_str(), 0u16)
        .to_socket_addrs()
        .unwrap_or_else(|error| panic!("resolve {host}: {error}"))
        .collect();
    assert!(!addrs.is_empty(), "{host} resolved to no addresses");
    for addr in &addrs {
        println!("{host} -> {addr}");
    }
}

#[test]
fn nonexistent_name_fails_fast() {
    let started = Instant::now();
    let result = ("pi-resolver-probe.invalid", 0u16).to_socket_addrs();
    let elapsed = started.elapsed();
    println!("elapsed_ms={}", elapsed.as_millis());
    assert!(
        result.is_err(),
        "pi-resolver-probe.invalid unexpectedly resolved"
    );
    assert!(
        elapsed < Duration::from_secs(2),
        "resolving took {}ms; a blocking resolver is the bug, not slow network",
        elapsed.as_millis()
    );
}

#[test]
fn startup_exits_on_unresolvable_host() {
    let binary = std::env::var("PI_BRIDGE_BIN")
        .unwrap_or_else(|_| env!("CARGO_BIN_EXE_external-coder").to_string());
    let dir = std::env::temp_dir().join(format!("pi-resolver-{}", std::process::id()));
    std::fs::create_dir_all(&dir).expect("create temp dir");
    let log_path = dir.join("output.log");
    let stdout = std::fs::File::create(&log_path).expect("create output.log");
    let stderr = stdout.try_clone().expect("clone output.log");

    let mut child = Command::new(&binary)
        .arg("bridge")
        .env("MQTT_HOST", "pi-resolver-probe.invalid")
        .env("MQTT_PORT", "1883")
        .env("STATE_DIR", &dir)
        .env("JOB_TOPIC", "pi-smoke/jobs")
        .env("HEARTBEAT_TOPIC", "pi-smoke/heartbeat")
        .stdout(stdout)
        .stderr(stderr)
        .spawn()
        .unwrap_or_else(|error| panic!("spawn {binary}: {error}"));

    let deadline = Instant::now() + Duration::from_secs(15);
    let status = loop {
        match child.try_wait().expect("try_wait") {
            Some(status) => break status,
            None if Instant::now() >= deadline => {
                let _ = child.kill();
                let _ = child.wait();
                let output = std::fs::read_to_string(&log_path).unwrap_or_default();
                panic!(
                    "still running after 15s — the daemon retried instead of exiting\n{output}"
                );
            }
            None => std::thread::sleep(Duration::from_millis(100)),
        }
    };

    let output = std::fs::read_to_string(&log_path).unwrap_or_default();
    let code = status.code();
    assert!(
        matches!(code, Some(n) if n != 0),
        "expected a nonzero exit, got {code:?}\n{output}"
    );
    assert!(
        output.contains("pi-resolver-probe.invalid"),
        "the log must name the host\n{output}"
    );
}
