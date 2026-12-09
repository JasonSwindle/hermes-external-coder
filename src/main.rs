//! One binary, two entry points: `external-coder {bridge,req,run}` and the
//! compatibility name `mqtt-req` (argv[0]) which is always the client.

use pi_mqtt_bridge::bridge_run;
use pi_mqtt_bridge::caller;

const DISPATCH_USAGE: &str = "usage: external-coder {bridge,req,run} [args...]";

#[tokio::main]
async fn main() {
    let argv: Vec<String> = std::env::args().collect();
    let code = dispatch(&argv).await;
    std::process::exit(code);
}

async fn dispatch(argv: &[String]) -> i32 {
    let invoked = argv
        .first()
        .and_then(|path| std::path::Path::new(path).file_name())
        .and_then(|name| name.to_str())
        .unwrap_or("");

    // Deployed as /opt/data/scripts/mqtt-req -> a symlink to this one binary.
    if invoked.ends_with("mqtt-req") {
        return caller::main(&argv[1..]).await;
    }

    // `external-coder` and any unusual rename use subcommand mode.
    let subcommand = match argv.get(1) {
        Some(subcommand) => subcommand.as_str(),
        None => {
            eprintln!("{}", DISPATCH_USAGE);
            return 2;
        }
    };

    match subcommand {
        "bridge" => match bridge_run::run().await {
            Ok(()) => 0,
            Err(error) => {
                eprintln!("pi-mqtt-bridge: {error}");
                1
            }
        },
        "req" => caller::main(&argv[2..]).await,
        "run" => {
            eprintln!("external-coder: run is not implemented yet");
            2
        }
        _ => {
            eprintln!("{}", DISPATCH_USAGE);
            2
        }
    }
}
