//! One binary: `external-coder {bridge,req,run,status,parse}` and the
//! compatibility name `mqtt-req` (argv[0]) which is always the client.

use pi_mqtt_bridge::bridge_run;
use pi_mqtt_bridge::caller;
use pi_mqtt_bridge::run;

const DISPATCH_USAGE: &str = "usage: external-coder {bridge,req,run,status,parse} [args...]";
const BRIDGE_USAGE: &str = "usage: external-coder bridge";
const RUN_USAGE: &str = "usage: external-coder run";

fn is_help(argument: Option<&str>) -> bool {
    matches!(argument, Some("-h") | Some("--help"))
}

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

    // `external-coder` and any unusual rename use subcommand mode. Handle the
    // mode and its usage before touching the environment.
    let subcommand = match argv.get(1).map(String::as_str) {
        Some(subcommand) if !is_help(Some(subcommand)) => subcommand,
        _ => {
            println!("{}", DISPATCH_USAGE);
            return 0;
        }
    };

    match subcommand {
        "bridge" => {
            if is_help(argv.get(2).map(String::as_str)) {
                println!("{}", BRIDGE_USAGE);
                return 0;
            }
            match bridge_run::run().await {
                Ok(()) => 0,
                Err(error) => {
                    eprintln!("pi-mqtt-bridge: {error}");
                    1
                }
            }
        }
        "req" => caller::main(&argv[2..]).await,
        "run" => {
            if is_help(argv.get(2).map(String::as_str)) {
                println!("{}", RUN_USAGE);
                return 0;
            }
            run::main(&argv[2..]).await
        }
        "status" => run::status_main(&argv[2..]),
        "parse" => run::parse_main(&argv[2..]),
        _ => {
            eprintln!("{}", DISPATCH_USAGE);
            2
        }
    }
}
