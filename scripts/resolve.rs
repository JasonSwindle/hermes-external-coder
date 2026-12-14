//! Measurement probe: what musl's `getaddrinfo` returns from inside the
//! shipped image. This is not part of the shipped bridge.
//!
//! Build with `rustc scripts/resolve.rs -o resolve`, then run `./resolve <host>`.

use std::env;
use std::net::ToSocketAddrs;

fn main() {
    let hosts: Vec<String> = env::args().skip(1).collect();
    if hosts.is_empty() {
        eprintln!("usage: resolve <host> [host...]");
        std::process::exit(2);
    }

    let mut failed = false;
    for host in &hosts {
        match (host.as_str(), 0u16).to_socket_addrs() {
            Ok(addrs) => {
                let addrs: Vec<_> = addrs.collect();
                println!("name={host} count={}", addrs.len());
                for (index, addr) in addrs.iter().enumerate() {
                    println!("addr[{index}]={addr}");
                }
            }
            Err(error) => {
                eprintln!("name={host} error={error}");
                failed = true;
            }
        }
    }

    if failed {
        std::process::exit(1);
    }
}
