//! FL round-coordinator BROKER: the JSON-RPC topic server (the "far side" of the
//! process-separation boundary). Real TCP. Std stand-in for a `rings` daemon —
//! same wire verbs, swappable later. SYNTHETIC DATA ONLY on the live net.
//!
//! Usage: broker [BIND_ADDR]   (default 0.0.0.0:8645)
//!   BIND_ADDR env: FL_BROKER_BIND
use fl_node::serve_broker;

fn main() {
    let addr = std::env::args()
        .nth(1)
        .or_else(|| std::env::var("FL_BROKER_BIND").ok())
        .unwrap_or_else(|| "0.0.0.0:8645".to_string());
    eprintln!("[fl-node broker] starting on {addr}");
    if let Err(e) = serve_broker(&addr) {
        eprintln!("[fl-node broker] fatal: {e}");
        std::process::exit(1);
    }
}
