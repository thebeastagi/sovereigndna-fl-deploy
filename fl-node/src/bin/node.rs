//! FL NODE: one federated-learning participant, run as an independent process /
//! container. Trains on LOCAL SYNTHETIC data, DP-clips + noises + secure-masks a
//! gradient, and exchanges ONLY that share over the wire via the broker. The
//! aggregator role additionally collects all shares and prints the DP-noised
//! aggregate (masks cancel). No genome, phenotype, or clear gradient ever leaves.
//!
//! Env / args:
//!   FL_BROKER=host:port        broker endpoint (required)     [--broker]
//!   FL_NODE_INDEX=<usize>      this node's index (0..N-1)      [--index]
//!   FL_NODES=<usize>           total nodes N                   [--nodes]
//!   FL_ROUND=<u64>             round id (default 1)            [--round]
//!   FL_ROUND_SEED=<u64>        public round seed (default 424242)
//!   FL_ROLE=node|aggregator    aggregator also collects+prints [--role]
//!   FL_CLIP_C=<f64>            L2 clip (default 1.0)
//!   FL_NOISE_Z=<f64>           noise multiplier z (default 1.0)
//!   FL_REGISTER=1              register the round before publishing (node 0)
use fl_node::{aggregate, make_share, HttpRingsRpc, RingsTransport, RoundTopic, SplitMix64};

fn env_or<T: std::str::FromStr>(k: &str, d: T) -> T {
    std::env::var(k).ok().and_then(|v| v.parse().ok()).unwrap_or(d)
}

fn main() {
    let broker = std::env::var("FL_BROKER").unwrap_or_else(|_| "127.0.0.1:8645".into());
    let node_index: usize = env_or("FL_NODE_INDEX", 0);
    let n_nodes: usize = env_or("FL_NODES", 2);
    let round: u64 = env_or("FL_ROUND", 1);
    let round_seed: u64 = env_or("FL_ROUND_SEED", 424242);
    let clip_c: f64 = env_or("FL_CLIP_C", 1.0);
    let noise_z: f64 = env_or("FL_NOISE_Z", 1.0);
    let role = std::env::var("FL_ROLE").unwrap_or_else(|_| "node".into());
    let register = std::env::var("FL_REGISTER").ok().as_deref() == Some("1");

    let topic = RoundTopic::new(round, round_seed);
    let mut t = RingsTransport::with_rpc(HttpRingsRpc::new(&broker));

    if register {
        eprintln!("[node {node_index}] registering round {}", topic.topic());
        t.register_round(&topic).expect("register round");
    }

    // Local SYNTHETIC gradient (deterministic per node — stands in for local
    // training on this node's private synthetic cohort). NEVER a real genome.
    let dim = 4usize;
    let mut rng = SplitMix64(0xF100D ^ (node_index as u64).wrapping_mul(2654435761));
    let grad: Vec<f64> = (0..dim).map(|_| rng.next_f64() * 2.0 - 1.0).collect();

    let share = make_share(round, node_index, n_nodes, grad, clip_c, noise_z, round_seed);
    eprintln!(
        "[node {node_index}] publishing DP-noised+masked share (dim={}, dp_noised={}, masked={})",
        share.values.len(),
        share.dp_noised,
        share.masked
    );
    t.publish_share(&topic, &share).expect("publish share");
    println!("[node {node_index}] share published to {broker} topic {}", topic.topic());

    if role == "aggregator" {
        // Give peers a moment to publish (in real deployment: poll/barrier).
        std::thread::sleep(std::time::Duration::from_millis(env_or("FL_AGG_WAIT_MS", 2000)));
        match t.collect_shares(&topic, n_nodes) {
            Ok(shares) => {
                let agg = aggregate(&shares);
                println!(
                    "[aggregator] round {round}: collected {} shares, DP-noised aggregate = {:?}",
                    shares.len(),
                    agg
                );
                println!("[aggregator] ROUND OK — only DP-noised, secure-masked aggregate produced.");
            }
            Err(e) => {
                eprintln!("[aggregator] collect failed: {e}");
                std::process::exit(2);
            }
        }
    }
}
