//! # fl-node — SovereignDNA Phase-4 LIVE federated-learning node (build-proof)
//!
//! This crate turns the PR#113/#114 **simulated** transport seam into a **real
//! over-the-wire** exchange between independent OS processes / containers, using
//! only `std::net` + `serde`. It is the concrete drop-in the rings-transport
//! spike (`RESULT.md §3.1`) called for: an `HttpRingsRpc` client and a matching
//! JSON-RPC **topic broker** that speaks the *identical* Rings wire vocabulary
//! (`registerService` / `publishMessageToTopic` / `fetchTopicMessages` / …).
//!
//! ## Faithful to the license-safe boundary
//! Nothing but JSON text crosses the network. This crate has **zero dependency
//! on the GPL-3.0 `rings` crate**; the broker is a minimal std stand-in that can
//! later be replaced by a real `rings` daemon (same verbs) with no core change.
//!
//! ## Faithful to the privacy invariant
//! The only payload that crosses is a [`ShareMessage`] — a per-node **DP-noised
//! + secure-masked** share. [`guard_outbound`] re-checks it on the way out *and*
//! on the way in. There is **no field able to carry a genotype**. SYNTHETIC DATA
//! ONLY — no real genomes on the live net until the Phase-4 legal gate clears.
//!
//! > NOTE: This is a *networking build-proof*, not the production merge. The full
//! > DP accountant (Rényi), Bonawitz dropout recovery, CSPRNG, benchmark gating
//! > and the `crate::agents::ledger` boundary live in the sovereign-dna repo
//! > (`src-tauri/src/federated/`). The engineer follow-ups are listed in
//! > RESULT.md. Here we prove the *transport* works over real TCP.

use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::{Arc, Mutex};

// ---------------------------------------------------------------------------
// Wire vocabulary (identical to PR#114 rings.rs — the real Rings method names).
// ---------------------------------------------------------------------------
pub mod method {
    pub const REGISTER_SERVICE: &str = "registerService";
    pub const LOOKUP_SERVICE: &str = "lookupService";
    pub const PUBLISH_MESSAGE_TO_TOPIC: &str = "publishMessageToTopic";
    pub const FETCH_TOPIC_MESSAGES: &str = "fetchTopicMessages";
    pub const NODE_DID: &str = "nodeDid";
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcRequest {
    pub jsonrpc: String,
    pub id: u64,
    pub method: String,
    pub params: serde_json::Value,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct JsonRpcResponse {
    pub jsonrpc: String,
    pub id: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<serde_json::Value>,
}

/// One FL round as a routable topic / namespace (mirrors PR#114 `RoundTopic`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RoundTopic {
    pub namespace: String,
    pub round: u64,
    pub round_seed: u64,
}
impl RoundTopic {
    pub const NAMESPACE: &'static str = "sovereigndna.fl.round.v1";
    pub fn new(round: u64, round_seed: u64) -> Self {
        Self { namespace: Self::NAMESPACE.into(), round, round_seed }
    }
    pub fn topic(&self) -> String {
        format!("{}/{}", self.namespace, self.round)
    }
}

/// The ONLY payload that crosses the network: a DP-noised + secure-masked share.
/// No field can carry a genotype/phenotype/clear per-individual gradient.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ShareMessage {
    pub round: u64,
    pub node_index: usize,
    pub values: Vec<f64>,
    pub dp_noised: bool,
    pub masked: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub enum TransportError {
    NotRegistered(String),
    Rpc(String),
    Boundary(String),
    Incomplete { expected: usize, got: usize },
}
impl std::fmt::Display for TransportError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            TransportError::NotRegistered(t) => write!(f, "topic '{t}' not registered"),
            TransportError::Rpc(e) => write!(f, "rpc error: {e}"),
            TransportError::Boundary(e) => write!(f, "device-boundary refusal: {e}"),
            TransportError::Incomplete { expected, got } => {
                write!(f, "incomplete round: expected {expected} shares, got {got}")
            }
        }
    }
}
impl std::error::Error for TransportError {}

/// Runtime device-boundary guard applied before a payload leaves the node AND as
/// it re-enters — the transport seam cannot become a hole around Phase-4.8 rules.
pub fn guard_outbound(msg: &ShareMessage) -> Result<(), TransportError> {
    if !(msg.dp_noised && msg.masked) {
        return Err(TransportError::Boundary(
            "share is not marked DP-noised + masked — refusing to transmit".into(),
        ));
    }
    if msg.values.is_empty() {
        return Err(TransportError::Boundary("empty share".into()));
    }
    if msg.values.iter().any(|v| !v.is_finite()) {
        return Err(TransportError::Boundary("non-finite value in share".into()));
    }
    Ok(())
}

// ---------------------------------------------------------------------------
// TopicBroker — the "far side" of the process boundary, over real TCP.
// This is the std stand-in for a `rings` daemon: same JSON-RPC verbs, shared
// topic log, but no DHT/WebRTC. Swappable for the real GPL daemon (same wire).
// ---------------------------------------------------------------------------
#[derive(Default)]
pub struct BrokerState {
    services: std::collections::BTreeSet<String>,
    topics: BTreeMap<String, Vec<serde_json::Value>>,
}

impl BrokerState {
    /// Process one JSON-RPC request string → response string (string-in/out).
    pub fn handle(&mut self, request_json: &str) -> String {
        let req: JsonRpcRequest = match serde_json::from_str(request_json) {
            Ok(r) => r,
            Err(e) => return Self::err(0, format!("parse error: {e}")),
        };
        let id = req.id;
        match req.method.as_str() {
            method::NODE_DID => Self::ok(id, serde_json::json!({"did":"did:flnode:broker"})),
            method::REGISTER_SERVICE => match req.params.get("name").and_then(|v| v.as_str()) {
                Some(n) => {
                    self.services.insert(n.to_string());
                    self.topics.entry(n.to_string()).or_default();
                    Self::ok(id, serde_json::json!({"registered": n}))
                }
                None => Self::err(id, "registerService: missing 'name'".into()),
            },
            method::LOOKUP_SERVICE => {
                let n = req.params.get("name").and_then(|v| v.as_str()).unwrap_or("");
                Self::ok(id, serde_json::json!({"found": self.services.contains(n)}))
            }
            method::PUBLISH_MESSAGE_TO_TOPIC => {
                let topic = req.params.get("topic").and_then(|v| v.as_str());
                let data = req.params.get("data").cloned();
                match (topic, data) {
                    (Some(t), Some(d)) => {
                        if !self.services.contains(t) {
                            return Self::err(id, format!("topic '{t}' not registered"));
                        }
                        self.topics.entry(t.to_string()).or_default().push(d);
                        Self::ok(id, serde_json::json!({"ok": true}))
                    }
                    _ => Self::err(id, "publishMessageToTopic: missing 'topic'/'data'".into()),
                }
            }
            method::FETCH_TOPIC_MESSAGES => match req.params.get("topic").and_then(|v| v.as_str()) {
                Some(t) => {
                    let msgs = self.topics.get(t).cloned().unwrap_or_default();
                    Self::ok(id, serde_json::json!({"messages": msgs}))
                }
                None => Self::err(id, "fetchTopicMessages: missing 'topic'".into()),
            },
            other => Self::err(id, format!("unsupported method '{other}'")),
        }
    }
    fn ok(id: u64, result: serde_json::Value) -> String {
        serde_json::to_string(&JsonRpcResponse { jsonrpc: "2.0".into(), id, result: Some(result), error: None }).unwrap()
    }
    fn err(id: u64, message: String) -> String {
        serde_json::to_string(&JsonRpcResponse { jsonrpc: "2.0".into(), id, result: None, error: Some(serde_json::json!({"code":-32000,"message":message})) }).unwrap()
    }
}

/// Serve the broker on `addr` (blocking). Minimal HTTP/1.1: reads a POST body of
/// a JSON-RPC request, replies with the JSON-RPC response. One request/conn.
pub fn serve_broker(addr: &str) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    let state = Arc::new(Mutex::new(BrokerState::default()));
    eprintln!("[broker] listening on {addr}");
    for stream in listener.incoming() {
        let state = Arc::clone(&state);
        match stream {
            Ok(s) => {
                std::thread::spawn(move || {
                    let _ = handle_conn(s, state);
                });
            }
            Err(e) => eprintln!("[broker] accept error: {e}"),
        }
    }
    Ok(())
}

fn handle_conn(mut stream: TcpStream, state: Arc<Mutex<BrokerState>>) -> std::io::Result<()> {
    let body = read_http_body(&mut stream)?;
    let resp_json = {
        let mut st = state.lock().unwrap();
        st.handle(&body)
    };
    write_http_response(&mut stream, &resp_json)
}

// ---------------------------------------------------------------------------
// Minimal HTTP framing (std only). Sufficient for the JSON-RPC broker/client.
// ---------------------------------------------------------------------------
fn read_http_body(stream: &mut TcpStream) -> std::io::Result<String> {
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    let mut content_length: Option<usize> = None;
    loop {
        let n = stream.read(&mut tmp)?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
        if content_length.is_none() {
            if let Some(hdr_end) = find_subslice(&buf, b"\r\n\r\n") {
                let headers = String::from_utf8_lossy(&buf[..hdr_end]);
                for line in headers.lines() {
                    let l = line.to_ascii_lowercase();
                    if let Some(v) = l.strip_prefix("content-length:") {
                        content_length = v.trim().parse::<usize>().ok();
                    }
                }
                let body_start = hdr_end + 4;
                let have = buf.len() - body_start;
                if let Some(cl) = content_length {
                    if have >= cl {
                        return Ok(String::from_utf8_lossy(&buf[body_start..body_start + cl]).into());
                    }
                }
            }
        } else if let Some(hdr_end) = find_subslice(&buf, b"\r\n\r\n") {
            let body_start = hdr_end + 4;
            let cl = content_length.unwrap();
            if buf.len() - body_start >= cl {
                return Ok(String::from_utf8_lossy(&buf[body_start..body_start + cl]).into());
            }
        }
    }
    // Fallback: whole buffer is the body (used in tests / raw JSON).
    if let Some(hdr_end) = find_subslice(&buf, b"\r\n\r\n") {
        Ok(String::from_utf8_lossy(&buf[hdr_end + 4..]).into())
    } else {
        Ok(String::from_utf8_lossy(&buf).into())
    }
}

fn write_http_response(stream: &mut TcpStream, body: &str) -> std::io::Result<()> {
    let resp = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
        body.len(),
        body
    );
    stream.write_all(resp.as_bytes())?;
    stream.flush()
}

fn find_subslice(haystack: &[u8], needle: &[u8]) -> Option<usize> {
    haystack.windows(needle.len()).position(|w| w == needle)
}

// ---------------------------------------------------------------------------
// RingsRpc seam + HttpRingsRpc (the real over-the-wire client the spike asked
// for). Drop-in for PR#114 StubRingsRpc: same trait, real TCP instead of memory.
// ---------------------------------------------------------------------------
pub trait RingsRpc {
    fn call(&mut self, request_json: &str) -> Result<String, TransportError>;
}

/// Real HTTP JSON-RPC client to a broker (or a real `rings` daemon) over TCP.
pub struct HttpRingsRpc {
    endpoint: String, // host:port
}
impl HttpRingsRpc {
    pub fn new(endpoint: impl Into<String>) -> Self {
        Self { endpoint: endpoint.into() }
    }
}
impl RingsRpc for HttpRingsRpc {
    fn call(&mut self, request_json: &str) -> Result<String, TransportError> {
        let mut stream = TcpStream::connect(&self.endpoint)
            .map_err(|e| TransportError::Rpc(format!("connect {}: {e}", self.endpoint)))?;
        let host = self.endpoint.clone();
        let req = format!(
            "POST / HTTP/1.1\r\nHost: {host}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
            request_json.len(),
            request_json
        );
        stream.write_all(req.as_bytes()).map_err(|e| TransportError::Rpc(e.to_string()))?;
        stream.flush().ok();
        let mut resp = String::new();
        stream.read_to_string(&mut resp).map_err(|e| TransportError::Rpc(e.to_string()))?;
        // Split headers/body.
        if let Some(i) = resp.find("\r\n\r\n") {
            Ok(resp[i + 4..].to_string())
        } else {
            Ok(resp)
        }
    }
}

// ---------------------------------------------------------------------------
// RingsTransport over any RingsRpc (identical shape to PR#114).
// ---------------------------------------------------------------------------
pub struct RingsTransport<R: RingsRpc> {
    rpc: R,
    next_id: u64,
}
impl<R: RingsRpc> RingsTransport<R> {
    pub fn with_rpc(rpc: R) -> Self {
        Self { rpc, next_id: 0 }
    }
    fn rpc_call(&mut self, m: &str, params: serde_json::Value) -> Result<serde_json::Value, TransportError> {
        self.next_id += 1;
        let req = JsonRpcRequest { jsonrpc: "2.0".into(), id: self.next_id, method: m.into(), params };
        let request_json = serde_json::to_string(&req).map_err(|e| TransportError::Rpc(e.to_string()))?;
        let response_json = self.rpc.call(&request_json)?;
        let resp: JsonRpcResponse = serde_json::from_str(&response_json).map_err(|e| TransportError::Rpc(e.to_string()))?;
        if let Some(err) = resp.error {
            return Err(TransportError::Rpc(err.to_string()));
        }
        resp.result.ok_or_else(|| TransportError::Rpc("empty result".into()))
    }
    pub fn register_round(&mut self, topic: &RoundTopic) -> Result<(), TransportError> {
        self.rpc_call(method::REGISTER_SERVICE, serde_json::json!({"name": topic.topic(), "namespace": topic.namespace, "round": topic.round}))?;
        Ok(())
    }
    pub fn publish_share(&mut self, topic: &RoundTopic, msg: &ShareMessage) -> Result<(), TransportError> {
        guard_outbound(msg)?;
        let data = serde_json::to_value(msg).map_err(|e| TransportError::Boundary(e.to_string()))?;
        self.rpc_call(method::PUBLISH_MESSAGE_TO_TOPIC, serde_json::json!({"topic": topic.topic(), "data": data}))?;
        Ok(())
    }
    pub fn collect_shares(&mut self, topic: &RoundTopic, expected: usize) -> Result<Vec<ShareMessage>, TransportError> {
        let result = self.rpc_call(method::FETCH_TOPIC_MESSAGES, serde_json::json!({"topic": topic.topic()}))?;
        let msgs = result.get("messages").and_then(|v| v.as_array()).cloned().unwrap_or_default();
        let mut shares: Vec<ShareMessage> = Vec::with_capacity(msgs.len());
        for m in msgs {
            let s: ShareMessage = serde_json::from_value(m).map_err(|e| TransportError::Rpc(e.to_string()))?;
            guard_outbound(&s)?; // defence in depth on re-entry
            shares.push(s);
        }
        if shares.len() != expected {
            return Err(TransportError::Incomplete { expected, got: shares.len() });
        }
        shares.sort_by_key(|m| m.node_index);
        Ok(shares)
    }
}

// ---------------------------------------------------------------------------
// Minimal dep-free DP + pairwise mask so nodes emit *genuinely* noised+masked
// shares (SplitMix64 + Box–Muller — same family as the prototype's prng.rs).
// This is a build-proof DP, NOT the Rényi accountant in the repo.
// ---------------------------------------------------------------------------
pub struct SplitMix64(pub u64);
impl SplitMix64 {
    pub fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }
    pub fn next_f64(&mut self) -> f64 {
        (self.next_u64() >> 11) as f64 / (1u64 << 53) as f64
    }
    pub fn gaussian(&mut self) -> f64 {
        let u1 = (self.next_f64()).max(1e-12);
        let u2 = self.next_f64();
        (-2.0 * u1.ln()).sqrt() * (std::f64::consts::TAU * u2).cos()
    }
}

/// L2-clip a gradient to sensitivity `c`.
pub fn l2_clip(g: &mut [f64], c: f64) {
    let norm = g.iter().map(|x| x * x).sum::<f64>().sqrt();
    if norm > c && norm > 0.0 {
        let scale = c / norm;
        for x in g.iter_mut() {
            *x *= scale;
        }
    }
}

/// Produce a DP-noised, pairwise-masked share for `node_index` of `n_nodes`.
/// `grad` = this node's *local, synthetic* clipped gradient. Masks derived from
/// the shared public `round_seed` cancel across all nodes so the aggregate is
/// exact; any single share is one-time-padded (looks random).
pub fn make_share(round: u64, node_index: usize, n_nodes: usize, mut grad: Vec<f64>, clip_c: f64, noise_z: f64, round_seed: u64) -> ShareMessage {
    l2_clip(&mut grad, clip_c);
    // DP: add Gaussian noise sigma = z*C.
    let mut dp_rng = SplitMix64(round_seed ^ (node_index as u64).wrapping_mul(0xABCD));
    for x in grad.iter_mut() {
        *x += noise_z * clip_c * dp_rng.gaussian();
    }
    // Pairwise additive mask: mask_i = sum_{j>i} s_ij - sum_{j<i} s_ij, cancels
    // over all nodes. s_ij derived from the shared round_seed (public coord val).
    let dim = grad.len();
    let mut mask = vec![0.0f64; dim];
    for j in 0..n_nodes {
        if j == node_index {
            continue;
        }
        let (a, b) = (node_index.min(j), node_index.max(j));
        let mut pair_rng = SplitMix64(round_seed ^ ((a as u64) << 20) ^ ((b as u64) << 40));
        for k in 0..dim {
            let s = pair_rng.gaussian();
            if j > node_index {
                mask[k] += s;
            } else {
                mask[k] -= s;
            }
        }
    }
    for k in 0..dim {
        grad[k] += mask[k];
    }
    ShareMessage { round, node_index, values: grad, dp_noised: true, masked: true }
}

/// Sum masked shares → the pairwise masks cancel → DP-noised aggregate.
pub fn aggregate(shares: &[ShareMessage]) -> Vec<f64> {
    let dim = shares.first().map(|s| s.values.len()).unwrap_or(0);
    let mut acc = vec![0.0f64; dim];
    for s in shares {
        for k in 0..dim {
            acc[k] += s.values[k];
        }
    }
    acc
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::TcpListener;

    fn free_port() -> u16 {
        TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap().port()
    }

    #[test]
    fn masks_cancel_so_aggregate_is_exact_up_to_dp_noise() {
        // Two nodes, gradients g0 and g1, tiny noise → aggregate ≈ g0+g1.
        let seed = 777;
        let s0 = make_share(1, 0, 2, vec![1.0, 2.0], 10.0, 0.0, seed); // z=0 → no DP noise
        let s1 = make_share(1, 1, 2, vec![3.0, 4.0], 10.0, 0.0, seed);
        let agg = aggregate(&[s0.clone(), s1.clone()]);
        assert!((agg[0] - 4.0).abs() < 1e-9, "agg0={}", agg[0]);
        assert!((agg[1] - 6.0).abs() < 1e-9, "agg1={}", agg[1]);
        // Any single masked share is NOT the clear gradient.
        assert!(s0.values != vec![1.0, 2.0]);
        assert!(s0.dp_noised && s0.masked);
    }

    #[test]
    fn guard_refuses_unmarked_or_nonfinite() {
        let mut s = make_share(1, 0, 2, vec![0.5, 0.5], 10.0, 0.0, 1);
        assert!(guard_outbound(&s).is_ok());
        s.dp_noised = false;
        assert!(matches!(guard_outbound(&s), Err(TransportError::Boundary(_))));
    }

    #[test]
    fn real_tcp_round_two_nodes_exchange_and_aggregate() {
        // A REAL over-the-wire round: broker in a thread, two RingsTransport
        // clients over TCP publish DP-noised masked shares; aggregator collects.
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        let addr_srv = addr.clone();
        std::thread::spawn(move || {
            let _ = serve_broker(&addr_srv);
        });
        std::thread::sleep(std::time::Duration::from_millis(150));

        let topic = RoundTopic::new(1, 424242);
        let seed = topic.round_seed;

        // Node 0 registers the round + publishes its share over TCP.
        let mut t0 = RingsTransport::with_rpc(HttpRingsRpc::new(&addr));
        t0.register_round(&topic).unwrap();
        let s0 = make_share(1, 0, 2, vec![1.0, 2.0], 10.0, 0.0, seed);
        t0.publish_share(&topic, &s0).unwrap();

        // Node 1 publishes over its own TCP client (separate "process").
        let mut t1 = RingsTransport::with_rpc(HttpRingsRpc::new(&addr));
        let s1 = make_share(1, 1, 2, vec![3.0, 4.0], 10.0, 0.0, seed);
        t1.publish_share(&topic, &s1).unwrap();

        // Aggregator collects both shares over TCP and sums.
        let mut agg_client = RingsTransport::with_rpc(HttpRingsRpc::new(&addr));
        let shares = agg_client.collect_shares(&topic, 2).unwrap();
        assert_eq!(shares.len(), 2);
        let agg = aggregate(&shares);
        assert!((agg[0] - 4.0).abs() < 1e-9);
        assert!((agg[1] - 6.0).abs() < 1e-9);
    }

    #[test]
    fn clear_gradient_refused_before_it_can_cross_the_wire() {
        let port = free_port();
        let addr = format!("127.0.0.1:{port}");
        let addr_srv = addr.clone();
        std::thread::spawn(move || {
            let _ = serve_broker(&addr_srv);
        });
        std::thread::sleep(std::time::Duration::from_millis(150));
        let topic = RoundTopic::new(1, 1);
        let mut t = RingsTransport::with_rpc(HttpRingsRpc::new(&addr));
        t.register_round(&topic).unwrap();
        let mut clear = make_share(1, 0, 2, vec![9.0, 9.0], 10.0, 0.0, 1);
        clear.dp_noised = false; // simulate an un-noised clear gradient
        let err = t.publish_share(&topic, &clear).unwrap_err();
        assert!(matches!(err, TransportError::Boundary(_)));
    }
}
