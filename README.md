# sovereigndna-fl-deploy

> **SYNTHETIC DATA ONLY — no real genomic data, ever.** Nodes generate local cohorts from a PRNG seed; no code path reads a genome. Real-data use requires a separate gated image + the Phase-4 legal gate (DPIA + legal + independent audit).

SovereignDNA Phase-4 **LIVE federated-learning network** — deploy bundle for GKE Autopilot (`fetch-coder` / `us-central1` / cluster `sovereigndna-fl`).

Independent `broker` + `node` processes exchange **DP-noised, secure-masked** aggregate shares over real TCP JSON-RPC; pairwise masks cancel to a DP-noised aggregate; clear (un-noised) gradients are **refused at the boundary on both egress and ingress**. License-safe: zero GPL `rings` crate linkage (std-only networking; same wire verbs, swappable for a real rings daemon).

## Layout
- [`fl-node/`](fl-node/) — Rust crate (`broker` + `node` bins) + multi-stage `Dockerfile` (runs the test suite in-build; 4/4 tests, incl. `clear_gradient_refused_before_it_can_cross_the_wire`).
- [`deploy/k8s/`](deploy/k8s/) — Autopilot-correct manifests: namespace, broker Deployment + ClusterIP Service `fl-broker:8645`, and an **Indexed Job** running the first live 3-node synthetic round (`FL_NODE_INDEX` 0..2; index 0 = aggregator).
- [`deploy/KENNY-DEPLOY-RUNBOOK.md`](deploy/KENNY-DEPLOY-RUNBOOK.md) — exact copy-paste build → push → deploy → verify → teardown, plus the optional live clear-gradient refusal probe and path-B IAM grants.

## Quick start
See the runbook. TL;DR: `docker build`/`push` to `us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.0`, `kubectl apply -f deploy/k8s/`, then expect on the index-0 pod:

```
[aggregator] round 1: collected 3 shares, DP-noised aggregate = [ … 4 floats … ]
[aggregator] ROUND OK — only DP-noised, secure-masked aggregate produced.
```

**Zero secrets in this repo** (no SA keys, no .env — verified pre-push). License: MIT OR Apache-2.0 (see `fl-node/Cargo.toml`).
