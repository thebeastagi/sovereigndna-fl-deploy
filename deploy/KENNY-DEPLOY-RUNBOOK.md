# KENNY DEPLOY RUNBOOK — SovereignDNA Phase-4 LIVE FL Network (first 3-node round)

> **SYNTHETIC DATA ONLY — no real genomic data, ever.** Every node generates its local cohort from a PRNG seed. No code path reads a genome. A real-data launch requires a separate gated image + the Phase-4 legal gate (DPIA + legal + independent audit).

**Target:** project `fetch-coder` · region `us-central1` · GKE Autopilot private cluster `sovereigndna-fl` · Artifact Registry `us-central1-docker.pkg.dev/fetch-coder/fl` · bucket `gs://sovereigndna-fl-manifests`
**Assumes (your container):** `gcloud` + `kubectl` + cluster creds + **Robin's OAuth (Editor)** — the deploy SA lacks `container.developer` / `artifactregistry.writer`, so build/push/deploy runs under Robin's OAuth. The SA key at `/shared/agent-env/sovereigndna-fl/gcp-sovereigndna-fl-deploy-key.json` is only used for the OPTIONAL in-pod GCS write (step 3b). **Zero secrets in git — never commit that key.**
**Source:** GitHub repo `sovereigndna-fl-deploy` (clone URL in §0) — `fl-node/` (Rust source + Dockerfile, already proven: 4/4 tests + live 3-process TCP round) and `deploy/k8s/` (these manifests).

---

## 0. Get the source

```bash
git clone https://github.com/thebeastagi/sovereigndna-fl-deploy.git
cd sovereigndna-fl-deploy   # branch: main
```

(Fallback if GitHub is unreachable: the same bundle is base64-gzip'd at `deploy/fl-node-bundle.b64` in the Beast deliverable dir — `base64 -d fl-node-bundle.b64 | tar xz`.)

## 1. Build + push the image (Robin OAuth)

> **No local Docker daemon?** Cloud Build works identically (Kenny used this on 2026-07-17): `gcloud builds submit fl-node --tag us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.1 --project fetch-coder` — the in-build test suite still runs.

```bash
gcloud config set project fetch-coder
gcloud auth configure-docker us-central1-docker.pkg.dev

cd fl-node
docker build -t us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.1 .
docker push us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.1
cd ..
```

Notes:
- The build **runs the test suite in-stage** (`cargo test --release --lib`). A successful build **is itself the refusal proof**: expect `test result: ok. 4 passed; 0 failed` including `clear_gradient_refused_before_it_can_cross_the_wire`. A broken image cannot build.
- First build ~3–6 min (deps cached in a warm-up layer).

## 2. Cluster credentials (skip if kubectl already works)

```bash
gcloud container clusters get-credentials sovereigndna-fl --region us-central1 --project fetch-coder
```

## 3. Deploy

```bash
kubectl apply -f deploy/k8s/00-namespace.yaml
```

### 3b. OPTIONAL — GCS manifest secret (round runs fine without it)

Only needed if/when the in-pod GCS RoundManifest write is enabled (the v0.1.0 image does **not** write GCS yet; the manifest wiring is commented out in `20-round-job.yaml`):

```bash
kubectl -n sovereigndna-fl create secret generic fl-gcs-key \
  --from-file=key.json=/shared/agent-env/sovereigndna-fl/gcp-sovereigndna-fl-deploy-key.json
```

### 3c. Broker + round

```bash
kubectl apply -f deploy/k8s/10-broker.yaml
kubectl -n sovereigndna-fl rollout status deploy/fl-broker --timeout=300s
kubectl apply -f deploy/k8s/20-round-job.yaml
```

## 4. VERIFICATION — first live 3-node synthetic round

```bash
kubectl get pods -n sovereigndna-fl
kubectl -n sovereigndna-fl wait --for=condition=complete job/fl-round-1 --timeout=600s
```

Expected pods: `fl-broker-…` `1/1 Running`; `fl-round-1-0-…`, `fl-round-1-1-…`, `fl-round-1-2-…` → `Completed`.

**Broker log:**
```bash
kubectl logs -n sovereigndna-fl deploy/fl-broker
```
Expected lines:
```
[fl-node broker] starting on 0.0.0.0:8645
[broker] listening on 0.0.0.0:8645
```

**All node logs (aggregator = completion index 0):**
```bash
kubectl logs -n sovereigndna-fl -l job-name=fl-round-1 --prefix --tail=-1
```
Expected per worker node (i = 1, 2):
```
[node 1] publishing DP-noised+masked share (dim=4, dp_noised=true, masked=true)
[node 1] share published to fl-broker:8645 topic sovereigndna.fl.round.v1/1
```
Expected on the **aggregator (index-0 pod)** — **this is the round-success proof** (the 4 floats will differ — they are DP noise):
```
[node 0] publishing DP-noised+masked share (dim=4, dp_noised=true, masked=true)
[node 0] share published to fl-broker:8645 topic sovereigndna.fl.round.v1/1
[aggregator] round 1: collected 3 shares, DP-noised aggregate = [<f64>, <f64>, <f64>, <f64>]
[aggregator] ROUND OK — only DP-noised, secure-masked aggregate produced.
```
To fetch only the aggregator pod:
```bash
kubectl logs -n sovereigndna-fl -l "job-name=fl-round-1,batch.kubernetes.io/job-completion-index=0"
```

### 4b. Clear-gradient REFUSAL proof

Two layers:

1. **Build-time (already done in step 1):** `cargo test` in the Docker build passes `clear_gradient_refused_before_it_can_cross_the_wire` + `guard_refuses_unmarked_or_nonfinite` — egress guard refuses any share not marked `dp_noised && masked`.
2. **OPTIONAL live over-the-wire probe** (needs Docker-Hub egress via Cloud NAT for `curlimages/curl`): inject a clear (un-noised) share into a throwaway round topic (99) via raw JSON-RPC, then run a one-off aggregator — it must **refuse on ingress** and exit non-zero:

```bash
# 4b-1: register throwaway topic 99 + publish a CLEAR (dp_noised=false) share
kubectl run refusal-probe -n sovereigndna-fl --rm -i --restart=Never --image=curlimages/curl -- sh -c '
curl -s http://fl-broker:8645/ -H "Content-Type: application/json" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":1,\"method\":\"registerService\",\"params\":{\"name\":\"sovereigndna.fl.round.v1/99\"}}"; echo;
curl -s http://fl-broker:8645/ -H "Content-Type: application/json" \
  -d "{\"jsonrpc\":\"2.0\",\"id\":2,\"method\":\"publishMessageToTopic\",\"params\":{\"topic\":\"sovereigndna.fl.round.v1/99\",\"data\":{\"round\":99,\"nodeIndex\":1,\"values\":[9.0,9.0,9.0,9.0],\"dpNoised\":false,\"masked\":false}}}"; echo'

# 4b-2: one-off aggregator for round 99 (publishes its own valid share, then
# collects 2 messages — the clear one MUST trip the ingress guard)
kubectl run fl-refusal-agg -n sovereigndna-fl --restart=Never \
  --image=us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.1 \
  --env=FL_BROKER=fl-broker:8645 --env=FL_NODES=2 --env=FL_ROUND=99 \
  --env=FL_NODE_INDEX=0 --env=FL_ROLE=aggregator --env=FL_REGISTER=1 \
  --command -- /usr/local/bin/node
sleep 20; kubectl logs -n sovereigndna-fl fl-refusal-agg
```
Expected refusal line (and pod ends `Error`, exit code 2 — that is the PASS):
```
[aggregator] collect failed: device-boundary refusal: share is not marked DP-noised + masked — refusing to transmit
```
Cleanup the probe: `kubectl delete pod -n sovereigndna-fl fl-refusal-agg --ignore-not-found`

## 5. Re-running a round / troubleshooting

- **Broker topic state is in-memory.** If `fl-broker` restarts mid-round, or a round Job got poisoned (aggregator log shows `incomplete: expected 3 got N`), start a **fresh round**: `kubectl delete job -n sovereigndna-fl fl-round-1`, edit `FL_ROUND` in `20-round-job.yaml` to `2` (new topic), re-apply. Never reuse a dirtied topic.
- Early node pods may fail with `connect fl-broker:8645: … refused` while the broker warms up — the Job retries them; registration precedes publishing so retries never duplicate shares.
- `ImagePullBackOff` → step 1 push didn't land or tag mismatch; `kubectl describe pod` for detail.
- Autopilot may take 1–3 min to scale nodes for the first pods (`Pending` is normal initially).

## 6. Teardown

```bash
kubectl delete ns sovereigndna-fl
```
(Leaves cluster/registry/bucket intact. Image cleanup, if ever wanted: `gcloud artifacts docker images delete us-central1-docker.pkg.dev/fetch-coder/fl/fl-node:0.1.1`.)

## 7. ALTERNATIVE (path B) — IAM grants so the deploy SA / Beast can self-deploy later

Requires a `fetch-coder` project **OWNER** (Robin lacks `setIamPolicy`):

```bash
gcloud projects add-iam-policy-binding fetch-coder \
  --member=serviceAccount:gcp-sovereigndna-fl-deploy@fetch-coder.iam.gserviceaccount.com \
  --role=roles/container.developer

gcloud artifacts repositories add-iam-policy-binding fl \
  --project=fetch-coder --location=us-central1 \
  --member=serviceAccount:gcp-sovereigndna-fl-deploy@fetch-coder.iam.gserviceaccount.com \
  --role=roles/artifactregistry.writer
```

---

## Appendix — design notes (why the manifests look like this)

- **Nodes are an Indexed Job, not a StatefulSet/Deployment**: `node` is run-to-completion; a Deployment would restart completed pods, republish duplicate shares into the topic, and permanently break the aggregator's exact-count collect. `JOB_COMPLETION_INDEX` (0..2) maps to `FL_NODE_INDEX`; index 0 doubles as aggregator.
- **Indices are 0..2, not 1..3**: the pairwise-mask derivation in `lib.rs` iterates peers `j in 0..FL_NODES` — masks only cancel when indices are exactly `0..N-1`.
- **ClusterIP + in-cluster DNS only** (`fl-broker:8645`) per firewall `fl-allow-internal-8645` (tcp:8645 from 10.20.0.0/20 only). Never give the broker an external IP.
- **Autopilot-correct**: explicit `resources.requests` on every container; `runAsNonRoot:true` + `runAsUser:10001` (image's `flnode` user); `allowPrivilegeEscalation:false`; `seccompProfile: RuntimeDefault`; `capabilities: drop ALL`; `readOnlyRootFilesystem:true`; no hostPath/privileged.
- **`FL_REGISTER=1` on all nodes**: broker registration is idempotent → no start-ordering dependency. `FL_AGG_WAIT_MS=45000` gives peers ample time before the aggregator collects.
