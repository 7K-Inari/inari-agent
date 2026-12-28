# Agent fleet protocol load harness

`agentfleet` runs Inari's real agent lifecycle rather than a second protocol implementation. Each bulk identity uses `controller.AgentReconciler`, persisted registration, `KubeSecretReader`, the real OAuth2 token source and ConnectRPC client, the capability aggregator, and the real command dispatcher/ACK path. Only watchers, status/addon inputs, apply latency, and already-provisioned bulk credentials are synthetic.

The 100-agent bulk mode represents **100 protocol identities, not 100 independent tenant clusters**. Registration provisioning is measured separately by one real released-agent/ESO/Vault canary. Bulk pods require no Kubernetes API token and run no Kubernetes watchers.

## Offline verification

```sh
go test -count=1 ./test/load/agentfleet/...
go test -race -count=1 ./test/load/agentfleet/...
go test -count=1 ./test/load/agentfleet -run 'RealProtocol|StopProduction|AcceptedCommand|ConcurrentSendAndClose'
go test -count=1 ./test/load/agentfleet -run TestCanonicalMetricsRealProtocolConsumption
go test -run '^$' -bench 'Canonical|CRDHeavy' -benchmem ./internal/telemetry ./test/load/agentfleet
go build ./test/load/agentfleet/cmd/agentfleet
docker build -f test/load/agentfleet/Dockerfile -t agentfleet:dev .
```

The protocol test uses an in-process OAuth2 endpoint and h2c EventStream server. It covers a real bearer token, handshake, forced resync with an empty terminal full-sync chunk, duplicate command delivery, duplicate ACKs, and exactly one visible effect. `TestCanonicalMetricsRealProtocolConsumption` additionally scrapes the isolated canonical registry from that real reconciler/OAuth2/Connect/dispatcher/aggregator path and rejects logical identity labels.

The canonical/CRD-heavy benchmarks report observation and scrape allocations only. They are **not** pod CPU/RSS, live-fleet, or production-readiness evidence. Live CRD-heavy, 100-agent, and 200-agent rows require their existing run-specific disposable-target, capacity, candidate-lock, and cleanup approvals; otherwise they remain `NOT_RUN` with the missing prerequisite. Bulk simulator resource samples are simulator-pod diagnostics, never independent tenant-agent footprints.

## Bulk run

The server-side orchestrator supplies a captured real-agent dataset and one identity JSON per shard. Large CRD schemas are stored once in `capabilityTemplates` and referenced by generated per-agent `templateIndex` entries; loading resolves those references before validation without changing the raw dataset digest, and legacy inline datasets remain supported. The identities file is mounted as a Kubernetes Secret and is never printed. All live runs require the disposable `inari-e2e` / `inari-e2e.7kgroup.org` target and a mounted control token. Bulk identities may use the exact in-cluster h2c endpoint `http://inari-server.inari-e2e.svc.cluster.local:8080` to avoid public-ingress bottlenecks; registration and directed mappings retain their separate public/disposable contracts.

```sh
agentfleet run \
  --dataset=/fixtures/dataset.json \
  --identities=/run/secrets/identities.json \
  --control-token-file=/run/secrets/control-token \
  --scenario=S1 --shard-index=0 --shard-count=4
```

`/healthz` and `/readyz` are unauthenticated probe endpoints. `/summary` and `/reconnect` require `Authorization: Bearer <control-token>`. Per-agent values exist only in sanitized JSON, never as Prometheus labels.

### Directed endpoint mapping (TEST-ONLY)

`directed-run` is a separate host-side command for the later two-pod transport composition. It does not relax ordinary `run`, `shape`, or `SelectShard`: those paths still require the exact public disposable ingress and reject `--endpoint-map`.

The mapping is a regular 0600 JSON file of at most 64 KiB using `inari.agentfleet.directed-endpoint/v1` and `ownership-transport`. It binds run ID, raw dataset and captured-shape SHA-256, target source/image, selected cluster, one-agent shard arithmetic, target reference hash, and an unexpired case deadline. No credentials, token URL, pod name/UID, or authorization material is allowed. `server-a` maps only to `http://127.0.0.1:18301` with control `127.0.0.1:18401`; `server-b` maps only to `http://127.0.0.1:18302` with control `127.0.0.1:18402`.

After the unchanged `SelectShard` accepts the original public-ingress identity, `SelectDirectedShard` copies only that identity's `ControlPlane` to the mapping address. Dataset, shape, tenant, cluster, client credentials, token URL, and every unselected identity remain unchanged. Only the release 100-agent/5,000-instance profile is accepted, with exactly one selected identity and fixed S1/default apply/send behavior. Arbitrary scenario, rate, duration, backoff, endpoint, or diagnostic flags are rejected.

```sh
agentfleet directed-run \
  --dataset=/fixtures/dataset.json \
  --identities=/run/secrets/one-identity.json \
  --control-token-file=/run/secrets/control-token \
  --endpoint-map=/run/private/server-a.json
```

The host process must own the selected `pod/<name>` port-forward; an in-cluster simulator cannot reach a host loopback listener. Real OAuth2/ConnectRPC registration, stream, command, and ACK code is reused without a fake protocol client. The offline `Directed` tests cover strict mapping/negative controls and two real fixed-loopback h2c gateways, not Kubernetes ownership.

A directed result is **directed-transport-only** and always `ownershipGateSatisfied=false`. It does not prove old-owner drain, stale renewal/release, owner death, REST availability, command loss, the 42-second convergence bound, or the 30-second reconnect bound. Those require the separately authorized full ownership consumer.

### Closed-generation StopProduction control

A freshly rolled bulk shard can be armed for one `inari.agentfleet.closed-generation/v1` generation. The three additional endpoints use the same run-scoped bearer token and are not available in shape mode:

- `POST /measurement/arm` requires the loaded run ID, a generation ID, the exact raw dataset and captured-shape SHA-256 values, shard index/count, requested G0/G1, and a positive `quiescenceTimeoutMillis`. A conflicting re-arm or run/shard/digest mismatch is rejected without changing the generation. Equivalent replay is idempotent.
- `POST /measurement/stop-production` requires only the schema, run, and generation. The first call atomically closes independent new admission and records actual G1. Equivalent calls share the same G1, deadline, and C1 capture.
- `GET /measurement` returns the process/generation identity, requested and actual boundaries, C0/C1 and their digests, activeSeconds, operation totals, and any invalid-reason codes. Raw per-agent output remains access-controlled.

At G0 the harness atomically captures C0. StopProduction does **not** capture C1 at G1. It waits for every accepted command, journal write, terminal ACK/NACK, producer child, and application send to finish, including accepted continuations during quiescence. The existing real `ConnectClient.Send` only enqueues events, so the harness passively observes the real EventStream request body and waits for the corresponding envelope to be handed to the real HTTP transport. This is not a gateway-receipt or durable-persistence claim.

C1 is captured only after accepted work and transport handoff quiesce. Its measurement fields must exactly match a fresh `/summary` read. `activeSeconds` is always actual G1 minus actual G0; quiescence, C1 capture, summary reads, and drain time are excluded. Historical summaries without equivalent boundaries, counters, accepted-work ownership, and finality evidence are **BLOCKED** for future S1/events-2x rate derivation.

A genuinely new post-G1/post-ack invocation, unknown wire frame, untracked counter delta, or observation failure invalidates finality and returns `INCOMPLETE`. Rejected operations never reach the real delegate. Reconnect is rejected once armed; unarmed scenario reconnect behavior is unchanged. `/summary` remains available in every state. The explicit quiescence deadline returns HTTP 504 with `INCOMPLETE`, never a healthy zero or a late promotion to FINAL.

The deterministic offline controls use real OAuth2/Connect round trips. `load-sync-nack` is a test-only InvokeAction action that makes the synthetic execution handler return a terminal FAILED result so the real dispatcher/journal/reconciler NACK path is exercised.

## Offline execution policy

Run only short focused unit, protocol, and race tests locally. Do not start local kind or run uncoordinated long integration suites. GitHub Actions owns the required kind-e2e and long/full CI gates. Any later direct E2E use of the existing inari-e2e namespace requires separate run-specific approval, candidate lock, capacity and cleanup ownership; this control does not authorize a simulator push or live run.

## Real-registration shape observer

First install the existing released agent chart and prove its registration/ESO/Vault path. Then switch the observer image with `AGENTFLEET_MODE=shape`, preserving the registration ConfigMap and ESO Secret. The observer uses the production watcher set and real status/addon streamers for a fixed 15-minute capture.

```sh
agentfleet shape \
  --control-plane=https://inari-e2e.7kgroup.org \
  --tenant-id=org:e2e --namespace=e2e-<run>-load-canary \
  --control-token-file=/run/secrets/control-token \
  --metrics-bind-address=:8080 --health-probe-bind-address=:8081
```

The chart's health/metrics arguments are accepted. Raw `/shape` and its summary require the control token; pending or empty captures return conflict and block live dataset generation. Raw shape templates belong only in access-controlled external storage. Known versioned wire event types are normalized to enum-family labels in shape samples and summary/closed-generation counters; unknown extension names remain unchanged and actual wire events are never rewritten.

## Safety

- No production agent logic or thresholds are changed here.
- Do not use `shape-minimal.json` or other offline fixtures as live evidence.
- Do not pass secrets in command arguments, image layers, logs, or artifacts.
- The S4 rollout restart is orchestrated by the server harness, never by this image.
- No candidate, HA/DR, headroom, or multi-tenant-registration claim is made by this harness.
