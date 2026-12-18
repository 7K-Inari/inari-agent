# Agent fleet protocol load harness

`agentfleet` runs Inari's real agent lifecycle rather than a second protocol implementation. Each bulk identity uses `controller.AgentReconciler`, persisted registration, `KubeSecretReader`, the real OAuth2 token source and ConnectRPC client, the capability aggregator, and the real command dispatcher/ACK path. Only watchers, status/addon inputs, apply latency, and already-provisioned bulk credentials are synthetic.

The 100-agent bulk mode represents **100 protocol identities, not 100 independent tenant clusters**. Registration provisioning is measured separately by one real released-agent/ESO/Vault canary. Bulk pods require no Kubernetes API token and run no Kubernetes watchers.

## Offline verification

```sh
go test ./test/load/agentfleet/...
go test -race ./test/load/agentfleet/...
go build ./test/load/agentfleet/cmd/agentfleet
docker build -f test/load/agentfleet/Dockerfile -t agentfleet:dev .
```

The protocol test uses an in-process OAuth2 endpoint and h2c EventStream server. It covers a real bearer token, handshake, forced resync with an empty terminal full-sync chunk, duplicate command delivery, duplicate ACKs, and exactly one visible effect.

## Bulk run

The server-side orchestrator supplies a captured real-agent dataset and one identity JSON per shard. The identities file is mounted as a Kubernetes Secret and is never printed. All live runs require the disposable `inari-e2e` / `inari-e2e.7kgroup.org` target and a mounted control token.

```sh
agentfleet run \
  --dataset=/fixtures/dataset.json \
  --identities=/run/secrets/identities.json \
  --control-token-file=/run/secrets/control-token \
  --scenario=S1 --shard-index=0 --shard-count=4
```

`/healthz` and `/readyz` are unauthenticated probe endpoints. `/summary` and `/reconnect` require `Authorization: Bearer <control-token>`. Per-agent values exist only in sanitized JSON, never as Prometheus labels.

## Real-registration shape observer

First install the existing released agent chart and prove its registration/ESO/Vault path. Then switch the observer image with `AGENTFLEET_MODE=shape`, preserving the registration ConfigMap and ESO Secret. The observer uses the production watcher set and real status/addon streamers for a fixed 15-minute capture.

```sh
agentfleet shape \
  --control-plane=https://inari-e2e.7kgroup.org \
  --tenant-id=org:e2e --namespace=e2e-<run>-load-canary \
  --control-token-file=/run/secrets/control-token \
  --metrics-bind-address=:8080 --health-probe-bind-address=:8081
```

The chart's health/metrics arguments are accepted. Raw `/shape` and its summary require the control token; pending or empty captures return conflict and block live dataset generation. Raw shape templates belong only in access-controlled external storage.

## Safety

- No production agent logic or thresholds are changed here.
- Do not use `shape-minimal.json` or other offline fixtures as live evidence.
- Do not pass secrets in command arguments, image layers, logs, or artifacts.
- The S4 rollout restart is orchestrated by the server harness, never by this image.
- No candidate, HA/DR, headroom, or multi-tenant-registration claim is made by this harness.
