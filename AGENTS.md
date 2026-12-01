# inari-agent — Agent Guide

Tenant-cluster controller for Inari: registration/bootstrap, capability discovery watches, gRPC client, GitOps renderer, ArgoCD command proxy, status streamer (plan §5.3).

Stack: Go, controller-runtime / kubebuilder

## Key architecture constraints
- **Outbound-only** bidirectional gRPC stream to the control plane (argocd-agent model); control plane never connects in (§5.3).
- Registration: one-time TTL'd token → per-cluster Keycloak OIDC client (client-credentials, short-lived JWT, hardcoded `cluster_id` claim); bootstrap token forgotten after exchange; client secret delivered via ESO — never in git (§5.3).
- Capability discovery watches: CRDs (OpenAPI v3 schemas), OLM CSVs, Crossplane XRDs/Compositions/providers, Helm releases, KRO RGDs, cluster metadata → `capability-update` events (§5.3).
- Addon discovery + registration (Feature C): `internal/addonscan` watches `owner=helm` Secrets metadata-only, matches the known-addon table, and reports `EVENT_TYPE_REPORT_ADDONS` structpb bridge events; addon Application/ApplicationSet registrations arrive as `EVENT_TYPE_REGISTER_ARGOCD_APP_MANIFEST` / `EVENT_TYPE_REGISTER_ARGOCD_APPSET` bridge commands (`internal/command/bridge.go`) whose rendered manifests are upserted verbatim (`argocd.EnsureApplicationManifest`/`EnsureApplicationSet`) — this carries multi-source helm apps and TakeOwnership that the pinned proto contract cannot express. ArgoCD object names lowercase the ULID (RFC 1123). envtest-backed e2e: `internal/controller/adoption_envtest_test.go` (binaries via `make envtest` or KUBEBUILDER_ASSETS); live kind+ArgoCD validation: `make test-e2e-adoption` (not PR-gated).
- **Footprint budget: ≤ 100m CPU / 512Mi memory — enforced in CI** (§5.3, §12.1/4). Memory raised 128→512Mi after measured cgroup OOMs during the capability watchers' initial LIST on CRD-heavy clusters.
- Idempotent command handlers; at-least-once delivery; checksum-based resync on reconnect (§5.2 Agent Gateway, §5.3).
- Brownfield default: pre-existing resources are **observe-only** unless explicitly adopted (§5.3, §11/3).
- Agent RBAC: dedicated tenant-scoped ServiceAccount; watches read-only; mutations limited to Inari-managed namespaces/resources (§5.3).
- Protocol protos come from the `inari-api` repo — pin its versioned packages (§6).
- Second binary: `cmd/inari-tunnel-agent` (kubectl tunnel relay, plan §8) dials out to inari-kubeproxy and relays to the tenant apiserver with hub-minted `Impersonate-*` headers; its SA holds only `impersonate` on users/groups/uids — **never merge** that grant into the inari-agent SA. Same image, `command: ["/inari-tunnel-agent"]` in the tunnel Deployment.

## Conventions
- Conventional Commits; SemVer releases; container images/artifacts cosign-signed (once CI exists).
- Releases are automated via release-please v5.0.0 / release-please 17.6.0 in manifest PR-only mode (see docs/release.md): `release-please.yml` opens/updates the Release PR → maintainer merges → sole `release.yml` detector creates tag/GitHub Release and publishes GHCR image + cosign/SBOM/SLSA, install manifest, Helm chart OCI, and source/digest metadata. Stable and `X.Y.Z-rc.N` channels share that gate; RC images retain the `v` prefix, charts stay unprefixed, and neither moves `latest`. Enable RCs only by changing package `prerelease` to true; never hand-create tags/Releases, edit the manifest, or set production `agent.recommended` to an RC. Edge releases remain in `edge.yml` and are not bundle E2E inputs.
- Write tests for new behavior; keep changes minimal and focused.
- Canonical architecture & development plan: https://github.com/7K-Inari/inari-docs/blob/main/docs/architecture/inari-platform-plan.md (section references below point into it).

## Platform design principles (apply everywhere)
1. Tenant-aware to the core — every object carries a tenant ID; every API decision is tenant-scoped.
2. Zero tenant credentials on the hub — no tenant kubeconfigs or cloud keys in the control plane.
3. Pull, never push — agents dial out; the control plane never initiates connections into tenant networks.
4. Desired state, eventually reconciled — GitOps/CR-based mutations, not imperative RPCs.
5. The catalog is a projection of reality — capabilities are discovered, not declared.
6. Small kernel, everything else extension.
7. Modular monolith first — strict internal module boundaries.
