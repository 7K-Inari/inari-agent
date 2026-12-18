IMG ?= ghcr.io/7k-inari/inari-agent:latest
CONTAINER_TOOL ?= docker
KUSTOMIZE ?= kustomize

.PHONY: build
build:
	go build -o bin/manager ./cmd

.PHONY: test
test:
	go test ./... -coverprofile cover.out

.PHONY: test-footprint
test-footprint:
	hack/check-footprint_test.sh

# envtest assets for the adoption e2e (real apiserver; the test skips
# gracefully when no binaries are found).
.PHONY: envtest
envtest:
	go run sigs.k8s.io/controller-runtime/tools/setup-envtest@latest use -p path

# Live in-place adoption e2e: kind + ArgoCD + helm cert-manager (manual/
# nightly; not PR-gated). Requires docker, kind, kubectl, helm.
.PHONY: test-e2e-adoption
test-e2e-adoption:
	hack/e2e-addon-adoption.sh

.PHONY: vet
vet:
	go vet ./...

.PHONY: lint
lint:
	golangci-lint run

.PHONY: manifests
manifests: ## Render the single install manifest to dist/install.yaml
	mkdir -p dist
	$(KUSTOMIZE) build config/default > dist/install.yaml

.PHONY: docker-build
docker-build:
	$(CONTAINER_TOOL) build -t ${IMG} .

# Footprint budget guard (plan §5.3, §12.1/4):
#   - manifest container limits must not exceed 100m CPU / 512Mi memory
#   - image size must not exceed 100MB (the same image carries the manager and
#     tunnel-agent binaries; raise only with a documented reason in this Makefile)
.PHONY: footprint-guard
footprint-guard:
	hack/check-footprint.sh --image ${IMG}

.PHONY: tidy
tidy:
	go mod tidy
