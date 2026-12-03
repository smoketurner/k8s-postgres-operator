# Makefile for PostgreSQL Kubernetes Operator

# Image configuration
IMG ?= postgres-operator:latest
NAMESPACE ?= postgres-operator-system

# Tool binaries
KUBECTL ?= kubectl
CARGO ?= cargo

.PHONY: all build test install uninstall deploy undeploy run clean help

all: build

##@ Build

build: ## Build the operator binary
	$(CARGO) build --release

docker-build: ## Build the Docker image
	docker build --platform linux/amd64 -t 10.0.57.31:32000/$(IMG) .

docker-push: ## Push the Docker image
	docker push 10.0.57.31:32000/$(IMG)

##@ Development

run: ## Run the operator locally (uses current kubeconfig)
	RUST_LOG=info $(CARGO) run

fmt: ## Format code
	$(CARGO) fmt --all

lint: ## Run clippy lints
	$(CARGO) clippy --all-targets --all-features -- -D warnings

check: ## Run cargo check
	$(CARGO) check

##@ Testing

test: ## Run unit, proptest, and integration test binaries (non-ignored)
	$(CARGO) test

audit: ## Run security audit on dependencies
	$(CARGO) audit

test-integration: install ## Run integration tests (requires running cluster)
	$(CARGO) test --test integration -- --ignored

##@ Installation

install: install-crd install-rbac ## Install CRD and RBAC onto the cluster

install-crd: ## Install the CRDs
	$(KUBECTL) apply -f config/crd/

install-rbac: ## Install RBAC (creates namespace if needed)
	$(KUBECTL) apply -f config/deploy/namespace.yaml
	$(KUBECTL) apply -f config/rbac/

uninstall: uninstall-rbac uninstall-crd ## Uninstall CRD and RBAC from the cluster

uninstall-crd: ## Uninstall the CRDs
	$(KUBECTL) delete -f config/crd/ --ignore-not-found

uninstall-rbac: ## Uninstall RBAC
	$(KUBECTL) delete -f config/rbac/ --ignore-not-found
	$(KUBECTL) delete namespace $(NAMESPACE) --ignore-not-found

##@ Deployment

deploy: install docker-build ## Deploy the operator to the cluster
	$(KUBECTL) apply -f config/deploy/deployment.yaml
	$(KUBECTL) apply -f config/deploy/networkpolicy.yaml

undeploy: ## Undeploy the operator from the cluster
	$(KUBECTL) delete -f config/deploy/networkpolicy.yaml --ignore-not-found
	$(KUBECTL) delete -f config/deploy/deployment.yaml --ignore-not-found

##@ Samples

deploy-sample: ## Deploy a sample PostgresCluster (automatic failover)
	$(KUBECTL) apply -f config/samples/automatic-failover.yaml

delete-sample: ## Delete the sample PostgresCluster
	$(KUBECTL) delete -f config/samples/automatic-failover.yaml --ignore-not-found

##@ Cleanup

clean: ## Clean build artifacts
	$(CARGO) clean

clean-all: uninstall clean ## Uninstall from cluster and clean build artifacts

##@ Helm Chart

chart-sync-crds: ## Regenerate the chart's CRD templates from config/crd/
	@python3 hack/sync-chart-crds.py sync

chart-check: ## Verify the chart's CRD templates are in sync with config/crd/ (CI)
	@python3 hack/sync-chart-crds.py check

chart-lint: ## Run `helm lint` on the chart
	@helm lint charts/postgres-operator

chart-template: ## Render the chart with default values
	@helm template po charts/postgres-operator --namespace postgres-operator-system

##@ OLM Bundle

bundle-sync: ## Regenerate the OLM bundle under bundle/
	@python3 hack/sync-bundle.py sync

bundle-check: ## Verify the committed OLM bundle matches the source artifacts (CI)
	@python3 hack/sync-bundle.py check

bundle-validate: ## Run `operator-sdk bundle validate` against the committed bundle
	@operator-sdk bundle validate ./bundle

bundle-build: ## Build the OLM bundle container image (tag matches hack/sync-bundle.py)
	@docker build -f bundle.Dockerfile -t postgres-operator-bundle:2026.12.1 .

##@ Help

help: ## Display this help
	@awk 'BEGIN {FS = ":.*##"; printf "\nUsage:\n  make \033[36m<target>\033[0m\n"} /^[a-zA-Z_0-9-]+:.*?##/ { printf "  \033[36m%-20s\033[0m %s\n", $$1, $$2 } /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5) } ' $(MAKEFILE_LIST)
