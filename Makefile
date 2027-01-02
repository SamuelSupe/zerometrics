SHELL := /bin/bash
.DEFAULT_GOAL := build
export ZMBASE ?= $(HOME)/.cache/zerometrics
export CARGO_TARGET_DIR ?= $(ZMBASE)/target
export PATH := $(ZMBASE)/bin:$(PATH)
export GOMAXPROCS ?= 4
export TOKIO_WORKER_THREADS ?= 4
BIN := $(CARGO_TARGET_DIR)/release
REPORTS := $(ZMBASE)/reports
TARGET ?= x86_64-unknown-linux-gnu
DOCKER_IMAGE ?= zerometrics:0.7.0
DOCKERFILE ?= deploy/docker/Dockerfile
ALL_BINS := --bin zerometrics --bin zm-storage --bin zm-insert --bin zm-select --bin zm-ops
cross-package cross-pkg-all: export CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_LINKER ?= x86_64-linux-gnu-gcc
cross-package cross-pkg-all: export CARGO_TARGET_AARCH64_UNKNOWN_LINUX_GNU_LINKER ?= aarch64-linux-gnu-gcc

.PHONY: env tools setup build build-all zeroagent test-zeroagent bench lint unit leaves linked api faults compat verify package cross-package pkg-tar pkg-deb pkg-rpm pkg-helm pkg-all cross-pkg-all docker-build

env:
	@grep -qi orbstack /proc/sys/kernel/osrelease || { echo 'Run make inside OrbStack Linux.' >&2; exit 1; }
	@mkdir -p "$(ZMBASE)/bin" "$(REPORTS)"

tools: env
	python3 scripts/tools.py

setup: env
	python3 scripts/tools.py --tests
	cargo fetch --locked --target "$$(rustc -vV | awk '/^host:/{print $$2}')"
	cd bench && go mod download

build: env
	zero version
	cargo build --release --locked --bin zerometrics
	"$(BIN)/zerometrics" --version

build-all: env
	zero version
	cargo build --release --locked $(ALL_BINS) --bin zeroagent
	"$(BIN)/zerometrics" --version
	"$(BIN)/zeroagent" --version

zeroagent: env
	zero version
	cargo build --release --locked --bin zeroagent
	"$(BIN)/zeroagent" --version
	"$(BIN)/zeroagent" --check-config --config packaging/systemd/zeroagent.yaml

test-zeroagent: env
	cargo test --locked -p zm-agent --lib

bench: env
	cargo build --release --locked --features bench --bins
	cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$(ZMBASE)/bin/zmbench" .
	cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$(ZMBASE)/bin/zmmixed" ./cmd/zmmixed

lint: env
	cargo fmt --all --check
	cargo clippy --workspace --locked --all-targets --features bench,fault-injection,profile-kernels -- -D warnings
	@test -z "$$(gofmt -l bench/*.go bench/cmd/*/*.go bench/internal/tenant/*.go tests/compat/*.go)"
	python3 scripts/vet.py

unit: env
	cargo test --workspace --locked --lib --features bench
	cd bench && go test -mod=readonly ./...
	python3 -m unittest discover -s bench -p 'test_*.py'

leaves: env
	bash tests/leaves.sh

linked: build
	python3 tests/linked.py "$(BIN)/zerometrics" > "$(REPORTS)/linked.json"

api: build
	python3 tests/e2e.py --binary "$(BIN)/zerometrics"
	python3 tests/columns.py --binary "$(BIN)/zerometrics"
	python3 tests/batch.py --binary "$(BIN)/zerometrics"
	"$(ZMBASE)/py/bin/python" tests/otlp.py --binary "$(BIN)/zerometrics"

faults: env
	cargo build --locked --features fault-injection --bin zerometrics
	python3 tests/crash.py --binary "$(CARGO_TARGET_DIR)/debug/zerometrics"

compat: build
	bash tests/compat/export.sh "$(ZMBASE)/sources/prometheus" "$(REPORTS)/corpus.jsonl"
	(cd "$(ZMBASE)/sources/prometheus" && GOWORK=off go run -mod=readonly "$(CURDIR)/tests/compat/features.go") > "$(REPORTS)/features.json"
	python3 tests/compat/compare.py --binary "$(BIN)/zerometrics" --corpus "$(REPORTS)/corpus.jsonl" --features "$(REPORTS)/features.json" --report "$(REPORTS)/diff.jsonl"
	bash tests/compat/compliance.sh "$(ZMBASE)/sources/compliance" "$(BIN)/zerometrics" > "$(REPORTS)/compliance.log" || { tail -50 "$(REPORTS)/compliance.log"; exit 1; }
	tail -2 "$(REPORTS)/compliance.log"
	python3 tests/compat/differential.py --binary "$(BIN)/zerometrics" --prom-src "$(ZMBASE)/sources/prometheus"

verify: lint leaves unit linked api faults compat

.PHONY: cluster-setup cluster-smoke cluster-check cluster-compat cluster-compat-async cluster-compat-handoff cluster-load cluster-scale cluster-tiered
cluster-setup: env
	python3 scripts/tools.py --cluster
	cargo fetch --locked --target "$$(rustc -vV | awk '/^host:/{print $$2}')"
	cd bench && go mod download

cluster-smoke: build
	"$(ZMBASE)/py/bin/python" tests/cluster/cluster.py --binary "$(BIN)/zerometrics" --shards 64

cluster-check: tenant-bin
	bash tests/cluster/run.sh "$(CARGO_TARGET_DIR)/cluster-test/zerometrics"

.PHONY: tenant-bin tenancy-check object-check tenant-faults minio-check upgrade-check migration-check verify-05
tenant-bin: env
	cargo build --locked --bin zerometrics --profile cluster-test --features profile-kernels,fault-injection

tenant_case = ZM_INDEXED_LOG=1 "$(ZMBASE)/py/bin/python" -u tests/$(1).py --binary "$(CARGO_TARGET_DIR)/cluster-test/zerometrics" $(2)

tenancy-check: tenant-bin
	$(call tenant_case,multi)
	$(call tenant_case,gateway)
	$(call tenant_case,policies)
	$(call tenant_case,resources)
	$(call tenant_case,governance)
	$(call tenant_case,ha)
	$(call tenant_case,remote_read)

migration-check: tenant-bin
	$(call tenant_case,migrate)
	$(call tenant_case,native_migration)

upgrade-check: tenant-bin build
	$(call tenant_case,cluster/upgrade,--candidate "$(BIN)/zerometrics")

object-check: tenant-bin
	$(call tenant_case,objects)
	$(call tenant_case,objects,--cluster)
	$(call tenant_case,tenant_backup)
	$(call tenant_case,tenant_backup,--cluster)
	$(call tenant_case,lifecycle)
	$(call tenant_case,lifecycle,--cluster --wait-snapshots)
	$(call tenant_case,lifecycle,--cluster --damage)
	$(call tenant_case,raw_archive)

tenant-faults: tenant-bin
	$(call tenant_case,archive_faults)
	$(call tenant_case,restore_recovery)
	$(call tenant_case,lifecycle,--kill purge_before_delete)
	$(call tenant_case,lifecycle,--kill purge_after_delete)
	$(call tenant_case,lifecycle,--kill purge_after_tombstone)

minio-check: tenant-bin
	$(call tenant_case,objects,--minio)
	$(call tenant_case,objects,--cluster --minio)
	$(call tenant_case,tenant_backup,--minio)
	$(call tenant_case,tenant_backup,--cluster --minio)
	$(call tenant_case,lifecycle,--minio)
	$(call tenant_case,lifecycle,--cluster --minio)
	$(call tenant_case,minio_lifecycle)
	$(call tenant_case,raw_archive,--minio)

# The compatibility runners export to a common corpus and start local services.
.NOTPARALLEL: verify-05
verify-05: verify cluster-check cluster-compat cluster-compat-async cluster-compat-handoff tenancy-check object-check tenant-faults minio-check migration-check upgrade-check
	cd bench && go run -mod=readonly ../tests/compat/inputs.go "$(abspath $(REPORTS))"/{,cluster/,cluster-async/,cluster-handoff/}corpus.jsonl

cluster-compat: build
	bash tests/cluster/compat.sh "$(BIN)/zerometrics" "$(REPORTS)/cluster"

cluster-compat-async: build
	ZM_COMPAT_WRITE_MODE=async ZM_GROUPED_LOG=1 ZM_INDEXED_LOG=1 \
	  bash tests/cluster/compat.sh "$(BIN)/zerometrics" "$(REPORTS)/cluster-async"

cluster-compat-handoff: build
	ZM_COMPAT_WRITE_MODE=all ZM_COMPAT_HANDOFF=1 \
	  bash tests/cluster/compat.sh "$(BIN)/zerometrics" "$(REPORTS)/cluster-handoff"

CLUSTER_SECONDS ?= 15
cluster-load: build
	cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$(ZMBASE)/bin/zmclusterbench" .
	"$(ZMBASE)/py/bin/python" bench/cluster/run.py --binary "$(BIN)/zerometrics" --sender "$(ZMBASE)/bin/zmclusterbench" --seconds "$(CLUSTER_SECONDS)" --report "$(REPORTS)/cluster-load.json"

CLUSTER_SCALE_NAME ?= cluster-scale
cluster-scale: build
	cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$(ZMBASE)/bin/zmclusterbench" .
	"$(ZMBASE)/py/bin/python" bench/cluster/scale.py --binary "$(BIN)/zerometrics" --sender "$(ZMBASE)/bin/zmclusterbench" --report "$(REPORTS)/$(CLUSTER_SCALE_NAME).json" $(CLUSTER_SCALE_ARGS)
	python3 bench/cluster/check_scale.py "$(REPORTS)/$(CLUSTER_SCALE_NAME).json"

CLUSTER_TIERED_NAME ?= cluster-tiered
cluster-tiered: build
	cd bench && go build -mod=readonly -buildvcs=false -trimpath -o "$(ZMBASE)/bin/zmclusterbench" .
	ZM_INDEXED_LOG=1 "$(ZMBASE)/py/bin/python" -u bench/cluster/tiered.py --binary "$(BIN)/zerometrics" --sender "$(ZMBASE)/bin/zmclusterbench" --report "$(REPORTS)/$(CLUSTER_TIERED_NAME).json" $(CLUSTER_TIERED_ARGS)
	python3 bench/cluster/check_tiered.py "$(REPORTS)/$(CLUSTER_TIERED_NAME).json"

package: build
	python3 scripts/package.py --binary "$(BIN)/zerometrics" --out out

cross-package: env
	cargo build --release --locked --bin zerometrics --target "$(TARGET)"
	python3 scripts/package.py --binary "$(CARGO_TARGET_DIR)/$(TARGET)/release/zerometrics" --out out

pkg-tar: build-all
	python3 scripts/package.py --binary "$(BIN)/zerometrics" --out out --format tar

pkg-deb: build-all
	python3 scripts/package.py --binary "$(BIN)/zerometrics" --out out --format deb

pkg-rpm: build-all
	python3 scripts/package.py --binary "$(BIN)/zerometrics" --out out --format rpm

pkg-helm: env
	mkdir -p out
	helm lint deploy/helm/zerometrics
	helm package deploy/helm/zerometrics -d out
	cd out && for f in zerometrics-*.tgz; do [ -f "$$f" ] && sha256sum "$$f" > "$$f.sha256"; done

pkg-all: build-all pkg-helm
	python3 scripts/package.py --binary "$(BIN)/zerometrics" --out out --format all

cross-pkg-all: env
	cargo build --release --locked $(ALL_BINS) --target "$(TARGET)"
	python3 scripts/package.py --binary "$(CARGO_TARGET_DIR)/$(TARGET)/release/zerometrics" --out out --format all

docker-build: env
	docker build -f "$(DOCKERFILE)" -t "$(DOCKER_IMAGE)" .
