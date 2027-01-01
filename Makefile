# Every bug compatibility tag (docs/guides/bug-compatibility.md).
BUG_TAGS = ceph_bug_55304,ceph_bug_63373,ceph_bug_68853,ceph_bug_72380,ceph_bug_74579,ceph_bug_76967,ceph_bug_79803
# Three of them change rgw/multisite. These are the combinations besides all three.
MULTISITE_TAGS = ceph_bug_63373 ceph_bug_74579 ceph_bug_79803 ceph_bug_74579,ceph_bug_79803
MULTISITE_TESTS = $(MULTISITE_TAGS:%=test-multisite/%)

.PHONY: $(MULTISITE_TESTS) test integration goceph-vet goceph-images goceph-linux check pre-push race vet lint lint-product lint-format compile-check python container-scripts actionlint vulncheck mutation

# Everything that needs no Docker. Integration tests skip themselves under
# -short. The bug compatibility builds change the packages they are for: one
# build has every tag for all of these packages, and the other combinations of
# rgw/multisite run at the same time, because its tests mostly wait.
test:
	CGO_ENABLED=0 go test -mod=readonly -short ./...
	CGO_ENABLED=0 go test -mod=readonly -short -tags=$(BUG_TAGS) ./ceph/ ./cephfs/mirror/ ./internal/integration/ ./rbd/mirror/ ./rgw/multisite/
	$(MAKE) --no-print-directory -j4 $(MULTISITE_TESTS)

$(MULTISITE_TESTS): test-multisite/%:
	CGO_ENABLED=0 go test -mod=readonly -short -tags=$* ./rgw/multisite/

# Integration tests start real clusters with Docker. TESTS takes the words of
# tests.py: smoke, all, an area such as rgw, or test names such as 'TestRGW*'.
#   make integration TESTS=rgw RELEASE=19.2.8
TESTS ?= smoke
RELEASE ?=
integration:
	set -f; python3 .github/scripts/tests.py run $(TESTS) $(if $(RELEASE),--release $(RELEASE))

check: test race vet compile-check

# What Code checks runs on a pull request, except the vulnerability scan.
pre-push: check lint python container-scripts actionlint

race:
	CGO_ENABLED=1 go test -mod=readonly -short -race ./...

vet:
	CGO_ENABLED=0 go vet -mod=readonly ./...

# The first line checks which code may import test support and which
# declarations it may hold (docs/contributing/testing.md#test-only-code), the
# second that each test double declares its class
# (docs/contributing/test-double-inventory.md), the third that everything
# compiles with the bug compatibility builds, and the last two that the AWS SDK
# probe and the walkthroughs, modules of their own, compile. They leave out the
# walkthroughs with go-ceph, which need cgo and the Ceph libraries: goceph-vet
# compiles those. No job runs the walkthroughs against Ceph.
compile-check:
	CGO_ENABLED=0 go run -mod=readonly ./internal/tools/testsupportcheck
	CGO_ENABLED=0 go run -mod=readonly ./internal/tools/testdoublecheck
	CGO_ENABLED=0 go vet -mod=readonly -tags=$(BUG_TAGS) ./...
	cd internal/integration/awssdk/probe && CGO_ENABLED=0 GOWORK=off go vet -mod=readonly ./...
	cd walkthrough && CGO_ENABLED=0 GOWORK=off go vet -mod=readonly ./...

python:
	python3 .github/scripts/check_links.py
	python3 -m unittest discover -s .github/scripts -p 'test_*.py'
	python3 -m unittest discover -s scripts/desktop -p 'test_*.py'
	python3 -m unittest discover -s internal/integration/goceph -p test_run.py

# The Python and shell programs that run inside Ceph containers, against the
# oldest Python of an accepted image
# (docs/contributing/testing.md#python-and-shell-programs-in-containers).
container-scripts:
	pipx run .github/scripts/check_container_scripts.py

# Syntax of the workflows. actionlint does not know the cache-mode key yet.
actionlint:
	go run github.com/rhysd/actionlint/cmd/actionlint@v1.7.12 -shellcheck= -pyflakes= \
		-ignore 'unexpected key "cache-mode" for "(workflow|job)" section'

# The programs that use go-ceph need cgo and the Ceph client libraries, so they
# are compiled in the official image of a release, by default the one that pull
# requests use. Their modules stay separate from this library's dependencies.
#   goceph-vet     compiles the go-ceph walkthroughs and the probe; starts no Ceph
#   goceph-images  builds the client and runner images of the consumer check
#   goceph-linux   runs the consumer check with them on the Docker Linux host
#   make goceph-images goceph-linux RELEASE=19.2.8
GOCEPH_RELEASE = $(or $(RELEASE),$(shell cd .github/scripts && python3 -c 'import tests; print(tests.RELEASES[0])'))
GOCEPH_BUILD = docker build --progress=plain -f internal/integration/goceph/Dockerfile --build-arg CEPH_RELEASE=$(GOCEPH_RELEASE)

goceph-vet:
	$(GOCEPH_BUILD) --target vet --output type=cacheonly .

goceph-images:
	$(GOCEPH_BUILD) --target client -t ceph-testcontainers-goceph:$(GOCEPH_RELEASE)-client .
	$(GOCEPH_BUILD) --target runner -t ceph-testcontainers-goceph:$(GOCEPH_RELEASE)-runner .

goceph-linux:
	python3 internal/integration/goceph/run.py --release $(GOCEPH_RELEASE)

# Go vulnerability check, as in the Code checks workflow. govulncheck's JSON
# mode exits 0 even with findings, so .github/scripts/check_vulns.py applies
# the policy: a vulnerable symbol or package that the code reaches fails, one
# only in a required module is listed. The scanner is built for the host with
# the current toolchain, and each scan loads the packages of its platform. The
# nested go-ceph probe module, which needs cgo, and the nested AWS SDK probe
# module get a module scan. The walkthroughs are all tests, so their packages are
# scanned. That leaves out the ones with go-ceph, which need cgo, so the module
# gets a module scan too. That scan sees no test files by itself, so it gets
# their imports from overlay_test_imports.py.
GOVULNCHECK ?= golang.org/x/vuln/cmd/govulncheck@v1.9.0
VULNCHECK_DIR ?= artifacts/vulncheck
VULNCHECK_SCANS ?= linux/amd64 linux/arm64 darwin/arm64

vulncheck:
	mkdir -p $(VULNCHECK_DIR)/bin
	GOBIN=$(abspath $(VULNCHECK_DIR)/bin) GOFLAGS= go install $(GOVULNCHECK)
	status=0; for platform in $(VULNCHECK_SCANS); do \
		name=$$(echo "$$platform" | tr / -); \
		echo "== govulncheck $$platform"; \
		GOOS=$${platform%/*} GOARCH=$${platform#*/} CGO_ENABLED=0 GOWORK=off GOFLAGS=-mod=readonly \
			$(VULNCHECK_DIR)/bin/govulncheck -format json -test ./... \
			> $(VULNCHECK_DIR)/$$name.json || status=1; \
		python3 .github/scripts/check_vulns.py $(VULNCHECK_DIR)/$$name.json || status=1; \
	done; \
	echo "== govulncheck module scan of internal/integration/goceph/probe"; \
	(cd internal/integration/goceph/probe && GOOS=linux GOARCH=amd64 CGO_ENABLED=1 GOWORK=off GOFLAGS=-mod=readonly \
		$(abspath $(VULNCHECK_DIR)/bin/govulncheck) -format json -scan module) > $(VULNCHECK_DIR)/goceph-probe-module.json || status=1; \
	python3 .github/scripts/check_vulns.py $(VULNCHECK_DIR)/goceph-probe-module.json || status=1; \
	echo "== govulncheck module scan of internal/integration/awssdk/probe"; \
	(cd internal/integration/awssdk/probe && CGO_ENABLED=0 GOWORK=off GOFLAGS=-mod=readonly \
		$(abspath $(VULNCHECK_DIR)/bin/govulncheck) -format json -scan module) > $(VULNCHECK_DIR)/awssdk-probe-module.json || status=1; \
	python3 .github/scripts/check_vulns.py $(VULNCHECK_DIR)/awssdk-probe-module.json || status=1; \
	echo "== govulncheck walkthrough"; \
	(cd walkthrough && CGO_ENABLED=0 GOWORK=off GOFLAGS=-mod=readonly \
		$(abspath $(VULNCHECK_DIR)/bin/govulncheck) -format json -test ./...) > $(VULNCHECK_DIR)/walkthrough.json || status=1; \
	python3 .github/scripts/check_vulns.py $(VULNCHECK_DIR)/walkthrough.json || status=1; \
	echo "== govulncheck module scan of walkthrough"; \
	(cd walkthrough && export GOOS=linux GOARCH=amd64 CGO_ENABLED=1 GOWORK=off GOFLAGS=-mod=readonly && \
		overlay=$$(python3 ../.github/scripts/overlay_test_imports.py --require github.com/ceph/go-ceph $(abspath $(VULNCHECK_DIR))) && \
		GOFLAGS="$$GOFLAGS -overlay=$$overlay" \
		$(abspath $(VULNCHECK_DIR)/bin/govulncheck) -format json -scan module) > $(VULNCHECK_DIR)/walkthrough-module.json || status=1; \
	python3 .github/scripts/check_vulns.py $(VULNCHECK_DIR)/walkthrough-module.json || status=1; \
	exit $$status

# Opt-in mutation measurement of selected unit-tested files with the pinned
# Gremlins release (docs/contributing/testing.md#measuring-mutations-of-selected-code).
# No check or CI job runs it. MUTATION_TARGET is a package directory and
# MUTATION_FILES the comma-separated files under it to mutate.
MUTATION_TARGET ?=
MUTATION_FILES ?=
MUTATION_TIMEOUT ?= 10m
MUTATION_OUTPUT ?= artifacts/mutation/report.json

mutation:
	@test -n '$(MUTATION_TARGET)' || { echo 'MUTATION_TARGET is required' >&2; exit 1; }
	@test -n '$(MUTATION_FILES)' || { echo 'MUTATION_FILES is required' >&2; exit 1; }
	go run -mod=readonly ./internal/tools/mutationmeasure -target '$(MUTATION_TARGET)' -files '$(MUTATION_FILES)' -timeout '$(MUTATION_TIMEOUT)' -o '$(MUTATION_OUTPUT)'

# golangci-lint v2.15.0 with .golangci.yml, as in the Code checks workflow,
# which runs the first line through an action.
lint:
	golangci-lint run --timeout=15m ./...
	$(MAKE) --no-print-directory lint-product lint-format

# Finds declarations of product code that only tests use: with tests, unused
# counts their uses too.
lint-product:
	golangci-lint run --timeout=15m --tests=false --enable-only=unused ./...

# Checks the format of every Go file, also of those the runs above leave out: the
# bug compatibility builds, other platforms and the nested modules.
lint-format:
	golangci-lint fmt --diff
