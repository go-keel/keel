
# buf plugins are pinned in each buf.gen.yaml via go run ...@version, so no global install is needed.
# buf itself is pinned too: @latest would make different machines at different times generate different output,
# and the generated artifacts are committed.
# A code change is done when `make check test` passes; after changing code that talks to Redis, NATS, MySQL or
# PostgreSQL, also `make integration`.

# Static checks only, no tests. See scripts/check.sh.
.PHONY: check
check:
	@scripts/check.sh

# Unit tests; no server and no environment variable needed. See scripts/test.sh.
.PHONY: test
test:
	@scripts/test.sh

# Real-server tests, unit tests included; servers and variables are listed in scripts/integration.sh.
.PHONY: integration
integration:
	@scripts/integration.sh

# Git hooks do not travel with a clone; run once per clone.
.PHONY: init-hooks
init-hooks:
	git config core.hooksPath .githooks

.PHONY: init
init:
	go install github.com/bufbuild/buf/cmd/buf@v1.75.0

# Third-party .proto files come from scripts/sync-third-party.sh (pinned, via the Go module proxy), never from the Buf
# Schema Registry; generation reads the root buf.yaml workspace.
.PHONY: config
config:
	buf generate conf --template conf/buf.gen.yaml

.PHONY: proto
proto:
	scripts/sync-third-party.sh
	buf generate proto --template proto/buf.gen.yaml

.PHONY: lint
lint:
	buf lint
	@scripts/check-doc-links.sh

.PHONY: breaking
# Check proto for breaking changes against main, the release baseline. Structure only: field renames and number changes
# are caught; defaults, protovalidate rules and Go code are not. --exclude-imports so deleting a .proto does not also
# report third-party and google/protobuf files. Needs a local main; a fresh clone or CI fetches it: git fetch origin main:main.
breaking:
	@git rev-parse --verify --quiet refs/heads/main >/dev/null || { \
		echo "make breaking: no local 'main' branch to compare against (main is the release baseline)."; \
		echo "Fetch it first: git fetch origin main:main"; \
		exit 1; \
	}
	buf breaking --against '.git#branch=main' --exclude-imports
