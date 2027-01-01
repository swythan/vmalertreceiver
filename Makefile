LINT_VERSION := v2.16.0
LINT := _build/tools/$(LINT_VERSION)/golangci-lint

.PHONY: fmt lint check

$(LINT):
	GOBIN="$(CURDIR)/$(@D)" go install github.com/golangci/golangci-lint/v2/cmd/golangci-lint@$(LINT_VERSION)

fmt: $(LINT)
	"$<" fmt ./...

lint: $(LINT)
	"$<" run ./...

check: lint
	go test ./...
