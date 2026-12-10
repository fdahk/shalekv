GO ?= go
BIN ?= bin/shalekv

.PHONY: build test race vet fmt bench compare clean

build:
	$(GO) build -o $(BIN) ./cmd/shalekv

test:
	$(GO) test ./...

race:
	$(GO) test -race ./...

vet:
	$(GO) vet ./...

fmt:
	gofmt -w $$(find . -name '*.go' -not -path './vendor/*')

bench:
	$(GO) test ./internal/storage/lsm -bench=. -run '^$$'

compare:
	cd bench/compare && $(GO) run .

clean:
	rm -rf bin data
