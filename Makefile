GO      ?= go
PROFILE ?= profiles

.PHONY: test bench profile

# test is the AGENTS.md definition of done, minus the tag.
test:
	$(GO) test ./... -race
	$(GO) vet ./...
	@test -z "$$(gofmt -l .)" || { echo "gofmt needed:"; gofmt -l .; exit 1; }

# bench is the load generator: every suite, allocations included.
# Benchmarks skip under plain `go test`, so this is the only way numbers happen.
bench:
	$(GO) test ./... -run '^$$' -bench . -benchmem

# profile captures evidence for the suites the plan expects to matter.
# pprof decides which function is guilty; the target only says where to look.
profile:
	@mkdir -p $(PROFILE)
	$(GO) test ./internal/store -run '^$$' -bench 'Benchmark(Save|Heartbeat)' -benchtime 2s -cpuprofile $(PROFILE)/store.cpu -memprofile $(PROFILE)/store.mem
	$(GO) test ./internal/worker -run '^$$' -bench BenchmarkHandle -benchtime 2s -cpuprofile $(PROFILE)/worker.cpu -memprofile $(PROFILE)/worker.mem
	$(GO) test ./cmd/forge -run '^$$' -bench BenchmarkPipeline -benchtime 2s -cpuprofile $(PROFILE)/pipeline.cpu -memprofile $(PROFILE)/pipeline.mem
	@echo "next: $(GO) tool pprof -top $(PROFILE)/store.cpu   (then -list <func>)"
