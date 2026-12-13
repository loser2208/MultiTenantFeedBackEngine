.PHONY: build test test-race vet up down serve demo fairness bench-apply eval-synthetic proto

build:
	go build -o bin/tributary ./cmd/tributary

# Integration tests share one Postgres/ClickHouse test database: run packages serially.
test:
	TRIBUTARY_REQUIRE_DB=1 go test -p 1 -count=1 ./...

test-race:
	TRIBUTARY_REQUIRE_DB=1 go test -p 1 -race -count=1 ./...

vet:
	go vet ./...
	@test -z "$$(gofmt -l .)" || (gofmt -l . && exit 1)

up:
	./scripts/dev-up.sh

down:
	./scripts/dev-down.sh

serve: build
	./bin/tributary serve

demo: build
	./bin/tributary tenant create --id acme --name "Acme Inc" --slack-secret demo-secret --api-key trb_demo_acme_key || true
	./bin/tributary tenant taxonomy --id acme --default
	./bin/tributary demo --tenant acme --key trb_demo_acme_key --slack-secret demo-secret

fairness: build
	./bin/tributary fairness --runs 5 --seconds 110 --warmup 10 --light-rate 2.3 --out results/fairness.json

bench-apply: build
	./bin/tributary bench-apply --workers 1,2,4,8,16 --messages 50000 --objects 10000

eval-synthetic: build
	./bin/tributary eval --synthetic 3000 --provider baseline

proto:
	protoc --go_out=. --go_opt=module=tributary proto/tributary/v1/feedback_event.proto
