.PHONY: test check run-server minio bench proto tools

test:
	SIS3_TEST_DATABASE_URL="$${SIS3_TEST_DATABASE_URL:-postgres://sis3:sis3_local_password@127.0.0.1:15432/sis3?sslmode=disable}" go test -race ./...

check: test
	go vet ./...

run-server:
	DATABASE_URL="$${DATABASE_URL:-postgres://sis3:sis3_local_password@127.0.0.1:15432/sis3?sslmode=disable}" go run ./cmd/server

.PHONY: postgres-up postgres-stop migrate
postgres-up:
	docker compose -f compose.postgres.yaml up -d --wait

postgres-stop:
	docker compose -f compose.postgres.yaml stop postgres

migrate:
	DATABASE_URL="$${DATABASE_URL:-postgres://sis3:sis3_local_password@127.0.0.1:15432/sis3?sslmode=disable}" go run ./cmd/migrate

.PHONY: sis3-seed sis3-plans sis3-baseline sis3-cursor sis3-tune sis3-replica-up sis3-replica-stop
sis3-seed:
	python3 scripts/sis3-baseline.py --phase seed

sis3-plans:
	python3 scripts/sis3-baseline.py --phase plans

sis3-baseline:
	python3 scripts/sis3-baseline.py --phase bench

sis3-cursor:
	python3 scripts/sis3-cursor.py

sis3-tune:
	python3 scripts/sis3-tune.py "$(STAGE)"

sis3-replica-up:
	sh scripts/sis3-replica-up.sh

sis3-replica-stop:
	docker compose -f compose.postgres.yaml -f compose.replica.yaml stop postgres-replica

minio:
	docker compose up -d

bench:
	./scripts/measure.sh

# Generated .pb.go files are committed: ordinary builds need no protoc.
# Install protoc separately, or use the project-local .tools/protoc/bin/protoc.
PROTOC ?= $(shell command -v protoc 2>/dev/null || echo .tools/protoc/bin/protoc)
proto: tools
	PATH="$(CURDIR)/.tools/bin:$$PATH" $(PROTOC) --go_out=. --go_opt=module=github.com/DaurenZh/SIS2 --go-grpc_out=. --go-grpc_opt=module=github.com/DaurenZh/SIS2 api/image/v1/image.proto

tools:
	mkdir -p .tools/bin
	GOBIN="$(CURDIR)/.tools/bin" go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.6
	GOBIN="$(CURDIR)/.tools/bin" go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.5.1

.PHONY: monitoring-up monitoring-down load-rest load-grpc
monitoring-up:
	docker compose --profile monitoring up -d prometheus grafana

# Stop only monitoring; leave MinIO and stored data available.
monitoring-down:
	docker compose stop prometheus grafana

load-rest:
	docker compose run --rm -e PROTOCOL=rest k6

load-grpc:
	docker compose run --rm -e PROTOCOL=grpc k6
