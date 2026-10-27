.PHONY: all build check test db-start db-stop db-reset migrate verify stream plan e2e

all: check build

build:
	cargo build --release

check:
	cargo check --workspace

test:
	cargo test --workspace

db-start:
	docker compose -f docker/docker-compose.yml up -d --wait
	@echo "MongoDB replica set and target are ready!"

db-stop:
	docker compose -f docker/docker-compose.yml down

db-reset:
	docker compose -f docker/docker-compose.yml down -v --remove-orphans

migrate:
	cargo run --bin mongo-stream -- migrate \
		--source "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true" \
		--target "mongodb://localhost:27018/?directConnection=true" \
		--db test \
		--collection benchmark \
		--concurrency 4 \
		--chunk-size-mb 32

verify:
	cargo run --bin mongo-stream -- verify \
		--source "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true" \
		--target "mongodb://localhost:27018/?directConnection=true" \
		--db test \
		--collection benchmark

stream:
	cargo run --bin mongo-stream -- stream \
		--source "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true" \
		--target "mongodb://localhost:27018/?directConnection=true" \
		--db test \
		--collection benchmark

plan:
	cargo run --bin mongo-stream -- plan \
		--source "mongodb://localhost:27017/?replicaSet=rs0&directConnection=true" \
		--db test \
		--collection benchmark \
		--chunk-size-mb 32

e2e: build
	bash test/test-migration.sh
