DOCKER_TAG ?= latest

all: fmt-check lint test build

build:
	cargo build -p jocko

release:
	cargo build --release -p jocko

run:
	cargo run -p jocko -- broker --bootstrap

test:
	cargo test --workspace

lint:
	cargo clippy --workspace --all-targets -- -D warnings

fmt:
	cargo fmt --all

fmt-check:
	cargo fmt --all -- --check

clean:
	cargo clean

build-docker:
	docker build -t travisjeffery/jocko:$(DOCKER_TAG) .

# Brokers and Kafka clients run on a private Compose network (no published ports).
kafka-cli-compat:
	python3 compat/kafka-cli/run.py --build-jobs 4 $(CLI_ARGS)

ducktape-compat:
	python3 compat/ducktape/run.py --build-jobs 4 $(DUCKTAPE_ARGS)

.PHONY: kafka-cli-compat ducktape-compat all build release run test lint fmt fmt-check clean build-docker
