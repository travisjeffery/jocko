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

.PHONY: all build release run test lint fmt fmt-check clean build-docker
