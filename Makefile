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

# Opt-in: upstream OffsetValidationTest.test_broker_failure (12 cases) on three
# combined broker/voter nodes, one fresh bounded cluster per case.
ducktape-three-voter:
	python3 compat/ducktape/run.py --build-jobs 4 --suite broker_failure_three_voter \
		--resource-limits --timeout 900 $(DUCKTAPE_ARGS)

# Produce/consume benchmark of Jocko vs Apache Kafka (containers only).
# Extra flags pass through, e.g. make bench BENCH_ARGS="--num-records 1000000".
bench:
	python3 bench/run.py --build-jobs 4 $(BENCH_ARGS)

# Host-side unit tests for the benchmark output parsers (no containers).
bench-test:
	PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s bench/tests -v

# Host-side unit tests for the Ducktape runner and evidence parsers (no containers).
ducktape-harness-test:
	PYTHONDONTWRITEBYTECODE=1 python3 -m unittest discover -s compat/ducktape/tests -v

.PHONY: kafka-cli-compat ducktape-compat ducktape-three-voter ducktape-harness-test bench bench-test all build release run test lint fmt fmt-check clean build-docker
