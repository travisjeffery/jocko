# Multi-stage containerized Apache Kafka 4.0.2 Ducktape harness for Jocko.
# Builds the Rust jocko binary, copies official Apache Kafka 4.0.2 client tools/jars
# from the pinned apache/kafka image, checks out Apache Kafka 4.0.2 tests/kafkatest
# at its pinned commit, and installs Ducktape + the thin JockoService shim.

FROM rust:1-slim-bookworm AS jocko-builder

WORKDIR /src
ARG CARGO_BUILD_JOBS=4

COPY Cargo.toml Cargo.lock ./
COPY crates ./crates

RUN --mount=type=cache,id=jocko-compat-registry,target=/usr/local/cargo/registry \
    cargo build --locked --release -j "$CARGO_BUILD_JOBS" -p jocko && \
    cp /src/target/release/jocko /usr/local/bin/jocko

FROM docker.io/apache/kafka:4.0.2@sha256:836cafdad9f4825880d7cf1d5a21202915ae2527bd0ef1c3600c526ed7814d1f AS kafka-dist

FROM debian:bookworm-slim

ENV DEBIAN_FRONTEND=noninteractive \
    KAFKA_VERSION=4.0.2 \
    KAFKA_COMMIT=5d0fe56677f97d9525843963f1ffe329d2b69433 \
    KAFKA_TEST_JAR_SHA256=58f65d0b36a6909d78937bf3ba44a47c96ae8741f4dfe96398554e484343eaad \
    PATH="/opt/ducktape-venv/bin:/opt/kafka/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
      ca-certificates \
      curl \
      gcc \
      git \
      iproute2 \
      libffi-dev \
      net-tools \
      netcat-openbsd \
      openjdk-17-jdk-headless \
      openssh-client \
      openssh-server \
      openssl \
      procps \
      python3 \
      python3-dev \
      python3-pip \
      python3-venv \
      rsync && \
    rm -rf /var/lib/apt/lists/* && \
    rm -f /etc/ssh/ssh_host_* && \
    mkdir -p /run/sshd /mnt /etc/ducktape

# Install official Apache Kafka 4.0.2 tools and jars, and wire the /opt/kafka-dev layout
# expected by kafkatest's KafkaSystemTestPathResolver.
COPY --from=kafka-dist /opt/kafka /opt/kafka
RUN mkdir -p \
      /opt/kafka/core/build/libs \
      /opt/kafka/core/build/dependant-testlibs \
      /opt/kafka/tools/build/libs \
      /opt/kafka/tools/build/dependant-libs && \
    curl -sfL \
      "https://repo1.maven.org/maven2/org/apache/kafka/kafka_2.13/${KAFKA_VERSION}/kafka_2.13-${KAFKA_VERSION}-test.jar" \
      -o "/opt/kafka/core/build/libs/kafka_2.13-${KAFKA_VERSION}-test.jar" && \
    echo "${KAFKA_TEST_JAR_SHA256}  /opt/kafka/core/build/libs/kafka_2.13-${KAFKA_VERSION}-test.jar" | sha256sum -c - && \
    ln -sf "/opt/kafka/libs/kafka_2.13-${KAFKA_VERSION}.jar" /opt/kafka/core/build/libs/ && \
    ln -sf /opt/kafka/libs/*.jar /opt/kafka/core/build/dependant-testlibs/ && \
    ln -sf /opt/kafka/libs/kafka-tools*.jar /opt/kafka/tools/build/libs/ && \
    ln -sf /opt/kafka/libs/*.jar /opt/kafka/tools/build/dependant-libs/ && \
    ln -s /opt/kafka /opt/kafka-dev

# Checkout Apache Kafka 4.0.2 tests/kafkatest at the exact pinned commit
RUN git init /opt/kafka-src && \
    cd /opt/kafka-src && \
    git remote add origin https://github.com/apache/kafka.git && \
    git config core.sparseCheckout true && \
    echo "tests/" > .git/info/sparse-checkout && \
    git fetch --depth 1 origin "${KAFKA_COMMIT}" && \
    git checkout --detach "${KAFKA_COMMIT}" && \
    test "$(git rev-parse HEAD)" = "${KAFKA_COMMIT}"

# Install Ducktape 0.12.0 and kafkatest inside a dedicated virtualenv
RUN python3 -m venv /opt/ducktape-venv && \
    /opt/ducktape-venv/bin/pip install --no-cache-dir --upgrade pip setuptools wheel && \
    /opt/ducktape-venv/bin/pip install --no-cache-dir -e /opt/kafka-src/tests && \
    /opt/ducktape-venv/bin/pip check

# Add pinned official Kafka 4.0.2 test jars required by LogCompactionTester
RUN set -eu; for spec in \
      "kafka-clients:519fce5abdf174a39847e16c5d4f70d078b0fc93fb41963e670850c5795537ab" \
      "kafka-server-common:3795267892634a55d88ad8f74b15132de7964d7aab54a8b5343950e6f8264dcb" \
      "kafka-storage:b5143ab2aaf89d20e0194b484442767242c131eaf76a6f0cadb42f9c4fde11cf" \
      "kafka-metadata:261604f61ce8ecf47728d584c5d5faafce68b2ef6b345afbfdc9489b95fde752" \
      "kafka-tools:38e24be1a27b697cd68d1a29a9ecd68df255b885e524c87b641e78014e31fa4a"; do \
      art="${spec%%:*}"; \
      sha="${spec##*:}"; \
      dst="/opt/kafka/core/build/dependant-testlibs/${art}-${KAFKA_VERSION}-test.jar"; \
      curl -sfL "https://repo1.maven.org/maven2/org/apache/kafka/${art}/${KAFKA_VERSION}/${art}-${KAFKA_VERSION}-test.jar" -o "$dst"; \
      echo "${sha}  ${dst}" | sha256sum -c -; \
    done

# Install the Jocko broker binary, Ducktape shim, and cluster definition last for fast rebuilds
COPY --from=jocko-builder /usr/local/bin/jocko /usr/local/bin/jocko
COPY compat/ducktape/jocko_ducktape /opt/jocko-ducktape/jocko_ducktape
COPY compat/ducktape/cluster.json /etc/ducktape/cluster.json

ENV PYTHONPATH="/opt/jocko-ducktape:/opt/kafka-src/tests"

EXPOSE 22
CMD ["sh", "-ec", "ssh-keygen -A; exec /usr/sbin/sshd -D -e -o PasswordAuthentication=no -o KbdInteractiveAuthentication=no"]
