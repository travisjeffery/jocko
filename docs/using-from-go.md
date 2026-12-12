# Using Jocko from Go

Jocko is written in Rust (since commit `68b707f` / PR #190) and builds as a single standalone binary with no JVM and no ZooKeeper. Because Jocko speaks the Apache Kafka wire protocol across [51 supported APIs](compatibility.md), Go applications can use it with standard Go Kafka clients or embed the `jocko` binary directly in Go tests and tools.

## Choosing an Integration Pattern

| Pattern | Best for | Pros | Trade-offs |
|---|---|---|---|
| **Separate service / sidecar** *(recommended)* | Production services, local dev, Docker Compose, Kubernetes | Zero `cgo`, clean failure isolation, full multi-broker Raft clustering, independent upgrades | Separate process or container to supervise |
| **Managed subprocess (`os/exec`)** | Go integration tests, local CLI tools, embedded single-node services | Zero `cgo`, idiomatic Go today, full Kafka protocol & storage parity, fast startup | Ships or locates the `jocko` binary (optionally via `//go:embed`) |
| **In-process C-ABI FFI** | Strict single-process constraints or direct `jocko-storage` calls without TCP | No child process | No prebuilt FFI crate yet; requires a custom Rust `cdylib`/`staticlib` wrapper, `cgo` or `purego`, and cross-compilation per target |
| **Legacy Go commit (`15b2579`)** | Temporary migration bridge for existing Go imports of `jocko`/`commitlog` | Keeps old Go imports building while migrating | Unmaintained snapshot; older Go 1.12 module and smaller Kafka protocol subset |

---

## 1. Using Jocko as a Separate Service or Sidecar (Recommended)

### Run the Standalone Binary or Container

Build the standalone `jocko` binary (requires Rust 1.88+ and a C compiler; the resulting binary has no JVM, ZooKeeper, OpenSSL, or SASL runtime dependencies):

```bash
cargo build --release -p jocko
./target/release/jocko broker --id 1 --data-dir /tmp/jocko --bootstrap
```

By default, `jocko broker` binds:

- `0.0.0.0:9092` (`--broker-addr` / `JOCKO_BROKER_ADDR`) — Kafka wire protocol
- `127.0.0.1:9093` (`--raft-addr` / `JOCKO_RAFT_ADDR`) — embedded Raft controller RPC
- `0.0.0.0:9095` (`--metrics-addr` / `JOCKO_METRICS_ADDR`) — HTTP `/healthz`, `/readyz`, and Prometheus `/metrics` (set to `""` to disable)

See [docs/configuration.md](configuration.md) and [`config.example.toml`](../config.example.toml) for the full set of CLI flags, environment variables, TOML keys, and TLS/SASL/ACL options.

To run Jocko in a container, pull the published multi-arch image from the
GitHub Container Registry (`ENTRYPOINT ["jocko"]`, default `CMD ["broker", "--data-dir", "/var/lib/jocko", "--bootstrap"]`, exposing ports `9092`, `9093`, `9095` and volume `/var/lib/jocko`):

```bash
docker pull ghcr.io/travisjeffery/jocko:v0.2.0
docker run --rm -p 9092:9092 -p 9095:9095 ghcr.io/travisjeffery/jocko:v0.2.0 \
  broker --id 1 --data-dir /var/lib/jocko \
  --broker-addr 0.0.0.0:9092 \
  --advertised-addr 127.0.0.1:9092 \
  --metrics-addr 0.0.0.0:9095 \
  --bootstrap
```

You can also build the same image from the repository [`Dockerfile`](../Dockerfile) with `docker build -t travisjeffery/jocko:latest .` and run that tag instead.

To run a 3-node replicated cluster with the repository [`docker-compose.yml`](../docker-compose.yml), either build from source:

```bash
docker compose up --build
```

or use the published image via a `docker-compose.override.yml` that sets
`image: ghcr.io/travisjeffery/jocko:v0.2.0` and `build: !reset null` on each
service, then run `docker compose pull && docker compose up -d` (see
[docs/configuration.md](configuration.md#run-with-docker-published-image)).

In [`docker-compose.yml`](../docker-compose.yml), brokers advertise `jocko-1:9092`, `jocko-2:9092`, and `jocko-3:9092` on the Compose network (with host ports `9092`/`9192`/`9292` and metrics ports `9095`/`9096`/`9097`). To run Jocko as a sidecar alongside a Go service in Compose:

```yaml
services:
  jocko:
    image: ghcr.io/travisjeffery/jocko:v0.2.0
    command:
      - broker
      - --id=1
      - --data-dir=/var/lib/jocko
      - --broker-addr=0.0.0.0:9092
      - --advertised-addr=jocko:9092
      - --metrics-addr=0.0.0.0:9095
      - --bootstrap
    volumes:
      - jocko-data:/var/lib/jocko
    healthcheck:
      test: ["CMD", "curl", "-sf", "http://127.0.0.1:9095/readyz"]
      interval: 5s
      timeout: 3s
      retries: 10

  app:
    build: ./my-go-app
    depends_on:
      jocko:
        condition: service_healthy
    environment:
      KAFKA_BROKERS: "jocko:9092"

volumes:
  jocko-data:
```

### Connect with Standard Go Kafka Clients

Jocko implements the Kafka binary wire protocol, so standard Go Kafka clients connect directly over TCP or TLS (see [`_examples/clients/README.md`](../_examples/clients/README.md) for `kcat`, Rust `rdkafka`/`rskafka`, and Apache Kafka CLI examples):

- **[`franz-go`](https://github.com/twmb/franz-go)** (`github.com/twmb/franz-go/pkg/kgo`): pure Go (no `cgo`), broad modern Kafka protocol coverage (idempotent/transactional producers, classic & KIP-848 consumer groups, `none`/`gzip`/`snappy`/`lz4`/`zstd`, TLS, SASL `PLAIN`/`SCRAM-SHA-256`/`SCRAM-SHA-512`).
- **[`segmentio/kafka-go`](https://github.com/segmentio/kafka-go)**: pure Go (no `cgo`), simple `Writer`/`Reader` APIs.
- **[`confluent-kafka-go`](https://github.com/confluentinc/confluent-kafka-go)** (`github.com/confluentinc/confluent-kafka-go/v2/kafka`): `cgo` wrapper around `librdkafka` (Jocko's CI exercises `librdkafka` end-to-end via `rdkafka` in [`crates/jocko-broker/tests/kafka_clients_compat.rs`](../crates/jocko-broker/tests/kafka_clients_compat.rs)).
- **[`IBM/sarama`](https://github.com/IBM/sarama)**: pure Go (no `cgo`), common in existing Go codebases. Set `config.Version` to a modern Kafka version (for example `sarama.V3_6_0_0`) so Sarama negotiates supported API versions.

> **Compatibility test note:** Jocko's CI currently runs automated client tests against `librdkafka` (`rdkafka`), `rskafka`, and Apache Kafka 4.0.2 CLI tools, not a separate Go-client CI job yet. Standard Go clients interact over the same documented wire protocol in [docs/compatibility.md](compatibility.md).

Minimal produce-and-consume example using `franz-go`:

```go
package main

import (
	"context"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/twmb/franz-go/pkg/kgo"
)

func main() {
	broker := os.Getenv("KAFKA_BROKERS")
	if broker == "" {
		broker = "127.0.0.1:9092"
	}

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()

	cl, err := kgo.NewClient(
		kgo.SeedBrokers(broker),
		kgo.AllowAutoTopicCreation(),
		kgo.ConsumeTopics("events"),
		kgo.ConsumerGroup("go-demo"),
		kgo.ConsumeResetOffset(kgo.NewOffset().AtStart()),
	)
	if err != nil {
		log.Fatalf("create kafka client: %v", err)
	}
	defer cl.Close()

	rec := &kgo.Record{
		Topic: "events",
		Key:   []byte("user-1"),
		Value: []byte("hello from go"),
	}
	if err := cl.ProduceSync(ctx, rec).FirstErr(); err != nil {
		log.Fatalf("produce: %v", err)
	}

	fetches := cl.PollFetches(ctx)
	if errs := fetches.Errors(); len(errs) > 0 {
		log.Fatalf("fetch: %v", errs)
	}
	fetches.EachRecord(func(r *kgo.Record) {
		fmt.Printf("topic=%s partition=%d offset=%d key=%s value=%s\n",
			r.Topic, r.Partition, r.Offset, string(r.Key), string(r.Value))
	})
}
```

If you run `jocko broker` with `--no-auto-create-topics`, create the topic first with `jocko topic create --broker-addr 127.0.0.1:9092 --topic events --partitions 3` or with `kadm` (`github.com/twmb/franz-go/pkg/kadm`). For TLS/mTLS or SASL (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`), configure the broker per [docs/configuration.md](configuration.md#security-setup-examples) and pass the matching client options (`kgo.DialTLSConfig`, `kgo.SASL(...)`).

### Wire `/healthz`, `/readyz`, and Prometheus `/metrics`

When `--metrics-addr` is enabled (default `0.0.0.0:9095`), Jocko starts its HTTP observability listener after binding the Kafka listener, initializing/joining Raft, and registering the broker in cluster metadata:

- **`GET /healthz` and `GET /readyz`**: return HTTP `200 OK` (`Content-Type: application/json`) with:

  ```json
  {
    "status": "ok",
    "broker_id": 1,
    "cluster_id": "550e8400-e29b-41d4-a716-446655440000",
    "controller_id": 1,
    "raft_term": 1,
    "topics": 0,
    "live_brokers": 1
  }
  ```

  Both endpoints currently share the same handler and return `200 OK` once the HTTP server is up, including during a transient leader election when `controller_id` is `-1`. When waiting for cluster readiness from Go or a deployment hook, parse the JSON body and check `status == "ok"` and `controller_id >= 0` (and `live_brokers >= expectedBrokers` for multi-node startup).

- **`GET /metrics`**: returns HTTP `200 OK` (`Content-Type: text/plain; version=0.0.4; charset=utf-8`) in Prometheus text exposition format, including:
  - `jocko_requests_total{api,status}` and `jocko_request_duration_seconds{api}`
  - `jocko_produce_records_total`, `jocko_produce_bytes_total`, `jocko_fetch_bytes_total`
  - `jocko_active_connections`
  - `jocko_topics_count`, `jocko_partitions_count`, `jocko_under_replicated_partitions`
  - `jocko_consumer_groups_count`, `jocko_active_transactions_count`
  - `jocko_raft_term`, `jocko_raft_is_leader`

In Docker Compose or Kubernetes, point liveness probes at `/healthz`, readiness probes at `/readyz`, and your Prometheus scrape config at port `9095` (`/metrics`) alongside your Go service's own metrics endpoint.

---

## 2. Using Jocko in a Library-Like / Embedded Way from Go

### 2.1 Subprocess / Test-Harness Embedding (Idiomatic Today, Zero `cgo`)

For Go integration tests, local developer tools, or embedded single-node setups, managing the `jocko` binary as a child process via `os/exec` is the simplest and most reliable option today:

- Pure Go with zero `cgo` and standard Go cross-compilation.
- Full broker feature set (Raft metadata, compression, consumer groups, transactions, TLS/SASL, `/readyz`, `/metrics`).
- Clean lifecycle: `jocko broker` traps `SIGINT` and `SIGTERM` on Unix (`Ctrl-C` on non-Unix) and runs `Broker::shutdown()`, which hands off leader partitions, marks the broker down in Raft, flushes commit logs, and stops Raft cleanly.

Key mechanics to get right in Go:

1. **Isolated data directory**: pass `t.TempDir()` (or `os.MkdirTemp`) to `--data-dir`.
2. **Free loopback ports**: probe free `127.0.0.1:0` TCP ports for `--broker-addr`, `--raft-addr`, and `--metrics-addr` (matching [`crates/jocko/tests/cli_e2e.rs`](../crates/jocko/tests/cli_e2e.rs)). Because closing a probed listener before spawning has a brief TOCTOU window on busy hosts, you can alternatively pass `127.0.0.1:0` directly to `jocko broker` and parse the bound addresses from the startup log line (`jocko broker <id> listening on <kafka_addr> (raft: <raft_addr>, metrics: Some(<metrics_addr>))`).
3. **Graceful shutdown with `exec.CommandContext`**: by default, Go's `exec.CommandContext` sends `SIGKILL` when the context is canceled. Set `cmd.Cancel` to deliver `os.Interrupt` (or `syscall.SIGTERM` on Unix) and set `cmd.WaitDelay` so Jocko flushes logs and exits cleanly before Go escalates to `SIGKILL`.
4. **Poll `/readyz` while watching for early exit**: poll `http://<metricsAddr>/readyz` until HTTP `200`, `status == "ok"`, and `controller_id >= 0`, failing fast if the child process exits early.

```go
package jockotest

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"sync"
	"time"
)

type HealthStatus struct {
	Status       string `json:"status"`
	BrokerID     int32  `json:"broker_id"`
	ClusterID    string `json:"cluster_id"`
	ControllerID int32  `json:"controller_id"`
	RaftTerm     uint64 `json:"raft_term"`
	Topics       int    `json:"topics"`
	LiveBrokers  int    `json:"live_brokers"`
}

type EmbeddedBroker struct {
	BrokerAddr  string
	RaftAddr    string
	MetricsAddr string

	cmd    *exec.Cmd
	cancel context.CancelFunc
	done   chan error
	logs   bytes.Buffer
	once   sync.Once
	err    error
}

// StartEmbedded launches a single-node Jocko broker subprocess and waits for /readyz.
func StartEmbedded(parent context.Context, binPath, dataDir string) (*EmbeddedBroker, error) {
	brokerAddr, err := reserveLoopbackAddr()
	if err != nil {
		return nil, err
	}
	raftAddr, err := reserveLoopbackAddr()
	if err != nil {
		return nil, err
	}
	metricsAddr, err := reserveLoopbackAddr()
	if err != nil {
		return nil, err
	}

	runCtx, cancel := context.WithCancel(parent)
	cmd := exec.CommandContext(runCtx, binPath,
		"broker",
		"--id", "1",
		"--data-dir", dataDir,
		"--broker-addr", brokerAddr,
		"--advertised-addr", brokerAddr,
		"--raft-addr", raftAddr,
		"--metrics-addr", metricsAddr,
		"--bootstrap",
	)
	// Deliver SIGINT (or syscall.SIGTERM on Unix) so Jocko runs Broker::shutdown()
	// instead of being killed immediately with SIGKILL.
	cmd.Cancel = func() error {
		return cmd.Process.Signal(os.Interrupt)
	}
	cmd.WaitDelay = 5 * time.Second

	b := &EmbeddedBroker{
		BrokerAddr:  brokerAddr,
		RaftAddr:    raftAddr,
		MetricsAddr: metricsAddr,
		cmd:         cmd,
		cancel:      cancel,
		done:        make(chan error, 1),
	}
	cmd.Stdout = &b.logs
	cmd.Stderr = &b.logs

	if err := cmd.Start(); err != nil {
		cancel()
		return nil, fmt.Errorf("start jocko: %w", err)
	}
	go func() {
		b.done <- cmd.Wait()
	}()

	readyCtx, readyCancel := context.WithTimeout(parent, 15*time.Second)
	defer readyCancel()
	if err := b.waitReady(readyCtx); err != nil {
		_ = b.Close()
		return nil, fmt.Errorf("jocko did not become ready: %w\nlogs:\n%s", err, b.logs.String())
	}
	return b, nil
}

func (b *EmbeddedBroker) waitReady(ctx context.Context) error {
	client := &http.Client{Timeout: 500 * time.Millisecond}
	url := "http://" + b.MetricsAddr + "/readyz"
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()

	for {
		select {
		case err := <-b.done:
			// Put the exit result back so Close() does not block.
			b.done <- err
			return fmt.Errorf("jocko exited early: %w", err)
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
			if err != nil {
				return err
			}
			resp, err := client.Do(req)
			if err != nil {
				continue
			}
			var h HealthStatus
			decErr := json.NewDecoder(resp.Body).Decode(&h)
			_ = resp.Body.Close()
			if resp.StatusCode == http.StatusOK && decErr == nil &&
				h.Status == "ok" && h.ControllerID >= 0 {
				return nil
			}
		}
	}
}

// Close gracefully stops the broker subprocess and waits for it to exit.
func (b *EmbeddedBroker) Close() error {
	b.once.Do(func() {
		b.cancel()
		err := <-b.done
		// CommandContext returns context.Canceled even when cmd.Cancel leads to a clean exit 0.
		if err != nil && !(errors.Is(err, context.Canceled) &&
			b.cmd.ProcessState != nil && b.cmd.ProcessState.Success()) {
			b.err = err
		}
	})
	return b.err
}

func reserveLoopbackAddr() (string, error) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		return "", err
	}
	addr := ln.Addr().String()
	return addr, ln.Close()
}
```

Use it in a Go test:

```go
func TestWithEmbeddedJocko(t *testing.T) {
	bin := os.Getenv("JOCKO_BIN")
	if bin == "" {
		var err error
		bin, err = exec.LookPath("jocko")
		if err != nil {
			t.Skip("set JOCKO_BIN or install jocko on PATH to run integration test")
		}
	}

	broker, err := StartEmbedded(context.Background(), bin, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := broker.Close(); err != nil {
			t.Errorf("shutdown jocko: %v", err)
		}
	})

	// Connect any Go Kafka client (franz-go, kafka-go, sarama, ...) to broker.BrokerAddr.
	_ = broker.BrokerAddr
}
```

#### Optional: Bundling `jocko` into a Single Go Artifact with `//go:embed`

If you want to distribute a single Go executable without requiring users to install `jocko` separately, you can embed a prebuilt platform binary per `GOOS`/`GOARCH` (using build-tagged files such as `embed_linux_amd64.go`, `embed_darwin_arm64.go`), extract it once to an executable cache path, and pass that path to `StartEmbedded`:

```go
//go:build linux && amd64

package jockoembed

import (
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"os"
	"path/filepath"
)

//go:embed bin/jocko-linux-amd64
var jockoBinary []byte

// ExtractBinary writes the embedded jocko binary to a content-addressed cache
// path (preferring os.UserCacheDir over /tmp in case /tmp is mounted noexec).
func ExtractBinary() (string, error) {
	sum := sha256.Sum256(jockoBinary)
	base, err := os.UserCacheDir()
	if err != nil {
		base = os.TempDir()
	}
	dir := filepath.Join(base, "jocko-embed", hex.EncodeToString(sum[:8]))
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return "", err
	}
	binPath := filepath.Join(dir, "jocko")
	if _, err := os.Stat(binPath); err == nil {
		return binPath, nil
	}
	tmp, err := os.CreateTemp(dir, "jocko-*.tmp")
	if err != nil {
		return "", err
	}
	tmpPath := tmp.Name()
	if _, err := tmp.Write(jockoBinary); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Chmod(0o700); err != nil {
		_ = tmp.Close()
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := tmp.Close(); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	if err := os.Rename(tmpPath, binPath); err != nil {
		_ = os.Remove(tmpPath)
		return "", err
	}
	return binPath, nil
}
```

Trade-offs of `//go:embed`: your Go binary grows by the size of the Rust `jocko` binary, you must build or fetch one `jocko` binary per target `GOOS`/`GOARCH`, and on hardened hosts the extraction directory must be executable (not mounted `noexec`).

---

### 2.2 True In-Process Library Embedding via C-ABI FFI

> **Current status:** Jocko does **not** currently ship a prebuilt C-ABI (`cdylib`/`staticlib`) or `cgo` binding crate. The workspace contains Rust library crates (`jocko-broker`, `jocko-storage`, `jocko-raft`, `jocko-security`, `jocko-coordinator`) rather than a C-ABI library.

If you specifically need in-process embedding inside a Go binary, the pattern is to write a thin Rust wrapper crate (`crate-type = ["cdylib", "staticlib"]`) that depends on `jocko-broker` and/or `jocko-storage` via git or path dependencies and exposes a minimal C ABI.

#### Verified Public Rust APIs to Wrap

- **Full in-process broker (`jocko-broker`):**
  - `jocko_broker::BrokerConfig` — implements `Default` and `BrokerConfig::load_toml(&Path)`. Setting `broker_addr: "127.0.0.1:0".into()` and `raft_addr: "127.0.0.1:0".into()` binds ephemeral loopback ports natively (see [`crates/jocko-broker/tests/kafka_clients_compat.rs`](../crates/jocko-broker/tests/kafka_clients_compat.rs)).
  - `jocko_broker::Broker::start(config: BrokerConfig) -> anyhow::Result<Broker>` (`async`; requires a Tokio runtime).
  - `broker.kafka_addr() -> SocketAddr`, `broker.raft_addr() -> SocketAddr`, `broker.metrics_addr() -> Option<SocketAddr>`, `broker.broker_id() -> i32`.
  - `broker.shutdown(self) -> anyhow::Result<()>` (`async`; performs controlled shutdown, flushes commit logs, and stops Raft).
- **Storage-only commit log (`jocko-storage`):**
  - If you only want the durable segmented commit log without networking or Raft, `jocko_storage::PartitionLog` has a synchronous API (`PartitionLog::open(dir, LogConfig::default())`, `encode_simple_batch`, `append_client_batches`, `read`, `flush`, `run_maintenance`) that does not require owning a Tokio runtime for basic append/read calls.

#### Illustrative Rust Wrapper Pattern (`cdylib` / `staticlib`)

In your own wrapper crate's `Cargo.toml` (Rust 1.88+, Edition 2024):

```toml
[lib]
crate-type = ["cdylib", "staticlib"]

[dependencies]
anyhow = "1"
jocko-broker = { git = "https://github.com/travisjeffery/jocko.git" }
tokio = { version = "1", features = ["rt-multi-thread"] }
```

Illustrative `extern "C"` wrapper (sketch — not a crate shipped in this repository):

```rust
use jocko_broker::{Broker, BrokerConfig};
use std::ffi::{CStr, CString, c_char};
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::path::PathBuf;
use tokio::runtime::Runtime;

pub struct JockoBrokerHandle {
    rt: Runtime,
    broker: Option<Broker>,
    kafka_addr: CString,
}

fn set_err(err_out: *mut *mut c_char, msg: impl Into<String>) {
    if !err_out.is_null() {
        let s = CString::new(msg.into().replace('\0', " ")).unwrap_or_default();
        unsafe { *err_out = s.into_raw() };
    }
}

/// Start an embedded Jocko broker and return an opaque handle.
///
/// # Safety
/// `data_dir`, `broker_addr`, and `raft_addr` must be valid NUL-terminated UTF-8 C strings.
/// If `err_out` is non-null, it must point to writable memory; on error, any string written
/// to `*err_out` must be freed with `jocko_string_free`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jocko_broker_start(
    data_dir: *const c_char,
    broker_addr: *const c_char,
    raft_addr: *const c_char,
    err_out: *mut *mut c_char,
) -> *mut JockoBrokerHandle {
    if !err_out.is_null() {
        unsafe { *err_out = std::ptr::null_mut() };
    }
    let result = catch_unwind(AssertUnwindSafe(|| -> anyhow::Result<JockoBrokerHandle> {
        if data_dir.is_null() || broker_addr.is_null() || raft_addr.is_null() {
            anyhow::bail!("null pointer argument");
        }
        let dir = unsafe { CStr::from_ptr(data_dir) }.to_str()?;
        let b_addr = unsafe { CStr::from_ptr(broker_addr) }.to_str()?;
        let r_addr = unsafe { CStr::from_ptr(raft_addr) }.to_str()?;

        let rt = Runtime::new()?;
        let cfg = BrokerConfig {
            broker_id: 1,
            data_dir: PathBuf::from(dir),
            broker_addr: b_addr.to_string(),
            raft_addr: r_addr.to_string(),
            metrics_addr: None,
            bootstrap: true,
            ..Default::default()
        };
        let broker = rt.block_on(Broker::start(cfg))?;
        let kafka_addr = CString::new(broker.kafka_addr().to_string())?;
        Ok(JockoBrokerHandle {
            rt,
            broker: Some(broker),
            kafka_addr,
        })
    }));

    match result {
        Ok(Ok(handle)) => Box::into_raw(Box::new(handle)),
        Ok(Err(e)) => {
            set_err(err_out, e.to_string());
            std::ptr::null_mut()
        }
        Err(_) => {
            set_err(err_out, "panic inside jocko_broker_start");
            std::ptr::null_mut()
        }
    }
}

/// Return the bound Kafka listener address (`host:port`) as a borrowed C string.
///
/// # Safety
/// `handle` must be null or a live pointer returned by `jocko_broker_start`.
/// The returned pointer remains valid until `jocko_broker_stop(handle)` is called.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jocko_broker_kafka_addr(
    handle: *const JockoBrokerHandle,
) -> *const c_char {
    if handle.is_null() {
        return std::ptr::null();
    }
    unsafe { (*handle).kafka_addr.as_ptr() }
}

/// Gracefully shut down the broker and release the handle.
///
/// # Safety
/// `handle` must be null or a pointer returned by `jocko_broker_start` that has not
/// already been stopped.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jocko_broker_stop(handle: *mut JockoBrokerHandle) -> i32 {
    if handle.is_null() {
        return 0;
    }
    let result = catch_unwind(AssertUnwindSafe(|| {
        let mut h = unsafe { Box::from_raw(handle) };
        if let Some(broker) = h.broker.take() {
            h.rt.block_on(broker.shutdown())?;
        }
        Ok::<(), anyhow::Error>(())
    }));
    match result {
        Ok(Ok(())) => 0,
        _ => -1,
    }
}

/// Free an error string returned via `err_out`.
///
/// # Safety
/// `s` must be null or a pointer previously written to `err_out` by `jocko_broker_start`.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn jocko_string_free(s: *mut c_char) {
    if !s.is_null() {
        unsafe { drop(CString::from_raw(s)) };
    }
}
```

#### Consuming the C ABI from Go

- **Via `cgo`**: generate a matching C header (for example with `cbindgen`), link with `#cgo LDFLAGS: -L./path/to/lib -ljocko_ffi`, call `C.jocko_broker_start`, copy the address with `C.GoString(C.jocko_broker_kafka_addr(h))`, connect any Go Kafka client to that address, and release the broker with `C.jocko_broker_stop(h)` (freeing error strings with `C.jocko_string_free`).
- **Via [`purego`](https://github.com/ebitengine/purego)**: build only the `cdylib` (`libjocko_ffi.so` / `.dylib` / `.dll`) and load the C symbols at runtime via `dlopen`, keeping `CGO_ENABLED=0` for the Go build while distributing the shared library alongside your executable.

#### Trade-offs: FFI vs. Subprocess

- **Tokio runtime lifecycle**: `jocko-broker` requires an active Tokio runtime for TCP/TLS listeners, Raft RPCs, heartbeats, and log maintenance. Each owned `Runtime` spawns Rust OS threads inside the Go process, and `stop` must run `rt.block_on(broker.shutdown())` before dropping the runtime.
- **Panic and memory boundaries**: Rust panics unwinding across `extern "C"` are undefined behavior (or abort the process), so every entry point must wrap work in `catch_unwind` and translate errors to C return codes/strings. Heap allocations must be freed by the side that allocated them (`jocko_string_free` for Rust `CString`s, `C.free` for `C.CString`s).
- **Build & cross-compilation complexity**: `cgo` requires a target C toolchain plus a matching Rust cross-compilation target (`cargo build --target ...`) for every `GOOS`/`GOARCH`, complicates static linking, and mixes two runtimes (Go's scheduler and Tokio) inside one process.
- **Loopback I/O reality**: If Go talks to an in-process `jocko-broker` over a standard Go Kafka client, traffic still traverses loopback TCP — so **subprocess embedding achieves nearly identical behavior and performance with dramatically less complexity**. FFI is primarily justified when wrapping `jocko-storage` (`PartitionLog`) directly without TCP or when an environment strictly forbids spawning child processes.

---

## 3. Legacy Go Codebase Reference

If your Go project previously imported packages directly from `github.com/travisjeffery/jocko` (such as `commitlog`, `jocko`, or `protocol`), the final Go commit in git history is **`15b2579`** (`15b2579397035e5b41f87bb7a8828eff921a9d86`), immediately preceding the Rust rewrite in PR #190 (`68b707f`).

You can pin that commit as a temporary migration bridge:

```bash
go get github.com/travisjeffery/jocko@15b2579
```

Or inspect the legacy Go source locally:

```bash
git checkout 15b2579
```

`15b2579` is a frozen historical snapshot (targeting Go 1.12 and a much smaller subset of the Kafka wire protocol) and is no longer actively maintained. New and migrating Go services should move to the Rust `jocko` broker with standard Go Kafka clients.
