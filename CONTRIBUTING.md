# Contributing to Jocko

Contributions are welcome! Jocko targets wire-protocol and operational feature parity with open-source Apache Kafka in a clean, single-binary Rust implementation.

## Development Setup

1. Install Rust **1.88+** with `rustfmt` and `clippy`.
2. Install native libraries used by the `rdkafka` compatibility test suite (e.g., on Ubuntu/Debian: `cmake pkg-config libssl-dev libsasl2-dev libzstd-dev liblz4-dev`).
3. Fork and clone the repository:
   ```bash
   git clone git@github.com:your-username/jocko.git
   cd jocko
   ```

## Workflow

Before opening a pull request:

1. **Open an issue first** for substantial features or protocol changes, linking the relevant [Apache Kafka documentation](https://kafka.apache.org/documentation/) or KIP.
2. **Add tests** covering unit behavior and, where applicable, Kafka client compatibility in `crates/jocko-broker/tests/`.
3. **Format and lint** with zero warnings:
   ```bash
   cargo fmt --all
   cargo clippy --workspace --all-targets -- -D warnings
   ```
4. **Run the full test suite**:
   ```bash
   cargo test --workspace
   ```
5. **Update documentation** (`docs/compatibility.md` and `docs/configuration.md`) if you add or change a Kafka API version, config option, or CLI command.

Thanks for contributing!
