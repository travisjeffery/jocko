# Jocko 3-Node Cluster Example

This example starts a local three-broker Jocko cluster using embedded Raft consensus (no ZooKeeper required) and creates a replicated topic.

## Build

```bash
cargo build --release -p jocko
```

## Start the Three Brokers

Open three terminals (or run them in the background):

```bash
# Broker 1 (initial Raft bootstrap node)
./target/release/jocko broker \
  --id 1 \
  --data-dir /tmp/jocko-1 \
  --broker-addr 127.0.0.1:9092 \
  --raft-addr 127.0.0.1:9093 \
  --metrics-addr 127.0.0.1:9095 \
  --bootstrap
```

```bash
# Broker 2 (joins broker 1's Raft quorum)
./target/release/jocko broker \
  --id 2 \
  --data-dir /tmp/jocko-2 \
  --broker-addr 127.0.0.1:9192 \
  --raft-addr 127.0.0.1:9193 \
  --metrics-addr 127.0.0.1:9195 \
  --join 127.0.0.1:9093
```

```bash
# Broker 3 (joins broker 1's Raft quorum)
./target/release/jocko broker \
  --id 3 \
  --data-dir /tmp/jocko-3 \
  --broker-addr 127.0.0.1:9292 \
  --raft-addr 127.0.0.1:9293 \
  --metrics-addr 127.0.0.1:9295 \
  --join 127.0.0.1:9093
```

## Verify Replication & Quorum

```bash
# Inspect cluster and Raft quorum
./target/release/jocko cluster describe --broker-addr 127.0.0.1:9092
./target/release/jocko cluster quorum --broker-addr 127.0.0.1:9092

# Create a 3-partition, RF=3 topic
./target/release/jocko topic create \
  --broker-addr 127.0.0.1:9092 \
  --topic orders \
  --partitions 3 \
  --replication-factor 3

# Describe partition leaders and ISR
./target/release/jocko topic describe --broker-addr 127.0.0.1:9092 --topic orders

# Produce and consume
./target/release/jocko produce --broker-addr 127.0.0.1:9092 --topic orders --key ord-1 --value '{"amount":42}'
./target/release/jocko consume --broker-addr 127.0.0.1:9092 --topic orders --from-beginning --max-messages 1
```

## Docker Compose Cluster

To launch the same three-broker cluster in containers:

```bash
docker compose up --build
```
