//! Embedded KRaft-style Raft consensus and replicated cluster metadata for Jocko.

pub mod network;
pub mod node;
pub mod state;
pub mod storage;

pub use node::{QuorumInfo, QuorumReplicaInfo, RaftController, RaftControllerConfig};
pub use state::{
    AclRecord, BrokerRegistration, ClassicGroupMemberRecord, ClassicGroupRecord, ClientQuotaRecord,
    ClusterMetadata, CommittedOffsetRecord, Kip848GroupRecord, Kip848MemberRecord, MetadataCommand,
    MetadataResponse, PartitionMetadata, RaftPeerNode, ScramCredentialRecord, TopicMetadata,
    TransactionRecord, TypeConfig,
};

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use tempfile::TempDir;
    use tokio::time::{Duration, sleep};
    use uuid::Uuid;

    #[tokio::test]
    async fn single_node_raft_persistence_and_commands() {
        let tmp = TempDir::new().unwrap();
        let ctrl = RaftController::start(
            RaftControllerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: true,
                initial_voters: BTreeMap::new(),
                join_addrs: Vec::new(),
                cluster_id: Some("test-cluster-1".into()),
            },
            tmp.path(),
        )
        .await
        .unwrap();

        assert_eq!(
            ctrl.wait_for_leader(Duration::from_secs(5)).await.unwrap(),
            1
        );
        assert!(ctrl.is_leader());

        let tid = Uuid::new_v4();
        let resp = ctrl
            .apply(MetadataCommand::CreateTopic(TopicMetadata {
                name: "orders".into(),
                topic_id: tid,
                is_internal: false,
                partitions: BTreeMap::from([(
                    0,
                    PartitionMetadata {
                        partition_id: 0,
                        leader: 1,
                        leader_epoch: 0,
                        replicas: vec![1],
                        isr: vec![1],
                        offline_replicas: vec![],
                        adding_replicas: vec![],
                        removing_replicas: vec![],
                    },
                )]),
                configs: BTreeMap::new(),
            }))
            .await
            .unwrap();
        assert_eq!(resp, MetadataResponse::TopicCreated { topic_id: tid });

        let pid_resp = ctrl
            .apply(MetadataCommand::AllocateProducerIds { count: 10 })
            .await
            .unwrap();
        assert_eq!(
            pid_resp,
            MetadataResponse::ProducerIdRange {
                start: 1,
                count: 10
            }
        );

        ctrl.apply(MetadataCommand::CommitOffsets {
            group_id: "g-persist".into(),
            offsets: vec![(
                ("orders".into(), 0),
                CommittedOffsetRecord {
                    offset: 123,
                    leader_epoch: 1,
                    metadata: Some("meta".into()),
                    commit_timestamp_ms: 1_700_000_000_000,
                },
            )],
        })
        .await
        .unwrap();
        ctrl.apply(MetadataCommand::UpsertScramCredential(
            ScramCredentialRecord {
                username: "alice".into(),
                mechanism: 1,
                iterations: 4096,
                salt: vec![1, 2, 3, 4],
                stored_key: vec![5, 6, 7, 8],
                server_key: vec![9, 10, 11, 12],
            },
        ))
        .await
        .unwrap();

        ctrl.shutdown().await.unwrap();

        // Reopen from disk and verify metadata survived restart.
        let ctrl2 = RaftController::start(
            RaftControllerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: false,
                initial_voters: BTreeMap::new(),
                join_addrs: Vec::new(),
                cluster_id: None,
            },
            tmp.path(),
        )
        .await
        .unwrap();
        ctrl2.wait_for_leader(Duration::from_secs(5)).await.unwrap();
        let meta = ctrl2.metadata();
        assert_eq!(meta.cluster_id, "test-cluster-1");
        assert!(meta.topics.contains_key("orders"));
        assert_eq!(meta.next_producer_id, 11);
        assert_eq!(
            meta.committed_offsets["g-persist"]["orders"][&0].offset,
            123
        );
        assert_eq!(meta.scram_credentials["alice"][&1].iterations, 4096);
        ctrl2.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn three_node_raft_cluster_replication_and_forwarding() {
        let d1 = TempDir::new().unwrap();
        let d2 = TempDir::new().unwrap();
        let d3 = TempDir::new().unwrap();

        let n1 = RaftController::start(
            RaftControllerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: true,
                initial_voters: BTreeMap::new(),
                join_addrs: Vec::new(),
                cluster_id: Some("cluster-3node".into()),
            },
            d1.path(),
        )
        .await
        .unwrap();
        let seed = n1.raft_addr().to_string();

        let n2 = RaftController::start(
            RaftControllerConfig {
                node_id: 2,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: false,
                initial_voters: BTreeMap::new(),
                join_addrs: vec![seed.clone()],
                cluster_id: None,
            },
            d2.path(),
        )
        .await
        .unwrap();

        let n3 = RaftController::start(
            RaftControllerConfig {
                node_id: 3,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: false,
                initial_voters: BTreeMap::new(),
                join_addrs: vec![seed],
                cluster_id: None,
            },
            d3.path(),
        )
        .await
        .unwrap();

        // Issue a write from a FOLLOWER (n3) — it must transparently forward to the leader!
        let tid = Uuid::new_v4();
        let resp = n3
            .apply(MetadataCommand::CreateTopic(TopicMetadata {
                name: "replicated-events".into(),
                topic_id: tid,
                is_internal: false,
                partitions: BTreeMap::new(),
                configs: BTreeMap::new(),
            }))
            .await
            .unwrap();
        assert_eq!(resp, MetadataResponse::TopicCreated { topic_id: tid });

        // Wait briefly for followers to apply and verify all 3 nodes converge.
        for _ in 0..40 {
            if n1.metadata().topics.contains_key("replicated-events")
                && n2.metadata().topics.contains_key("replicated-events")
                && n3.metadata().topics.contains_key("replicated-events")
            {
                break;
            }
            sleep(Duration::from_millis(50)).await;
        }
        assert!(n1.metadata().topics.contains_key("replicated-events"));
        assert!(n2.metadata().topics.contains_key("replicated-events"));
        assert!(n3.metadata().topics.contains_key("replicated-events"));

        let q = n1.quorum_info();
        assert_eq!(q.voters.len(), 3);

        n1.shutdown().await.unwrap();
        n2.shutdown().await.unwrap();
        n3.shutdown().await.unwrap();
    }

    #[tokio::test]
    async fn corrupt_raft_log_and_state_machine_fail_closed() {
        let tmp = TempDir::new().unwrap();
        let ctrl = RaftController::start(
            RaftControllerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: true,
                initial_voters: BTreeMap::new(),
                join_addrs: Vec::new(),
                cluster_id: Some("fail-closed-cluster".into()),
            },
            tmp.path(),
        )
        .await
        .unwrap();
        assert_eq!(
            ctrl.wait_for_leader(Duration::from_secs(5)).await.unwrap(),
            1
        );
        ctrl.apply(MetadataCommand::CreateTopic(TopicMetadata {
            name: "durable-topic".into(),
            topic_id: Uuid::new_v4(),
            is_internal: false,
            partitions: BTreeMap::new(),
            configs: BTreeMap::new(),
        }))
        .await
        .unwrap();
        ctrl.shutdown().await.unwrap();

        let raft_dir = tmp.path().join("raft");
        let log_path = raft_dir.join("log.json");
        let sm_path = raft_dir.join("state_machine.json");
        let orig_log = std::fs::read(&log_path).unwrap();
        let orig_sm = std::fs::read(&sm_path).unwrap();

        // Stale .tmp files must be ignored/cleaned without failing valid stores.
        std::fs::write(raft_dir.join("log.json.tmp"), b"{partial").unwrap();
        std::fs::write(raft_dir.join("state_machine.json.tmp"), b"{partial").unwrap();
        assert!(storage::FileLogStore::open(&raft_dir).is_ok());
        assert!(storage::MetadataStateMachine::open(&raft_dir).is_ok());
        assert!(!raft_dir.join("log.json.tmp").exists());
        assert!(!raft_dir.join("state_machine.json.tmp").exists());

        // Truncated log.json must fail closed with InvalidData rather than wiping vote/log.
        std::fs::write(&log_path, &orig_log[..8.min(orig_log.len())]).unwrap();
        let log_err = storage::FileLogStore::open(&raft_dir).unwrap_err();
        assert_eq!(log_err.kind(), std::io::ErrorKind::InvalidData);
        assert!(
            RaftController::start(
                RaftControllerConfig {
                    node_id: 1,
                    bind_addr: "127.0.0.1:0".into(),
                    advertised_addr: None,
                    bootstrap: true,
                    initial_voters: BTreeMap::new(),
                    join_addrs: Vec::new(),
                    cluster_id: None,
                },
                tmp.path(),
            )
            .await
            .is_err()
        );
        std::fs::write(&log_path, &orig_log).unwrap();

        // Truncated state_machine.json must also fail closed with InvalidData.
        std::fs::write(&sm_path, &orig_sm[..12.min(orig_sm.len())]).unwrap();
        let sm_err = storage::MetadataStateMachine::open(&raft_dir).unwrap_err();
        assert_eq!(sm_err.kind(), std::io::ErrorKind::InvalidData);
        std::fs::write(&sm_path, &orig_sm).unwrap();
    }

    #[test]
    fn update_partition_state_enforces_monotonic_leader_epoch() {
        let mut meta = ClusterMetadata::default();
        let tid = Uuid::new_v4();
        meta.apply_command(MetadataCommand::CreateTopic(TopicMetadata {
            name: "events".into(),
            topic_id: tid,
            is_internal: false,
            partitions: BTreeMap::from([(
                0,
                PartitionMetadata {
                    partition_id: 0,
                    leader: 1,
                    leader_epoch: 2,
                    replicas: vec![1, 2, 3],
                    isr: vec![1, 2, 3],
                    offline_replicas: vec![],
                    adding_replicas: vec![],
                    removing_replicas: vec![],
                },
            )]),
            configs: BTreeMap::new(),
        }));

        // Lower epoch must be rejected without mutating partition metadata.
        let stale = meta.apply_command(MetadataCommand::UpdatePartitionState {
            topic: "events".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 1,
            replicas: vec![1, 2, 3],
            isr: vec![2, 3],
            offline_replicas: vec![1],
            adding_replicas: vec![],
            removing_replicas: vec![],
        });
        assert_eq!(stale, MetadataResponse::StaleEpoch { current_epoch: 2 });
        assert_eq!(meta.topics["events"].partitions[&0].leader, 1);
        assert_eq!(meta.topics["events"].partitions[&0].leader_epoch, 2);

        // Changing leader without advancing epoch must also be rejected.
        let same_epoch_new_leader = meta.apply_command(MetadataCommand::UpdatePartitionState {
            topic: "events".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 2,
            replicas: vec![1, 2, 3],
            isr: vec![2, 3],
            offline_replicas: vec![1],
            adding_replicas: vec![],
            removing_replicas: vec![],
        });
        assert_eq!(
            same_epoch_new_leader,
            MetadataResponse::StaleEpoch { current_epoch: 2 }
        );

        // Same-epoch ISR shrink for the current leader is allowed.
        let shrink = meta.apply_command(MetadataCommand::UpdatePartitionState {
            topic: "events".into(),
            partition: 0,
            leader: 1,
            leader_epoch: 2,
            replicas: vec![1, 2, 3],
            isr: vec![1, 2],
            offline_replicas: vec![3],
            adding_replicas: vec![],
            removing_replicas: vec![],
        });
        assert_eq!(shrink, MetadataResponse::Ok);
        assert_eq!(meta.topics["events"].partitions[&0].isr, vec![1, 2]);

        // Higher epoch leader transition is accepted.
        let failover = meta.apply_command(MetadataCommand::UpdatePartitionState {
            topic: "events".into(),
            partition: 0,
            leader: 2,
            leader_epoch: 3,
            replicas: vec![1, 2, 3],
            isr: vec![2],
            offline_replicas: vec![1, 3],
            adding_replicas: vec![],
            removing_replicas: vec![],
        });
        assert_eq!(failover, MetadataResponse::Ok);
        assert_eq!(meta.topics["events"].partitions[&0].leader, 2);
        assert_eq!(meta.topics["events"].partitions[&0].leader_epoch, 3);
    }

    #[tokio::test]
    async fn apply_as_leader_rejects_follower_without_forwarding_and_state_guards_monotonicity() {
        // 1. State-machine monotonicity guards for BrokerHeartbeat and UpsertTransaction.
        let mut meta = ClusterMetadata::default();
        meta.apply_command(MetadataCommand::RegisterBroker(BrokerRegistration {
            broker_id: 2,
            host: "127.0.0.1".into(),
            port: 9092,
            rack: None,
            raft_addr: "127.0.0.1:9093".into(),
            epoch: 1,
            alive: true,
            last_heartbeat_ms: 5_000,
        }));
        // Delayed older BrokerHeartbeat must not regress last_heartbeat_ms.
        meta.apply_command(MetadataCommand::BrokerHeartbeat {
            broker_id: 2,
            timestamp_ms: 4_000,
        });
        assert_eq!(meta.brokers[&2].last_heartbeat_ms, 5_000);
        meta.apply_command(MetadataCommand::BrokerHeartbeat {
            broker_id: 2,
            timestamp_ms: 6_000,
        });
        assert_eq!(meta.brokers[&2].last_heartbeat_ms, 6_000);

        // Stale coordinator_epoch UpsertTransaction must be rejected with StaleEpoch.
        let newer = TransactionRecord {
            transactional_id: "tx-mono".into(),
            producer_id: 7,
            producer_epoch: 2,
            coordinator_epoch: 5,
            txn_timeout_ms: 30_000,
            state: "CompleteCommit".into(),
            partitions: vec![],
            groups: vec![],
            staged_offsets: vec![],
            txn_start_timestamp_ms: -1,
            last_update_ms: 2_000,
        };
        assert_eq!(
            meta.apply_command(MetadataCommand::UpsertTransaction(newer)),
            MetadataResponse::Ok
        );
        let stale = TransactionRecord {
            transactional_id: "tx-mono".into(),
            producer_id: 7,
            producer_epoch: 1,
            coordinator_epoch: 4,
            txn_timeout_ms: 30_000,
            state: "PrepareCommit".into(),
            partitions: vec![("t".into(), 0)],
            groups: vec![],
            staged_offsets: vec![],
            txn_start_timestamp_ms: 1_000,
            last_update_ms: 1_000,
        };
        assert_eq!(
            meta.apply_command(MetadataCommand::UpsertTransaction(stale)),
            MetadataResponse::StaleEpoch { current_epoch: 5 }
        );
        assert_eq!(meta.transactions["tx-mono"].state, "CompleteCommit");
        assert_eq!(meta.transactions["tx-mono"].coordinator_epoch, 5);

        // 2. Multi-node Raft: apply_as_leader on a follower MUST fail without forwarding.
        let d1 = TempDir::new().unwrap();
        let d2 = TempDir::new().unwrap();
        let d3 = TempDir::new().unwrap();

        let n1 = RaftController::start(
            RaftControllerConfig {
                node_id: 1,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: true,
                initial_voters: BTreeMap::new(),
                join_addrs: vec![],
                cluster_id: Some("leader-only-test".into()),
            },
            d1.path(),
        )
        .await
        .unwrap();
        assert_eq!(n1.wait_for_leader(Duration::from_secs(5)).await.unwrap(), 1);
        let seed = n1.bound_addr().to_string();

        let n2 = RaftController::start(
            RaftControllerConfig {
                node_id: 2,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: false,
                initial_voters: BTreeMap::new(),
                join_addrs: vec![seed.clone()],
                cluster_id: None,
            },
            d2.path(),
        )
        .await
        .unwrap();
        let n3 = RaftController::start(
            RaftControllerConfig {
                node_id: 3,
                bind_addr: "127.0.0.1:0".into(),
                advertised_addr: None,
                bootstrap: false,
                initial_voters: BTreeMap::new(),
                join_addrs: vec![seed],
                cluster_id: None,
            },
            d3.path(),
        )
        .await
        .unwrap();

        let good_txn = TransactionRecord {
            transactional_id: "tx-leader-only".into(),
            producer_id: 42,
            producer_epoch: 1,
            coordinator_epoch: 2,
            txn_timeout_ms: 30_000,
            state: "CompleteCommit".into(),
            partitions: vec![],
            groups: vec![],
            staged_offsets: vec![],
            txn_start_timestamp_ms: -1,
            last_update_ms: 100,
        };
        assert_eq!(
            n1.apply_as_leader(
                MetadataCommand::UpsertTransaction(good_txn),
                Duration::from_secs(5),
            )
            .await
            .unwrap(),
            MetadataResponse::Ok
        );

        // Follower n2 must reject apply_as_leader without forwarding stale state to leader n1.
        let stale_txn = TransactionRecord {
            transactional_id: "tx-leader-only".into(),
            producer_id: 42,
            producer_epoch: 0,
            coordinator_epoch: 2,
            txn_timeout_ms: 30_000,
            state: "PrepareCommit".into(),
            partitions: vec![("orders".into(), 0)],
            groups: vec![],
            staged_offsets: vec![],
            txn_start_timestamp_ms: 50,
            last_update_ms: 50,
        };
        assert!(
            n2.apply_as_leader(
                MetadataCommand::UpsertTransaction(stale_txn),
                Duration::from_secs(2),
            )
            .await
            .is_err()
        );
        assert_eq!(
            n1.metadata().transactions["tx-leader-only"].state,
            "CompleteCommit"
        );
        assert_eq!(
            n1.metadata().transactions["tx-leader-only"].producer_epoch,
            1
        );

        n3.shutdown().await.unwrap();
        n2.shutdown().await.unwrap();
        n1.shutdown().await.unwrap();
    }
}
