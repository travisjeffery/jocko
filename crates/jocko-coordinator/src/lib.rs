//! Consumer Group (Classic & KIP-848) and Transaction Coordinators for Jocko.

pub mod group;
pub mod kip848;
pub mod transaction;

pub use group::{
    ClassicGroupMemberStateSnapshot, ClassicGroupStateSnapshot, GroupCoordinator, GroupDescription,
    GroupMemberSnapshot, GroupState, GroupSummary, JoinGroupMemberView, JoinGroupOutcome,
    JoinGroupRequestData, SyncGroupOutcome,
};
pub use kip848::{
    Kip848Coordinator, Kip848GroupDesc, Kip848GroupStateSnapshot, Kip848HeartbeatInput,
    Kip848HeartbeatOutput, Kip848MemberDesc, Kip848MemberStateSnapshot,
};
pub use transaction::{
    EndTxnPlan, InitTxnResult, StagedTxnOffset, TransactionCoordinator, TransactionDescription,
    TransactionMetadata, TransactionSummary, TxnState,
};

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use kafka_protocol::error::ResponseError;
    use std::collections::HashMap;
    use tokio::time::Duration;
    use uuid::Uuid;

    #[tokio::test]
    async fn classic_group_join_sync_heartbeat_and_rebalance() {
        let coord = GroupCoordinator::new(Duration::from_millis(20));

        // KIP-394 first join with empty member_id returns MEMBER_ID_REQUIRED.
        let r0 = coord
            .join_group(JoinGroupRequestData {
                group_id: "g1".into(),
                member_id: String::new(),
                group_instance_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                protocol_type: "consumer".into(),
                protocols: vec![("range".into(), Bytes::from_static(b"sub1"))],
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                require_known_member_id: true,
            })
            .await;
        assert_eq!(r0.error, Some(ResponseError::MemberIdRequired));
        assert!(!r0.member_id.is_empty());

        // Re-join with assigned member_id succeeds and elects member as leader.
        let r1 = coord
            .join_group(JoinGroupRequestData {
                group_id: "g1".into(),
                member_id: r0.member_id.clone(),
                group_instance_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                protocol_type: "consumer".into(),
                protocols: vec![("range".into(), Bytes::from_static(b"sub1"))],
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                require_known_member_id: true,
            })
            .await;
        assert_eq!(r1.error, None);
        assert_eq!(r1.generation_id, 1);
        assert_eq!(r1.leader, r0.member_id);
        assert_eq!(r1.members.len(), 1);

        // SyncGroup distributes leader's assignment and transitions to Stable.
        let s1 = coord
            .sync_group(
                "g1",
                1,
                &r0.member_id,
                None,
                vec![(r0.member_id.clone(), Bytes::from_static(b"assign1"))],
            )
            .await;
        assert_eq!(s1.error, None);
        assert_eq!(s1.assignment, Bytes::from_static(b"assign1"));

        assert_eq!(coord.heartbeat("g1", 1, &r0.member_id, None), None);

        let desc = coord.describe_group("g1").unwrap();
        assert_eq!(desc.state, GroupState::Stable);

        // Leave transitions group back to Empty and allows DeleteGroup.
        let (err, _) = coord.leave_group("g1", &[(r0.member_id.clone(), None)]);
        assert_eq!(err, None);
        assert_eq!(coord.delete_group("g1"), None);
    }

    #[test]
    fn kip848_server_side_uniform_assignment_and_cooperative_rebalance() {
        let coord = Kip848Coordinator::default();
        let tid = Uuid::new_v4();
        let mut topics = HashMap::new();
        topics.insert("events".to_string(), (tid, 4));

        // Member 1 joins and gets all 4 partitions.
        let m1 = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg848".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: None,
                rack_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: Some("uniform".into()),
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m1.error, None);
        assert_eq!(m1.assignment.as_ref().unwrap()[&tid].len(), 4);

        // Member 2 joins -> target rebalances 2 + 2; m1 must revoke before m2 receives them.
        let m2 = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg848".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: None,
                rack_id: None,
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: None,
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m2.error, None);

        // m1 heartbeats and revokes 2 partitions.
        let m1_hb = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg848".into(),
                member_id: m1.member_id.clone(),
                member_epoch: m1.member_epoch,
                instance_id: None,
                rack_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: None,
                server_assignor: None,
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m1_hb.assignment.as_ref().unwrap()[&tid].len(), 2);

        // m2 heartbeats and receives the 2 freed partitions.
        let m2_hb = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg848".into(),
                member_id: m2.member_id.clone(),
                member_epoch: m2.member_epoch,
                instance_id: None,
                rack_id: None,
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: None,
                server_assignor: None,
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m2_hb.assignment.as_ref().unwrap()[&tid].len(), 2);

        let desc = coord.describe_group("cg848").unwrap();
        assert_eq!(desc.state, "Stable");
        assert_eq!(desc.members.len(), 2);
    }

    #[test]
    fn transaction_lifecycle_and_fencing() {
        let tx = TransactionCoordinator::new();
        let init1 = tx
            .init_transactional_producer("txn-1", 60_000, -1, -1, || 100)
            .unwrap();
        assert_eq!(init1.producer_id, 100);
        assert_eq!(init1.producer_epoch, 0);

        tx.add_partitions_to_txn("txn-1", 100, 0, &[("orders".into(), 0)], false)
            .unwrap();
        tx.add_offsets_to_txn("txn-1", 100, 0, "g1").unwrap();
        tx.stage_txn_offsets(
            "txn-1",
            "g1",
            100,
            0,
            vec![(
                ("orders".into(), 0),
                StagedTxnOffset {
                    offset: 10,
                    leader_epoch: 0,
                    metadata: None,
                },
            )],
        )
        .unwrap();
        assert!(tx.has_unstable_offsets("g1"));

        let plan = tx.begin_end_txn("txn-1", 100, 0, true).unwrap().unwrap();
        assert!(plan.committed);
        assert_eq!(plan.partitions, vec![("orders".into(), 0)]);
        assert_eq!(plan.staged_offsets["g1"][&("orders".into(), 0)].offset, 10);
        tx.complete_end_txn("txn-1", true);
        assert!(!tx.has_unstable_offsets("g1"));

        // Re-initializing bumps epoch and fences old epoch.
        let init2 = tx
            .init_transactional_producer("txn-1", 60_000, -1, -1, || 101)
            .unwrap();
        assert_eq!(init2.producer_id, 100);
        assert_eq!(init2.producer_epoch, 1);
        assert_eq!(
            tx.add_partitions_to_txn("txn-1", 100, 0, &[("orders".into(), 0)], false),
            Err(ResponseError::ProducerFenced)
        );
    }

    #[test]
    fn kip848_static_membership_rejects_unreleased_instance_and_allows_rejoin_after_leave() {
        let coord = Kip848Coordinator::default();
        let tid = Uuid::new_v4();
        let mut topics = HashMap::new();
        topics.insert("events".to_string(), (tid, 2));

        let m1 = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-static".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: Some("uniform".into()),
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m1.error, None);
        assert!(m1.member_epoch > 0);

        // Conflicting new member joining with member_epoch == 0 while inst-1 is active MUST get UnreleasedInstanceId.
        let conflict = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-static".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: Some("uniform".into()),
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(conflict.error, Some(ResponseError::UnreleasedInstanceId));

        // Stale heartbeat from another member_id with inst-1 returns FencedInstanceId (not UnknownMemberId).
        let fenced = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-static".into(),
                member_id: "stale-member".into(),
                member_epoch: 1,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: None,
                server_assignor: None,
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(fenced.error, Some(ResponseError::FencedInstanceId));

        // Original member remains active; temporary leave (-2) releases inst-1 cleanly.
        let leave = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-static".into(),
                member_id: m1.member_id.clone(),
                member_epoch: -2,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: None,
                server_assignor: None,
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(leave.error, None);
        assert_eq!(leave.member_epoch, -2);

        // Now a replacement member with inst-1 joins cleanly.
        let m2 = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-static".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: Some("uniform".into()),
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m2.error, None);
        assert!(m2.member_epoch > 0);
    }

    #[tokio::test]
    async fn classic_static_membership_fast_rejoin_and_fencing() {
        let coord = GroupCoordinator::new(Duration::from_millis(10));
        let j1 = coord
            .join_group(JoinGroupRequestData {
                group_id: "g-static".into(),
                member_id: String::new(),
                group_instance_id: Some("inst-a".into()),
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                protocol_type: "consumer".into(),
                protocols: vec![("range".into(), Bytes::from_static(b"sub"))],
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                require_known_member_id: true,
            })
            .await;
        assert_eq!(j1.error, None);
        assert_eq!(j1.generation_id, 1);

        let s1 = coord
            .sync_group(
                "g-static",
                1,
                &j1.member_id,
                Some("inst-a"),
                vec![(j1.member_id.clone(), Bytes::from_static(b"part0"))],
            )
            .await;
        assert_eq!(s1.error, None);
        assert_eq!(s1.assignment, Bytes::from_static(b"part0"));

        // KIP-345 fast rejoin with same instance_id and identical protocols keeps generation=1 and assignment.
        let j2 = coord
            .join_group(JoinGroupRequestData {
                group_id: "g-static".into(),
                member_id: String::new(),
                group_instance_id: Some("inst-a".into()),
                client_id: "c2".into(),
                client_host: "127.0.0.1".into(),
                protocol_type: "consumer".into(),
                protocols: vec![("range".into(), Bytes::from_static(b"sub"))],
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                require_known_member_id: true,
            })
            .await;
        assert_eq!(j2.error, None);
        assert_eq!(j2.generation_id, 1);
        assert_ne!(j2.member_id, j1.member_id);

        // Old static member is immediately fenced on heartbeat.
        assert_eq!(
            coord.heartbeat("g-static", 1, &j1.member_id, Some("inst-a")),
            Some(ResponseError::FencedInstanceId)
        );
        // New static member receives the preserved assignment without rebalancing.
        let s2 = coord
            .sync_group("g-static", 1, &j2.member_id, Some("inst-a"), vec![])
            .await;
        assert_eq!(s2.error, None);
        assert_eq!(s2.assignment, Bytes::from_static(b"part0"));
    }

    #[tokio::test]
    async fn classic_sync_group_with_empty_assignments_marks_state_changed() {
        let coord = GroupCoordinator::new(Duration::from_millis(10));
        let j1 = coord
            .join_group(JoinGroupRequestData {
                group_id: "g-empty-sync".into(),
                member_id: String::new(),
                group_instance_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                protocol_type: "consumer".into(),
                protocols: vec![("range".into(), Bytes::from_static(b"sub"))],
                session_timeout_ms: 10_000,
                rebalance_timeout_ms: 10_000,
                require_known_member_id: false,
            })
            .await;
        assert_eq!(j1.error, None);

        let sync = coord
            .sync_group(
                "g-empty-sync",
                j1.generation_id,
                &j1.member_id,
                None,
                vec![],
            )
            .await;
        assert_eq!(sync.error, None);
        assert!(sync.state_changed);
        assert_eq!(
            coord.describe_group("g-empty-sync").unwrap().state,
            GroupState::Stable
        );

        // Subsequent follower/duplicate sync on already-Stable group does not mark state_changed.
        let dup = coord
            .sync_group(
                "g-empty-sync",
                j1.generation_id,
                &j1.member_id,
                None,
                vec![],
            )
            .await;
        assert_eq!(dup.error, None);
        assert!(!dup.state_changed);
    }

    #[test]
    fn kip848_validate_offset_commit_fences_unknown_stale_and_static_members() {
        let coord = Kip848Coordinator::default();
        let tid = Uuid::new_v4();
        let mut topics = HashMap::new();
        topics.insert("events".to_string(), (tid, 2));

        let m1 = coord.heartbeat(
            Kip848HeartbeatInput {
                group_id: "cg-oc".into(),
                member_id: String::new(),
                member_epoch: 0,
                instance_id: Some("inst-1".into()),
                rack_id: None,
                client_id: "c1".into(),
                client_host: "127.0.0.1".into(),
                rebalance_timeout_ms: 10_000,
                subscribed_topic_names: Some(vec!["events".into()]),
                server_assignor: Some("uniform".into()),
                owned_partitions: None,
            },
            &topics,
        );
        assert_eq!(m1.error, None);

        // Valid member at current epoch succeeds.
        assert_eq!(
            coord.validate_offset_commit("cg-oc", m1.member_epoch, &m1.member_id, Some("inst-1")),
            None
        );
        // Unknown member is rejected.
        assert_eq!(
            coord.validate_offset_commit("cg-oc", m1.member_epoch, "zombie-member", None),
            Some(ResponseError::UnknownMemberId)
        );
        // Bogus/stale member epoch is rejected.
        assert_eq!(
            coord.validate_offset_commit("cg-oc", 999, &m1.member_id, Some("inst-1")),
            Some(ResponseError::StaleMemberEpoch)
        );
        // Wrong member for active static instance is fenced.
        assert_eq!(
            coord.validate_offset_commit("cg-oc", m1.member_epoch, "other-member", Some("inst-1")),
            Some(ResponseError::FencedInstanceId)
        );
    }

    #[test]
    fn transaction_coordinator_prepare_retry_fencing_and_monotonic_epoch() {
        let tx = TransactionCoordinator::new();
        let init = tx
            .init_transactional_producer("txn-prepare", 30_000, -1, -1, || 10)
            .unwrap();
        assert_eq!(init.coordinator_epoch, 1);

        tx.add_partitions_to_txn("txn-prepare", 10, 0, &[("orders".into(), 0)], false)
            .unwrap();
        let plan = tx
            .begin_end_txn("txn-prepare", 10, 0, true)
            .unwrap()
            .unwrap();
        assert_eq!(plan.coordinator_epoch, 1);

        // Duplicate EndTxn and InitProducerId while in PrepareCommit must return retriable ConcurrentTransactions.
        assert_eq!(
            tx.begin_end_txn("txn-prepare", 10, 0, true).unwrap_err(),
            ResponseError::ConcurrentTransactions
        );
        assert_eq!(
            tx.init_transactional_producer("txn-prepare", 30_000, -1, -1, || 11)
                .unwrap_err(),
            ResponseError::ConcurrentTransactions
        );

        // Failover hydration advances coordinator_epoch monotonically and resumes PrepareCommit plan.
        let snap = tx.snapshot_transaction("txn-prepare").unwrap();
        let tx_failover = TransactionCoordinator::new();
        let pending = tx_failover.replace_all_with_epoch(vec![snap], 4);
        assert_eq!(pending.len(), 1);
        assert_eq!(pending[0].coordinator_epoch, 4);
        assert_eq!(tx_failover.current_coordinator_epoch(), 4);

        // Completing allows subsequent InitProducerId, while mismatched producer_id is fenced.
        tx_failover.complete_end_txn("txn-prepare", true);
        assert_eq!(
            tx_failover
                .init_transactional_producer("txn-prepare", 30_000, 999, 0, || 12)
                .unwrap_err(),
            ResponseError::ProducerFenced
        );
    }

    #[test]
    fn init_producer_id_fenced_abort_stays_in_prepare_abort_until_complete() {
        let tx = TransactionCoordinator::new();
        let init = tx
            .init_transactional_producer("txn-fence-abort", 30_000, -1, -1, || 200)
            .unwrap();
        assert_eq!(init.producer_id, 200);
        assert_eq!(init.producer_epoch, 0);
        assert!(init.fenced_abort_plan.is_none());

        tx.add_partitions_to_txn("txn-fence-abort", 200, 0, &[("orders".into(), 0)], false)
            .unwrap();

        // Fencing InitProducerId on an Ongoing txn must enter PrepareAbort with partitions & epoch
        // preserved so retries/failovers cannot lose ABORT markers.
        let fenced = tx
            .init_transactional_producer("txn-fence-abort", 30_000, -1, -1, || 201)
            .unwrap();
        let abort_plan = fenced
            .fenced_abort_plan
            .expect("ongoing txn must produce fenced abort plan");
        assert!(!abort_plan.committed);
        assert_eq!(abort_plan.producer_id, 200);
        assert_eq!(abort_plan.producer_epoch, 0);
        assert_eq!(abort_plan.partitions, vec![("orders".to_string(), 0)]);

        let snap = tx.snapshot_transaction("txn-fence-abort").unwrap();
        assert_eq!(snap.state, TxnState::PrepareAbort);
        assert_eq!(snap.producer_epoch, 0);
        assert!(snap.partitions.contains(&("orders".to_string(), 0)));

        // Retrying InitProducerId before markers complete must return ConcurrentTransactions
        // instead of transitioning to Empty and losing the pending ABORT markers.
        assert_eq!(
            tx.init_transactional_producer("txn-fence-abort", 30_000, -1, -1, || 202)
                .unwrap_err(),
            ResponseError::ConcurrentTransactions
        );

        // Once markers complete (CompleteAbort), the next InitProducerId bumps epoch to Empty.
        tx.complete_end_txn("txn-fence-abort", false);
        let bumped = tx
            .init_transactional_producer("txn-fence-abort", 30_000, -1, -1, || 203)
            .unwrap();
        assert!(bumped.fenced_abort_plan.is_none());
        assert_eq!(bumped.producer_id, 200);
        assert_eq!(bumped.producer_epoch, 1);
        assert_eq!(
            tx.snapshot_transaction("txn-fence-abort").unwrap().state,
            TxnState::Empty
        );

        // Expired transaction collection must refresh last_update_ms so collect_pending_end_txns
        // does not immediately spawn a duplicate recovery task on the same tick.
        let mut stale = tx.snapshot_transaction("txn-fence-abort").unwrap();
        stale.state = TxnState::Ongoing;
        stale.partitions.insert(("orders".to_string(), 0));
        stale.txn_timeout_ms = 1_000;
        stale.txn_start_timestamp_ms = 1;
        stale.last_update_ms = 1;
        tx.replace_all(vec![stale]);
        let expired = tx.collect_expired_transactions();
        assert_eq!(expired.len(), 1);
        assert!(tx.collect_pending_end_txns().is_empty());
    }
}
