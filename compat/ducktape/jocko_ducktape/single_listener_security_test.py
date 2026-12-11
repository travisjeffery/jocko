"""Single-listener SASL + TLS + ACL enforcement Ducktape tests against Jocko.

Apache Kafka's upstream `core/authorizer_test.py` requires both multi-listener
configuration (SSL inter-broker + SASL_PLAINTEXT client) and Kerberos GSSAPI,
which are out of scope for Jocko's single-listener design. This suite validates
the equivalent single-listener ACL enforcement flow over SASL_PLAINTEXT (PLAIN)
and SASL_SSL (SCRAM-SHA-256).
"""

from __future__ import annotations

import shlex

from ducktape.cluster.remoteaccount import RemoteCommandError  # type: ignore[import-not-found]
from ducktape.mark import parametrize  # type: ignore[import-not-found]
from ducktape.mark.resource import cluster  # type: ignore[import-not-found]
from ducktape.tests.test import Test  # type: ignore[import-not-found]
from ducktape.utils.util import wait_until  # type: ignore[import-not-found]
from kafkatest.services.kafka import KafkaService, quorum  # type: ignore[import-not-found]
from kafkatest.services.security.security_config import SecurityConfig  # type: ignore[import-not-found]
from kafkatest.services.verifiable_consumer import VerifiableConsumer  # type: ignore[import-not-found]
from kafkatest.services.verifiable_producer import VerifiableProducer  # type: ignore[import-not-found]


class SingleListenerSecurityAclTest(Test):
    """Single-listener SASL authentication and Kafka StandardAuthorizer ACL enforcement."""

    def _write_admin_config(
        self,
        node,
        path: str,
        security_protocol: str,
        sasl_mechanism: str,
        username: str,
        password: str,
    ) -> None:
        if sasl_mechanism == "PLAIN":
            login_mod = "org.apache.kafka.common.security.plain.PlainLoginModule"
        else:
            login_mod = "org.apache.kafka.common.security.scram.ScramLoginModule"
        lines = [
            f"security.protocol={security_protocol}",
            f"sasl.mechanism={sasl_mechanism}",
            f'sasl.jaas.config={login_mod} required username="{username}" password="{password}";',
        ]
        if security_protocol == "SASL_SSL":
            lines.extend(
                [
                    f"ssl.truststore.location={SecurityConfig.TRUSTSTORE_PATH}",
                    f"ssl.truststore.password={SecurityConfig.ssl_stores.truststore_passwd}",
                ]
            )
        node.account.create_file(path, "\n".join(lines) + "\n")

    @cluster(num_nodes=5)
    @parametrize(
        security_protocol="SASL_PLAINTEXT",
        sasl_mechanism="PLAIN",
        super_user="kafka",
        super_pass="kafka-secret",
        client_user="client",
        client_pass="client-secret",
        metadata_quorum=quorum.combined_kraft,
    )
    @parametrize(
        security_protocol="SASL_SSL",
        sasl_mechanism="SCRAM-SHA-256",
        super_user=SecurityConfig.SCRAM_BROKER_USER,
        super_pass=SecurityConfig.SCRAM_BROKER_PASSWORD,
        client_user=SecurityConfig.SCRAM_CLIENT_USER,
        client_pass=SecurityConfig.SCRAM_CLIENT_PASSWORD,
        metadata_quorum=quorum.combined_kraft,
    )
    def test_single_listener_acl_enforcement(
        self,
        security_protocol,
        sasl_mechanism,
        super_user,
        super_pass,
        client_user,
        client_pass,
        metadata_quorum=quorum.combined_kraft,
    ):
        topic = "sec_acl_topic"
        group_id = "sec_acl_group"
        self.kafka = KafkaService(
            self.test_context,
            num_nodes=3,
            zk=None,
            security_protocol=security_protocol,
            interbroker_security_protocol=security_protocol,
            client_sasl_mechanism=sasl_mechanism,
            interbroker_sasl_mechanism=sasl_mechanism,
            authorizer_class_name=KafkaService.KRAFT_ACL_AUTHORIZER,
            server_prop_overrides=[["super.users", f"User:{super_user}"]],
        )
        self.kafka.start()

        node = self.kafka.nodes[0]
        bootstrap = self.kafka.bootstrap_servers(security_protocol)
        super_cfg = "/mnt/jocko/super-admin.properties"
        client_cfg = "/mnt/jocko/client-admin.properties"
        self._write_admin_config(
            node, super_cfg, security_protocol, sasl_mechanism, super_user, super_pass
        )
        self._write_admin_config(
            node, client_cfg, security_protocol, sasl_mechanism, client_user, client_pass
        )

        # 1. Super-user creates topic
        node.account.ssh(
            f"/opt/kafka/bin/kafka-topics.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(super_cfg)} "
            f"--create --topic {topic} --partitions 3 --replication-factor 3"
        )

        # 2. Non-super client MUST fail altering client quotas before ACL grant
        quota_cmd = (
            f"/opt/kafka/bin/kafka-configs.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(client_cfg)} "
            "--entity-type clients --entity-name acl-test-client "
            "--alter --add-config consumer_byte_rate=10000"
        )
        failed_auth = False
        try:
            node.account.ssh(quota_cmd)
        except RemoteCommandError as exc:
            assert "ClusterAuthorizationException" in str(exc), f"Unexpected error: {exc}"
            failed_auth = True
        assert failed_auth, "Expected unauthorized quota alter to fail with ClusterAuthorizationException"

        # 3. Super-user grants Cluster AlterConfigs + Topic Read/Write/Describe + Group Read ACLs
        node.account.ssh(
            f"/opt/kafka/bin/kafka-acls.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(super_cfg)} "
            f"--add --allow-principal User:{client_user} --cluster --operation AlterConfigs"
        )
        node.account.ssh(
            f"/opt/kafka/bin/kafka-acls.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(super_cfg)} "
            f"--add --allow-principal User:{client_user} "
            f"--topic {topic} --operation Read --operation Write --operation Describe"
        )
        node.account.ssh(
            f"/opt/kafka/bin/kafka-acls.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(super_cfg)} "
            f"--add --allow-principal User:{client_user} "
            f"--group {group_id} --operation Read --operation Describe"
        )

        # 4. Non-super client quota alter now succeeds
        node.account.ssh(quota_cmd)

        # 5. Authorized VerifiableProducer & VerifiableConsumer produce/consume end-to-end
        num_msgs = 50
        producer = VerifiableProducer(
            self.test_context,
            num_nodes=1,
            kafka=self.kafka,
            topic=topic,
            max_messages=num_msgs,
            acks=-1,
        )
        producer.start()
        wait_until(
            lambda: producer.num_acked >= num_msgs,
            timeout_sec=45,
            err_msg=f"Authorized producer acked {producer.num_acked}/{num_msgs}",
        )
        producer.stop()

        consumer = VerifiableConsumer(
            self.test_context,
            num_nodes=1,
            kafka=self.kafka,
            topic=topic,
            group_id=group_id,
            max_messages=num_msgs,
            reset_policy="earliest",
        )
        consumer.start()
        wait_until(
            lambda: consumer.total_consumed() >= num_msgs,
            timeout_sec=45,
            err_msg=f"Authorized consumer consumed {consumer.total_consumed()}/{num_msgs}",
        )
        consumer.stop()
        assert producer.num_acked == num_msgs
        assert consumer.total_consumed() == num_msgs

        # 6. Super-user revokes Cluster AlterConfigs ACL -> client fails again
        node.account.ssh(
            f"/opt/kafka/bin/kafka-acls.sh --bootstrap-server {shlex.quote(bootstrap)} "
            f"--command-config {shlex.quote(super_cfg)} "
            f"--remove --force --allow-principal User:{client_user} --cluster --operation AlterConfigs"
        )
        failed_after_revoke = False
        try:
            node.account.ssh(quota_cmd)
        except RemoteCommandError as exc:
            assert "ClusterAuthorizationException" in str(exc), f"Unexpected error after revoke: {exc}"
            failed_after_revoke = True
        assert failed_after_revoke, "Expected quota alter to fail after ACL removal"
