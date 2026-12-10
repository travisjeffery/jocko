"""Thin JockoService shim launching Rust Jocko in place of Apache Kafka's KafkaService.

Maps Kafka server.properties and Ducktape security/authorizer settings to Jocko TOML
configuration, uses Jocko's HTTP `/readyz` endpoint for readiness, and translates
Jocko's Prometheus `/metrics` endpoint into the JMX metric format consumed by tests
such as `quota_test`.
"""

from __future__ import annotations

import json
import re
import shlex
import signal
from pathlib import Path
from typing import Any

from ducktape.utils.util import wait_until  # type: ignore[import-not-found]
from kafkatest.services.kafka import kafka as kafka_mod  # type: ignore[import-not-found]
from kafkatest.services.kafka import quorum  # type: ignore[import-not-found]
from kafkatest.services.kafka.kafka import KafkaService  # type: ignore[import-not-found]
from kafkatest.services.security.security_config import SecurityConfig  # type: ignore[import-not-found]

def _toml_str(val: str) -> str:
    escaped = val.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


def _parse_bool(val: Any, default: bool = False) -> bool:
    if isinstance(val, bool):
        return val
    if val is None:
        return default
    return str(val).strip().lower() in ("true", "1", "yes")


class JockoService(KafkaService):
    """Drop-in KafkaService replacement backed by the Rust `jocko` broker binary."""

    JOCKO_ROOT = "/mnt/jocko"
    JOCKO_DATA_DIR = "/mnt/jocko/data"
    JOCKO_CONFIG_PATH = "/mnt/jocko/jocko.toml"
    JOCKO_PID_FILE = "/mnt/jocko/jocko.pid"
    JOCKO_SAMPLER_SCRIPT = "/mnt/jocko/metrics_sampler.py"
    JOCKO_SAMPLER_PID = "/mnt/jocko/metrics_sampler.pid"
    RAFT_PORT = 19093
    METRICS_PORT = 19095

    def __init__(
        self,
        context,
        num_nodes,
        zk,
        *args,
        **kwargs,
    ):
        # Jocko embeds Raft directly inside every broker node (no ZooKeeper, no separate
        # isolated controller process). Force a combined-KRaft ServiceQuorumInfo so
        # KafkaService.__init__ allocates only `num_nodes` broker nodes and does not
        # spawn a separate Java KRaft controller service.
        kwargs["quorum_info_provider"] = lambda svc: quorum.ServiceQuorumInfo(
            quorum.combined_kraft, svc
        )
        super().__init__(context, num_nodes, None, *args, **kwargs)
        self.zk = None
        self.isolated_controller_quorum = None
        self.controller_quorum = self
        if zk is not None or self.use_transactions_v2:
            raise NotImplementedError("This adapter does not emulate ZooKeeper or transaction.version=2")

    def _effective_security_protocol(self) -> str:
        proto = self.security_protocol or SecurityConfig.PLAINTEXT
        if proto not in (
            SecurityConfig.PLAINTEXT,
            SecurityConfig.SSL,
            SecurityConfig.SASL_PLAINTEXT,
            SecurityConfig.SASL_SSL,
        ):
            raise ValueError(f"Unsupported listener protocol: {proto}")
        return proto

    def _collect_server_props(self, node) -> dict[str, str]:
        props: dict[str, str] = {}
        if self.server_prop_overrides:
            for item in self.server_prop_overrides:
                if len(item) >= 2 and item[1] not in (None, ""):
                    props[str(item[0]).strip()] = str(item[1]).strip()
        if self.per_node_server_prop_overrides:
            idx = self.idx(node)
            for item in self.per_node_server_prop_overrides.get(idx, []):
                if len(item) >= 2 and item[1] not in (None, ""):
                    props[str(item[0]).strip()] = str(item[1]).strip()
        return props

    def _extract_sasl_users(self, node) -> dict[str, str]:
        users: dict[str, str] = {
            "client": "client-secret",
            "kafka": "kafka-secret",
            SecurityConfig.SCRAM_CLIENT_USER: SecurityConfig.SCRAM_CLIENT_PASSWORD,
            SecurityConfig.SCRAM_BROKER_USER: SecurityConfig.SCRAM_BROKER_PASSWORD,
        }
        try:
            jaas_raw = "".join(
                node.account.ssh_capture(
                    f"cat {shlex.quote(SecurityConfig.JAAS_CONF_PATH)} 2>/dev/null || true",
                    allow_fail=True,
                )
            )
            for match in re.finditer(r'user_([A-Za-z0-9_.-]+)="([^"]*)"', jaas_raw):
                users[match.group(1)] = match.group(2)
        except Exception:
            pass
        return users

    def _export_tls_pem(self, node) -> tuple[str, str, str]:
        """Convert Ducktape's JKS keystore & truststore into PEM files for rustls."""
        cert_pem = f"{self.JOCKO_ROOT}/server.crt"
        key_pem = f"{self.JOCKO_ROOT}/server.key"
        ca_pem = f"{self.JOCKO_ROOT}/ca.crt"
        p12_path = f"{self.JOCKO_ROOT}/server.p12"

        ks_pass = SecurityConfig.ssl_stores.keystore_passwd
        ts_pass = SecurityConfig.ssl_stores.truststore_passwd

        cmd = (
            f"rm -f {shlex.quote(p12_path)} {shlex.quote(cert_pem)} "
            f"{shlex.quote(key_pem)} {shlex.quote(ca_pem)} && "
            f"keytool -importkeystore "
            f"-srckeystore {shlex.quote(SecurityConfig.KEYSTORE_PATH)} "
            f"-srcstorepass {shlex.quote(ks_pass)} "
            f"-srcalias kafka "
            f"-destkeystore {shlex.quote(p12_path)} "
            f"-deststoretype PKCS12 "
            f"-deststorepass {shlex.quote(ks_pass)} -noprompt >/dev/null 2>&1 && "
            f"openssl pkcs12 -in {shlex.quote(p12_path)} -passin pass:{shlex.quote(ks_pass)} "
            f"-nokeys -out {shlex.quote(cert_pem)} >/dev/null 2>&1 && "
            f"openssl pkcs12 -in {shlex.quote(p12_path)} -passin pass:{shlex.quote(ks_pass)} "
            f"-nocerts -nodes -out {shlex.quote(key_pem)} >/dev/null 2>&1 && "
            f"keytool -exportcert -rfc "
            f"-keystore {shlex.quote(SecurityConfig.TRUSTSTORE_PATH)} "
            f"-storepass {shlex.quote(ts_pass)} -alias ca "
            f"-file {shlex.quote(ca_pem)} >/dev/null 2>&1"
        )
        node.account.ssh(cmd, allow_fail=False)
        return cert_pem, key_pem, ca_pem

    def _render_jocko_toml(self, node, bootstrap: bool, join_addrs: list[str]) -> str:
        idx = self.idx(node)
        proto = self._effective_security_protocol()
        port = self.port_mappings[proto].port_number
        props = self._collect_server_props(node)

        lines: list[str] = [
            f"broker_id = {idx}",
            f"broker_addr = {_toml_str(f'0.0.0.0:{port}')}",
            f"advertised_addr = {_toml_str(f'{node.account.hostname}:{port}')}",
            f"raft_addr = {_toml_str(f'0.0.0.0:{self.RAFT_PORT}')}",
            f"advertised_raft_addr = {_toml_str(f'{node.account.hostname}:{self.RAFT_PORT}')}",
            f"metrics_addr = {_toml_str(f'0.0.0.0:{self.METRICS_PORT}')}",
            f"data_dir = {_toml_str(self.JOCKO_DATA_DIR)}",
            f"bootstrap = {'true' if bootstrap else 'false'}",
            f"join_addrs = [{', '.join(_toml_str(a) for a in join_addrs)}]",
            f"security_protocol = {_toml_str(proto)}",
            'sasl_mechanisms = ["PLAIN", "SCRAM-SHA-256", "SCRAM-SHA-512"]',
        ]

        if "broker.rack" in props:
            lines.append(f"rack = {_toml_str(props['broker.rack'])}")

        auto_create = _parse_bool(props.get("auto.create.topics.enable"), True)
        lines.append(f"auto_create_topics_enable = {'true' if auto_create else 'false'}")

        if "num.partitions" in props:
            lines.append(f"default_num_partitions = {int(props['num.partitions'])}")
        if "default.replication.factor" in props:
            lines.append(
                f"default_replication_factor = {int(props['default.replication.factor'])}"
            )
        if "group.initial.rebalance.delay.ms" in props:
            lines.append(
                f"group_initial_rebalance_delay_ms = {int(props['group.initial.rebalance.delay.ms'])}"
            )
        if "replica.lag.time.max.ms" in props:
            lines.append(
                f"replica_lag_time_max_ms = {int(props['replica.lag.time.max.ms'])}"
            )
        if "broker.session.timeout.ms" in props:
            lines.append(
                f"broker_session_timeout_ms = {int(props['broker.session.timeout.ms'])}"
            )
        else:
            # Match fast failover while staying comfortably below ReplicationTest's 18s wait
            lines.append("broker_session_timeout_ms = 6000")
            lines.append("broker_heartbeat_interval_ms = 1000")

        if "log.retention.check.interval.ms" in props:
            lines.append(
                f"log_retention_check_interval_ms = {int(props['log.retention.check.interval.ms'])}"
            )
        else:
            lines.append("log_retention_check_interval_ms = 5000")

        if proto in SecurityConfig.SASL_SECURITY_PROTOCOLS:
            mechanism = self.interbroker_sasl_mechanism
            broker_user = "kafka" if mechanism == "PLAIN" else SecurityConfig.SCRAM_BROKER_USER
            lines.append(f"inter_broker_sasl_user = {_toml_str(broker_user)}")
            lines.append(f"inter_broker_sasl_mechanism = {_toml_str(mechanism)}")
            sasl_users = self._extract_sasl_users(node)
            lines.append("")
            lines.append("[sasl_users]")
            for user, pw in sorted(sasl_users.items()):
                lines.append(f"{_toml_str(user)} = {_toml_str(pw)}")

        if proto in SecurityConfig.SSL_SECURITY_PROTOCOLS:
            cert_pem, key_pem, ca_pem = self._export_tls_pem(node)
            client_auth = props.get("ssl.client.auth", "").lower()
            require_client_auth = client_auth == "required"
            lines.append("")
            lines.append("[tls]")
            lines.append(f"cert_path = {_toml_str(cert_pem)}")
            lines.append(f"key_path = {_toml_str(key_pem)}")
            lines.append(f"client_ca_path = {_toml_str(ca_pem)}")
            lines.append(
                f"require_client_auth = {'true' if require_client_auth else 'false'}"
            )

        auth_class = self.authorizer_class_name or props.get("authorizer.class.name") or ""
        auth_enabled = bool(auth_class.strip())
        super_users_raw = props.get("super.users", "")
        super_users = [s.strip() for s in super_users_raw.split(";") if s.strip()]
        allow_everyone = _parse_bool(props.get("allow.everyone.if.no.acl.found"), False)

        lines.append("")
        lines.append("[authorizer]")
        lines.append(f"enabled = {'true' if auth_enabled else 'false'}")
        lines.append(
            f"super_users = [{', '.join(_toml_str(u) for u in super_users)}]"
        )
        lines.append(
            f"allow_everyone_if_no_acl_found = {'true' if allow_everyone else 'false'}"
        )

        # Default log configuration mapped from Kafka server.properties
        lines.append("")
        lines.append("[default_log_config]")
        if "log.cleanup.policy" in props:
            policy = props["log.cleanup.policy"].replace(",", "_")
            lines.append(f"cleanup_policy = {_toml_str(policy)}")
        if "compression.type" in props:
            lines.append(f"compression_type = {_toml_str(props['compression.type'])}")
        if "log.segment.bytes" in props:
            lines.append(f"segment_bytes = {int(props['log.segment.bytes'])}")
        elif "segment.bytes" in props:
            lines.append(f"segment_bytes = {int(props['segment.bytes'])}")
        if "log.roll.ms" in props:
            lines.append(f"segment_ms = {int(props['log.roll.ms'])}")
        elif "segment.ms" in props:
            lines.append(f"segment_ms = {int(props['segment.ms'])}")
        if "log.retention.bytes" in props:
            lines.append(f"retention_bytes = {int(props['log.retention.bytes'])}")
        if "log.retention.ms" in props:
            lines.append(f"retention_ms = {int(props['log.retention.ms'])}")
        if "message.max.bytes" in props:
            lines.append(f"max_message_bytes = {int(props['message.max.bytes'])}")
        if "min.insync.replicas" in props:
            lines.append(f"min_insync_replicas = {int(props['min.insync.replicas'])}")
        if "unclean.leader.election.enable" in props:
            u = _parse_bool(props["unclean.leader.election.enable"], False)
            lines.append(
                f"unclean_leader_election_enable = {'true' if u else 'false'}"
            )

        return "\n".join(lines) + "\n"

    def _readyz(self, node) -> dict[str, Any] | None:
        try:
            out = "".join(
                node.account.ssh_capture(
                    f"curl -sf --max-time 2 http://127.0.0.1:{self.METRICS_PORT}/readyz",
                    allow_fail=True,
                )
            ).strip()
            if not out:
                return None
            return json.loads(out)
        except Exception:
            return None

    def _start_metrics_sampler(self, idx: int, node) -> None:
        if not self.jmx_object_names:
            return
        if self.started[idx - 1]:
            return
        cols = [
            f"{obj}:{attr}"
            for obj in self.jmx_object_names
            for attr in (self.jmx_attributes or [])
        ]
        if not cols:
            return
        node.account.copy_to(str(Path(__file__).with_name("metrics_sampler.py")), self.JOCKO_SAMPLER_SCRIPT)
        node.account.ssh(f"chmod +x {shlex.quote(self.JOCKO_SAMPLER_SCRIPT)}")
        col_args = " ".join(shlex.quote(c) for c in cols)
        cmd = (
            f"nohup python3 {shlex.quote(self.JOCKO_SAMPLER_SCRIPT)} "
            f"http://127.0.0.1:{self.METRICS_PORT}/metrics "
            f"{shlex.quote(self.jmx_tool_log)} {int(self.jmx_poll_ms)} {col_args} "
            f"> /dev/null 2>> {shlex.quote(self.jmx_tool_err_log)} & "
            f"echo $! > {shlex.quote(self.JOCKO_SAMPLER_PID)}"
        )
        node.account.ssh(cmd, allow_fail=False)
        wait_until(
            lambda: self._jmx_has_output(node),
            timeout_sec=15,
            backoff_sec=0.3,
            err_msg=f"{node.account}: Jocko metrics sampler produced no output",
        )
        self.started[idx - 1] = True

    def read_jmx_output(self, idx, node):
        if self.started[idx - 1]:
            node.account.ssh(f"test ! -s {shlex.quote(self.jmx_tool_err_log)}")
        super().read_jmx_output(idx, node)

    def start(
        self,
        add_principals="",
        nodes_to_skip=None,
        isolated_controllers_to_skip=None,
        timeout_sec=60,
        **kwargs,
    ):
        nodes_to_skip = nodes_to_skip or []
        proto = self._effective_security_protocol()
        # Keep interbroker_security_protocol aligned with the single client listener
        # unless a test explicitly inspects its value (security_test checks PLAINTEXT/SSL).
        self.open_port(proto)
        self.interbroker_listener.open = True
        # Pre-initialize SecurityConfig (and its shared SSL stores) on the main thread so
        # parallel VerifiableConsumer/VerifiableProducer worker threads never race on keytool.
        _ = self.security_config
        self.nodes_to_start = [node for node in self.nodes if node not in nodes_to_skip]

        # Start node 1 first so the embedded Raft quorum bootstraps before peers join.
        for node in self.nodes_to_start:
            self.start_node(node, timeout_sec=timeout_sec, **kwargs)

        # Wait until all started nodes observe the full live cluster in /readyz.
        expected_live = len(self.nodes_to_start)
        if expected_live > 1:
            def all_nodes_joined() -> bool:
                for n in self.nodes_to_start:
                    rz = self._readyz(n)
                    if not rz or int(rz.get("live_brokers", 0)) < expected_live:
                        return False
                return True

            wait_until(
                all_nodes_joined,
                timeout_sec=timeout_sec,
                backoff_sec=0.3,
                err_msg=f"Jocko cluster did not reach {expected_live} live brokers in /readyz",
            )

        if self.topics is not None:
            for topic, topic_cfg in self.topics.items():
                if topic_cfg is None:
                    topic_cfg = {}
                cfg = dict(topic_cfg)
                cfg["topic"] = topic
                self.create_topic(cfg)

    def start_node(self, node, timeout_sec=60, **kwargs):
        idx = self.idx(node)
        proto = self._effective_security_protocol()
        self.open_port(proto)

        node.account.ssh(
            f"mkdir -p {shlex.quote(self.JOCKO_ROOT)} {shlex.quote(self.JOCKO_DATA_DIR)} "
            f"{shlex.quote(self.OPERATIONAL_LOG_INFO_DIR)} {shlex.quote(self.OPERATIONAL_LOG_DEBUG_DIR)} "
            f"{shlex.quote(self.DATA_LOG_DIR_1)} {shlex.quote(self.DATA_LOG_DIR_2)} "
            f"{shlex.quote(SecurityConfig.CONFIG_DIR)}",
            allow_fail=False,
        )

        # Let Ducktape's SecurityConfig write JKS keystores/truststores and jaas.conf
        # whenever TLS or SASL is active.
        if proto != SecurityConfig.PLAINTEXT:
            self.security_config.setup_node(node)

        bootstrap = idx == 1
        join_addrs: list[str] = []
        if not bootstrap:
            # Join all other nodes (node 1 first, then peers in case node 1 is bounced)
            for other in self.nodes:
                if other != node:
                    join_addrs.append(f"{other.account.hostname}:{self.RAFT_PORT}")

        toml_content = self._render_jocko_toml(node, bootstrap=bootstrap, join_addrs=join_addrs)
        node.account.create_file(self.JOCKO_CONFIG_PATH, toml_content)

        # Launch jocko broker in background, appending logs to KafkaService's expected capture file
        cmd = (
            f"nohup /usr/local/bin/jocko broker --config {shlex.quote(self.JOCKO_CONFIG_PATH)} "
            f"--log-level info >> {shlex.quote(self.STDOUT_STDERR_CAPTURE)} 2>&1 < /dev/null & "
            f"echo $! > {shlex.quote(self.JOCKO_PID_FILE)}"
        )
        self.logger.info("Starting Jocko node %d (%s): %s", idx, node.account.hostname, cmd)
        node.account.ssh(cmd, allow_fail=False)

        def is_ready() -> bool:
            if not self.pids(node):
                return False
            rz = self._readyz(node)
            return bool(rz and rz.get("status") == "ok" and int(rz.get("controller_id", -1)) > 0)

        wait_until(
            is_ready,
            timeout_sec=timeout_sec,
            backoff_sec=0.25,
            err_msg=f"Jocko broker {idx} ({node.account.hostname}) failed /readyz check within {timeout_sec}s",
        )
        self._start_metrics_sampler(idx, node)

    def pids(self, node):
        try:
            out = "".join(
                node.account.ssh_capture(
                    "pgrep -f '[/]usr/local/bin/jocko broker' || true",
                    allow_fail=True,
                )
            )
            return [int(line.strip()) for line in out.splitlines() if line.strip().isdigit()]
        except Exception:
            return []

    def signal_node(self, node, sig=signal.SIGTERM):
        for pid in self.pids(node):
            node.account.signal(pid, sig, allow_fail=True)

    def stop_node(self, node, clean_shutdown=True, timeout_sec=60):
        sig = signal.SIGTERM if clean_shutdown else signal.SIGKILL
        self.signal_node(node, sig=sig)
        wait_until(
            lambda: len(self.pids(node)) == 0,
            timeout_sec=timeout_sec,
            backoff_sec=0.2,
            err_msg=f"Jocko node {node.account.hostname} did not stop within {timeout_sec}s",
        )

    def clean_node(self, node):
        try:
            self.stop_node(node, clean_shutdown=False, timeout_sec=15)
        except Exception:
            pass
        node.account.ssh(
            f"if [ -f {shlex.quote(self.JOCKO_SAMPLER_PID)} ]; then "
            f"kill -9 $(cat {shlex.quote(self.JOCKO_SAMPLER_PID)}) 2>/dev/null || true; fi",
            allow_fail=True,
        )
        idx = self.idx(node)
        self.started[idx - 1] = False
        node.account.ssh(
            f"rm -rf -- {shlex.quote(self.JOCKO_ROOT)} {shlex.quote(self.PERSISTENT_ROOT)} "
            f"{shlex.quote(self.jmx_tool_log)} {shlex.quote(self.jmx_tool_err_log)}",
            allow_fail=True,
        )

    def controller(self):
        for node in self.nodes:
            rz = self._readyz(node)
            if rz and int(rz.get("controller_id", -1)) > 0:
                return self.get_node(int(rz["controller_id"]))
        raise RuntimeError("Could not determine Jocko Raft controller from /readyz")

    def cluster_id(self):
        for node in self.nodes:
            rz = self._readyz(node)
            if rz and rz.get("cluster_id"):
                return str(rz["cluster_id"])
        raise RuntimeError("Could not determine Jocko cluster_id from /readyz")

    def check_protocol_errors(self, node):
        # Preserve KafkaService's boolean contract: grep 1 means no errors;
        # an unreadable log or a failed SSH command is not a successful check.
        return all(n.account.ssh(
            f"grep -Ei 'panicked at|kafka dispatch error:' {shlex.quote(self.STDOUT_STDERR_CAPTURE)}",
            allow_fail=True) == 1 for n in self.nodes)

    def bootstrap_servers(self, protocol="PLAINTEXT", validate=True, offline_nodes=None):
        offline_nodes = offline_nodes or []
        proto = self._effective_security_protocol()
        port_mapping = self.port_mappings[proto]
        return ",".join(
            f"{node.account.hostname}:{port_mapping.port_number}"
            for node in self.nodes
            if node not in offline_nodes
        )

    def kafka_topics_cmd_with_optional_security_settings(
        self, node, force_use_zk_connection, kafka_security_protocol=None, offline_nodes=None
    ):
        offline_nodes = offline_nodes or []
        proto = kafka_security_protocol or self._effective_security_protocol()
        return super().kafka_topics_cmd_with_optional_security_settings(
            node,
            force_use_zk_connection=False,
            kafka_security_protocol=proto,
            offline_nodes=offline_nodes,
        )

    def kafka_configs_cmd_with_optional_security_settings(
        self, node, force_use_zk_connection, kafka_security_protocol=None
    ):
        proto = kafka_security_protocol or self._effective_security_protocol()
        return super().kafka_configs_cmd_with_optional_security_settings(
            node,
            force_use_zk_connection=False,
            kafka_security_protocol=proto,
        )

    def kafka_acls_cmd_with_optional_security_settings(
        self,
        node,
        force_use_zk_connection,
        kafka_security_protocol=None,
        override_command_config=None,
    ):
        proto = kafka_security_protocol or self._effective_security_protocol()
        return super().kafka_acls_cmd_with_optional_security_settings(
            node,
            force_use_zk_connection=False,
            kafka_security_protocol=proto,
            override_command_config=override_command_config,
        )

    def kafka_metadata_quorum_cmd(
        self, node, kafka_security_protocol=None, use_controller_bootstrap=False
    ):
        proto = kafka_security_protocol or self._effective_security_protocol()
        return super().kafka_metadata_quorum_cmd(
            node,
            kafka_security_protocol=proto,
            use_controller_bootstrap=False,
        )

    def search_data_files(self, topic, messages):
        """Return the requested payloads missing from every replica, like KafkaService."""
        missing = {str(m): m for m in messages}
        for node in self.nodes:
            files = node.account.ssh_capture(
                f"find {shlex.quote(self.JOCKO_DATA_DIR)} -path {shlex.quote(f'*/{topic}-*/*.log')}")
            for path in files:
                dump = node.account.ssh_capture(
                    f"{self.path.script('kafka-dump-log.sh', node)} --print-data-log "
                    f"--files {shlex.quote(path.strip())}")
                for line in dump:
                    _, marker, value = line.rstrip().rpartition("payload: ")
                    if marker:
                        missing.pop(value, None)
        return list(missing.values())


def install_jocko_shim() -> None:
    """Monkey-patch `kafkatest.services.kafka.KafkaService` to launch `JockoService`."""
    import kafkatest.services.kafka as kafka_pkg  # type: ignore[import-not-found]

    kafka_mod.KafkaService = JockoService
    kafka_pkg.KafkaService = JockoService

    # Upstream SecurityConfig.client_config() omits `interbroker_sasl_mechanism`, causing
    # SecurityConfig.__init__ to default it to GSSAPI whenever security_protocol uses SASL.
    # For non-Kerberos single-listener SASL (PLAIN / SCRAM-SHA-256 / SCRAM-SHA-512), align
    # the client config's interbroker mechanism with the selected client mechanism so
    # setup_sasl() does not attempt to copy a non-existent MiniKdc keytab.
    if not getattr(SecurityConfig.client_config, "_jocko_wrapped", False):
        orig_client_config = SecurityConfig.client_config

        def _client_config(self, *args, **kwargs):
            cfg = orig_client_config(self, *args, **kwargs)
            mech = cfg.client_sasl_mechanism
            if mech and mech != SecurityConfig.SASL_MECHANISM_GSSAPI:
                cfg.properties["sasl.mechanism.inter.broker.protocol"] = mech
            return cfg

        _client_config._jocko_wrapped = True  # type: ignore[attr-defined]
        SecurityConfig.client_config = _client_config
