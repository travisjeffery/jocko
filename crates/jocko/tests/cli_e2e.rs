use std::process::Command;
use tempfile::TempDir;
use tokio::time::{Duration, sleep};

#[tokio::test]
async fn jocko_single_binary_cli_end_to_end() {
    let bin = env!("CARGO_BIN_EXE_jocko");
    let tmp = TempDir::new().unwrap();

    // Pick free ephemeral ports for kafka, raft, and metrics.
    let kafka_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let raft_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let metrics_port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();

    let broker_addr = format!("127.0.0.1:{kafka_port}");
    let raft_addr = format!("127.0.0.1:{raft_port}");
    let metrics_addr = format!("127.0.0.1:{metrics_port}");

    let mut child = Command::new(bin)
        .args([
            "broker",
            "--id",
            "1",
            "--broker-addr",
            &broker_addr,
            "--raft-addr",
            &raft_addr,
            "--metrics-addr",
            &metrics_addr,
            "--data-dir",
            tmp.path().to_str().unwrap(),
            "--bootstrap",
        ])
        .spawn()
        .expect("spawn jocko broker");

    // Wait until broker accepts TCP connections.
    for _ in 0..50 {
        if std::net::TcpStream::connect(&broker_addr).is_ok() {
            break;
        }
        sleep(Duration::from_millis(100)).await;
    }

    let run = |args: &[&str]| {
        let out = Command::new(bin).args(args).output().unwrap();
        assert!(
            out.status.success(),
            "jocko {:?} failed:\nstdout: {}\nstderr: {}",
            args,
            String::from_utf8_lossy(&out.stdout),
            String::from_utf8_lossy(&out.stderr)
        );
        String::from_utf8_lossy(&out.stdout).to_string()
    };

    let out = run(&[
        "topic",
        "create",
        "--broker-addr",
        &broker_addr,
        "--topic",
        "cli-events",
        "--partitions",
        "2",
    ]);
    assert!(out.contains("created topic 'cli-events'"));

    let list_out = run(&["topic", "list", "--broker-addr", &broker_addr]);
    assert!(list_out.contains("cli-events"));

    let prod_out = run(&[
        "produce",
        "--broker-addr",
        &broker_addr,
        "--topic",
        "cli-events",
        "--key",
        "hello",
        "--value",
        "world-from-cli",
        "--compression",
        "lz4",
    ]);
    assert!(prod_out.contains("base_offset=0"));

    let cons_out = run(&[
        "consume",
        "--broker-addr",
        &broker_addr,
        "--topic",
        "cli-events",
        "--from-beginning",
        "--max-messages",
        "1",
    ]);
    assert!(cons_out.contains("hello: world-from-cli"));

    let cfg_out = run(&[
        "config",
        "alter",
        "--broker-addr",
        &broker_addr,
        "--resource-type",
        "topic",
        "--name",
        "cli-events",
        "--set",
        "retention.disk.percent=80",
    ]);
    assert!(cfg_out.contains("updated config"));

    let desc_cfg = run(&[
        "config",
        "describe",
        "--broker-addr",
        &broker_addr,
        "--resource-type",
        "topic",
        "--name",
        "cli-events",
    ]);
    assert!(desc_cfg.contains("retention.disk.percent = 80"));

    let cluster_out = run(&["cluster", "describe", "--broker-addr", &broker_addr]);
    assert!(cluster_out.contains("ControllerId: 1"));

    let quorum_out = run(&["cluster", "quorum", "--broker-addr", &broker_addr]);
    assert!(quorum_out.contains("Quorum Leader: 1"));

    let _ = child.kill();
    let _ = child.wait();
}
