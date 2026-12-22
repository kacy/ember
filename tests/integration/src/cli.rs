//! Integration tests for the ember-cli binary.

use crate::helpers::{run_cli, ServerOptions, TestServer};

/// Helper — start a plain (non-cluster) server.
fn plain_server() -> TestServer {
    TestServer::start()
}

/// Helper — start a cluster-enabled server.
fn cluster_server() -> TestServer {
    TestServer::start_with(ServerOptions {
        cluster_enabled: true,
        cluster_bootstrap: true,
        ..Default::default()
    })
}

// -- one-shot mode --

#[test]
fn cli_oneshot_ping() {
    let server = plain_server();
    let output = run_cli(server.port, &["PING"]);

    assert!(output.status.success(), "exit code: {:?}", output.status);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("PONG"),
        "expected PONG in stdout, got: {stdout}"
    );
}

#[test]
fn cli_oneshot_set_get() {
    let server = plain_server();

    let set_out = run_cli(server.port, &["SET", "clikey", "clival"]);
    assert!(set_out.status.success());
    let stdout = String::from_utf8_lossy(&set_out.stdout);
    assert!(stdout.contains("OK"), "expected OK, got: {stdout}");

    let get_out = run_cli(server.port, &["GET", "clikey"]);
    assert!(get_out.status.success());
    let stdout = String::from_utf8_lossy(&get_out.stdout);
    assert!(
        stdout.contains("clival"),
        "expected clival in stdout, got: {stdout}"
    );
}

#[test]
fn cli_oneshot_error() {
    let server = plain_server();
    let output = run_cli(server.port, &["NOTAREALCOMMAND"]);

    assert!(
        !output.status.success(),
        "expected non-zero exit code on server error, got: {:?}",
        output.status
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    let stderr = String::from_utf8_lossy(&output.stderr);
    assert!(
        stderr.contains("unknown command") || stderr.contains("error") || stderr.contains("ERR"),
        "expected error output on stderr, got stdout={stdout} stderr={stderr}"
    );
}

// -- cluster subcommands --

#[test]
fn cli_cluster_info() {
    let server = cluster_server();
    let output = run_cli(server.port, &["cluster", "info"]);

    assert!(output.status.success(), "exit code: {:?}", output.status);
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("cluster_state") || stdout.contains("cluster_slots"),
        "expected cluster info in stdout, got: {stdout}"
    );
}

#[test]
fn cli_cluster_keyslot() {
    let server = cluster_server();
    let output = run_cli(server.port, &["cluster", "keyslot", "foo"]);

    assert!(output.status.success(), "exit code: {:?}", output.status);
    let stdout = String::from_utf8_lossy(&output.stdout);
    // output should contain the integer slot number
    let trimmed = stdout.trim();
    assert!(
        trimmed.contains("integer") || trimmed.parse::<u64>().is_ok(),
        "expected integer slot output, got: {trimmed}"
    );
}

#[test]
fn cli_cluster_replicas_succeeds_and_invalid_node_exits_nonzero() {
    let server = cluster_server();
    let myid_out = run_cli(server.port, &["cluster", "myid"]);
    assert!(myid_out.status.success(), "myid failed: {:?}", myid_out);
    let node_id = String::from_utf8_lossy(&myid_out.stdout)
        .trim()
        .trim_matches('"')
        .to_string();

    let replicas_out = run_cli(server.port, &["cluster", "replicas", &node_id]);
    assert!(
        replicas_out.status.success(),
        "cluster replicas failed: {:?}\nstderr: {}",
        replicas_out.status,
        String::from_utf8_lossy(&replicas_out.stderr)
    );
    let stdout = String::from_utf8_lossy(&replicas_out.stdout);
    assert!(
        stdout.contains("empty array"),
        "expected empty array for standalone cluster primary, got: {stdout}"
    );

    // Invalid node ID returns Frame::Error -> must exit non-zero and write to stderr.
    let bad_out = run_cli(server.port, &["cluster", "replicas", "not-a-uuid"]);
    assert!(
        !bad_out.status.success(),
        "expected non-zero exit code for invalid node ID"
    );
    let stderr = String::from_utf8_lossy(&bad_out.stderr);
    assert!(
        stderr.contains("ERR") || stderr.contains("Invalid node ID"),
        "expected error in stderr, got: {stderr}"
    );
}

#[test]
fn cli_user_and_password_auth() {
    let server = TestServer::start_with(ServerOptions {
        requirepass: Some("cli-secret".into()),
        ..Default::default()
    });

    // Without auth, doctor must fail cleanly (NOAUTH -> non-zero).
    let noauth_doc = run_cli(server.port, &["doctor"]);
    assert!(
        !noauth_doc.status.success(),
        "expected doctor to fail when server requires auth"
    );

    // Explicit -u default -a <pw> authenticates and succeeds.
    let ok = run_cli(
        server.port,
        &["-u", "default", "-a", "cli-secret", "ACL", "WHOAMI"],
    );
    assert!(
        ok.status.success(),
        "expected -u/-a ACL WHOAMI to succeed: {:?}",
        String::from_utf8_lossy(&ok.stderr)
    );
    let stdout = String::from_utf8_lossy(&ok.stdout);
    assert!(stdout.contains("default"), "stdout: {stdout}");

    // Benchmark with unknown workload exits non-zero.
    let bad_bench = run_cli(
        server.port,
        &["-a", "cli-secret", "benchmark", "-t", "bogus"],
    );
    assert!(
        !bad_bench.status.success(),
        "expected non-zero exit code for unknown benchmark workload"
    );
}

// -- benchmark --

#[test]
fn cli_benchmark_smoke() {
    let server = plain_server();
    let output = run_cli(server.port, &["benchmark", "-n", "100", "-c", "2", "-q"]);

    assert!(
        output.status.success(),
        "benchmark failed: {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(
        stdout.contains("rps"),
        "expected 'rps' in benchmark output, got: {stdout}"
    );
}

// -- error handling --

#[test]
fn cli_connection_refused() {
    // connect to a port that nothing is listening on
    let output = run_cli(1, &["PING"]);

    assert!(
        !output.status.success(),
        "expected non-zero exit code for refused connection"
    );
}

// -- doctor --

#[test]
fn cli_doctor_standalone_server() {
    let server = plain_server();
    let set_out = run_cli(server.port, &["SET", "doc_key", "doc_val"]);
    assert!(set_out.status.success());

    let output = run_cli(server.port, &["doctor"]);
    assert!(
        output.status.success(),
        "doctor failed: {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("=== ember doctor ==="), "stdout: {stdout}");
    assert!(stdout.contains("ping "), "stdout: {stdout}");
    assert!(stdout.contains("server:"), "stdout: {stdout}");
    assert!(stdout.contains("clients:"), "stdout: {stdout}");
    assert!(stdout.contains("memory:"), "stdout: {stdout}");
    assert!(stdout.contains("1 keys"), "stdout: {stdout}");
    assert!(stdout.contains("slowlog:"), "stdout: {stdout}");
    assert!(stdout.contains("stats:"), "stdout: {stdout}");
    assert!(stdout.contains("persistence:"), "stdout: {stdout}");
    assert!(stdout.contains("disabled (standalone)"), "stdout: {stdout}");
    assert!(stdout.contains("all checks passed"), "stdout: {stdout}");
}

#[test]
fn cli_doctor_cluster_server() {
    let server = cluster_server();
    let output = run_cli(server.port, &["doctor"]);
    assert!(
        output.status.success(),
        "doctor failed on cluster: {:?}\nstderr: {}",
        output.status,
        String::from_utf8_lossy(&output.stderr)
    );
    let stdout = String::from_utf8_lossy(&output.stdout);
    assert!(stdout.contains("=== ember doctor ==="), "stdout: {stdout}");
    assert!(stdout.contains("16384/16384"), "stdout: {stdout}");
    assert!(stdout.contains("all checks passed"), "stdout: {stdout}");
}

#[test]
fn cli_doctor_unreachable_exits_nonzero() {
    let output = run_cli(1, &["doctor"]);
    assert!(
        !output.status.success(),
        "expected non-zero exit code for unreachable server"
    );
}
