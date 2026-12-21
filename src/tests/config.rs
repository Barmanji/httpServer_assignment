use std::{
    net::{IpAddr, Ipv4Addr},
    path::PathBuf,
};

use clap::Parser;

use crate::{Cli, bind_listener_on, validate_limits, validate_root};

// TEST:(unit): Parses explicit CLI root and port.
#[test]
fn parses_root_and_port_from_command_line() {
    let cli = Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
        .expect("valid CLI arguments should parse");

    assert_eq!(cli.root, PathBuf::from("./artifacts"));
    assert_eq!(cli.port, 8080);
}

// TEST:(unit): Default cap reserves slots beyond one thousand downloads.
#[test]
fn default_connection_limit_keeps_operational_headroom() {
    let cli = Cli::try_parse_from(["artifact-server", "--root", "./artifacts"])
        .expect("default CLI should parse");

    assert_eq!(cli.max_connections, 1_032);
}

// TEST:(Integration): Configured loopback bind excludes public interfaces.
#[tokio::test]
async fn binds_to_configured_loopback_address() {
    let cli = Cli::try_parse_from([
        "artifact-server",
        "--root",
        "./artifacts",
        "--bind",
        "127.0.0.1",
        "--port",
        "0",
    ])
    .expect("loopback bind address should parse");

    assert_eq!(cli.bind, IpAddr::V4(Ipv4Addr::LOCALHOST));
    let listener = bind_listener_on(cli.bind, cli.port)
        .await
        .expect("loopback listener should bind");
    assert_eq!(listener.local_addr().unwrap().ip(), cli.bind);
}

// TEST:(unit): Parses connection and timeout limits.
#[test]
fn parses_resource_limits_from_command_line() {
    let cli = Cli::try_parse_from([
        "artifact-server",
        "--root",
        "./artifacts",
        "--max-connections",
        "24",
        "--header-timeout-secs",
        "7",
        "--write-timeout-secs",
        "45",
        "--rate-limit",
        "102400",
    ])
    .expect("resource limits should parse");

    assert_eq!(cli.max_connections, 24);
    assert_eq!(cli.header_timeout_secs, 7);
    assert_eq!(cli.write_timeout_secs, 45);
    assert_eq!(cli.rate_limit, Some(102_400));
}

// TEST:(unit): Rejects zero connection and timeout limits.
#[test]
fn rejects_zero_resource_limits() {
    let cli = Cli::try_parse_from([
        "artifact-server",
        "--root",
        "./artifacts",
        "--max-connections",
        "0",
    ])
    .expect("zero should parse before semantic validation");

    assert!(validate_limits(&cli).is_err());

    let zero_rate = Cli::try_parse_from([
        "artifact-server",
        "--root",
        "./artifacts",
        "--rate-limit",
        "0",
    ])
    .expect("zero rate should parse before semantic validation");
    assert!(validate_limits(&zero_rate).is_err());
}

// TEST:(unit): Rejects a missing artifact directory.
#[test]
fn rejects_a_missing_artifact_directory() {
    let missing = std::env::temp_dir().join(format!(
        "artifact-server-missing-root-{}",
        std::process::id()
    ));

    let error = validate_root(&missing).expect_err("missing root should be rejected");

    assert!(error.to_string().contains("artifact root"));
}
