use std::path::PathBuf;

use clap::Parser;

use crate::{Cli, validate_root};

// TEST:(unit): Parses explicit CLI root and port.
#[test]
fn parses_root_and_port_from_command_line() {
    let cli = Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
        .expect("valid CLI arguments should parse");

    assert_eq!(cli.root, PathBuf::from("./artifacts"));
    assert_eq!(cli.port, 8080);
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
