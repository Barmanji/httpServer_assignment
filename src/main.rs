use std::{fs, path::PathBuf};

use clap::Parser;

#[derive(Debug, Parser)]
#[command(version, about = "Serve immutable software artifacts over HTTP")]
struct Cli {
    /// Directory containing artifacts that may be downloaded.
    #[arg(long)]
    root: PathBuf,

    /// TCP port on which the server will listen.
    #[arg(long, default_value_t = 8080)]
    port: u16,
}

fn validate_root(root: &std::path::Path) -> Result<(), String> {
    let metadata = fs::metadata(root)
        .map_err(|error| format!("cannot access artifact root {}: {error}", root.display()))?;

    if !metadata.is_dir() {
        return Err(format!(
            "artifact root {} is not a directory",
            root.display()
        ));
    }

    Ok(())
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let cli = Cli::parse();
    validate_root(&cli.root)?;

    println!(
        "Configuration valid: root={}, port={}",
        cli.root.display(),
        cli.port
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;

    use super::{Cli, validate_root};
    use clap::Parser;

    #[test]
    fn parses_root_and_port_from_command_line() {
        let cli =
            Cli::try_parse_from(["artifact-server", "--root", "./artifacts", "--port", "8080"])
                .expect("valid CLI arguments should parse");

        assert_eq!(cli.root, PathBuf::from("./artifacts"));
        assert_eq!(cli.port, 8080);
    }

    #[test]
    fn rejects_a_missing_artifact_directory() {
        let missing = std::env::temp_dir().join(format!(
            "artifact-server-missing-root-{}",
            std::process::id()
        ));

        let error = validate_root(&missing).expect_err("missing root should be rejected");

        assert!(error.to_string().contains("artifact root"));
    }
}
