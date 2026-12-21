# Resumable Artifact Server

A small Rust HTTP/1.1 server and matching download client for immutable software artifacts. The server streams files with bounded buffers, supports resumable byte ranges, and reports SHA-256 based strong ETags and `Repr-Digest` values.

## Build, run, and test

Requires stable Rust and Linux. Build both binaries and run the test suite:

```sh
cargo build --release
cargo test
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```

Run the server against a directory of artifacts:

```sh
mkdir -p target/demo-artifacts
printf 'sample artifact\n' > target/demo-artifacts/update.bin
./target/release/artifact-server --root target/demo-artifacts --port 8080
```

Use `--bind 127.0.0.1` behind a local reverse proxy. `--max-connections`, `--header-timeout-secs`, `--write-timeout-secs`, and `--rate-limit` tune connection protection. The rate is bytes per second per connection. `GET`, `HEAD`, byte ranges, conditional requests, and `/metrics` are supported.

Download with the Rust client:

```sh
./target/release/artifact-client --url http://localhost:8080/update.bin --output ./update.bin
```

The client uses reqwest for HTTP/HTTPS transport. It stores incomplete bytes in `.part` and the source URL, validator, size, and digest in `.part.meta`. It retries interrupted requests, verifies the final size and SHA-256 digest, then atomically renames the verified file. TLS certificate checks remain enabled; redirects and response decompression are disabled to preserve byte-range identity.

## Architecture and security

Tokio runs bounded connection tasks. Each task parses HTTP/1.1 requests, resolves a regular file under the configured root, evaluates validators and ranges, then streams the response body with backpressure. Open file handles keep an active transfer on the same inode during atomic replacement. The checksum cache is keyed to the opened file version. `rustix` directory-relative file access prevents path traversal and symlink escape; uploads and directory listings are unsupported. Keep the artifact directory writable only by a trusted publisher and publish replacements atomically.

The server can be placed behind Nginx manually. Bind it to `127.0.0.1`, proxy HTTP/1.1 to port 8080, preserve `Range`, `If-Range`, and `If-None-Match`, and disable buffering, caching, and compression for artifact responses. Run it as a dedicated unprivileged service with read-only artifact access and an appropriate file descriptor limit. Restrict public ports in the EC2 security group. No deployment files are included.

An unconditional `Range` request does not identify the version a client previously saved. Safe resume across replacements requires the client to persist and send the strong ETag with `If-Range`.

## Load test and evidence

Generate a 2 GiB random artifact and run the Linux cgroup v2 test:

```sh
bash scripts/generate-artifact.sh
python3 scripts/load_test.py --clients 1000 --duration 30 --sample-every 3 \
  --report target/load/report.json --server-log target/load/server.log
```

Measured results and limitations are in [reports/load-test.md](reports/load-test.md). The recorded loopback run held 1,000 slow clients for 30 seconds under a 512 MiB systemd cgroup limit, with no OOM kills. That limit applied to the Rust server only, excluding Nginx and the host OS. Clients stopped before completing 2 GiB, so this does not establish full-transfer or WAN performance.

## Assumptions, known gaps, and next improvements

Artifacts are immutable after publication and replaced atomically. Per-connection bandwidth limits are independent; no aggregate bandwidth limit is available. Direct server responses omit the RFC 9110 `Date` header, and the server does not evaluate `If-Match` or date-based request preconditions. Unexpected artifact I/O failures can return 404 or close the connection without a 5xx response. Public EC2 and Nginx verification has not been run. With another week, I would close those gaps and run longer WAN-like tests with fully completed transfers.

## AI tools

ChatGPT and Codex were used for learning, architecture discussions, implementation assistance, test development, and code review. The implementation was not completed without AI assistance.
