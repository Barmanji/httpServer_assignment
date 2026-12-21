# Resumable Artifact Server

A lightweight HTTP/1.1 file server and download client written in Rust for delivering large software artifacts over unreliable networks, without using a web framework.

## Live Deployment

- Artifact: https://server.barmanji.com/update.bin
- Metrics: https://server.barmanji.com/metrics
- Sample artifact size: 128 MiB

```sh
curl -I https://server.barmanji.com/update.bin
curl -i --range 0-99 https://server.barmanji.com/update.bin
```

## Build and Run

Requires stable Rust and Linux with `openat2` support (kernel 5.6+).

```sh
git clone https://github.com/Barmanji/httpServer_assignment.git
cd httpServer_assignment
cargo build --release
```

Start the server:

```sh
mkdir -p artifacts
printf 'sample artifact\n' > artifacts/update.bin

./target/release/artifact-server --root ./artifacts --port 8080
```

Download using the Rust client:

```sh
./target/release/artifact-client \
  --url http://localhost:8080/update.bin \
  --output ./update.bin
```

Use `--help` to explore configuration options, including connection limits, bandwidth limits, and timeouts.

## Testing

```sh
cargo test
cargo fmt --check
cargo clippy --all-targets -- -D warnings
```

## Architecture and Design Decisions

- **Concurrency:** Tokio manages asynchronous connections with bounded resource usage.
- **HTTP:** HTTP/1.1 is implemented directly using `httparse` for request parsing, without a web framework.
- **Streaming:** Files are streamed in bounded chunks with backpressure instead of being loaded entirely into memory.
- **Resume:** Single and multipart byte ranges support interrupted downloads.
- **Version consistency:** Strong SHA-256 ETags and conditional requests prevent mixing artifact versions. Open file handles preserve the original inode during atomic replacement.
- **Integrity:** SHA-256 checksums are exposed through ETag and `Repr-Digest` headers, with checksums cached per artifact version.
- **Security:** `rustix` and Linux `openat2` enforce filesystem confinement and prevent path traversal and symlink escape.
- **Resource protection:** Connection limits, header limits, timeouts, and configurable per-connection bandwidth limits protect against misbehaving clients.
- **Graceful shutdown:** SIGTERM stops accepting new connections and allows active downloads to finish.
- **Metrics:** `/metrics` exposes active connections, artifact bytes sent, and HTTP response counts.

The download client uses reqwest for HTTP/HTTPS transport while implementing retry, resume, version validation, checksum verification, and atomic file publication independently.

## Load Testing

```sh
bash scripts/generate-artifact.sh

python3 scripts/load_test.py \
  --clients 1000 \
  --duration 300 \
  --sample-every 5 \
  --report target/load/report.json \
  --server-log target/load/server.log
```

### Results

| Metric | Result |
|---|---|
| Concurrent clients | 1,000 |
| Artifact size | 2 GiB |
| Duration | 300.26 seconds |
| Client bandwidth | 4 KiB/s |
| Configured memory limit | 512 MiB |
| Peak server RSS | 46.9 MiB |
| Peak cgroup memory | 512.2 MiB |
| Successful concurrent range probes | 61 |
| OOM kills | 0 |

The benchmark was performed on Arch Linux using a memory-constrained Linux cgroup with swap disabled. Memory-limit pressure occurred, but all 1,000 slow downloads remained active without an OOM kill.

The test excludes the host OS, Nginx, and load generator. Clients intentionally stopped before completing the full artifact.

Detailed results and memory readings are available in [reports/load-test.md](reports/load-test.md).

## Deployment

The application is hosted on AWS EC2 (Mumbai region).

- Instance: t3.micro
- OS: Ubuntu 24.04 LTS
- CPU: 2 vCPUs
- RAM: 1 GiB
- Storage: 16 GiB gp3
- Process management: systemd
- Reverse proxy: Nginx
- HTTPS: Let's Encrypt and Certbot

Nginx forwards HTTP/1.1 requests to the Rust server at `127.0.0.1:8080`. Buffering, caching, compression, and forced ranges are disabled to preserve the application's streaming and range behavior.

The application runs under a dedicated non-root user with read-only access to `/srv/artifacts`. Only HTTP and HTTPS are publicly accessible, while SSH is restricted to the administrator's IP.

The deployed server has been tested for HTTPS, byte ranges, multipart ranges, conditional requests, query parameters, and interrupted download resume.

The deployment files and concise reproduction instructions are in [deployment/README.md](deployment/README.md). On the EC2 host, run `sudo ./deployment/setup.sh` from a writable checkout, review and apply the documented Nginx global worker settings, then run the interactive `sudo certbot --nginx -d server.barmanji.com` after confirming DNS and security-group access. The setup builds a native release binary, installs the systemd unit and Nginx proxy, and retains an existing published artifact. Deployment details are based on the provided production description; this repository change did not independently access or modify the live EC2 host.

## Assumptions and Known Limitations

- Artifacts are immutable after publication and replaced atomically.
- Version-safe resume requires clients to persist a strong ETag and send it using `If-Range` or `If-Match`.
- Bandwidth limits are per connection, without an aggregate server-wide limit.
- Date-based conditional request preconditions are unsupported.
- A completed and verified partial download may be published without checking for a newer artifact version.
- Streaming I/O failures may truncate responses, requiring a retry.
- Graceful shutdown may wait indefinitely for active downloads.
- The load test does not establish full-transfer, long-duration, or WAN performance under a 512 MiB total machine limit.

## Future Improvements

With another week, I would conduct longer soak tests, verify concurrent full 2 GiB transfers over unreliable networks, evaluate combined application and proxy memory consumption, and improve deployment automation.

## AI Tools

- **ChatGPT:** Technical learning, architecture discussions, deployment guidance, debugging, and code review.
- **OpenAI Codex:** Implementation assistance, test-driven development, regression testing, and bug fixes.
