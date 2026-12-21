# EC2 Deployment

This directory contains the native Ubuntu deployment configuration for the artifact server. The settings below were reconstructed from the operator-provided description of the existing production deployment. They have not been independently inspected on the EC2 instance as part of this repository change. No secrets, certificate files, AWS credentials, or generated artifacts are stored here.

## EC2 prerequisites

The reported production host is an AWS EC2 `t3.micro` in Mumbai with 2 vCPUs, 1 GiB RAM, Ubuntu 24.04 LTS x86-64, and a 16 GiB gp3 EBS volume. The domain is `server.barmanji.com`. The server uses a native release binary, systemd, Nginx, and Certbot. This configuration does not use Docker or a database.

Before setup:

1. Create an EC2 security group with SSH (22) restricted to the administrator's current IP, and HTTP (80) and HTTPS (443) open publicly. Do not add public ingress for 8080. The application also binds only to `127.0.0.1`.
2. Create or confirm a DNS A record for `server.barmanji.com` pointing to the instance's public or Elastic IP. Use the address shown in AWS; it is intentionally not hardcoded in this repository.
3. Log in as a sudo-capable Ubuntu user. Put a clean checkout of this repository in a directory that user can write, then run setup from that checkout. Do not run setup from a directory owned by root if the build user cannot write Cargo's `target/` output.

The reported public endpoints are:

```text
https://server.barmanji.com/update.bin
https://server.barmanji.com/metrics
```

Those URLs are operator-provided deployment details. This change does not make a network request to verify their current state.

## Install and configure

From the repository root on EC2:

```sh
sudo ./deployment/setup.sh
```

If invoked directly as root, specify the non-root owner of the checkout:

```sh
sudo BUILD_USER=ubuntu ./deployment/setup.sh
```

The script installs build tools, Nginx, and Certbot packages; installs stable Rust through rustup for the build user when rustup is missing; builds with `cargo +stable build --release --locked -j 1`; installs the binary atomically; creates the `artifact-server` system user and group; creates `/srv/artifacts` as `root:artifact-server` mode `0750`; and publishes a random 128 MiB sample as `root:artifact-server` mode `0640` only when `update.bin` does not already exist. Existing regular `update.bin` content is retained. A symlink or non-regular artifact path causes setup to stop.

The script installs the systemd service, the Nginx site, and a dedicated Nginx systemd drop-in. It refuses to overwrite a different file at the named site or drop-in paths and refuses to replace a nonmatching `sites-enabled/artifact-server` entry. Review any such conflict manually. Setup does not modify DNS, security groups, firewall rules, unrelated virtual hosts, or certificates. It validates with `nginx -t` before reloading an active Nginx process.

## Nginx global capacity settings

The virtual host is installed at `/etc/nginx/sites-available/artifact-server`. The dedicated systemd override sets Nginx `LimitNOFILE=65536` at `/etc/systemd/system/nginx.service.d/10-artifact-server-limits.conf`.

The following settings belong in the existing `/etc/nginx/nginx.conf`. Setup does not edit that global file because it may contain host-specific configuration. Edit the existing directives in place rather than adding duplicate directives:

```nginx
worker_processes auto;
worker_rlimit_nofile 65536;

events {
    worker_connections 4096;
    multi_accept on;
}
```

Then check and reload:

```sh
sudo nginx -t
sudo systemctl reload nginx
```

The proxy passes HTTP/1.1 to `127.0.0.1:8080`, forwards Host, client and scheme headers plus range and conditional headers, clears upstream `Connection` and `Accept-Encoding`, and disables buffering, cache, storage, temporary response files, compression, forced ranges, error interception, and upstream retries. Its connect timeout is 10 seconds; read, write, and client send timeouts are 300 seconds. Nginx does not rate-limit artifact bytes. The Rust application owns HTTP semantics and optional per-connection bandwidth limiting.

The exact-match `/` location returns a short text landing response. The separate `location /` proxies artifact and metrics requests to Rust.

## HTTPS and certificate renewal

Setup installs Certbot and leaves the virtual host listening on HTTP port 80. It does not request or install a certificate. After the DNS A record resolves to this EC2 host and ports 80/443 are reachable, run the interactive Certbot command:

```sh
sudo certbot --nginx -d server.barmanji.com
```

Certbot asks for the contact email and terms agreement, obtains the Let's Encrypt certificate, and updates the Nginx site. No generated certificate path is committed here. Check renewal scheduling and perform a dry run:

```sh
sudo systemctl status certbot.timer
sudo certbot renew --dry-run
```

Do not rerun setup after Certbot has edited the site unless you first review the difference: setup deliberately refuses to overwrite a nonmatching existing virtual host. Update the binary separately as described below.

## Service inspection

```sh
sudo systemctl status artifact-server.service
sudo journalctl -u artifact-server.service -f
sudo systemctl status nginx.service
sudo journalctl -u nginx.service -f
sudo systemctl show artifact-server.service -p LimitNOFILE -p TimeoutStopUSec
sudo systemctl show nginx.service -p LimitNOFILE
sudo nginx -t
```

The Rust service runs as the dedicated unprivileged user, reads artifacts from `/srv/artifacts`, and has no write access to the artifact directory. SIGTERM stops accepting new connections and drains active downloads. `TimeoutStopSec=infinity` avoids imposing a systemd deadline that would cut off an otherwise active transfer.

## Updating the Rust executable

Build a new binary from a reviewed checkout, then install it through a temporary file and same-filesystem rename. The running process keeps its current executable until restarted:

```sh
cargo build --release --locked -j 1
sudo install -o root -g root -m 0755 target/release/artifact-server /usr/local/bin/.artifact-server.next
sudo mv -fT /usr/local/bin/.artifact-server.next /usr/local/bin/artifact-server
sudo systemctl restart artifact-server.service
```

The restart sends SIGTERM and waits for the service's active downloads to drain. Do not replace a published artifact in place while clients may be reading it. Publish artifact replacements using a temporary file in `/srv/artifacts` followed by an atomic rename to the final name, and keep publisher write access separate from the server's read-only access.

## Smoke tests

Run these from an external client after Certbot setup:

```sh
curl -fsS https://server.barmanji.com/ -o /dev/null
curl -fsSI https://server.barmanji.com/update.bin
curl -fsS -r 0-99 https://server.barmanji.com/update.bin -o /tmp/update-prefix.bin
curl -fsS https://server.barmanji.com/metrics
```

To check resume against the same unchanged artifact, create a short partial file then continue it:

```sh
curl -fsS -r 0-1048575 https://server.barmanji.com/update.bin -o /tmp/update-resume.bin
curl -f -C - https://server.barmanji.com/update.bin -o /tmp/update-resume.bin
sha256sum /tmp/update-resume.bin
```

Compare the final checksum with the server's `Repr-Digest` decoded as SHA-256 or with a trusted checksum for the published sample. A plain unconditional Range request cannot identify a previously downloaded artifact version; use the Rust client for version-aware resume.

## Optional swap for compilation

The build uses one Cargo job to reduce memory use. If compilation still runs out of memory, an administrator may add a 2 GiB swap file. Check free disk space first. Skip creation if `/swapfile` already exists and inspect existing swap configuration before changing `/etc/fstab`.

```sh
if [ ! -e /swapfile ]; then
  sudo fallocate -l 2G /swapfile
  sudo chmod 600 /swapfile
  sudo mkswap /swapfile
fi
swapon --show=NAME --noheadings | grep -Fxq /swapfile || sudo swapon /swapfile
grep -q '^/swapfile ' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab
```

Swap is only a build-time host aid. It does not change the separate benchmark result or prove that the complete machine stays below 512 MiB.

## `openat2` compatibility note

During the reported production setup, additional systemd hardening directives led to `openat2()` returning `ENOSYS`. The exact directive was not isolated. This unit intentionally omits `SystemCallFilter`, `ProtectKernelTunables`, `ProtectKernelModules`, `ProtectControlGroups`, and `RestrictSUIDSGID`. It retains the requested user, filesystem, temporary-directory, and capability restrictions. Do not add the omitted directives without testing artifact access on the target Ubuntu kernel and systemd environment.

## Verification boundary

The EC2 hardware, domain, endpoint names, and described working deployment above come from the operator-provided deployment information. The files in this directory reconstruct those settings; they are not copied from a live EC2 instance. No SSH, live server, DNS, Certbot, or cloud-resource changes were performed for this repository update. The reproducible commands above are instructions, not newly claimed test results.
