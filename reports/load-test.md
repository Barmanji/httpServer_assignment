# Stage 21 Load Test Evidence

## Reproduce

On Linux with cgroup v2 and a working user systemd session:

```sh
cargo build --release
bash scripts/generate-artifact.sh
python3 -m unittest discover -s tests -p test_load_test.py
python3 scripts/load_test.py --clients 1000 --duration 300 --sample-every 5 \
  --report target/load/report.json --server-log target/load/server.log
```

The generator refuses to overwrite an existing artifact. The test uses a real 2 GiB random file and checks its SHA-256 against the server's `Repr-Digest`. The harness places only the Rust server in a `MemoryMax=512M`, `MemorySwapMax=0` systemd scope and verifies both cgroup limits. It raises the file descriptor soft limit to 4,096. Each of 1,000 clients reads 1,024 bytes every 0.25 seconds; the server limits each connection to 4,096 bytes per second. The server allows 1,032 connections so metrics and normal range requests can run alongside the clients.

## Five-minute result, 2026-12-21

Test host: Arch Linux, Linux 6.18.65-1-lts, x86-64, 12 logical CPUs, Python 3.14.10. The artifact was 2,147,483,648 bytes with SHA-256 `866150344eee2862673e668dc35446125ade8d7b301587b68503743febea57c6`.

| Measurement | Result |
| --- | ---: |
| Duration | 300.26 seconds |
| Peak and final active artifact clients | 1,000; 1,000 |
| Successful normal range requests during load | 61 |
| Client errors; full downloads; OOM kills | 0; 0; 0 |
| Client artifact bytes received | 1,220,847,616 |
| Peak sampled server RSS | 49,168,384 bytes (46.9 MiB) |
| Peak sampled cgroup memory | 536,817,664 bytes (511.9 MiB) |
| Kernel-recorded cgroup memory peak | 537,108,480 bytes (512.2 MiB) |
| Cgroup memory-limit pressure events | 5,299 |
| Server process exit code | 0 |

The [raw five-minute report](load-test-2026-12-21-five-minute.json) includes 61 five-second samples of RSS, cgroup memory, CPU seconds, active client and server connections, bytes transferred, and range-request latency. At 295.27 seconds, all 1,000 artifact connections were active and a normal range request completed in 0.61 ms. The kernel peak exceeded the configured 512 MiB value by 237,568 bytes; Linux recorded memory-limit pressure but no OOM event. This is evidence that the run completed under the enforced cgroup configuration, not a claim that every instantaneous memory reading stayed below 512 MiB. The harness intentionally closed clients at the end, after which the server logged 924 broken pipes and 76 connection resets.

## Earlier 30-second result, 2026-12-21

Test host: Arch Linux, Linux 6.18.65-1-lts, x86-64, 12 logical CPUs, Python 3.14.10. This was a local loopback test, not an Ubuntu or public-network test. The artifact was 2,147,483,648 bytes with SHA-256 `866150344eee2862673e668dc35446125ade8d7b301587b68503743febea57c6`.

| Measurement | Result |
| --- | ---: |
| Duration | 30.24 seconds |
| Peak simultaneous artifact clients | 1,000 |
| Healthy clients when stopped | 1,000 |
| Successful normal range canaries | 11 |
| Client errors; cgroup OOM kills | 0; 0 |
| Peak sampled server RSS | 48,664,576 bytes (46.4 MiB) |
| Kernel-recorded cgroup memory peak | 314,654,720 bytes (300.1 MiB) |
| Client artifact bytes received | 119,108,608 |
| Server process exit code | 0 |

The [raw canary run](load-test-2026-12-21.json) records RSS, cgroup memory, CPU seconds, active client and server connections, bytes, and canary latency every three seconds. At the 3.13-second sample, 1,000 artifact connections were active; RSS was 46.3 MiB and cgroup memory was 299.6 MiB. At 27.15 seconds, all 1,000 remained active; RSS was 46.4 MiB and cgroup memory was 108.5 MiB. The server logged 1,000 `Broken pipe` errors when the harness deliberately closed all clients at the end. No client reported an error during the measurement interval.

An earlier [baseline run](load-test-2026-12-21-baseline.json) also reached 1,000 clients during a 30-second run without an OOM kill. Its peak sampled cgroup reading was 537,116,672 bytes, about 0.23 MiB above the configured 512 MiB limit; Linux recorded 566 memory-limit pressure events and no OOM event. The later run had a warmer shared page cache, so its lower cgroup peak should not be treated as a worst-case bound.

## Limits of this evidence

The five-minute clients intentionally stopped before completing the 2 GiB artifact. This measures simultaneous slow-download service and operational headroom, not full-transfer completion, hours-long stability, or WAN behavior. Linux page-cache charging depends on prior cache state, so process RSS and cgroup memory are both reported. Only the Rust server was inside the memory cgroup. Ubuntu, Nginx, and public deployment were not tested.
