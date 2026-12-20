#!/usr/bin/env python3
"""Measure 1,000 slow HTTP downloads with a cgroup-limited Rust server."""

import argparse
import asyncio
from collections import Counter
import hashlib
import json
import os
import platform
import resource
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

MIB = 1024 * 1024
GIB = 1024 * MIB


def validate_artifact_response(head: bytes, expected_size: int, expected_digest=None):
    if not head.endswith(b"\r\n\r\n"):
        raise ValueError("response headers must end with CRLF CRLF")
    lines = head[:-4].split(b"\r\n")
    if lines[0] != b"HTTP/1.1 200 OK":
        raise ValueError(f"expected HTTP/1.1 200 OK, got {lines[0]!r}")
    fields = {}
    for line in lines[1:]:
        if b":" not in line:
            raise ValueError("invalid response header")
        name, value = line.split(b":", 1)
        name = name.lower()
        if name in fields:
            raise ValueError("duplicate response header")
        fields[name] = value.strip()
    if b"transfer-encoding" in fields:
        raise ValueError("transfer-encoded responses are unsupported")
    try:
        length = int(fields[b"content-length"])
    except (KeyError, ValueError) as error:
        raise ValueError("missing or invalid Content-Length") from error
    if length != expected_size:
        raise ValueError(f"wrong artifact length: {length}")
    if expected_digest is not None:
        actual = fields.get(b"repr-digest", b"").decode("ascii")
        if actual != expected_digest:
            raise ValueError("server Repr-Digest differs from local artifact")


def validate_range_canary(head: bytes, body: bytes, expected: bytes, total: int):
    if not head.endswith(b"\r\n\r\n"):
        raise ValueError("range response lacks CRLF framing")
    lines = head[:-4].split(b"\r\n")
    if lines[0] != b"HTTP/1.1 206 Partial Content":
        raise ValueError("range canary did not return 206")
    fields = {}
    for line in lines[1:]:
        if b":" not in line:
            raise ValueError("invalid range response header")
        name, value = line.split(b":", 1)
        name = name.lower()
        if name in fields:
            raise ValueError("duplicate range response header")
        fields[name] = value.strip()
    if fields.get(b"content-length") != str(len(expected)).encode():
        raise ValueError("range canary has wrong Content-Length")
    wanted_range = f"bytes 0-{len(expected) - 1}/{total}".encode()
    if fields.get(b"content-range") != wanted_range:
        raise ValueError("range canary has wrong Content-Range")
    if body != expected:
        raise ValueError("range canary has wrong body bytes")


def parse_server_metrics(body: str):
    names = {
        "artifact_server_active_connections": "active_connections",
        "artifact_server_artifact_bytes_sent_total": "bytes_sent",
        'artifact_server_http_requests_total{status="200"}': "status_200",
    }
    result = {}
    for line in body.splitlines():
        if line.startswith("#") or not line:
            continue
        name, _, value = line.partition(" ")
        if name in names:
            result[names[name]] = int(value)
    if set(result) != set(names.values()):
        raise ValueError("required server metrics are missing")
    return result


def sha256_digest(path: Path):
    import base64

    hasher = hashlib.sha256()
    with path.open("rb") as artifact:
        while chunk := artifact.read(MIB):
            hasher.update(chunk)
    return f"sha-256=:{base64.b64encode(hasher.digest()).decode('ascii')}:"


def choose_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


def raise_file_limit(clients: int):
    required = max(4096, clients * 3)
    soft, hard = resource.getrlimit(resource.RLIMIT_NOFILE)
    if hard < required:
        raise RuntimeError(f"file descriptor hard limit {hard} is below {required}")
    if soft < required:
        resource.setrlimit(resource.RLIMIT_NOFILE, (required, hard))


def cgroup_directory(pid: int):
    for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
        if line.startswith("0::"):
            return Path("/sys/fs/cgroup") / line[3:].lstrip("/")
    raise RuntimeError("cgroup v2 is required")


def process_rss(pid: int):
    for line in Path(f"/proc/{pid}/status").read_text().splitlines():
        if line.startswith("VmRSS:"):
            return int(line.split()[1]) * 1024
    raise RuntimeError("VmRSS is unavailable")


def process_cpu_seconds(pid: int):
    text = Path(f"/proc/{pid}/stat").read_text()
    fields = text[text.rfind(")") + 2 :].split()
    return (int(fields[11]) + int(fields[12])) / os.sysconf("SC_CLK_TCK")


async def read_head(reader: asyncio.StreamReader):
    return await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=15)


async def probe(port: int, method: str, size: int, digest: str):
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", port, limit=8192), timeout=10
    )
    try:
        writer.write(
            f"{method} /update.bin HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        head = await read_head(reader)
        validate_artifact_response(head, size, digest)
        if method == "HEAD" and await asyncio.wait_for(reader.read(), timeout=5):
            raise ValueError("HEAD returned a response body")
    finally:
        writer.close()
        await writer.wait_closed()


async def fetch_metrics(port: int):
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", port, limit=8192), timeout=5
    )
    try:
        writer.write(b"GET /metrics HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        head = await asyncio.wait_for(read_head(reader), timeout=5)
        if not head.startswith(b"HTTP/1.1 200 OK\r\n"):
            raise ValueError("metrics endpoint returned non-200 status")
        body = await asyncio.wait_for(reader.read(), timeout=5)
        return parse_server_metrics(body.decode("ascii"))
    finally:
        writer.close()
        await writer.wait_closed()


async def fetch_range_canary(port: int, expected: bytes, total: int):
    started = time.monotonic()
    reader, writer = await asyncio.wait_for(
        asyncio.open_connection("127.0.0.1", port, limit=8192), timeout=5
    )
    try:
        writer.write(
            f"GET /update.bin HTTP/1.1\r\nHost: localhost\r\nRange: bytes=0-{len(expected) - 1}\r\nConnection: close\r\n\r\n".encode()
        )
        await writer.drain()
        head = await asyncio.wait_for(read_head(reader), timeout=5)
        body = await asyncio.wait_for(reader.read(), timeout=5)
        validate_range_canary(head, body, expected, total)
        return round((time.monotonic() - started) * 1000, 2)
    finally:
        writer.close()
        await writer.wait_closed()


class Counters:
    def __init__(self):
        self.active = 0
        self.peak = 0
        self.connected = 0
        self.completed = 0
        self.bytes_received = 0
        self.canary_successes = 0
        self.errors = []


async def slow_client(index, port, size, digest, stop, counters, read_size, read_delay):
    writer = None
    active = False
    try:
        reader, writer = await asyncio.wait_for(
            asyncio.open_connection("127.0.0.1", port, limit=8192), timeout=30
        )
        writer.write(b"GET /update.bin HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
        await writer.drain()
        validate_artifact_response(await read_head(reader), size, digest)
        counters.active += 1
        counters.connected += 1
        counters.peak = max(counters.peak, counters.active)
        active = True
        received = 0
        while not stop.is_set():
            chunk = await asyncio.wait_for(reader.read(read_size), timeout=10)
            if not chunk:
                if received == size:
                    counters.completed += 1
                    return
                raise EOFError(f"early EOF after {received} of {size} bytes")
            received += len(chunk)
            counters.bytes_received += len(chunk)
            if received > size:
                raise ValueError("response exceeded Content-Length")
            if received == size:
                counters.completed += 1
                return
            await asyncio.sleep(read_delay)
    except Exception as error:
        if len(counters.errors) < 20:
            counters.errors.append(f"client {index}: {type(error).__name__}: {error}")
    finally:
        if active:
            counters.active -= 1
        if writer is not None:
            writer.close()
            try:
                await asyncio.wait_for(writer.wait_closed(), timeout=5)
            except (OSError, asyncio.TimeoutError):
                pass


async def sample_metrics(port, pid, cgroup, counters, started, prefix, size, phase):
    try:
        canary_latency = await fetch_range_canary(port, prefix, size)
        counters.canary_successes += 1
    except Exception as error:
        canary_latency = None
        if len(counters.errors) < 20:
            counters.errors.append(f"range canary: {type(error).__name__}: {error}")
    values = await fetch_metrics(port)
    return {
        "phase": phase,
        "elapsed_seconds": round(time.monotonic() - started, 2),
        "client_active": counters.active,
        "client_connected_total": counters.connected,
        "server_active_connections": values["active_connections"],
        "server_artifact_connections": max(0, values["active_connections"] - 1),
        "server_bytes_sent": values["bytes_sent"],
        "server_status_200": values["status_200"],
        "client_bytes_received": counters.bytes_received,
        "process_rss_bytes": process_rss(pid),
        "cgroup_memory_bytes": int((cgroup / "memory.current").read_text()),
        "process_cpu_seconds": round(process_cpu_seconds(pid), 2),
        "range_canary_latency_ms": canary_latency,
        "errors": len(counters.errors),
    }


async def wait_for_server(port, process, pid_file, log_path):
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if process.poll() is not None:
            raise RuntimeError(f"server exited early; inspect {log_path}")
        if pid_file.exists():
            try:
                reader, writer = await asyncio.open_connection("127.0.0.1", port)
                writer.close()
                await writer.wait_closed()
                return int(pid_file.read_text())
            except OSError:
                pass
        await asyncio.sleep(0.1)
    raise TimeoutError(f"server did not start; inspect {log_path}")


async def run(args):
    artifact = args.artifact.resolve()
    server = args.server.resolve()
    if not artifact.is_file() or artifact.stat().st_size < 2 * GIB:
        raise ValueError("artifact must be a regular file of at least 2 GiB")
    if not server.is_file():
        raise ValueError(f"server executable does not exist: {server}")
    if args.clients < 1 or args.duration <= 0 or args.sample_every <= 0:
        raise ValueError("client count, duration, and sample interval must be positive")
    if args.read_size < 1 or args.read_delay < 0 or args.rate_limit < 1:
        raise ValueError("read size, delay, and server rate must be valid")
    raise_file_limit(args.clients)
    args.report.parent.mkdir(parents=True, exist_ok=True)
    args.server_log.parent.mkdir(parents=True, exist_ok=True)
    digest = sha256_digest(artifact)
    size = artifact.stat().st_size
    with artifact.open("rb") as source:
        prefix = source.read(1024)
    port = choose_port()
    pid_file = args.server_log.with_suffix(".pid")
    pid_file.unlink(missing_ok=True)
    # systemd-run reduces $$$$ to $$ before the shell expands it to its PID.
    shell = 'printf "%s" "$$$$" > "$1"; shift; exec "$@"'
    command = [
        "systemd-run", "--user", "--scope",
        "-p", f"MemoryMax={args.memory_limit_mib}M",
        "-p", "MemorySwapMax=0",
        "--", "/bin/sh", "-c", shell, "sh", str(pid_file),
        str(server), "--root", str(artifact.parent), "--port", str(port),
        "--max-connections", str(args.clients + 32),
        "--rate-limit", str(args.rate_limit),
    ]
    process = None
    pid = None
    report = None
    samples = []
    counters = Counters()
    failure = None
    with args.server_log.open("w") as log:
        try:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            pid = await wait_for_server(port, process, pid_file, args.server_log)
            cgroup = cgroup_directory(pid)
            memory_max = int((cgroup / "memory.max").read_text())
            swap_max = int((cgroup / "memory.swap.max").read_text())
            if memory_max != args.memory_limit_mib * MIB or swap_max != 0:
                raise RuntimeError("server cgroup memory or swap limit was not enforced")
            await probe(port, "HEAD", size, digest)
            started = time.monotonic()
            stop = asyncio.Event()
            tasks = [
                asyncio.create_task(
                    slow_client(i, port, size, digest, stop, counters, args.read_size, args.read_delay)
                )
                for i in range(args.clients)
            ]
            try:
                while time.monotonic() - started < args.duration:
                    samples.append(await sample_metrics(port, pid, cgroup, counters, started, prefix, size, "active"))
                    print(json.dumps(samples[-1]), flush=True)
                    await asyncio.sleep(min(args.sample_every, max(0, args.duration - (time.monotonic() - started))))
                healthy_at_stop = counters.active
            finally:
                stop.set()
                await asyncio.wait_for(asyncio.gather(*tasks), timeout=20)
            samples.append(await sample_metrics(port, pid, cgroup, counters, started, prefix, size, "closing"))
            events = {}
            for line in (cgroup / "memory.events").read_text().splitlines():
                name, value = line.split()
                events[name] = int(value)
            cgroup_peak = int((cgroup / "memory.peak").read_text())
            report = {
                "environment": {
                    "system": platform.platform(),
                    "logical_cpus": os.cpu_count(),
                    "python": platform.python_version(),
                    "server_binary": str(server),
                    "artifact": str(artifact),
                    "artifact_bytes": size,
                    "artifact_sha256_digest": digest,
                    "cgroup": str(cgroup),
                    "cgroup_memory_max_bytes": memory_max,
                    "cgroup_swap_max_bytes": swap_max,
                    "file_descriptor_soft_limit": resource.getrlimit(resource.RLIMIT_NOFILE)[0],
                },
                "configuration": {
                    "clients": args.clients,
                    "duration_seconds": args.duration,
                    "sample_every_seconds": args.sample_every,
                    "read_size_bytes": args.read_size,
                    "read_delay_seconds": args.read_delay,
                    "server_rate_limit_bytes_per_second_per_connection": args.rate_limit,
                    "server_max_connections": args.clients + 32,
                },
                "results": {
                    "clients_connected": counters.connected,
                    "peak_client_connections": counters.peak,
                    "healthy_clients_at_stop": healthy_at_stop,
                    "full_downloads_completed": counters.completed,
                    "range_canaries_succeeded": counters.canary_successes,
                    "actual_duration_seconds": round(time.monotonic() - started, 2),
                    "client_bytes_received": counters.bytes_received,
                    "errors": counters.errors,
                    "peak_process_rss_bytes": max(s["process_rss_bytes"] for s in samples),
                    "peak_sampled_cgroup_memory_bytes": max(s["cgroup_memory_bytes"] for s in samples),
                    "kernel_cgroup_memory_peak_bytes": cgroup_peak,
                    "cgroup_memory_events": events,
                    "samples": samples,
                },
            }
            if counters.peak < args.clients or counters.errors or events.get("oom_kill", 0):
                failure = "load test did not meet client or memory criteria"
        finally:
            if pid is not None:
                try:
                    os.kill(pid, signal.SIGTERM)
                except ProcessLookupError:
                    pass
            if process is not None:
                try:
                    await asyncio.wait_for(asyncio.to_thread(process.wait), timeout=70)
                except asyncio.TimeoutError:
                    if pid is not None:
                        try:
                            os.kill(pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    process.kill()
                    await asyncio.to_thread(process.wait)
                    raise RuntimeError("server did not drain within 70 seconds")
    if report is not None:
        errors = Counter()
        for line in args.server_log.read_text().splitlines():
            if line.startswith("Connection error:"):
                errors[line.removeprefix("Connection error: ")] += 1
        report["results"]["server_connection_errors"] = dict(errors)
        report["results"]["server_process_exit_code"] = process.returncode
        args.report.write_text(json.dumps(report, indent=2) + "\n")
        print(f"Report: {args.report}")
        if process.returncode != 0:
            failure = f"server process exited with code {process.returncode}"
    if failure:
        raise RuntimeError(failure)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--artifact", type=Path, default=Path("target/load/update.bin"))
    parser.add_argument("--server", type=Path, default=Path("target/release/artifact-server"))
    parser.add_argument("--clients", type=int, default=1000)
    parser.add_argument("--duration", type=float, default=30)
    parser.add_argument("--sample-every", type=float, default=3)
    parser.add_argument("--read-size", type=int, default=1024)
    parser.add_argument("--read-delay", type=float, default=0.25)
    parser.add_argument("--rate-limit", type=int, default=4096)
    parser.add_argument("--memory-limit-mib", type=int, default=512)
    parser.add_argument("--report", type=Path, default=Path("target/load/report.json"))
    parser.add_argument("--server-log", type=Path, default=Path("target/load/server.log"))
    args = parser.parse_args()
    try:
        asyncio.run(run(args))
    except (OSError, ValueError, RuntimeError, TimeoutError) as error:
        print(f"Load test failed: {error}", file=sys.stderr)
        raise SystemExit(1) from error


if __name__ == "__main__":
    main()
