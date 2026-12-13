#!/usr/bin/env python3
"""End-to-end system test for the supported ingestion paths.

This test intentionally runs outside CTest because it requires a running
ClickHouse server and the traffic-generator binaries. It is correctness and
liveness focused; it does not measure throughput.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import shutil
import socket
import subprocess
import tempfile
import time
import urllib.request
from pathlib import Path
import signal
import traceback

tables = dict()
database = None
VERBOSE = False

def signal_handler(signum, frame):
    sig_name = signal.Signals(signum).name
    clickhouse(["--query", "\n".join(
                f"DROP TABLE IF EXISTS {database}.{table};" for table in tables.values())])
    sys.exit(128 + signum)

ROOT = Path(__file__).resolve().parents[1]
SEASTAR_OPTIONS = [
    "--cpus",
    "0-7",
    "--overprovisioned",
    "--reactor-backend",
    "epoll",
]


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def ensure_port_available(port: int) -> None:
    with socket.socket() as sock:
        try:
            sock.bind(("127.0.0.1", port))
        except OSError as error:
            raise SystemExit(
                f"system-test requested port {port}, but it is unavailable: {error}"
            ) from error


def run(command: list[str], *, timeout: int = 60) -> subprocess.CompletedProcess[str]:
    if VERBOSE:
        print("+", " ".join(command), flush=True)
    result = subprocess.run(
        command, check=True, timeout=timeout, text=True,
        stdout=subprocess.PIPE, stderr=subprocess.STDOUT,
    )
    if VERBOSE and result.stdout:
        print(result.stdout, end="", flush=True)
    return result


def collect_process_output(processes: list[subprocess.Popen[str]]) -> list[str]:
    outputs = []
    for process in processes:
        output, _ = process.communicate()
        outputs.append(output or "")
        if VERBOSE and output:
            print(output, end="", flush=True)
    return outputs


def line_buffered_command(command: list[str]) -> list[str]:
    if shutil.which("stdbuf"):
        return ["stdbuf", "-oL", "-eL", *command]
    return command


def run_parallel(commands: list[list[str]], *, timeout: int) -> list[str]:
    if VERBOSE:
        print("starting parallel traffic generators:", flush=True)
        for command in commands:
            print("+", " ".join(command), flush=True)
    processes = [
        subprocess.Popen(line_buffered_command(command), text=True, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT)
        for command in commands
    ]
    active = list(processes)
    deadline = time.monotonic() + timeout
    try:
        while active:
            for process in active.copy():
                return_code = process.poll()
                if return_code is None:
                    continue
                active.remove(process)
                if return_code != 0:
                    raise subprocess.CalledProcessError(return_code, process.args)
            if active:
                if time.monotonic() >= deadline:
                    raise subprocess.TimeoutExpired(
                        active[0].args, timeout
                    )
                time.sleep(0.1)
    except (subprocess.CalledProcessError, subprocess.TimeoutExpired):
        for process in active:
            process.terminate()
        for process in active:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        raise
    return collect_process_output(processes)


def run_parallel_for_duration(
    commands: list[list[str]], *, duration: int, after_generators_stopped=None,
) -> list[str]:
    if VERBOSE:
        print("starting duration-based parallel traffic generators:", flush=True)
        for command in commands:
            print("+", " ".join(command), flush=True)
    processes = [
        subprocess.Popen(line_buffered_command(command), text=True, stdout=subprocess.PIPE,
                         stderr=subprocess.STDOUT)
        for command in commands
    ]
    deadline = time.monotonic() + duration
    try:
        while time.monotonic() < deadline:
            for process in processes:
                return_code = process.poll()
                if return_code is not None and return_code != 0:
                    raise subprocess.CalledProcessError(return_code, process.args)
            time.sleep(0.1)
    finally:
        for process in processes:
            if process.poll() is None:
                process.terminate()
        for process in processes:
            try:
                process.wait(timeout=10)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if after_generators_stopped is not None:
            after_generators_stopped()
    return collect_process_output(processes)


def clickhouse(args: list[str], *, database: str | None = None) -> str:
    command = [
        "clickhouse-client",
        "--host",
        os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
        "--port",
        os.environ.get("CLICKHOUSE_PORT", "9000"),
        "--user",
        os.environ.get("CLICKHOUSE_USER", "default"),
        "--password",
        os.environ.get("CLICKHOUSE_PASSWORD", "default"),
        "--multiquery",
    ]
    if database:
        command.extend(["--database", database])
    command.extend(args)
    return subprocess.check_output(command, text=True)


def table_counts(database: str, tables: dict[str, str]) -> dict[str, int]:
    result = clickhouse(["--query",
        f"SELECT '{tables['forward_ok']}', count() FROM "
        f"{database}.{tables['forward_ok']} UNION ALL "
        f"SELECT '{tables['forward_error']}', count() FROM "
        f"{database}.{tables['forward_error']} UNION ALL "
        f"SELECT '{tables['otel']}', count() FROM "
        f"{database}.{tables['otel']} FORMAT TSV"])
    counts = {}
    for line in result.splitlines():
        name, count = line.split("\t")
        counts[name] = int(count)
    return counts


def drain_table_counts(
    database: str, tables: dict[str, str], timeout: int | None,
    expected: int, wait_until_expected: bool,
) -> dict[str, int]:
    deadline = None if timeout is None else time.monotonic() + timeout
    previous = {}
    counts = {}
    try:
        while deadline is None or time.monotonic() < deadline:
            counts = table_counts(database, tables)
            if counts != previous:
                print(
                    f"drain progress: inserted {sum(counts.values())} "
                    f"rows expected {expected}",
                    flush=True,
                )
                previous = counts
            if wait_until_expected and sum(counts.values()) >= expected:
                return counts
            remaining = None if deadline is None else deadline - time.monotonic()
            if remaining is None or remaining > 0:
                time.sleep(1 if remaining is None else min(1, remaining))
    except KeyboardInterrupt:
        print("drain observation stopped by Ctrl+C", flush=True)
    return counts


def wait_for_clickhouse(database: str) -> None:
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        try:
            clickhouse(["--query", "SELECT 1 FORMAT TSV"], database=database)
            return
        except subprocess.CalledProcessError:
            time.sleep(1)
    raise RuntimeError("ClickHouse did not become queryable after restart")


def pending_bytes_from_log(log) -> int:
    log.flush()
    log.seek(0)
    listener_lines = latest_listener_lines(log.read().splitlines())
    values = [
        int(match.group(1))
        for line in listener_lines
        if (match := re.search(r"pending bytes (\d+)", line))
    ]
    return sum(values)


def latest_listener_lines(lines: list[str]) -> list[str]:
    latest = {}
    for line in lines:
        if not line.startswith("Listener "):
            continue
        endpoint = line.split(" Messages parsed ", 1)[0]
        latest[endpoint] = line
    return list(latest.values())


def buffered_rows_from_log(log) -> int:
    log.flush()
    log.seek(0)
    listener_lines = latest_listener_lines(log.read().splitlines())
    values = [
        int(match.group(1))
        for line in listener_lines
        if (match := re.search(r"buffered rows (\d+)", line))
    ]
    return sum(values)


def collector_progress_from_log(log) -> tuple[int, int]:
    log.flush()
    log.seek(0)
    listener_lines = latest_listener_lines(log.read().splitlines())
    parsed = 0
    buffered = 0
    for line in listener_lines:
        parsed_match = re.search(r"Messages parsed (\d+)", line)
        buffered_match = re.search(r"buffered rows (\d+)", line)
        if parsed_match:
            parsed += int(parsed_match.group(1))
        if buffered_match:
            buffered += int(buffered_match.group(1))
    return parsed, buffered


def wait_for_buffer_settle(log, timeout: int = 300) -> int:
    deadline = time.monotonic() + timeout
    last_progress = collector_progress_from_log(log)
    last_change = time.monotonic()
    while time.monotonic() < deadline:
        time.sleep(1)
        progress = collector_progress_from_log(log)
        if progress != last_progress:
            print(
                f"buffer settling: {progress[1]} rows buffered "
                f"({progress[0]} messages parsed)",
                flush=True,
            )
            last_progress = progress
            last_change = time.monotonic()
        elif time.monotonic() - last_change >= 60:
            return progress[1]
    return last_progress[1]


def spill_bytes(path: Path | None) -> int:
    if path is None:
        return 0
    candidates = []
    if path.exists():
        candidates.append(path)
        if path.is_file():
            candidates.extend(path.parent.glob(path.name + ".*"))
    else:
        candidates.extend(path.parent.glob(path.name + ".*"))
    return sum(
        candidate.stat().st_size
        for candidate in candidates
        if candidate.is_file()
    )


def generated_rows(outputs: list[str]) -> int:
    total = 0
    for output in outputs:
        final_count = None
        periodic_count = None
        for line in output.splitlines():
            match = re.search(r"final: messages=(\d+)", line)
            if match:
                final_count = int(match.group(1))
                continue
            match = re.search(r"final: batches=(\d+)", line)
            if match:
                final_count = int(match.group(1))
                continue
            match = re.search(r"total: messages=(\d+)", line)
            if match:
                periodic_count = int(match.group(1))
                continue
            match = re.search(r"total: batches=(\d+)", line)
            if match:
                periodic_count = int(match.group(1))
        total += final_count if final_count is not None else (periodic_count or 0)
    return total


def write_certificates(directory: Path) -> tuple[Path, Path, Path, Path, Path]:
    ca_key = directory / "ca.key"
    ca_crt = directory / "ca.crt"
    server_key = directory / "server.key"
    server_csr = directory / "server.csr"
    server_crt = directory / "server.crt"
    client_key = directory / "client.key"
    client_csr = directory / "client.csr"
    client_crt = directory / "client.crt"

    run(["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout",
         "-out", str(ca_key)])
    run(["openssl", "req", "-new", "-x509", "-sha256", "-key", str(ca_key),
         "-out", str(ca_crt), "-days", "1", "-subj",
         "/CN=rapid-ingestor-system-test-ca"])
    for key, csr, subject in (
        (server_key, server_csr, "/CN=localhost"),
        (client_key, client_csr, "/CN=rapid-ingestor-system-test-client"),
    ):
        run(["openssl", "ecparam", "-name", "prime256v1", "-genkey", "-noout",
             "-out", str(key)])
        run(["openssl", "req", "-new", "-sha256", "-key", str(key), "-out",
             str(csr), "-subj", subject])
    server_ext = directory / "server.ext"
    client_ext = directory / "client.ext"
    server_ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=serverAuth\n"
        "subjectAltName=DNS:localhost,IP:127.0.0.1\n"
    )
    client_ext.write_text(
        "basicConstraints=critical,CA:FALSE\n"
        "keyUsage=critical,digitalSignature,keyEncipherment\n"
        "extendedKeyUsage=clientAuth\n"
    )
    run(["openssl", "x509", "-req", "-in", str(server_csr), "-CA", str(ca_crt),
         "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(server_crt),
         "-days", "1", "-sha256", "-extfile", str(server_ext)])
    run(["openssl", "x509", "-req", "-in", str(client_csr), "-CA", str(ca_crt),
         "-CAkey", str(ca_key), "-CAcreateserial", "-out", str(client_crt),
         "-days", "1", "-sha256", "-extfile", str(client_ext)])
    return ca_crt, server_crt, server_key, client_crt, client_key


def collector_config(directory: Path, ca: Path, server_crt: Path,
                     server_key: Path, ports: dict[str, int],
                     tables: dict[str, str], spill_path: Path | None = None) -> Path:
    source_limits = {
        "max_input_bytes": 0,
        "max_connections": 32,
        "rate_limit_bytes_per_second": 65536,
        "rate_limit_burst_bytes": 8192,
    }
    sources = {
        "forward_plain": {
            "type": "fluent_forward",
            "tcp": {"address": f"127.0.0.1:{ports['forward_plain']}"},
            **source_limits,
        },
        "forward_tls": {
            "type": "fluent_forward",
            "transport": "tls",
            "tcp": {"address": f"127.0.0.1:{ports['forward_tls']}"},
            "certificate": str(server_crt),
            "key": str(server_key),
            "trusted": str(ca),
            **source_limits,
        },
        "otel_plain": {
            "type": "opentelemetry",
            "grpc": {"address": f"127.0.0.1:{ports['otel_plain']}"},
            **source_limits,
        },
        "otel_tls": {
            "type": "opentelemetry",
            "transport": "tls",
            "grpc": {"address": f"127.0.0.1:{ports['otel_tls']}"},
            "certificate": str(server_crt),
            "key": str(server_key),
            "trusted": str(ca),
            **source_limits,
        },
        "internal": {
            "type": "internal_metrics",
            "include": ["received_events_total", "sent_events_total",
                        "errors_total", "discarded_events_total"],
            "collection_interval_ms": 100,
        },
    }
    config = {
        "version": 1,
        "data_dir": str(directory / "data"),
        "sources": sources,
        "transforms": {
            "status_router": {
                "type": "route",
                "inputs": ["forward_plain", "forward_tls"],
                "routes": {
                    "ok": {"field": "status", "equals": "ok"},
                    "error": {"field": "status", "equals": "error"},
                },
            },
        },
        "sinks": {
            "forward_ok": {
                "type": "clickhouse",
                "inputs": ["status_router.ok"],
                "database_table": tables["forward_ok"],
                "host": os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
                "port": int(os.environ.get("CLICKHOUSE_PORT", "9000")),
                "dbname": os.environ.get("CLICKHOUSE_DATABASE", "events"),
                "username": os.environ.get("CLICKHOUSE_USER", "default"),
                "password": os.environ.get("CLICKHOUSE_PASSWORD", "default"),
                "target_column": "payload",
                "max_batch_rows":1000000,
                "max_batch_bytes":10485760,
                "backpressure_pause_rows":1000000,
                "backpressure_resume_rows":400000,
                "backpressure_pause_bytes":209715200,
                "backpressure_resume_bytes":104857600,
                **({"spill_path": str(spill_path),
                    "spill_max_bytes": 1073741824} if spill_path else {})
            },
            "forward_error": {
                "type": "clickhouse",
                "inputs": ["status_router.error"],
                "database_table": tables["forward_error"],
                "host": os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
                "port": int(os.environ.get("CLICKHOUSE_PORT", "9000")),
                "dbname": os.environ.get("CLICKHOUSE_DATABASE", "events"),
                "username": os.environ.get("CLICKHOUSE_USER", "default"),
                "password": os.environ.get("CLICKHOUSE_PASSWORD", "default"),
                "target_column": "payload",
                "max_batch_rows":1000000,
                "max_batch_bytes":10485760,
                "backpressure_pause_rows":1000000,
                "backpressure_resume_rows":400000,
                "backpressure_pause_bytes":209715200,
                "backpressure_resume_bytes":104857600,
                **({"spill_path": str(spill_path),
                    "spill_max_bytes": 1073741824} if spill_path else {})
            },
            "otel": {
                "type": "clickhouse",
                "inputs": ["otel_plain.traces", "otel_plain.metrics",
                           "otel_plain.logs", "otel_tls.traces",
                           "otel_tls.metrics", "otel_tls.logs"],
                "database_table": tables["otel"],
                "host": os.environ.get("CLICKHOUSE_HOST", "127.0.0.1"),
                "port": int(os.environ.get("CLICKHOUSE_PORT", "9000")),
                "dbname": os.environ.get("CLICKHOUSE_DATABASE", "events"),
                "username": os.environ.get("CLICKHOUSE_USER", "default"),
                "password": os.environ.get("CLICKHOUSE_PASSWORD", "default"),
                "target_column": "payload",
                "max_batch_rows":1000000,
                "max_batch_bytes":10485760,
                "backpressure_pause_rows":1000000,
                "backpressure_resume_rows":400000,
                "backpressure_pause_bytes":209715200,
                "backpressure_resume_bytes":104857600,
                **({"spill_path": str(spill_path),
                    "spill_max_bytes": 1073741824} if spill_path else {})
            },
            "prometheus": {
                "type": "prometheus_exporter",
                "inputs": ["internal"],
                "address": "127.0.0.1",
                "port": ports["metrics"],
                "path": "/metrics",
            },
        },
    }
    path = directory / "collector.json"
    path.write_text(json.dumps(config, indent=2))
    return path


def wait_for_port(port: int, process: subprocess.Popen[str], log) -> None:
    deadline = time.monotonic() + 20
    while time.monotonic() < deadline:
        if process.poll() is not None:
            log.flush()
            log.seek(0)
            raise RuntimeError(
                f"collector exited during startup with code {process.returncode}; "
                f"collector log:\n{log.read()[-8000:]}"
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    log.flush()
    log.seek(0)
    raise RuntimeError(
        f"collector did not open port {port}; collector log:\n{log.read()[-8000:]}"
    )


def metric_text(port: int) -> str:
    with urllib.request.urlopen(f"http://127.0.0.1:{port}/metrics", timeout=5) as response:
        return response.read().decode()


def print_final_report(log, metrics: str | None, database: str,
                       tables: dict[str, str],
                       generated_rows_count: int | None,
                       include_summary: bool = True) -> None:
    log.flush()
    log.seek(0)
    stats = [
        line.strip()
        for line in log.read().splitlines()
        if line.startswith("Listener ")
    ]

    final_counts = {}
    for name, table in tables.items():
        count = clickhouse(["--query",
            f"SELECT count() FROM {database}.{table} FORMAT TSV"]).strip()
        final_counts[name] = int(count)
    inserted = sum(final_counts.values())
    if include_summary:
        print("\n=== FINAL RESULT ===")
        if generated_rows_count is None:
            print("generator counters: unavailable")
            print(f"collector counters: {inserted}")
            print("inserted/generated: n/a")
        else:
            percentage = (
                100.0 * inserted / generated_rows_count
                if generated_rows_count else 0.0
            )
            print(f"generator counters: {generated_rows_count}")
            print(f"collector counters: {inserted}")
            print(f"inserted/generated: {percentage:.1f}%")

    if VERBOSE:
        print("\n=== FINAL CLICKHOUSE ROW COUNTS ===")
        for name, count in final_counts.items():
            print(f"{name}: {count}")

        print("\n=== SAMPLE ROWS (up to 5 per table) ===")
        for name, table in tables.items():
            rows = clickhouse(["--query",
                f"SELECT * FROM {database}.{table} LIMIT 5 FORMAT TSV"]).rstrip()
            print(f"[{name}]")
            print(rows if rows else "<empty>")

        print("\n=== COLLECTOR STATS ===")
        if stats:
            for line in stats[-len(tables) * 2:]:
                print(line)
        else:
            print("<no listener statistics captured>")

    if metrics is not None:
        print("\n=== PROMETHEUS METRICS ===")
        print(metrics.rstrip())
        print()


def main() -> None:
    global tables
    global database
    global VERBOSE
    signal.signal(signal.SIGTERM, signal_handler)
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "-v", "--verbose",
        action="store_true",
        help="show traffic-generator and command output",
    )
    parser.add_argument("--collector", type=Path,
                        default=ROOT / "build/bin/rapid_ingestor")
    parser.add_argument("--forward-generator", type=Path,
                        default=ROOT / "forward_traffic_gen/bin/forward_traffic_gen")
    parser.add_argument("--otel-generator", type=Path,
                        default=ROOT / "otel_traffic_gen/bin/otel_traffic_gen")
    parser.add_argument(
        "--keep-clickhouse-tables",
        action="store_true",
        help="retain temporary ClickHouse tables for inspection after the test",
    )
    load = parser.add_mutually_exclusive_group()
    load.add_argument(
        "--records",
        type=int,
        default=10_000,
        help="number of records in the sustained Forward load phase (default: 10000)",
    )
    load.add_argument(
        "--duration",
        type=int,
        help="run the sustained Forward load phase for this many seconds instead of a fixed record count",
    )
    parser.add_argument(
        "--load-timeout",
        type=int,
        default=600,
        help="maximum seconds for the finite sustained load phase (default: 600)",
    )
    parser.add_argument(
        "--drain-seconds",
        type=int,
        default=30,
        help="seconds to observe row counts after generators stop (default: 30)",
    )
    parser.add_argument(
        "--wait-for-drain",
        action="store_true",
        help="observe row counts indefinitely after generators stop; finish with Ctrl+C",
    )
    parser.add_argument(
        "--wait-until-expected",
        action="store_true",
        help="finish draining when collector rows reach the generated total",
    )
    parser.add_argument(
        "--clickhouse-reconnect",
        action="store_true",
        help="stop and restart ClickHouse while traffic is running",
    )
    parser.add_argument(
        "--clickhouse-buffer-test",
        action="store_true",
        help="stop ClickHouse and generators after 30 seconds and verify buffered rows drain",
    )
    parser.add_argument(
        "--clickhouse-disk-spill-test",
        action="store_true",
        help="fill a persistent spill queue, restart collector and ClickHouse, then verify recovery",
    )
    parser.add_argument(
        "--clickhouse-outage-seconds",
        type=int,
        default=5,
        help="ClickHouse outage duration for --clickhouse-reconnect (default: 5)",
    )
    parser.add_argument(
        "--clickhouse-service",
        default="clickhouse-server",
        help="systemd service used by --clickhouse-reconnect",
    )
    parser.add_argument(
        "--print-prometheus",
        action="store_true",
        help="scrape and print the Prometheus exporter output",
    )
    for option, description in (
        ("forward-port", "plain Forward listener port"),
        ("forward-tls-port", "TLS Forward listener port"),
        ("otel-port", "plain OTLP listener port"),
        ("otel-tls-port", "TLS OTLP listener port"),
        ("metrics-port", "Prometheus listener port"),
    ):
        parser.add_argument(f"--{option}", type=int, default=0, help=description)
    args = parser.parse_args()
    VERBOSE = args.verbose
    if args.records is not None and args.records <= 0:
        parser.error("--records must be greater than zero")
    if args.duration is not None and args.duration <= 0:
        parser.error("--duration must be greater than zero")
    if args.load_timeout <= 0:
        parser.error("--load-timeout must be greater than zero")
    if args.drain_seconds <= 0:
        parser.error("--drain-seconds must be greater than zero")
    if args.clickhouse_outage_seconds <= 0:
        parser.error("--clickhouse-outage-seconds must be greater than zero")
    for executable in (args.collector, args.forward_generator, args.otel_generator):
        if not executable.exists():
            raise SystemExit(f"missing executable: {executable}")
    for executable in ("clickhouse-client", "openssl"):
        if not shutil.which(executable):
            raise SystemExit(f"missing executable: {executable}")
    if (args.clickhouse_reconnect or args.clickhouse_buffer_test or
            args.clickhouse_disk_spill_test) and not shutil.which("systemctl"):
        raise SystemExit(
            "--clickhouse-reconnect and --clickhouse-buffer-test require systemctl"
        )
    if sum(bool(value) for value in (
            args.clickhouse_reconnect, args.clickhouse_buffer_test,
            args.clickhouse_disk_spill_test)) > 1:
        parser.error("ClickHouse outage modes are mutually exclusive")

    with tempfile.TemporaryDirectory(prefix="rapid-ingestor-system-") as raw:
        directory = Path(raw)
        ca, server_crt, server_key, client_crt, client_key = write_certificates(directory)
        requested_ports = {
            "forward_plain": args.forward_port,
            "forward_tls": args.forward_tls_port,
            "otel_plain": args.otel_port,
            "otel_tls": args.otel_tls_port,
            "metrics": args.metrics_port,
        }
        ports = {
            name: requested if requested else free_port()
            for name, requested in requested_ports.items()
        }
        if len(set(ports.values())) != len(ports):
            raise SystemExit("system-test listener ports must be unique")
        for name, requested in requested_ports.items():
            if requested:
                ensure_port_available(requested)
        print(
            "collector endpoints: "
            + ", ".join(f"{name}=127.0.0.1:{port}" for name, port in ports.items()),
            flush=True,
        )
        print(
            "ClickHouse native endpoint: "
            f"{os.environ.get('CLICKHOUSE_HOST', '127.0.0.1')}:"
            f"{os.environ.get('CLICKHOUSE_PORT', '9000')}",
            flush=True,
        )
        suffix = str(os.getpid())
        tables = {name: f"system_test_{name}_{suffix}"
                  for name in ("forward_ok", "forward_error", "otel")}
        database = os.environ.get("CLICKHOUSE_DATABASE", "events")
        print(
            "system-test ClickHouse tables: "
            + ", ".join(f"{name}={database}.{table}" for name, table in tables.items()),
            flush=True,
        )
        clickhouse(["--query", "\n".join(
            f"CREATE TABLE IF NOT EXISTS {database}.{table} (payload String) "
            "ENGINE = MergeTree ORDER BY tuple();"
            for table in tables.values())])
        spill_path = directory / "clickhouse-spill" if args.clickhouse_disk_spill_test else None
        config = collector_config(
            directory, ca, server_crt, server_key, ports, tables, spill_path)
        log_path = directory / "collector.log"
        with log_path.open("w+") as log:
            collector_command = [str(args.collector), "--config", str(config),
                                 *SEASTAR_OPTIONS]
            if shutil.which("stdbuf"):
                collector_command = ["stdbuf", "-oL", "-eL", *collector_command]
            collector = subprocess.Popen(
                collector_command,
                stdout=log, stderr=subprocess.STDOUT, text=True,
                start_new_session=True,
            )
            print('collector is now running')
            try:
                for port in ports.values():
                    wait_for_port(port, collector, log)
                    print('port ',port,' is open')
                smoke_outputs = []
                smoke_outputs.append(run([str(args.forward_generator), "--host", "127.0.0.1",
                     "--port", str(ports["forward_plain"]), "--status-values", "error,ok",
                     "--entries-per-batch", "10", "--batches", "20", *SEASTAR_OPTIONS]).stdout)
                smoke_outputs.append(run([str(args.forward_generator), "--host", "127.0.0.1",
                     "--port", str(ports["forward_tls"]), "--status-values", "error,ok",
                     "--tls-ca", str(ca), "--tls-cert", str(client_crt),
                     "--tls-key", str(client_key), "--entries-per-batch", "10",
                     "--batches", "20", *SEASTAR_OPTIONS]).stdout)
                for signl in ("traces", "metrics", "logs"):
                    smoke_outputs.append(run([str(args.otel_generator), "--host", "127.0.0.1",
                         "--port", str(ports["otel_plain"]), "--signal", signl,
                         "--batches", "5", *SEASTAR_OPTIONS]).stdout)
                    smoke_outputs.append(run([str(args.otel_generator), "--host", "127.0.0.1",
                         "--port", str(ports["otel_tls"]), "--signal", signl,
                         "--tls-ca", str(ca), "--tls-cert", str(client_crt),
                         "--tls-key", str(client_key), "--batches", "5",
                         *SEASTAR_OPTIONS]).stdout)
                smoke_generated = generated_rows(smoke_outputs)
                load_command = [
                    str(args.forward_generator), "--host", "127.0.0.1",
                    "--port", str(ports["forward_plain"]), "--status-values", "error,ok",
                    "--entries-per-batch", "50", "--connections", "2",
                ]
                duration_mode = (
                    args.duration is not None or args.clickhouse_buffer_test or
                    args.clickhouse_disk_spill_test
                )
                generator_duration = (
                    args.duration if args.duration is not None else 30
                )
                if duration_mode:
                    load_command.extend(["--duration", str(generator_duration)])
                    load_timeout = generator_duration + 30
                else:
                    batches = max(1, (args.records + 99) // 100)
                    load_command.extend(["--batches", str(batches)])
                    load_timeout = args.load_timeout
                if duration_mode:
                    otel_batches = 0
                else:
                    otel_batches = max(1, args.records)
                parallel_commands = [
                    [*load_command, *SEASTAR_OPTIONS],
                    [
                        str(args.forward_generator), "--host", "127.0.0.1",
                        "--port", str(ports["forward_tls"]),
                        "--status-values", "error,ok",
                        "--entries-per-batch", "50", "--connections", "2",
                        *(["--duration", str(generator_duration)]
                          if duration_mode else
                          ["--batches", str(batches)]),
                        "--tls-ca", str(ca), "--tls-cert", str(client_crt),
                        "--tls-key", str(client_key), *SEASTAR_OPTIONS,
                    ],
                    [
                        str(args.otel_generator), "--host", "127.0.0.1",
                        "--port", str(ports["otel_plain"]), "--signal", "traces",
                        "--batches", str(otel_batches), *SEASTAR_OPTIONS,
                    ],
                    [
                        str(args.otel_generator), "--host", "127.0.0.1",
                        "--port", str(ports["otel_tls"]), "--signal", "traces",
                        "--batches", str(otel_batches),
                        "--tls-ca", str(ca), "--tls-cert", str(client_crt),
                        "--tls-key", str(client_key), *SEASTAR_OPTIONS,
                    ],
                ]
                def run_load_phase(
                    label: str, *, drain: bool = True, duration: int | None = None,
                    after_generators_stopped=None,
                ) -> tuple[dict[str, int], int]:
                    print(f"starting load phase: {label}", flush=True)
                    phase_duration = args.duration if duration is None else duration
                    if phase_duration is not None:
                        outputs = run_parallel_for_duration(
                            parallel_commands,
                            duration=phase_duration,
                            after_generators_stopped=after_generators_stopped,
                        )
                    else:
                        outputs = run_parallel(
                            parallel_commands, timeout=load_timeout
                        )
                    generated = generated_rows(outputs)
                    if not drain:
                        return {}, generated
                    drain_timeout = None if args.wait_for_drain else args.drain_seconds
                    if VERBOSE:
                        print(
                            "waiting indefinitely for ingestion to drain; "
                            "press Ctrl+C to continue"
                            if drain_timeout is None
                            else f"waiting {drain_timeout} seconds for ingestion to drain",
                            flush=True,
                        )
                    phase_counts = drain_table_counts(
                        database,
                        tables,
                        drain_timeout,
                        generated + (smoke_generated if label == "initial" else 0),
                        args.wait_until_expected,
                    )
                    if any(count <= 0 for count in phase_counts.values()):
                        raise RuntimeError(
                            f"load phase '{label}' inserted no rows: "
                            f"{phase_counts}"
                        )
                    return phase_counts, generated

                buffer_before_counts = {}

                def stop_clickhouse_for_buffer_test():
                    buffer_before_counts.update(table_counts(database, tables))
                    run(["systemctl", "stop", args.clickhouse_service], timeout=30)
                    print(
                        "ClickHouse stopped after generators stopped at 30 seconds",
                        flush=True,
                    )

                if args.clickhouse_buffer_test or args.clickhouse_disk_spill_test:
                    initial_counts, initial_load_generated = run_load_phase(
                        "buffer outage",
                        drain=False,
                        duration=30,
                        after_generators_stopped=stop_clickhouse_for_buffer_test,
                    )
                    print(
                        "generators stopped; waiting for collector input to settle",
                        flush=True,
                    )
                    buffered_before_restart = wait_for_buffer_settle(log)
                    before_total = sum(buffer_before_counts.values())
                    print(
                        f"buffer before restart: {buffered_before_restart} rows; "
                        f"ClickHouse rows: {before_total}",
                        flush=True,
                    )
                    if args.clickhouse_disk_spill_test:
                        spilled_before_restart = spill_bytes(spill_path)
                        if spilled_before_restart == 0:
                            raise RuntimeError(
                                "disk spill test did not create any persistent spill data"
                            )
                        print(
                            f"persistent spill before collector restart: "
                            f"{spilled_before_restart} bytes",
                            flush=True,
                        )
                        print(
                            "stopping collector with ClickHouse down; "
                            "restarting it with the same spill path",
                            flush=True,
                        )
                        collector.terminate()
                        try:
                            collector.wait(timeout=10)
                        except subprocess.TimeoutExpired:
                            collector.kill()
                            collector.wait()
                        collector_command = [str(args.collector), "--config", str(config),
                                             *SEASTAR_OPTIONS]
                        if shutil.which("stdbuf"):
                            collector_command = ["stdbuf", "-oL", "-eL", *collector_command]
                        collector = subprocess.Popen(
                            collector_command, stdout=log, stderr=subprocess.STDOUT,
                            text=True, start_new_session=True)
                        for port in ports.values():
                            wait_for_port(port, collector, log)
                        print("collector restarted; restarting ClickHouse", flush=True)
                    run(["systemctl", "start", args.clickhouse_service], timeout=60)
                    wait_for_clickhouse(database)
                    buffer_drain_timeout = max(args.drain_seconds, 300)
                    print(
                        f"waiting up to {buffer_drain_timeout} seconds for "
                        "buffer recovery",
                        flush=True,
                    )
                    deadline = time.monotonic() + buffer_drain_timeout
                    counts = {}
                    buffered_after_restart = buffered_before_restart
                    while time.monotonic() < deadline:
                        counts = table_counts(database, tables)
                        buffered_after_restart = buffered_rows_from_log(log)
                        print(
                            f"buffer drain: inserted {sum(counts.values())} rows "
                            f"buffered {buffered_after_restart} rows",
                            flush=True,
                        )
                        if buffered_after_restart == 0:
                            break
                        time.sleep(1)
                    if buffered_after_restart != 0:
                        log.flush()
                        log.seek(0)
                        collector_log_tail = log.readlines()[-80:]
                        print(
                            "collector log tail at buffer-drain timeout:",
                            flush=True,
                        )
                        print("".join(collector_log_tail), end="", flush=True)
                        raise RuntimeError(
                            "buffer test timed out before the buffer emptied: "
                            f"{buffered_after_restart} rows remain"
                        )
                    if args.clickhouse_disk_spill_test and spill_bytes(spill_path) != 0:
                        raise RuntimeError(
                            f"persistent spill did not empty: {spill_bytes(spill_path)} bytes remain"
                        )
                    after_inserted = sum(counts.values()) - before_total
                    print(
                        f"after restart inserted rows: {after_inserted}; "
                        f"expected buffered rows: {buffered_before_restart}; "
                        "buffered rows: 0",
                        flush=True,
                    )
                    in_flight_rows = after_inserted - buffered_before_restart
                    allowed_in_flight_rows = max(
                        10000, buffered_before_restart // 20
                    )
                    if in_flight_rows < 0:
                        raise RuntimeError(
                            "buffer test lost rows: "
                            f"after restart inserted={after_inserted}, "
                            f"buffered={buffered_before_restart}"
                        )
                    if in_flight_rows > allowed_in_flight_rows:
                        raise RuntimeError(
                            "buffer test row delta exceeded the in-flight allowance: "
                            f"after restart inserted={after_inserted}, "
                            f"buffered={buffered_before_restart}, "
                            f"in-flight={in_flight_rows}, "
                            f"allowed={allowed_in_flight_rows}"
                        )
                    if in_flight_rows:
                        print(
                            f"buffer test accounted for {in_flight_rows} "
                            "in-flight rows committed during ClickHouse shutdown",
                            flush=True,
                        )
                    initial_counts = counts
                else:
                    initial_counts, initial_load_generated = run_load_phase("initial")
                initial_generated = smoke_generated + initial_load_generated
                initial_inserted = sum(initial_counts.values())
                if args.clickhouse_reconnect:
                    print(
                        f"generator counters: {initial_generated}\n"
                        f"collector counters: {initial_inserted}\n"
                        f"inserted/generated: "
                        + (
                            f"{100.0 * initial_inserted / initial_generated:.1f}%"
                            if initial_generated else "n/a"
                        ),
                        flush=True,
                    )
                if args.clickhouse_reconnect:
                    service_stopped = True
                    try:
                        run(["systemctl", "stop", args.clickhouse_service],
                            timeout=30)
                        print(
                            f"ClickHouse stopped for "
                            f"{args.clickhouse_outage_seconds} seconds",
                            flush=True,
                        )
                        time.sleep(args.clickhouse_outage_seconds)
                        run(["systemctl", "start", args.clickhouse_service],
                            timeout=60)
                        service_stopped = False
                    finally:
                        if service_stopped:
                            run(["systemctl", "start", args.clickhouse_service],
                                timeout=60)
                    wait_for_clickhouse(database)
                    clickhouse(["--query", "\n".join(
                        f"TRUNCATE TABLE {database}.{table};"
                        for table in tables.values())])
                    print(
                        "ClickHouse restarted and test tables truncated",
                        flush=True,
                    )
                    reconnect_counts, reconnect_generated = run_load_phase(
                        "after ClickHouse restart"
                    )
                    reconnect_inserted = sum(reconnect_counts.values())
                    print(
                        f"after reconnect generator counters: "
                        f"{reconnect_generated}\n"
                        f"after reconnect collector counters: "
                        f"{reconnect_inserted}\n"
                        f"after reconnect inserted/generated: "
                        + (
                            f"{100.0 * reconnect_inserted / reconnect_generated:.1f}%"
                            if reconnect_generated else "n/a"
                        ),
                        flush=True,
                    )
                deadline = time.monotonic() + 30
                while time.monotonic() < deadline:
                    counts = table_counts(database, tables)
                    if all(count > 0 for count in counts.values()):
                        break
                    time.sleep(0.5)
                else:
                    log.flush()
                    log.seek(0)
                    raise RuntimeError(
                        f"expected rows were not inserted: {counts}\n"
                        f"collector log:\n{log.read()[-8000:]}"
                    )
                print(
                    f"final result: inserted {sum(counts.values())} rows, "
                    f"pending {pending_bytes_from_log(log)} bytes",
                    flush=True,
                )
                metrics = None
                if args.print_prometheus:
                    metrics = metric_text(ports["metrics"])
                    if "# HELP" not in metrics and "# TYPE" not in metrics:
                        raise RuntimeError(
                            "Prometheus endpoint returned no Prometheus exposition data"
                        )
                final_generated = (
                    reconnect_generated if args.clickhouse_reconnect
                    else initial_generated
                )
                print_final_report(
                    log, metrics, database, tables, final_generated,
                    include_summary=not args.clickhouse_reconnect,
                )
                if collector.poll() is not None:
                    raise RuntimeError("collector exited during system test")
            finally:
                collector.terminate()
                try:
                    collector.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    collector.kill()
                    collector.wait()
            print(f"collector log: {log_path}")
        if args.keep_clickhouse_tables:
            print(
                "retaining ClickHouse tables for inspection "
                "(remove them manually when finished)",
                flush=True,
            )
        else:
            clickhouse(["--query", "\n".join(
                f"DROP TABLE IF EXISTS {database}.{table};" for table in tables.values())])
    print("system test passed")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        print(exc)
        traceback.print_exc()
        clickhouse(["--query", "\n".join(
                f"DROP TABLE IF EXISTS {database}.{table};" for table in tables.values())])
