#!/usr/bin/env python3
"""Run the deterministic OTLP transform pipeline against ClickHouse."""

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
import uuid
from pathlib import Path


ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / "config/examples/11-transforms-test.json"
DEFAULT_COLLECTOR = ROOT / "build/bin/rapid_ingestor"
DEFAULT_GENERATOR = (
    ROOT / "otel_traffic_gen/bin/otel_traffic_gen"
    if (ROOT / "otel_traffic_gen/bin/otel_traffic_gen").exists()
    else ROOT / "build/bin/otel_traffic_gen"
)
DEFAULT_FORWARD_GENERATOR = ROOT / "forward_traffic_gen/bin/forward_traffic_gen"
DEFAULT_FLUENT_BIT = Path(shutil.which("fluent-bit") or "/snap/bin/fluent-bit")
SEASTAR_OPTIONS = [
    "--smp", "1",
    "--memory", "256M",
    "--overprovisioned",
    "--reactor-backend", "epoll",
]
SINK_NAMES = (
    "error_logs",
    "routine_logs",
    "rejected_logs",
    "traces",
    "metrics",
    "feature_metrics",
    "forward_ok",
    "forward_error",
    "ldap_logs",
    "fluentbit_ldap",
)
LDAP_LOG_LINES = (
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 fd=18 ACCEPT from IP=10.24.18.55:51432 (IP=0.0.0.0:636)",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 fd=18 TLS established tls_ssf=256 ssf=256 tls_proto=TLSv1.3 tls_cipher=TLS_AES_256_GCM_SHA384",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=0 BIND dn=\"cn=svc-webapp,ou=Services,dc=example,dc=com\" method=128",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=0 RESULT tag=97 err=0 qtime=0.000018 etime=0.001420 text=",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SRCH base=\"ou=People,dc=example,dc=com\" scope=2 deref=0 filter=\"(&(objectClass=inetOrgPerson)(uid=jdoe))\"",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SRCH attr=cn mail memberOf",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=1 SEARCH RESULT tag=101 err=0 qtime=0.000012 etime=0.002890 nentries=1 text=",
    "Dec 30 23:10:14 ldap01 slapd[1842]: conn=4092 op=2 UNBIND",
)


def free_port() -> int:
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def sql_string(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def sql_identifier(value: str) -> str:
    if not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", value):
        raise ValueError(f"invalid ClickHouse identifier: {value!r}")
    return f"`{value}`"


def command_output(
    command: list[str], *, timeout: int = 60, verbose: bool = False,
) -> str:
    if verbose:
        print("+", " ".join(command), flush=True)
    result = subprocess.run(
        command,
        check=True,
        timeout=timeout,
        text=True,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
    )
    if verbose and result.stdout:
        print(result.stdout, end="", flush=True)
    return result.stdout


def clickhouse(
    args: list[str],
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    verbose: bool = False,
) -> str:
    command = [
        "clickhouse-client",
        "--host", host,
        "--port", str(port),
        "--user", user,
        "--password", password,
        *args,
    ]
    if verbose:
        displayed = command.copy()
        displayed[displayed.index("--password") + 1] = "<redacted>"
        print("+", " ".join(displayed), flush=True)
    return command_output(command, timeout=30, verbose=False)


def table_reference(database: str, table: str) -> str:
    return f"{sql_identifier(database)}.{sql_identifier(table)}"


def drop_tables(
    database: str,
    tables: dict[str, str],
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    verbose: bool = False,
) -> None:
    query = "\n".join(
        f"DROP TABLE IF EXISTS {table_reference(database, table)};"
        for table in tables.values()
    )
    clickhouse(
        ["--multiquery", "--query", query],
        host=host,
        port=port,
        user=user,
        password=password,
        verbose=verbose,
    )


def existing_tables(
    database: str,
    tables: dict[str, str],
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    verbose: bool = False,
) -> set[str]:
    names = ", ".join(sql_string(table) for table in tables.values())
    query = (
        "SELECT name FROM system.tables "
        f"WHERE database = {sql_string(database)} AND name IN ({names}) "
        "FORMAT TSV"
    )
    output = clickhouse(
        ["--query", query],
        host=host,
        port=port,
        user=user,
        password=password,
        verbose=verbose,
    )
    return {line.strip() for line in output.splitlines() if line.strip()}


def table_counts(
    database: str,
    tables: dict[str, str],
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    verbose: bool = False,
) -> dict[str, int]:
    selects = [
        f"SELECT {sql_string(name)}, count() FROM "
        f"{table_reference(database, table)}"
        for name, table in tables.items()
    ]
    output = clickhouse(
        ["--query", "\nUNION ALL\n".join(selects) + "\nFORMAT TSV"],
        host=host,
        port=port,
        user=user,
        password=password,
        verbose=verbose,
    )
    counts = {}
    for line in output.splitlines():
        name, count = line.split("\t")
        counts[name] = int(count)
    return counts


def assert_feature_row(
    database: str,
    table: str,
    *,
    host: str,
    port: int,
    user: str,
    password: str,
    verbose: bool = False,
) -> None:
    columns = (
        "message, roundtrip, replaced, prefix, truncated, json, compact, "
        "flattened, merged_source, found, part_count, parsed_number, "
        "parse_error, included, is_metric, is_array, is_nonempty"
    )
    query = (
        f"SELECT {columns} FROM {table_reference(database, table)} "
        "LIMIT 1 FORMAT TSV"
    )
    output = clickhouse(
        ["--query", query],
        host=host,
        port=port,
        user=user,
        password=password,
        verbose=verbose,
    )
    rows = [line for line in output.splitlines() if line]
    if len(rows) != 1:
        raise RuntimeError(
            f"expected one batch-feature row in {database}.{table}, "
            f"got {len(rows)}"
        )
    actual = rows[0].split("\t")
    expected = [
        "rapid_ingestor.traffic 1",
        "rapid_ingestor.traffic",
        "rapid_ingestor_traffic",
        "rapid",
        "rapid_in...",
        '{"empty":"","name":"rapid_ingestor.traffic","nested":{"value":1},'
        '"source":"test","value":1}',
        '["rapid_ingestor.traffic"]',
        '{"metric.name":"rapid_ingestor.traffic"}',
        "test",
        "14",
        "2",
        "42",
        "null",
        "1",
        "1",
        "1",
        "0",
    ]
    if actual != expected:
        raise RuntimeError(
            f"unexpected batch-feature row: expected={expected}, actual={actual}"
        )


def wait_for_tables(
    database: str,
    tables: dict[str, str],
    *,
    collector: subprocess.Popen[str],
    log_path: Path,
    host: str,
    port: int,
    user: str,
    password: str,
    timeout: int,
    verbose: bool = False,
) -> None:
    deadline = time.monotonic() + timeout
    expected_names = set(tables.values())
    while time.monotonic() < deadline:
        if collector.poll() is not None:
            raise RuntimeError(
                "collector exited while creating ClickHouse tables\n"
                + log_tail(log_path)
            )
        try:
            if existing_tables(
                database, tables, host=host, port=port, user=user,
                password=password, verbose=verbose,
            ) == expected_names:
                return
        except subprocess.CalledProcessError:
            pass
        time.sleep(0.2)
    raise RuntimeError(
        "collector did not create all expected ClickHouse tables\n"
        + log_tail(log_path)
    )


def wait_for_port(
    port: int,
    collector: subprocess.Popen[str],
    log_path: Path,
    timeout: int,
) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if collector.poll() is not None:
            raise RuntimeError(
                "collector exited during startup\n" + log_tail(log_path)
            )
        try:
            with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                return
        except OSError:
            time.sleep(0.1)
    raise RuntimeError(
        f"collector did not open OTLP port {port}\n" + log_tail(log_path)
    )


def log_tail(path: Path, lines: int = 80) -> str:
    if not path.exists():
        return "collector log is unavailable"
    content = path.read_text(errors="replace").splitlines()
    return "collector log:\n" + "\n".join(content[-lines:])


def write_runtime_config(
    template_path: Path,
    output_path: Path,
    *,
    listener_port: int,
    forward_listener_port: int,
    fluentbit_listener_port: int,
    table_prefix: str,
    clickhouse_host: str,
    clickhouse_port: int,
    clickhouse_database: str,
    clickhouse_user: str,
    clickhouse_password: str,
) -> tuple[dict, dict[str, str]]:
    config = json.loads(template_path.read_text())
    sources = config.get("sources")
    if not isinstance(sources, dict) or set(sources) != {
        "otlp_in", "forward_in", "fluentbit_in",
    }:
        raise ValueError(
            "transforms test configuration must have OTLP, Forward, and Fluent Bit sources"
        )
    try:
        sources["otlp_in"]["grpc"]["address"] = f"127.0.0.1:{listener_port}"
    except (KeyError, TypeError):
        raise ValueError("otlp_in must define grpc.address") from None
    try:
        sources["forward_in"]["tcp"]["address"] = (
            f"127.0.0.1:{forward_listener_port}"
        )
    except (KeyError, TypeError):
        raise ValueError("forward_in must define tcp.address") from None
    try:
        sources["fluentbit_in"]["tcp"]["address"] = (
            f"127.0.0.1:{fluentbit_listener_port}"
        )
    except (KeyError, TypeError):
        raise ValueError("fluentbit_in must define tcp.address") from None

    sinks = config.get("sinks")
    if not isinstance(sinks, dict) or set(sinks) != set(SINK_NAMES):
        raise ValueError(
            "transforms test configuration must define exactly these sinks: "
            + ", ".join(SINK_NAMES)
        )
    tables = {}
    for name in SINK_NAMES:
        sink = sinks[name]
        if not isinstance(sink, dict) or sink.get("type") != "clickhouse":
            raise ValueError(f"sinks.{name} must be a ClickHouse sink")
        table = f"{table_prefix}_{name}"
        table_key = "database_table" if "database_table" in sink else "table"
        sink[table_key] = table
        sink.update({
            "host": clickhouse_host,
            "port": clickhouse_port,
            "dbname": clickhouse_database,
            "username": clickhouse_user,
            "password": clickhouse_password,
        })
        tables[name] = table

    output_path.write_text(json.dumps(config, indent=2) + "\n")
    return config, tables


def run_generator(
    generator: Path,
    *,
    port: int,
    signal: str,
    severity: str | None,
    batches: int,
    timeout: int,
    verbose: bool,
    profile: str | None = None,
) -> None:
    command = [
        str(generator),
        "--host", "127.0.0.1",
        "--port", str(port),
        "--signal", signal,
        "--connections", "1",
        "--batches", str(batches),
    ]
    if severity is not None:
        command.extend(["--severity", severity])
    if profile is not None:
        command.extend(["--profile", profile])
    command.extend(SEASTAR_OPTIONS)
    try:
        output = command_output(command, timeout=timeout, verbose=verbose)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(
            f"{signal}/{severity or '-'} generator failed with exit code "
            f"{error.returncode}\n{error.stdout or ''}"
        ) from error
    matches = re.findall(r"final: batches=(\d+)", output)
    if not matches or int(matches[-1]) != batches:
        raise RuntimeError(
            f"{signal}/{severity or '-'} generator did not send {batches} batches\n"
            f"{output}"
        )


def run_forward_generator(
    generator: Path,
    *,
    port: int,
    batches: int,
    entries_per_batch: int,
    timeout: int,
    verbose: bool,
) -> None:
    command = [
        str(generator),
        "--host", "127.0.0.1",
        "--port", str(port),
        "--entries-per-batch", str(entries_per_batch),
        "--status-values", "error,ok",
        "--fields", "1",
        "--field-size", "4",
        "--connections", "1",
        "--batches", str(batches),
        *SEASTAR_OPTIONS,
    ]
    try:
        output = command_output(command, timeout=timeout, verbose=verbose)
    except subprocess.CalledProcessError as error:
        raise RuntimeError(
            f"forward generator failed with exit code {error.returncode}\n"
            f"{error.stdout or ''}"
        ) from error
    matches = re.findall(r"final: messages=(\d+) batches=(\d+)", output)
    if not matches:
        raise RuntimeError(
            f"forward generator produced no final statistics\n{output}"
        )
    messages, sent_batches = map(int, matches[-1])
    expected_messages = batches * entries_per_batch
    if sent_batches != batches or messages != expected_messages:
        raise RuntimeError(
            "forward generator did not send the expected load: "
            f"expected messages={expected_messages}, batches={batches}; "
            f"actual messages={messages}, batches={sent_batches}\n{output}"
        )


def write_fluent_bit_config(
    path: Path,
    input_path: Path,
    *,
    port: int,
    state_path: Path,
) -> None:
    path.write_text(
        "[SERVICE]\n"
        "    Flush        0.05\n"
        "    Log_Level    error\n"
        "\n"
        "[INPUT]\n"
        "    Name         tail\n"
        f"    path         {input_path}\n"
        "    tag          ldap.file\n"
        "    refresh_interval 1\n"
        f"    db           {state_path}\n"
        "\n"
        "[OUTPUT]\n"
        "    Name         forward\n"
        "    Match        *\n"
        "    Host         127.0.0.1\n"
        f"    Port         {port}\n"
        "    Require_ack_response False\n"
    )


def run_fluent_bit_parallel_with_otel(
    fluent_bit: Path,
    otel_generator: Path,
    *,
    otel_port: int,
    fluentbit_port: int,
    batches: int,
    timeout: int,
    directory: Path,
    verbose: bool,
) -> None:
    input_path = directory / "ldap.log"
    input_path.write_text("")
    config_path = directory / "fluent-bit.conf"
    write_fluent_bit_config(
        config_path,
        input_path,
        port=fluentbit_port,
        state_path=directory / "fluent-bit.db",
    )
    fluent_log = directory / "fluent-bit.log"
    fluent = subprocess.Popen(
        [str(fluent_bit), "-c", str(config_path)],
        stdout=fluent_log.open("w"),
        stderr=subprocess.STDOUT,
        text=True,
    )
    otel_command = [
        str(otel_generator),
        "--host", "127.0.0.1",
        "--port", str(otel_port),
        "--signal", "logs",
        "--severity", "DEBUG",
        "--profile", "ldap",
        "--connections", "1",
        "--batches", str(batches),
        *SEASTAR_OPTIONS,
    ]
    try:
        time.sleep(1)
        input_path.write_text("\n".join(LDAP_LOG_LINES) + "\n")
        if verbose:
            print("+", " ".join(otel_command), flush=True)
        otel = subprocess.Popen(
            otel_command,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        output, _ = otel.communicate(timeout=timeout)
        if otel.returncode != 0:
            raise RuntimeError(
                f"OTLP LDAP generator failed with exit code {otel.returncode}\n"
                f"{output}"
            )
        matches = re.findall(r"final: batches=(\d+)", output)
        if not matches or int(matches[-1]) != batches:
            raise RuntimeError(
                f"OTLP LDAP generator did not send {batches} batches\n{output}"
            )
        time.sleep(2)
        if fluent.poll() is None:
            fluent.terminate()
            fluent.wait(timeout=10)
        if fluent.returncode not in (0, None, -15):
            raise RuntimeError(
                f"Fluent Bit exited with code {fluent.returncode}\n"
                f"{fluent_log.read_text(errors='replace')}"
            )
    finally:
        if fluent.poll() is None:
            fluent.terminate()
            try:
                fluent.wait(timeout=10)
            except subprocess.TimeoutExpired:
                fluent.kill()
                fluent.wait()


def wait_for_expected_counts(
    database: str,
    tables: dict[str, str],
    expected: dict[str, int],
    *,
    collector: subprocess.Popen[str],
    log_path: Path,
    host: str,
    port: int,
    user: str,
    password: str,
    timeout: int,
    verbose: bool,
) -> dict[str, int]:
    deadline = time.monotonic() + timeout
    last = {}
    while time.monotonic() < deadline:
        if collector.poll() is not None:
            raise RuntimeError(
                "collector exited before expected rows arrived\n"
                + log_tail(log_path)
            )
        last = table_counts(
            database, tables, host=host, port=port, user=user,
            password=password, verbose=verbose,
        )
        if any(last.get(name, 0) > count for name, count in expected.items()):
            raise RuntimeError(
                f"ClickHouse row count exceeded expectation: expected={expected}, "
                f"actual={last}"
            )
        if last == expected:
            return last
        time.sleep(0.2)
    raise RuntimeError(
        f"ClickHouse rows did not drain: expected={expected}, actual={last}\n"
        + log_tail(log_path)
    )


def stop_collector(collector: subprocess.Popen[str] | None) -> None:
    if collector is None or collector.poll() is not None:
        return
    collector.terminate()
    try:
        collector.wait(timeout=10)
    except subprocess.TimeoutExpired:
        collector.kill()
        collector.wait()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Exercise the OTLP transforms pipeline with exact ClickHouse counts",
    )
    parser.add_argument("--config", type=Path, default=DEFAULT_CONFIG)
    parser.add_argument("--collector", type=Path, default=DEFAULT_COLLECTOR)
    parser.add_argument("--generator", type=Path, default=DEFAULT_GENERATOR)
    parser.add_argument(
        "--forward-generator", type=Path, default=DEFAULT_FORWARD_GENERATOR,
    )
    parser.add_argument(
        "--fluent-bit", type=Path, default=DEFAULT_FLUENT_BIT,
        help="Fluent Bit executable used for the parallel file-input case",
    )
    parser.add_argument(
        "--batches",
        type=int,
        default=10,
        help="batches sent in each test phase (default: 10)",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=0,
        help="OTLP listener port; 0 chooses a free local port",
    )
    parser.add_argument(
        "--forward-port",
        type=int,
        default=0,
        help="Forward listener port; 0 chooses a free local port",
    )
    parser.add_argument(
        "--fluent-bit-port",
        type=int,
        default=0,
        help="Fluent Bit Forward listener port; 0 chooses a free local port",
    )
    parser.add_argument(
        "--timeout",
        type=int,
        default=60,
        help="startup and ClickHouse drain timeout in seconds (default: 60)",
    )
    parser.add_argument(
        "--keep-tables",
        action="store_true",
        help="retain the uniquely named ClickHouse tables after the test",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="print commands and traffic-generator output",
    )
    parser.add_argument(
        "--interactive",
        action="store_true",
        help="if present, stops before counting the rows",
    )
    args = parser.parse_args()

    if args.batches <= 0:
        parser.error("--batches must be greater than zero")
    if args.port < 0 or args.port > 65535:
        parser.error("--port must be between 0 and 65535")
    if args.forward_port < 0 or args.forward_port > 65535:
        parser.error("--forward-port must be between 0 and 65535")
    if args.fluent_bit_port < 0 or args.fluent_bit_port > 65535:
        parser.error("--fluent-bit-port must be between 0 and 65535")
    if args.timeout <= 0:
        parser.error("--timeout must be greater than zero")
    for executable in (
        args.config, args.collector, args.generator, args.forward_generator,
    ):
        if not executable.exists():
            raise SystemExit(f"missing path: {executable}")
    if not args.fluent_bit.exists() and shutil.which(str(args.fluent_bit)) is None:
        raise SystemExit(f"missing executable: {args.fluent_bit}")
    if not shutil.which("clickhouse-client"):
        raise SystemExit("missing executable: clickhouse-client")

    clickhouse_host = os.environ.get("CLICKHOUSE_HOST", "127.0.0.1")
    clickhouse_port = int(os.environ.get("CLICKHOUSE_PORT", "9000"))
    clickhouse_database = os.environ.get("CLICKHOUSE_DATABASE", "events")
    clickhouse_user = os.environ.get("CLICKHOUSE_USER", "default")
    clickhouse_password = os.environ.get("CLICKHOUSE_PASSWORD", "default")
    listener_port = args.port or free_port()
    forward_listener_port = args.forward_port or free_port()
    fluentbit_listener_port = args.fluent_bit_port or free_port()
    if len({
        listener_port, forward_listener_port, fluentbit_listener_port,
    }) != 3:
        raise SystemExit(
            "OTLP, Forward, and Fluent Bit listener ports must be different"
        )
    table_prefix = (
        f"rapid_ingestor_transforms_{os.getpid()}_{uuid.uuid4().hex[:8]}"
    )

    # The packaged Fluent Bit snap cannot read configuration files under
    # /tmp, so keep this run directory under the repository home path.
    with tempfile.TemporaryDirectory(
        prefix=".rapid-ingestor-transforms-", dir=ROOT,
    ) as raw:
        directory = Path(raw)
        runtime_config = directory / "config.json"
        _, tables = write_runtime_config(
            args.config,
            runtime_config,
            listener_port=listener_port,
            forward_listener_port=forward_listener_port,
            fluentbit_listener_port=fluentbit_listener_port,
            table_prefix=table_prefix,
            clickhouse_host=clickhouse_host,
            clickhouse_port=clickhouse_port,
            clickhouse_database=clickhouse_database,
            clickhouse_user=clickhouse_user,
            clickhouse_password=clickhouse_password,
        )
        print(
            "ClickHouse tables: "
            + ", ".join(
                f"{name}={clickhouse_database}.{table}"
                for name, table in tables.items()
            ),
            flush=True,
        )
        drop_tables(
            clickhouse_database, tables, host=clickhouse_host,
            port=clickhouse_port, user=clickhouse_user,
            password=clickhouse_password, verbose=args.verbose,
        )
        collector = None
        log_path = directory / "collector.log"
        try:
            with log_path.open("w+") as log:
                collector = subprocess.Popen(
                    [
                        str(args.collector),
                        "--config", str(runtime_config),
                        *SEASTAR_OPTIONS,
                    ],
                    stdout=log,
                    stderr=subprocess.STDOUT,
                    text=True,
                    start_new_session=True,
                )
                wait_for_port(listener_port, collector, log_path, args.timeout)
                wait_for_port(
                    forward_listener_port, collector, log_path, args.timeout,
                )
                wait_for_port(
                    fluentbit_listener_port, collector, log_path, args.timeout,
                )
                wait_for_tables(
                    clickhouse_database,
                    tables,
                    collector=collector,
                    log_path=log_path,
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    timeout=args.timeout,
                    verbose=args.verbose,
                )

                phases = (
                    ("logs", "DEBUG"),
                    ("logs", "INFO"),
                    ("logs", "ERROR"),
                    ("logs", "FATAL"),
                    ("traces", "OK"),
                    ("traces", "ERROR"),
                    # The generator emits environment=test; the fixture's
                    # declarative metric filter accepts that test resource.
                    ("metrics", None),
                )
                for signal, severity in phases:
                    print(
                        f"sending {args.batches} {signal} batches"
                        + (f" ({severity})" if severity else ""),
                        flush=True,
                    )
                    run_generator(
                        args.generator,
                        port=listener_port,
                        signal=signal,
                        severity=severity,
                        batches=args.batches,
                        timeout=args.timeout,
                        verbose=args.verbose,
                    )
                print(
                    f"sending {args.batches} LDAP-profile OTLP batches in "
                    "parallel with Fluent Bit file forwarding",
                    flush=True,
                )
                run_fluent_bit_parallel_with_otel(
                    args.fluent_bit,
                    args.generator,
                    otel_port=listener_port,
                    fluentbit_port=fluentbit_listener_port,
                    batches=args.batches,
                    timeout=args.timeout,
                    directory=directory,
                    verbose=args.verbose,
                )
                forward_entries_per_batch = 2
                print(
                    f"sending {args.batches} Forward batches "
                    f"({forward_entries_per_batch} entries each)",
                    flush=True,
                )
                run_forward_generator(
                    args.forward_generator,
                    port=forward_listener_port,
                    batches=args.batches,
                    entries_per_batch=forward_entries_per_batch,
                    timeout=args.timeout,
                    verbose=args.verbose,
                )

                throttle = json.loads(args.config.read_text())["transforms"][
                    "limit_routine_logs"
                ]
                routine_limit = int(throttle["threshold"])
                routine_input_records = 2 * args.batches + 8 * args.batches
                expected = {
                    "error_logs": 2 * args.batches,
                    "routine_logs": min(routine_limit, routine_input_records),
                    "rejected_logs": 0,
                    # ERROR traces are excluded from sampling and OK traces
                    # hash to a non-selected bucket at rate 10.
                    "traces": args.batches,
                    # One metric record is emitted per generator batch.
                    "metrics": args.batches,
                    # The metrics fixture sends one transformed row to this
                    # feature sink for every metric batch.
                    "feature_metrics": args.batches,
                    # Forward batches alternate error,ok and contain two
                    # entries, so each route receives one row per batch.
                    "forward_ok": args.batches,
                    "forward_error": args.batches,
                    "ldap_logs": 8 * args.batches,
                    "fluentbit_ldap": 8,
                }
                print(f"expected rows: {expected}", flush=True)
                counts = wait_for_expected_counts(
                    clickhouse_database,
                    tables,
                    expected,
                    collector=collector,
                    log_path=log_path,
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    timeout=args.timeout,
                    verbose=args.verbose,
                )
                if args.interactive:
                    input("enter any key to continue>")
                else:
                    time.sleep(0.5)
                final_counts = table_counts(
                    clickhouse_database,
                    tables,
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    verbose=args.verbose,
                )
                if final_counts != counts or final_counts != expected:
                    raise RuntimeError(
                        f"ClickHouse row counts changed after drain: "
                        f"expected={expected}, actual={final_counts}"
                    )
                assert_feature_row(
                    clickhouse_database,
                    tables["feature_metrics"],
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    verbose=args.verbose,
                )
                print(f"actual rows: {final_counts}", flush=True)
        finally:
            stop_collector(collector)
            if args.keep_tables:
                print(
                    "retaining ClickHouse tables for inspection",
                    flush=True,
                )
            else:
                drop_tables(
                    clickhouse_database,
                    tables,
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    verbose=args.verbose,
                )
                remaining = existing_tables(
                    clickhouse_database,
                    tables,
                    host=clickhouse_host,
                    port=clickhouse_port,
                    user=clickhouse_user,
                    password=clickhouse_password,
                    verbose=args.verbose,
                )
                if remaining:
                    raise RuntimeError(
                        f"ClickHouse tables were not deleted: {sorted(remaining)}"
                    )
        print("transforms system test passed", flush=True)


if __name__ == "__main__":
    main()
