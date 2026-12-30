#!/usr/bin/env python3
"""Run the repository's unit and end-to-end test suites in sequence."""

from __future__ import annotations

import argparse
import subprocess
import sys
from pathlib import Path


ROOT = Path(__file__).resolve().parent
TESTS = ROOT / "tests"
BUILD = ROOT / "build"


def run_step(name: str, command: list[str], *, keep_going: bool) -> bool:
    print(f"\n=== {name} ===", flush=True)
    print("+", " ".join(command), flush=True)
    result = subprocess.run(command, cwd=ROOT)
    if result.returncode == 0:
        print(f"=== {name}: passed ===", flush=True)
        return True
    print(
        f"=== {name}: failed (exit {result.returncode}) ===",
        flush=True,
    )
    if not keep_going:
        raise SystemExit(result.returncode)
    return False


def main() -> int:
    parser = argparse.ArgumentParser(
        description=(
            "Run CTest, OTLP integration, the TLS/backpressure system test, "
            "and the transforms/Forward system test."
        ),
    )
    parser.add_argument(
        "--skip-ctest",
        action="store_true",
        help="skip the CTest suite",
    )
    parser.add_argument(
        "--skip-build",
        action="store_true",
        help="skip building the collector, generators, and CTest targets",
    )
    parser.add_argument(
        "--skip-otel-integration",
        action="store_true",
        help="skip tests/otel_integration_test.py",
    )
    parser.add_argument(
        "--skip-system",
        action="store_true",
        help="skip tests/system_test.py",
    )
    parser.add_argument(
        "--skip-transforms",
        action="store_true",
        help="skip tests/transforms_system_test.py",
    )
    parser.add_argument(
        "--keep-going",
        action="store_true",
        help="run remaining suites after a suite fails",
    )
    parser.add_argument(
        "--verbose",
        action="store_true",
        help="pass verbose output to the Python integration tests",
    )
    parser.add_argument(
        "--records",
        type=int,
        help="Forward records for tests/system_test.py",
    )
    parser.add_argument(
        "--duration",
        type=int,
        help="duration for tests/system_test.py instead of a finite record load",
    )
    parser.add_argument(
        "--clickhouse-reconnect",
        action="store_true",
        help="enable the ClickHouse reconnect case in tests/system_test.py",
    )
    parser.add_argument(
        "--clickhouse-buffer-test",
        action="store_true",
        help="enable the ClickHouse memory-buffer outage case",
    )
    parser.add_argument(
        "--clickhouse-disk-spill-test",
        action="store_true",
        help="enable the ClickHouse persistent-spill outage case",
    )
    parser.add_argument(
        "--clickhouse-outage-seconds",
        type=int,
        help="ClickHouse outage duration for the reconnect case",
    )
    parser.add_argument(
        "--clickhouse-service",
        help="systemd service name for ClickHouse outage cases",
    )
    parser.add_argument(
        "--wait-until-expected",
        action="store_true",
        help="stop system-test draining as soon as expected rows arrive",
    )
    parser.add_argument(
        "--print-prometheus",
        action="store_true",
        help="print Prometheus output from tests/system_test.py",
    )
    parser.add_argument(
        "--keep-clickhouse-tables",
        action="store_true",
        help="retain system-test ClickHouse tables",
    )
    parser.add_argument(
        "--transforms-batches",
        type=int,
        default=10,
        help="batches for tests/transforms_system_test.py (default: 10)",
    )
    parser.add_argument(
        "--transforms-timeout",
        type=int,
        default=90,
        help="timeout for tests/transforms_system_test.py (default: 90)",
    )
    parser.add_argument(
        "--system-arg",
        action="append",
        default=[],
        metavar="ARG",
        help=(
            "append one raw argument to tests/system_test.py; repeat it for "
            "multiple arguments"
        ),
    )
    parser.add_argument(
        "--transforms-arg",
        action="append",
        default=[],
        metavar="ARG",
        help=(
            "append one raw argument to tests/transforms_system_test.py; "
            "repeat it for multiple arguments"
        ),
    )
    args = parser.parse_args()

    if args.records is not None and args.duration is not None:
        parser.error("--records and --duration are mutually exclusive")
    if args.transforms_batches <= 0:
        parser.error("--transforms-batches must be greater than zero")
    if args.transforms_timeout <= 0:
        parser.error("--transforms-timeout must be greater than zero")

    results: list[tuple[str, bool]] = []
    if not args.skip_build:
        results.append((
            "Build test binaries",
            run_step(
                "Build test binaries",
                [
                    "cmake", "--build", str(BUILD), "--parallel",
                ],
                keep_going=args.keep_going,
            ),
        ))
        results.append((
            "Build Forward generator",
            run_step(
                "Build Forward generator",
                ["cmake", "--build", str(ROOT / "forward_traffic_gen"),
                 "--parallel"],
                keep_going=args.keep_going,
            ),
        ))
        results.append((
            "Build OTLP generator",
            run_step(
                "Build OTLP generator",
                ["cmake", "--build", str(ROOT / "otel_traffic_gen"),
                 "--parallel"],
                keep_going=args.keep_going,
            ),
        ))
    if not args.skip_ctest:
        results.append((
            "CTest",
            run_step(
                "CTest",
                ["ctest", "--test-dir", str(BUILD), "--output-on-failure"],
                keep_going=args.keep_going,
            ),
        ))

    if not args.skip_otel_integration:
        command = [sys.executable, str(TESTS / "otel_integration_test.py")]
        results.append((
            "OTLP integration test",
            run_step(
                "OTLP integration test", command,
                keep_going=args.keep_going,
            ),
        ))

    if not args.skip_system:
        command = [sys.executable, str(TESTS / "system_test.py")]
        if args.verbose:
            command.append("--verbose")
        if args.records is not None:
            command.extend(["--records", str(args.records)])
        if args.duration is not None:
            command.extend(["--duration", str(args.duration)])
        for option in (
            "clickhouse_reconnect",
            "clickhouse_buffer_test",
            "clickhouse_disk_spill_test",
            "wait_until_expected",
            "print_prometheus",
            "keep_clickhouse_tables",
        ):
            if getattr(args, option):
                command.append("--" + option.replace("_", "-"))
        if args.clickhouse_outage_seconds is not None:
            command.extend([
                "--clickhouse-outage-seconds",
                str(args.clickhouse_outage_seconds),
            ])
        if args.clickhouse_service is not None:
            command.extend(["--clickhouse-service", args.clickhouse_service])
        command.extend(args.system_arg)
        results.append((
            "TLS/backpressure system test",
            run_step(
                "TLS/backpressure system test",
                command,
                keep_going=args.keep_going,
            ),
        ))

    if not args.skip_transforms:
        command = [
            sys.executable,
            str(TESTS / "transforms_system_test.py"),
            "--batches", str(args.transforms_batches),
            "--timeout", str(args.transforms_timeout),
        ]
        if args.verbose:
            command.append("--verbose")
        command.extend(args.transforms_arg)
        results.append((
            "Transforms and Forward system test",
            run_step(
                "Transforms and Forward system test",
                command,
                keep_going=args.keep_going,
            ),
        ))

    failed = [name for name, passed in results if not passed]
    if failed:
        print(
            "\nTest run failed: " + ", ".join(failed),
            file=sys.stderr,
            flush=True,
        )
        return 1
    print("\nAll selected tests passed.", flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
