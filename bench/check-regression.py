#!/usr/bin/env python3
"""
Benchmark regression harness for ember.

Captures reproducible baselines from Criterion microbenchmarks and/or the
built-in `ember-cli benchmark` throughput runner (P=1 and P=16 SET/GET against
a freshly launched local `ember-server`), and compares candidate reports
against a baseline with Markdown summaries suitable for $GITHUB_STEP_SUMMARY.

Stdlib-only (no third-party pip packages required).

Examples:
    python3 bench/check-regression.py --save-baseline /tmp/base.json
    python3 bench/check-regression.py --compare /tmp/base.json /tmp/head.json \
        --max-regression-pct 15 --markdown-out /tmp/summary.md
    python3 bench/check-regression.py --run-and-compare /tmp/base.json \
        --max-regression-pct 15
"""

from __future__ import annotations

import argparse
from collections.abc import Iterator
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass, field
import datetime as dt
import json
import math
import os
from pathlib import Path
import platform
import re
import socket
import statistics
import subprocess
import sys
import tempfile
import time
from typing import Any

SCHEMA_VERSION = 1
IMPROVEMENT_THRESHOLD_PCT = 5.0

DEFAULT_CRITERION_PACKAGES = ("emberkv-core", "ember-protocol")

ANSI_RE = re.compile(r"\x1b\[[0-9;]*m")

_DUR_NUM = r"[0-9]+(?:\.[0-9]+)?"
_DUR_UNITS = r"ns|us|µs|ms|s"
_DUR_TOKEN = rf"{_DUR_NUM}(?:{_DUR_UNITS})"

# Matches lines emitted by `ember-cli benchmark`:
#   SET: 4,719,379 rps    p50: 120us  p99: 1.50ms  p99.9: 2.10ms  max: 4.00ms
CLI_BENCH_LINE_RE = re.compile(
    r"^(?P<label>[A-Z0-9/_-]+):\s+"
    r"(?P<ops>[0-9,]+(?:\.[0-9]+)?)\s+rps\s+"
    rf"p50:\s+(?P<p50>{_DUR_TOKEN})\s+"
    rf"p99:\s+(?P<p99>{_DUR_TOKEN})"
    rf"(?:\s+p99\.9:\s+(?P<p999>{_DUR_TOKEN}))?"
    rf"(?:\s+max:\s+(?P<max>{_DUR_TOKEN}))?"
)

DURATION_RE = re.compile(rf"^(?P<num>{_DUR_NUM})(?P<unit>{_DUR_UNITS})$")

_DURATION_TO_US: dict[str, float] = {
    "ns": 1e-3,
    "us": 1.0,
    "µs": 1.0,
    "ms": 1e3,
    "s": 1e6,
}

CATEGORY_SORT_ORDER = {
    "throughput": 0,
    "latency": 1,
    "criterion": 2,
}


@dataclass(frozen=True)
class MetricComparison:
    name: str
    category: str
    unit: str
    direction: str
    baseline: float
    candidate: float
    pct_change: float | None
    regression_pct: float
    threshold_pct: float
    status: str  # "ok", "improved", "REGRESSION"


@dataclass
class ComparisonResult:
    baseline_meta: dict[str, Any]
    candidate_meta: dict[str, Any]
    max_regression_pct: float
    p99_max_regression_pct: float
    min_criterion_delta_ns: float
    min_latency_delta_us: float
    comparisons: list[MetricComparison] = field(default_factory=list)
    added_metrics: list[str] = field(default_factory=list)
    removed_metrics: list[str] = field(default_factory=list)

    @property
    def regressions(self) -> list[MetricComparison]:
        return [c for c in self.comparisons if c.status == "REGRESSION"]

    @property
    def improvements(self) -> list[MetricComparison]:
        return [c for c in self.comparisons if c.status == "improved"]

    @property
    def passed(self) -> bool:
        return len(self.regressions) == 0


def default_repo_root() -> Path:
    return Path(__file__).resolve().parent.parent


def strip_ansi(text: str) -> str:
    return ANSI_RE.sub("", text)


def parse_duration_us(raw: str) -> float:
    """Converts a human-readable duration token (e.g. '450us', '1.50ms') to microseconds."""
    match = DURATION_RE.match(raw.strip())
    if not match:
        raise ValueError(f"invalid duration token: {raw!r}")
    return float(match.group("num")) * _DURATION_TO_US[match.group("unit")]


def parse_ember_cli_benchmark_output(output: str) -> dict[str, dict[str, float]]:
    """
    Parses stdout from `ember-cli benchmark`.

    Returns a mapping `{label: {"ops_sec": float, "p50_us": float, "p99_us": float}}`.
    """
    results: dict[str, dict[str, float]] = {}
    for raw_line in output.splitlines():
        match = CLI_BENCH_LINE_RE.match(strip_ansi(raw_line).strip())
        if not match:
            continue
        entry: dict[str, float] = {
            "ops_sec": float(match.group("ops").replace(",", "")),
            "p50_us": parse_duration_us(match.group("p50")),
            "p99_us": parse_duration_us(match.group("p99")),
        }
        if match.group("p999"):
            entry["p999_us"] = parse_duration_us(match.group("p999"))
        if match.group("max"):
            entry["max_us"] = parse_duration_us(match.group("max"))
        results[match.group("label")] = entry
    return results


def _resolve_criterion_bench_id(estimates_path: Path, criterion_dir: Path) -> str:
    bench_meta_path = estimates_path.parent / "benchmark.json"
    if bench_meta_path.is_file():
        try:
            meta = json.loads(bench_meta_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            meta = None
        if isinstance(meta, dict):
            full_id = meta.get("full_id")
            if isinstance(full_id, str) and full_id.strip():
                return full_id.strip()
    return estimates_path.parent.parent.relative_to(criterion_dir).as_posix()


def parse_criterion_estimates(criterion_dir: Path) -> dict[str, dict[str, Any]]:
    """
    Walks `<criterion_dir>/**/new/estimates.json` and extracts point estimates in ns.

    Prefers Criterion's `median.point_estimate` (noise-resistant to outlier spikes)
    with fallback to `mean.point_estimate`. Uses `benchmark.json`'s `full_id` when
    available so group/function/parameter names match Criterion's canonical IDs.
    """
    if not criterion_dir.exists():
        return {}

    metrics: dict[str, dict[str, Any]] = {}
    for estimates_path in sorted(criterion_dir.rglob("estimates.json")):
        if estimates_path.parent.name != "new":
            continue
        try:
            data = json.loads(estimates_path.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError) as exc:
            raise ValueError(f"failed to read {estimates_path}: {exc}") from exc

        stat_block = data.get("median") or data.get("mean")
        if not isinstance(stat_block, dict) or "point_estimate" not in stat_block:
            continue

        bench_id = _resolve_criterion_bench_id(estimates_path, criterion_dir)
        metric: dict[str, Any] = {
            "value": float(stat_block["point_estimate"]),
            "unit": "ns",
            "direction": "lower_is_better",
            "category": "criterion",
        }
        ci = stat_block.get("confidence_interval")
        if isinstance(ci, dict):
            if "lower_bound" in ci:
                metric["ci_lower"] = float(ci["lower_bound"])
            if "upper_bound" in ci:
                metric["ci_upper"] = float(ci["upper_bound"])

        metrics[f"criterion/{bench_id}"] = metric

    return metrics


def git_metadata(repo_root: Path) -> tuple[str, str]:
    """Returns `(short_sha, ref_name)` for `repo_root`, or `('unknown', 'unknown')`."""

    def _run(args: list[str]) -> str:
        try:
            out = subprocess.check_output(
                ["git", *args],
                cwd=repo_root,
                stderr=subprocess.DEVNULL,
                text=True,
                timeout=5,
            ).strip()
            return out or "unknown"
        except (OSError, subprocess.SubprocessError):
            return "unknown"

    return (
        _run(["rev-parse", "--short=12", "HEAD"]),
        _run(["rev-parse", "--abbrev-ref", "HEAD"]),
    )


def pick_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def server_supports_no_grpc(server_bin: Path) -> bool:
    try:
        proc = subprocess.run(
            [str(server_bin), "--help"],
            capture_output=True,
            text=True,
            timeout=10,
            check=False,
        )
        return "--no-grpc" in (proc.stdout + proc.stderr)
    except (OSError, subprocess.SubprocessError):
        return False


def wait_for_resp_ping(
    host: str,
    port: int,
    proc: subprocess.Popen[Any],
    timeout_secs: float = 15.0,
) -> None:
    """Polls `host:port` with a raw RESP PING until `+PONG` arrives or timeout expires."""
    deadline = time.monotonic() + timeout_secs
    last_err: Exception | None = None
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"ember-server exited prematurely with code {proc.returncode}")
        try:
            with socket.create_connection((host, port), timeout=0.5) as sock:
                sock.settimeout(0.5)
                sock.sendall(b"*1\r\n$4\r\nPING\r\n")
                if b"PONG" in sock.recv(64):
                    return
        except OSError as exc:
            last_err = exc
        time.sleep(0.1)
    raise RuntimeError(
        f"ember-server did not answer PING on {host}:{port} within {timeout_secs:.1f}s "
        f"(last error: {last_err})"
    )


def ensure_release_binaries(
    repo_root: Path,
    server_bin: Path,
    cli_bin: Path,
    target_dir: Path | None,
    allow_build: bool,
    custom_binaries: bool = False,
) -> None:
    if not allow_build or custom_binaries:
        if server_bin.is_file() and cli_bin.is_file():
            return
        missing = [str(p) for p in (server_bin, cli_bin) if not p.is_file()]
        raise RuntimeError(
            f"missing release binaries ({', '.join(missing)}); "
            "run `cargo build --release -p ember-server -p emberkv-cli` or omit --no-build"
        )
    env = os.environ.copy()
    if target_dir is not None:
        env["CARGO_TARGET_DIR"] = str(target_dir)
    cmd = ["cargo", "build", "--release", "-p", "ember-server", "-p", "emberkv-cli"]
    print(f"Building release binaries: {' '.join(cmd)}", file=sys.stderr)
    subprocess.run(cmd, cwd=repo_root, env=env, check=True)
    if not server_bin.is_file() or not cli_bin.is_file():
        raise RuntimeError(
            f"release binaries still missing after build: server={server_bin}, cli={cli_bin}"
        )


def parse_bench_targets_from_metadata(
    metadata: dict[str, Any],
    packages: list[str],
) -> list[tuple[str, str]]:
    """Extracts `(package_name, bench_target_name)` pairs for `[[bench]]` targets."""
    wanted = set(packages)
    by_pkg: dict[str, list[str]] = {}
    for pkg in metadata.get("packages", []):
        name = pkg.get("name")
        if name not in wanted:
            continue
        by_pkg[name] = sorted(
            str(t["name"])
            for t in pkg.get("targets", [])
            if "bench" in t.get("kind", []) and t.get("name")
        )

    return [
        (pkg, bench_name)
        for pkg in packages
        for bench_name in by_pkg.get(pkg, [])
    ]


def discover_bench_targets(repo_root: Path, packages: list[str]) -> list[tuple[str, str]]:
    """Uses `cargo metadata` to find explicit `[[bench]]` targets for `packages`."""
    raw = subprocess.check_output(
        ["cargo", "metadata", "--no-deps", "--format-version", "1"],
        cwd=repo_root,
        text=True,
    )
    return parse_bench_targets_from_metadata(json.loads(raw), packages)


def run_criterion_suite(
    repo_root: Path,
    target_dir: Path | None,
    packages: list[str],
    criterion_dir: Path | None,
    criterion_filter: str | None,
    sample_size: int,
    warm_up_secs: float,
    measurement_secs: float,
) -> dict[str, dict[str, Any]]:
    """Runs `cargo bench` into a clean Criterion directory and returns parsed metrics."""
    bench_targets = discover_bench_targets(repo_root, packages)
    if not bench_targets:
        raise RuntimeError(
            f"no [[bench]] targets found for packages: {', '.join(packages)}"
        )

    with ExitStack() as stack:
        if criterion_dir is None:
            active_dir = Path(
                stack.enter_context(tempfile.TemporaryDirectory(prefix="ember-criterion-"))
            )
        else:
            active_dir = criterion_dir
            if active_dir.exists() and any(active_dir.rglob("estimates.json")):
                print(
                    f"warning: reusing non-empty --criterion-dir {active_dir}; "
                    "stale estimates.json files from previous runs may be included",
                    file=sys.stderr,
                )
            active_dir.mkdir(parents=True, exist_ok=True)

        env = os.environ.copy()
        env["CRITERION_HOME"] = str(active_dir)
        env["NO_COLOR"] = "1"
        if target_dir is not None:
            env["CARGO_TARGET_DIR"] = str(target_dir)

        for pkg, bench_name in bench_targets:
            cmd = [
                "cargo", "bench", "-p", pkg, "--bench", bench_name, "--",
                "--noplot", "--color", "never",
                "--sample-size", str(sample_size),
                "--warm-up-time", f"{warm_up_secs:g}",
                "--measurement-time", f"{measurement_secs:g}",
            ]
            if criterion_filter:
                cmd.append(criterion_filter)
            print(f"Running Criterion benchmarks: {' '.join(cmd)}", file=sys.stderr)
            subprocess.run(cmd, cwd=repo_root, env=env, check=True)

        return parse_criterion_estimates(active_dir)


@contextmanager
def _managed_server(
    server_bin: Path,
    listen_port: int,
    shards: int | None,
    repo_root: Path,
    env: dict[str, str],
) -> Iterator[None]:
    """Starts a local `ember-server`, waits for RESP PING, and terminates it on exit."""
    server_cmd = [str(server_bin), "--host", "127.0.0.1", "--port", str(listen_port)]
    if shards is not None:
        server_cmd.extend(["--shards", str(shards)])
    if server_supports_no_grpc(server_bin):
        server_cmd.append("--no-grpc")

    log_file = tempfile.NamedTemporaryFile(
        mode="w+", prefix="ember-bench-server-", suffix=".log", delete=False
    )
    log_path = Path(log_file.name)
    proc: subprocess.Popen[Any] | None = None
    try:
        print(f"Starting ember-server: {' '.join(server_cmd)}", file=sys.stderr)
        proc = subprocess.Popen(
            server_cmd,
            stdout=log_file,
            stderr=subprocess.STDOUT,
            cwd=repo_root,
            env=env,
        )
        try:
            wait_for_resp_ping("127.0.0.1", listen_port, proc)
        except RuntimeError as exc:
            log_file.flush()
            tail = log_path.read_text(encoding="utf-8", errors="replace")[-2000:]
            raise RuntimeError(
                f"ember-server startup failed: {exc}\nServer log:\n{tail}"
            ) from exc
        yield
    finally:
        if proc is not None and proc.poll() is None:
            proc.terminate()
            try:
                proc.wait(timeout=5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
        log_file.close()
        log_path.unlink(missing_ok=True)


def _run_cli_benchmark(
    cli_bin: Path,
    listen_port: int,
    clients: int,
    data_size: int,
    pipeline: int,
    requests: int,
    repo_root: Path,
    env: dict[str, str],
) -> dict[str, dict[str, float]]:
    cli_cmd = [
        str(cli_bin),
        "-H", "127.0.0.1", "-p", str(listen_port),
        "benchmark",
        "-n", str(requests), "-c", str(clients),
        "-P", str(pipeline), "-d", str(data_size),
        "-t", "set,get", "-q",
    ]
    completed = subprocess.run(
        cli_cmd,
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    parsed = parse_ember_cli_benchmark_output(completed.stdout)
    if not parsed:
        raise RuntimeError(
            f"failed to parse ember-cli benchmark output:\n{completed.stdout}\n{completed.stderr}"
        )
    return parsed


def run_throughput_suite(
    repo_root: Path,
    target_dir: Path | None,
    server_bin: Path,
    cli_bin: Path,
    allow_build: bool,
    custom_binaries: bool,
    port: int,
    shards: int | None,
    clients: int,
    data_size: int,
    requests_p1: int,
    requests_p16: int,
    rounds: int,
) -> dict[str, dict[str, Any]]:
    """
    Launches a local `ember-server`, runs warmup + `rounds` rounds of P=1 and P=16
    SET/GET via `ember-cli benchmark`, and returns median ops/sec and p99 latency.
    """
    ensure_release_binaries(
        repo_root, server_bin, cli_bin, target_dir, allow_build, custom_binaries=custom_binaries
    )

    listen_port = port if port > 0 else pick_free_port()
    env = os.environ.copy()
    env["NO_COLOR"] = "1"

    with _managed_server(server_bin, listen_port, shards, repo_root, env):
        # Short warmup so allocator arenas and TCP buffers reach steady state.
        warmup_reqs = min(10_000, max(1_000, requests_p16 // 10))
        print(
            f"Warming up ember-server ({warmup_reqs} reqs, P=16, c={clients})...",
            file=sys.stderr,
        )
        _run_cli_benchmark(
            cli_bin, listen_port, clients, data_size, 16, warmup_reqs, repo_root, env
        )

        samples_ops: dict[tuple[int, str], list[float]] = {}
        samples_p99: dict[tuple[int, str], list[float]] = {}

        workloads = [(1, requests_p1), (16, requests_p16)]
        for round_idx in range(1, rounds + 1):
            for pipeline, reqs in workloads:
                print(
                    f"Throughput round {round_idx}/{rounds}: P={pipeline}, n={reqs}, c={clients}",
                    file=sys.stderr,
                )
                parsed = _run_cli_benchmark(
                    cli_bin, listen_port, clients, data_size, pipeline, reqs, repo_root, env
                )
                for label, stats in parsed.items():
                    key = (pipeline, label)
                    samples_ops.setdefault(key, []).append(stats["ops_sec"])
                    samples_p99.setdefault(key, []).append(stats["p99_us"])

    metrics: dict[str, dict[str, Any]] = {}
    for (pipeline, label), ops_values in sorted(samples_ops.items()):
        metrics[f"throughput/P{pipeline}/{label}/ops_sec"] = {
            "value": float(statistics.median(ops_values)),
            "unit": "ops/s",
            "direction": "higher_is_better",
            "category": "throughput",
            "samples": ops_values,
        }
        p99_values = samples_p99[(pipeline, label)]
        metrics[f"throughput/P{pipeline}/{label}/p99_us"] = {
            "value": float(statistics.median(p99_values)),
            "unit": "us",
            "direction": "lower_is_better",
            "category": "latency",
            "samples": p99_values,
        }
    return metrics


def collect_report(args: argparse.Namespace) -> dict[str, Any]:
    repo_root = Path(args.repo_root).resolve()
    raw_target = args.target_dir or os.environ.get("CARGO_TARGET_DIR")
    target_dir = Path(raw_target).resolve() if raw_target else None

    effective_target = target_dir or (repo_root / "target")
    server_bin = Path(args.server_bin).resolve() if args.server_bin else (
        effective_target / "release" / "ember-server"
    )
    cli_bin = Path(args.cli_bin).resolve() if args.cli_bin else (
        effective_target / "release" / "ember-cli"
    )

    metrics: dict[str, dict[str, Any]] = {}
    if args.suite in ("all", "criterion"):
        if args.parse_criterion_only:
            crit_dir = (
                Path(args.criterion_dir).resolve()
                if args.criterion_dir
                else (effective_target / "criterion")
            )
            metrics.update(parse_criterion_estimates(crit_dir))
        else:
            crit_dir = Path(args.criterion_dir).resolve() if args.criterion_dir else None
            metrics.update(
                run_criterion_suite(
                    repo_root=repo_root,
                    target_dir=target_dir,
                    packages=args.criterion_packages,
                    criterion_dir=crit_dir,
                    criterion_filter=args.criterion_filter,
                    sample_size=args.criterion_sample_size,
                    warm_up_secs=args.criterion_warm_up_secs,
                    measurement_secs=args.criterion_measurement_secs,
                )
            )

    if args.suite in ("all", "throughput"):
        metrics.update(
            run_throughput_suite(
                repo_root=repo_root,
                target_dir=target_dir,
                server_bin=server_bin,
                cli_bin=cli_bin,
                allow_build=not args.no_build,
                custom_binaries=bool(args.server_bin or args.cli_bin),
                port=args.port,
                shards=args.shards,
                clients=args.clients,
                data_size=args.data_size,
                requests_p1=args.requests_p1,
                requests_p16=args.requests_p16,
                rounds=args.rounds,
            )
        )

    if not metrics:
        raise RuntimeError("benchmark suite produced zero metrics")

    sha, ref = git_metadata(repo_root)
    return {
        "schema_version": SCHEMA_VERSION,
        "timestamp_utc": dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
        "git_sha": sha,
        "git_ref": ref,
        "host": {
            "system": platform.system(),
            "machine": platform.machine(),
            "cpu_count": os.cpu_count() or 0,
        },
        "config": {
            "suite": args.suite,
            "rounds": args.rounds,
            "clients": args.clients,
            "requests_p1": args.requests_p1,
            "requests_p16": args.requests_p16,
            "data_size": args.data_size,
            "criterion_sample_size": args.criterion_sample_size,
            "criterion_warm_up_secs": args.criterion_warm_up_secs,
            "criterion_measurement_secs": args.criterion_measurement_secs,
        },
        "metrics": metrics,
    }


def load_report(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        raise ValueError(f"failed to load report {path}: {exc}") from exc
    if not isinstance(data, dict) or not isinstance(data.get("metrics"), dict):
        raise ValueError(f"invalid report schema in {path}: expected top-level 'metrics' object")
    return data


def save_report(report: dict[str, Any], path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")


def infer_direction(name: str, entry: dict[str, Any]) -> str:
    direction = entry.get("direction")
    if direction in ("lower_is_better", "higher_is_better"):
        return str(direction)
    unit = str(entry.get("unit", ""))
    if unit == "ops/s" or name.endswith("/ops_sec"):
        return "higher_is_better"
    return "lower_is_better"


def infer_category(name: str, entry: dict[str, Any]) -> str:
    category = entry.get("category")
    if isinstance(category, str) and category:
        return category
    if name.startswith("criterion/"):
        return "criterion"
    if name.endswith("/p99_us") or name.endswith("/p99_ms"):
        return "latency"
    if name.startswith("throughput/"):
        return "throughput"
    return "other"


def _compute_metric_delta(
    base_val: float, cand_val: float, direction: str
) -> tuple[float | None, float]:
    """Returns `(pct_change, regression_pct)` where positive `regression_pct` is worse."""
    if base_val == 0.0:
        if cand_val == 0.0:
            return 0.0, 0.0
        sign = 1.0 if direction == "lower_is_better" else -1.0
        return None, (math.inf if cand_val > 0.0 else -math.inf) * sign
    pct_change = ((cand_val - base_val) / base_val) * 100.0
    regression_pct = pct_change if direction == "lower_is_better" else -pct_change
    return pct_change, regression_pct


def _extract_report_meta(report: dict[str, Any]) -> dict[str, Any]:
    return {
        "git_sha": report.get("git_sha", "unknown"),
        "git_ref": report.get("git_ref", "unknown"),
        "timestamp_utc": report.get("timestamp_utc", "unknown"),
    }


def _require_non_negative_finite(name: str, value: float) -> None:
    if not math.isfinite(value) or value < 0:
        raise ValueError(f"{name} must be a finite non-negative number, got {value!r}")


def compare_reports(
    baseline: dict[str, Any],
    candidate: dict[str, Any],
    max_regression_pct: float = 15.0,
    p99_max_regression_pct: float | None = None,
    min_criterion_delta_ns: float = 0.0,
    min_latency_delta_us: float = 0.0,
) -> ComparisonResult:
    """Compares every metric present in both `baseline` and `candidate`."""
    _require_non_negative_finite("max_regression_pct", max_regression_pct)
    if p99_max_regression_pct is not None:
        _require_non_negative_finite("p99_max_regression_pct", p99_max_regression_pct)
    _require_non_negative_finite("min_criterion_delta_ns", min_criterion_delta_ns)
    _require_non_negative_finite("min_latency_delta_us", min_latency_delta_us)

    base_metrics: dict[str, Any] = baseline.get("metrics", {})
    cand_metrics: dict[str, Any] = candidate.get("metrics", {})

    base_keys = set(base_metrics)
    cand_keys = set(cand_metrics)
    shared_keys = sorted(base_keys & cand_keys)
    added_keys = sorted(cand_keys - base_keys)
    removed_keys = sorted(base_keys - cand_keys)

    if not shared_keys:
        raise ValueError("no shared metrics between baseline and candidate reports")

    effective_p99_threshold = (
        max_regression_pct if p99_max_regression_pct is None else p99_max_regression_pct
    )

    comparisons: list[MetricComparison] = []
    for name in shared_keys:
        base_entry = base_metrics[name]
        cand_entry = cand_metrics[name]
        base_val = float(base_entry["value"])
        cand_val = float(cand_entry["value"])
        unit = str(cand_entry.get("unit") or base_entry.get("unit") or "")
        direction = infer_direction(name, base_entry)
        category = infer_category(name, base_entry)

        pct_change, regression_pct = _compute_metric_delta(base_val, cand_val, direction)
        threshold = effective_p99_threshold if category == "latency" else max_regression_pct
        abs_delta = abs(cand_val - base_val)
        min_delta = 0.0
        if category == "criterion" and unit == "ns":
            min_delta = min_criterion_delta_ns
        elif category == "latency" and unit == "us":
            min_delta = min_latency_delta_us

        if regression_pct > threshold and abs_delta >= min_delta:
            status = "REGRESSION"
        elif regression_pct <= -IMPROVEMENT_THRESHOLD_PCT and abs_delta >= min_delta:
            status = "improved"
        else:
            status = "ok"

        comparisons.append(
            MetricComparison(
                name=name,
                category=category,
                unit=unit,
                direction=direction,
                baseline=base_val,
                candidate=cand_val,
                pct_change=pct_change,
                regression_pct=regression_pct,
                threshold_pct=threshold,
                status=status,
            )
        )

    comparisons.sort(key=lambda c: (CATEGORY_SORT_ORDER.get(c.category, 99), c.name))

    return ComparisonResult(
        baseline_meta=_extract_report_meta(baseline),
        candidate_meta=_extract_report_meta(candidate),
        max_regression_pct=max_regression_pct,
        p99_max_regression_pct=effective_p99_threshold,
        min_criterion_delta_ns=min_criterion_delta_ns,
        min_latency_delta_us=min_latency_delta_us,
        comparisons=comparisons,
        added_metrics=added_keys,
        removed_metrics=removed_keys,
    )


def format_value(value: float, unit: str) -> str:
    abs_val = abs(value)
    if unit == "ops/s":
        return f"{round(value):,} ops/s"
    if unit == "ns":
        if abs_val >= 1_000_000.0:
            return f"{value / 1_000_000.0:.2f} ms"
        if abs_val >= 1_000.0:
            return f"{value / 1_000.0:.2f} us"
        return f"{value:.2f} ns"
    if unit == "us":
        if abs_val >= 1_000.0:
            return f"{value / 1_000.0:.2f} ms"
        if value.is_integer():
            return f"{int(value)} us"
        return f"{value:.1f} us"
    return f"{value:.2f} {unit}" if unit else f"{value:.2f}"


def format_pct_change(pct_change: float | None) -> str:
    if pct_change is None or math.isinf(pct_change) or math.isnan(pct_change):
        return "N/A"
    if abs(pct_change) < 0.05:
        return "0.0%"
    return f"{pct_change:+.1f}%"


def _format_metric_list(label: str, names: list[str], limit: int = 10) -> str:
    suffix = " ..." if len(names) > limit else ""
    joined = ", ".join(f"`{m}`" for m in names[:limit])
    return f"_{label} ({len(names)}, not gated):_ {joined}{suffix}"


def render_markdown(result: ComparisonResult) -> str:
    regressions = result.regressions
    improvements = result.improvements
    unchanged_count = len(result.comparisons) - len(regressions) - len(improvements)
    verdict = "PASS" if result.passed else f"FAIL ({len(regressions)} regression(s))"

    threshold_desc = f"{result.max_regression_pct:g}%"
    if result.p99_max_regression_pct != result.max_regression_pct:
        threshold_desc += f" (p99: {result.p99_max_regression_pct:g}%)"

    lines = [
        "## Benchmark Regression Report",
        "",
        f"- **Result:** {verdict}",
        f"- **Threshold:** max {threshold_desc} regression",
        (
            f"- **Baseline:** `{result.baseline_meta['git_sha']}` "
            f"(`{result.baseline_meta['timestamp_utc']}`)"
        ),
        (
            f"- **Candidate:** `{result.candidate_meta['git_sha']}` "
            f"(`{result.candidate_meta['timestamp_utc']}`)"
        ),
        (
            f"- **Shared metrics:** {len(result.comparisons)} "
            f"(improved: {len(improvements)}, ok: {unchanged_count}, "
            f"regressed: {len(regressions)})"
        ),
        "",
    ]

    if regressions:
        lines.extend(["### Regressions", ""])
        for item in regressions:
            lines.append(
                f"- `{item.name}`: {format_value(item.baseline, item.unit)} -> "
                f"{format_value(item.candidate, item.unit)} "
                f"({format_pct_change(item.pct_change)}, limit {item.threshold_pct:g}%)"
            )
        lines.append("")

    lines.extend(
        [
            "| Metric | Baseline | Candidate | Change | Status |",
            "| --- | ---: | ---: | ---: | --- |",
        ]
    )

    for item in result.comparisons:
        status_cell = "**REGRESSION**" if item.status == "REGRESSION" else item.status
        lines.append(
            f"| `{item.name}` | {format_value(item.baseline, item.unit)} | "
            f"{format_value(item.candidate, item.unit)} | "
            f"{format_pct_change(item.pct_change)} | {status_cell} |"
        )

    if result.added_metrics or result.removed_metrics:
        lines.append("")
        if result.added_metrics:
            lines.append(_format_metric_list("New metrics in candidate", result.added_metrics))
        if result.removed_metrics:
            lines.append(_format_metric_list("Missing metrics from baseline", result.removed_metrics))

    lines.append("")
    return "\n".join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Save and compare ember benchmark baselines for regression detection.",
    )
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument(
        "--save-baseline", metavar="OUT_JSON",
        help="Run the benchmark suite and save structured JSON metrics to OUT_JSON.",
    )
    mode.add_argument(
        "--compare", nargs=2, metavar=("BASELINE_JSON", "CANDIDATE_JSON"),
        help="Compare two saved benchmark JSON files and exit non-zero on regression.",
    )
    mode.add_argument(
        "--run-and-compare", metavar="BASELINE_JSON",
        help="Run the benchmark suite and immediately compare against BASELINE_JSON.",
    )

    cmp_group = parser.add_argument_group("comparison and output")
    cmp_group.add_argument(
        "--suite", choices=("all", "criterion", "throughput"), default="all",
        help="Which benchmark suite(s) to run (default: all).",
    )
    cmp_group.add_argument(
        "--max-regression-pct", type=float, default=15.0,
        help="Maximum allowed regression percentage before failing (default: 15).",
    )
    cmp_group.add_argument(
        "--p99-max-regression-pct", type=float,
        help="Optional separate max regression percentage for p99 latency metrics.",
    )
    cmp_group.add_argument(
        "--min-criterion-delta-ns", type=float, default=0.0,
        help="Ignore Criterion regressions whose absolute delta is below this many ns (default: 0).",
    )
    cmp_group.add_argument(
        "--min-latency-delta-us", type=float, default=0.0,
        help="Ignore p99 latency regressions whose absolute delta is below this many us (default: 0).",
    )
    cmp_group.add_argument(
        "--markdown-out", metavar="PATH",
        help="Write the Markdown comparison summary to PATH (e.g. $GITHUB_STEP_SUMMARY).",
    )
    cmp_group.add_argument(
        "--candidate-out", metavar="PATH",
        help="With --run-and-compare, also persist the candidate JSON report to PATH.",
    )

    paths_group = parser.add_argument_group("paths and build")
    paths_group.add_argument(
        "--repo-root", default=str(default_repo_root()),
        help="Path to the ember repository checkout (default: parent of bench/).",
    )
    paths_group.add_argument(
        "--target-dir",
        help="Cargo target directory override (default: $CARGO_TARGET_DIR or <repo>/target).",
    )
    paths_group.add_argument("--server-bin", help="Path to ember-server release binary.")
    paths_group.add_argument("--cli-bin", help="Path to ember-cli release binary.")
    paths_group.add_argument(
        "--no-build", action="store_true",
        help="Do not automatically build release binaries if missing.",
    )

    crit_group = parser.add_argument_group("criterion")
    crit_group.add_argument(
        "--criterion-packages", nargs="+", default=list(DEFAULT_CRITERION_PACKAGES),
        help="Cargo packages to run Criterion benchmarks for (default: emberkv-core ember-protocol).",
    )
    crit_group.add_argument(
        "--criterion-dir",
        help=(
            "Directory for Criterion output (default: fresh temporary directory per run; "
            "reusing an existing directory without --parse-criterion-only may include stale files)."
        ),
    )
    crit_group.add_argument(
        "--parse-criterion-only", action="store_true",
        help="Parse existing estimates.json under --criterion-dir (or target/criterion) without running cargo bench.",
    )
    crit_group.add_argument("--criterion-filter", help="Optional regex filter forwarded to Criterion.")
    crit_group.add_argument(
        "--criterion-sample-size", type=int, default=50,
        help="Criterion --sample-size (default: 50).",
    )
    crit_group.add_argument(
        "--criterion-warm-up-secs", type=float, default=1.0,
        help="Criterion --warm-up-time in seconds (default: 1.0).",
    )
    crit_group.add_argument(
        "--criterion-measurement-secs", type=float, default=2.0,
        help="Criterion --measurement-time in seconds (default: 2.0).",
    )

    tp_group = parser.add_argument_group("throughput")
    tp_group.add_argument(
        "--port", type=int, default=0,
        help="TCP port for local ember-server (0 picks a free ephemeral port; default: 0).",
    )
    tp_group.add_argument("--shards", type=int, help="Optional --shards count passed to ember-server.")
    tp_group.add_argument(
        "--clients", type=int, default=16,
        help="Concurrent clients for ember-cli benchmark (default: 16).",
    )
    tp_group.add_argument(
        "--data-size", type=int, default=64,
        help="Payload size in bytes for ember-cli benchmark (default: 64).",
    )
    tp_group.add_argument(
        "--requests-p1", type=int, default=50_000,
        help="Requests per round for P=1 benchmark (default: 50000).",
    )
    tp_group.add_argument(
        "--requests-p16", type=int, default=200_000,
        help="Requests per round for P=16 benchmark (default: 200000).",
    )
    tp_group.add_argument(
        "--rounds", type=int, default=3,
        help="Rounds per workload; median ops/sec and p99 are recorded (default: 3).",
    )

    return parser


def _validate_args(args: argparse.Namespace) -> None:
    non_negative_floats = [
        ("--max-regression-pct", args.max_regression_pct),
        ("--min-criterion-delta-ns", args.min_criterion_delta_ns),
        ("--min-latency-delta-us", args.min_latency_delta_us),
    ]
    if args.p99_max_regression_pct is not None:
        non_negative_floats.append(("--p99-max-regression-pct", args.p99_max_regression_pct))
    for flag, val in non_negative_floats:
        _require_non_negative_finite(flag, val)

    for flag, val in (
        ("--criterion-warm-up-secs", args.criterion_warm_up_secs),
        ("--criterion-measurement-secs", args.criterion_measurement_secs),
    ):
        if not math.isfinite(val) or val <= 0:
            raise ValueError(f"{flag} must be a finite positive number, got {val!r}")

    positive_ints = [
        ("--rounds", args.rounds),
        ("--clients", args.clients),
        ("--requests-p1", args.requests_p1),
        ("--requests-p16", args.requests_p16),
        ("--criterion-sample-size", args.criterion_sample_size),
    ]
    if args.shards is not None:
        positive_ints.append(("--shards", args.shards))
    for flag, val in positive_ints:
        if val < 1:
            raise ValueError(f"{flag} must be >= 1, got {val}")

    if args.port < 0:
        raise ValueError(f"--port must be >= 0, got {args.port}")
    if args.data_size < 0:
        raise ValueError(f"--data-size must be >= 0, got {args.data_size}")


def main(argv: list[str] | None = None) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)

    try:
        _validate_args(args)
        if args.save_baseline:
            report = collect_report(args)
            out_path = Path(args.save_baseline)
            save_report(report, out_path)
            print(
                f"Saved baseline with {len(report['metrics'])} metric(s) to {out_path}",
                file=sys.stderr,
            )
            return 0

        if args.compare:
            baseline = load_report(Path(args.compare[0]))
            candidate = load_report(Path(args.compare[1]))
        else:
            baseline = load_report(Path(args.run_and_compare))
            candidate = collect_report(args)
            if args.candidate_out:
                save_report(candidate, Path(args.candidate_out))

        result = compare_reports(
            baseline=baseline,
            candidate=candidate,
            max_regression_pct=args.max_regression_pct,
            p99_max_regression_pct=args.p99_max_regression_pct,
            min_criterion_delta_ns=args.min_criterion_delta_ns,
            min_latency_delta_us=args.min_latency_delta_us,
        )
    except (ValueError, RuntimeError, subprocess.SubprocessError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 2

    markdown = render_markdown(result)
    print(markdown, end="")

    if args.markdown_out:
        md_path = Path(args.markdown_out)
        md_path.parent.mkdir(parents=True, exist_ok=True)
        md_path.write_text(markdown, encoding="utf-8")

    return 0 if result.passed else 1


if __name__ == "__main__":
    sys.exit(main())
