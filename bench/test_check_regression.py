#!/usr/bin/env python3
"""Unit tests for bench/check-regression.py."""

from __future__ import annotations

import importlib.util
import io
import json
import sys
import tempfile
import unittest
from contextlib import redirect_stderr, redirect_stdout
from pathlib import Path


def _load_check_regression():
    script_path = Path(__file__).resolve().parent / "check-regression.py"
    spec = importlib.util.spec_from_file_location("check_regression", script_path)
    assert spec is not None and spec.loader is not None
    module = importlib.util.module_from_spec(spec)
    sys.modules[spec.name] = module
    spec.loader.exec_module(module)
    return module


cr = _load_check_regression()


def _make_report(metrics: dict, sha: str = "abc1234", ts: str = "2026-12-21T00:00:00Z") -> dict:
    return {
        "schema_version": 1,
        "timestamp_utc": ts,
        "git_sha": sha,
        "git_ref": "main",
        "metrics": metrics,
    }


class TestParsing(unittest.TestCase):
    def test_parse_duration_us(self) -> None:
        self.assertAlmostEqual(cr.parse_duration_us("500ns"), 0.5)
        self.assertAlmostEqual(cr.parse_duration_us("0us"), 0.0)
        self.assertAlmostEqual(cr.parse_duration_us("450us"), 450.0)
        self.assertAlmostEqual(cr.parse_duration_us("120µs"), 120.0)
        self.assertAlmostEqual(cr.parse_duration_us("1.50ms"), 1500.0)
        self.assertAlmostEqual(cr.parse_duration_us("2s"), 2_000_000.0)
        with self.assertRaises(ValueError):
            cr.parse_duration_us("42min")

    def test_parse_ember_cli_benchmark_output_plain_and_ansi(self) -> None:
        sample = (
            "\n"
            "\x1b[1m=== ember benchmark ===\x1b[0m\n"
            "server:     127.0.0.1:6379\n"
            "\x1b[1mSET\x1b[0m: \x1b[32m4,719,379\x1b[0m rps    "
            "p50: 120us  p99: 480us  p99.9: 1.25ms  max: 3.40ms\n"
            "GET: 4,973,962 rps    p50: 105us  p99: 1.50ms  p99.9: 2.00ms  max: 5.00ms\n"
        )
        parsed = cr.parse_ember_cli_benchmark_output(sample)
        self.assertEqual(set(parsed.keys()), {"SET", "GET"})
        self.assertEqual(parsed["SET"]["ops_sec"], 4719379.0)
        self.assertAlmostEqual(parsed["SET"]["p50_us"], 120.0)
        self.assertAlmostEqual(parsed["SET"]["p99_us"], 480.0)
        self.assertEqual(parsed["GET"]["ops_sec"], 4973962.0)
        self.assertAlmostEqual(parsed["GET"]["p99_us"], 1500.0)

    def test_parse_criterion_estimates(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            # Benchmark with benchmark.json full_id
            b1 = root / "sorted_set" / "zscore" / "10k" / "new"
            b1.mkdir(parents=True)
            (b1 / "benchmark.json").write_text(
                json.dumps({"full_id": "sorted_set/zscore/10k"}),
                encoding="utf-8",
            )
            (b1 / "estimates.json").write_text(
                json.dumps(
                    {
                        "mean": {"point_estimate": 45.0},
                        "median": {
                            "point_estimate": 42.5,
                            "confidence_interval": {
                                "lower_bound": 41.0,
                                "upper_bound": 44.0,
                            },
                        },
                    }
                ),
                encoding="utf-8",
            )

            # Benchmark without benchmark.json (falls back to relative path)
            b2 = root / "keyspace_mixed_50_50" / "new"
            b2.mkdir(parents=True)
            (b2 / "estimates.json").write_text(
                json.dumps({"mean": {"point_estimate": 39.78}}),
                encoding="utf-8",
            )

            # Non-"new" directory (e.g. Criterion base/) must be ignored
            ignored = root / "sorted_set" / "zscore" / "10k" / "base"
            ignored.mkdir(parents=True)
            (ignored / "estimates.json").write_text(
                json.dumps({"median": {"point_estimate": 999.0}}),
                encoding="utf-8",
            )

            metrics = cr.parse_criterion_estimates(root)
            self.assertEqual(
                set(metrics.keys()),
                {"criterion/sorted_set/zscore/10k", "criterion/keyspace_mixed_50_50"},
            )
            zscore = metrics["criterion/sorted_set/zscore/10k"]
            self.assertAlmostEqual(zscore["value"], 42.5)
            self.assertEqual(zscore["unit"], "ns")
            self.assertEqual(zscore["direction"], "lower_is_better")
            self.assertAlmostEqual(zscore["ci_lower"], 41.0)
            self.assertAlmostEqual(zscore["ci_upper"], 44.0)

            mixed = metrics["criterion/keyspace_mixed_50_50"]
            self.assertAlmostEqual(mixed["value"], 39.78)

    def test_parse_bench_targets_from_metadata(self) -> None:
        metadata = {
            "packages": [
                {
                    "name": "emberkv-core",
                    "targets": [
                        {"name": "ember_core", "kind": ["lib"]},
                        {"name": "keyspace", "kind": ["bench"]},
                        {"name": "engine", "kind": ["bench"]},
                    ],
                },
                {
                    "name": "ember-protocol",
                    "targets": [
                        {"name": "ember-protocol", "kind": ["lib"]},
                        {"name": "protocol", "kind": ["bench"]},
                    ],
                },
                {
                    "name": "ember-server",
                    "targets": [
                        {"name": "ember-server", "kind": ["bin"]},
                    ],
                },
            ]
        }
        pairs = cr.parse_bench_targets_from_metadata(metadata, ["emberkv-core", "ember-protocol"])
        self.assertEqual(
            pairs,
            [
                ("emberkv-core", "engine"),
                ("emberkv-core", "keyspace"),
                ("ember-protocol", "protocol"),
            ],
        )


class TestComparisonMath(unittest.TestCase):
    def test_percentage_math_and_directions(self) -> None:
        base = _make_report(
            {
                "criterion/keyspace_get/64B": {
                    "value": 100.0,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                },
                "throughput/P16/GET/ops_sec": {
                    "value": 1_000_000.0,
                    "unit": "ops/s",
                    "direction": "higher_is_better",
                    "category": "throughput",
                },
                "throughput/P16/GET/p99_us": {
                    "value": 500.0,
                    "unit": "us",
                    "direction": "lower_is_better",
                    "category": "latency",
                },
            }
        )
        cand = _make_report(
            {
                # 10% faster (lower ns is better) -> improved
                "criterion/keyspace_get/64B": {
                    "value": 90.0,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                },
                # 10% higher throughput -> improved
                "throughput/P16/GET/ops_sec": {
                    "value": 1_100_000.0,
                    "unit": "ops/s",
                    "direction": "higher_is_better",
                    "category": "throughput",
                },
                # 10% higher latency -> within 15% threshold -> ok
                "throughput/P16/GET/p99_us": {
                    "value": 550.0,
                    "unit": "us",
                    "direction": "lower_is_better",
                    "category": "latency",
                },
                # Extra metric only in candidate should be reported, not crash
                "criterion/new_bench": {
                    "value": 12.0,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                },
            },
            sha="def5678",
        )

        res = cr.compare_reports(base, cand, max_regression_pct=15.0)
        self.assertTrue(res.passed)
        self.assertEqual(res.added_metrics, ["criterion/new_bench"])
        self.assertEqual(res.removed_metrics, [])

        by_name = {c.name: c for c in res.comparisons}
        self.assertAlmostEqual(by_name["criterion/keyspace_get/64B"].pct_change, -10.0)
        self.assertEqual(by_name["criterion/keyspace_get/64B"].status, "improved")

        self.assertAlmostEqual(by_name["throughput/P16/GET/ops_sec"].pct_change, 10.0)
        self.assertEqual(by_name["throughput/P16/GET/ops_sec"].status, "improved")

        self.assertAlmostEqual(by_name["throughput/P16/GET/p99_us"].pct_change, 10.0)
        self.assertEqual(by_name["throughput/P16/GET/p99_us"].status, "ok")

    def test_detects_criterion_and_throughput_regressions(self) -> None:
        base = _make_report(
            {
                "criterion/sorted_set/zadd/10k": {
                    "value": 200.0,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                },
                "throughput/P1/SET/ops_sec": {
                    "value": 800_000.0,
                    "unit": "ops/s",
                    "direction": "higher_is_better",
                    "category": "throughput",
                },
            }
        )
        cand = _make_report(
            {
                # +25% slower (> 15%)
                "criterion/sorted_set/zadd/10k": {
                    "value": 250.0,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                },
                # -20% ops/s (> 15% regression)
                "throughput/P1/SET/ops_sec": {
                    "value": 640_000.0,
                    "unit": "ops/s",
                    "direction": "higher_is_better",
                    "category": "throughput",
                },
            }
        )

        res = cr.compare_reports(base, cand, max_regression_pct=15.0)
        self.assertFalse(res.passed)
        self.assertEqual(len(res.regressions), 2)
        names = {r.name for r in res.regressions}
        self.assertEqual(
            names,
            {"criterion/sorted_set/zadd/10k", "throughput/P1/SET/ops_sec"},
        )

    def test_min_criterion_delta_filters_subnanosecond_noise(self) -> None:
        base = _make_report(
            {
                "criterion/memory_entry_size/64B_string": {
                    "value": 0.90,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                }
            }
        )
        cand = _make_report(
            {
                # +22% relative change, but only +0.20 ns absolute delta
                "criterion/memory_entry_size/64B_string": {
                    "value": 1.10,
                    "unit": "ns",
                    "direction": "lower_is_better",
                    "category": "criterion",
                }
            }
        )
        strict = cr.compare_reports(base, cand, max_regression_pct=15.0, min_criterion_delta_ns=0.0)
        self.assertFalse(strict.passed)

        filtered = cr.compare_reports(base, cand, max_regression_pct=15.0, min_criterion_delta_ns=2.0)
        self.assertTrue(filtered.passed)

    def test_zero_baseline_handled_without_division_error(self) -> None:
        base = _make_report(
            {
                "throughput/P16/GET/p99_us": {
                    "value": 0.0,
                    "unit": "us",
                    "direction": "lower_is_better",
                    "category": "latency",
                }
            }
        )
        same = _make_report(
            {
                "throughput/P16/GET/p99_us": {
                    "value": 0.0,
                    "unit": "us",
                    "direction": "lower_is_better",
                    "category": "latency",
                }
            }
        )
        res = cr.compare_reports(base, same, max_regression_pct=15.0)
        self.assertTrue(res.passed)
        self.assertEqual(res.comparisons[0].pct_change, 0.0)

    def test_no_shared_metrics_raises(self) -> None:
        base = _make_report({"a": {"value": 1.0, "unit": "ns"}})
        cand = _make_report({"b": {"value": 1.0, "unit": "ns"}})
        with self.assertRaises(ValueError):
            cr.compare_reports(base, cand)


class TestCliAndMarkdown(unittest.TestCase):
    def test_cli_pass_and_regression_exit_codes_and_markdown(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            root = Path(tmp)
            base_path = root / "base.json"
            ok_path = root / "ok.json"
            bad_path = root / "bad.json"
            md_ok = root / "ok.md"
            md_bad = root / "bad.md"

            base_report = _make_report(
                {
                    "criterion/keyspace_get/64B": {
                        "value": 12.0,
                        "unit": "ns",
                        "direction": "lower_is_better",
                        "category": "criterion",
                    },
                    "throughput/P16/SET/ops_sec": {
                        "value": 4_000_000.0,
                        "unit": "ops/s",
                        "direction": "higher_is_better",
                        "category": "throughput",
                    },
                },
                sha="1111111",
            )
            ok_report = _make_report(
                {
                    "criterion/keyspace_get/64B": {
                        "value": 12.5,
                        "unit": "ns",
                        "direction": "lower_is_better",
                        "category": "criterion",
                    },
                    "throughput/P16/SET/ops_sec": {
                        "value": 4_100_000.0,
                        "unit": "ops/s",
                        "direction": "higher_is_better",
                        "category": "throughput",
                    },
                },
                sha="2222222",
            )
            bad_report = _make_report(
                {
                    "criterion/keyspace_get/64B": {
                        "value": 16.0,
                        "unit": "ns",
                        "direction": "lower_is_better",
                        "category": "criterion",
                    },
                    "throughput/P16/SET/ops_sec": {
                        "value": 3_000_000.0,
                        "unit": "ops/s",
                        "direction": "higher_is_better",
                        "category": "throughput",
                    },
                },
                sha="3333333",
            )

            cr.save_report(base_report, base_path)
            cr.save_report(ok_report, ok_path)
            cr.save_report(bad_report, bad_path)

            stdout_buf = io.StringIO()
            with redirect_stdout(stdout_buf):
                rc_ok = cr.main(
                    [
                        "--compare",
                        str(base_path),
                        str(ok_path),
                        "--max-regression-pct",
                        "15",
                        "--markdown-out",
                        str(md_ok),
                    ]
                )
            self.assertEqual(rc_ok, 0)
            md_ok_text = md_ok.read_text(encoding="utf-8")
            self.assertIn("## Benchmark Regression Report", md_ok_text)
            self.assertIn("**Result:** PASS", md_ok_text)
            self.assertIn("| `throughput/P16/SET/ops_sec` |", md_ok_text)
            self.assertIn("4,000,000 ops/s", md_ok_text)
            self.assertNotIn("**REGRESSION**", md_ok_text)

            stdout_buf = io.StringIO()
            with redirect_stdout(stdout_buf):
                rc_bad = cr.main(
                    [
                        "--compare",
                        str(base_path),
                        str(bad_path),
                        "--max-regression-pct",
                        "15",
                        "--markdown-out",
                        str(md_bad),
                    ]
                )
            self.assertEqual(rc_bad, 1)
            md_bad_text = md_bad.read_text(encoding="utf-8")
            self.assertIn("**Result:** FAIL (2 regression(s))", md_bad_text)
            self.assertIn("### Regressions", md_bad_text)
            self.assertIn("**REGRESSION**", md_bad_text)
            self.assertIn("+33.3%", md_bad_text)
            self.assertIn("-25.0%", md_bad_text)

    def test_cli_missing_file_exits_2(self) -> None:
        err_buf = io.StringIO()
        with redirect_stderr(err_buf):
            rc = cr.main(["--compare", "/nonexistent/a.json", "/nonexistent/b.json"])
        self.assertEqual(rc, 2)
        self.assertIn("error:", err_buf.getvalue())

    def test_cli_rejects_nan_inf_and_invalid_numeric_args(self) -> None:
        invalid_invocations = [
            ["--compare", "a.json", "b.json", "--max-regression-pct", "nan"],
            ["--compare", "a.json", "b.json", "--max-regression-pct", "inf"],
            ["--compare", "a.json", "b.json", "--max-regression-pct", "-1"],
            ["--compare", "a.json", "b.json", "--p99-max-regression-pct", "nan"],
            ["--compare", "a.json", "b.json", "--p99-max-regression-pct", "-5"],
            ["--compare", "a.json", "b.json", "--min-criterion-delta-ns", "nan"],
            ["--compare", "a.json", "b.json", "--min-criterion-delta-ns", "-0.1"],
            ["--compare", "a.json", "b.json", "--min-latency-delta-us", "inf"],
            ["--compare", "a.json", "b.json", "--min-latency-delta-us", "-1"],
            ["--compare", "a.json", "b.json", "--rounds", "0"],
            ["--compare", "a.json", "b.json", "--clients", "0"],
            ["--compare", "a.json", "b.json", "--requests-p1", "0"],
            ["--compare", "a.json", "b.json", "--requests-p16", "-10"],
            ["--compare", "a.json", "b.json", "--criterion-sample-size", "0"],
            ["--compare", "a.json", "b.json", "--criterion-warm-up-secs", "nan"],
            ["--compare", "a.json", "b.json", "--criterion-warm-up-secs", "0"],
            ["--compare", "a.json", "b.json", "--criterion-measurement-secs", "-1"],
            ["--compare", "a.json", "b.json", "--shards", "0"],
            ["--compare", "a.json", "b.json", "--port", "-1"],
            ["--compare", "a.json", "b.json", "--data-size", "-1"],
        ]
        for argv in invalid_invocations:
            with self.subTest(argv=argv):
                err_buf = io.StringIO()
                with redirect_stderr(err_buf):
                    rc = cr.main(argv)
                self.assertEqual(rc, 2)
                self.assertIn("error:", err_buf.getvalue())

    def test_format_value_handles_negative_values(self) -> None:
        self.assertEqual(cr.format_value(-1_500.0, "ns"), "-1.50 us")
        self.assertEqual(cr.format_value(-2_500_000.0, "ns"), "-2.50 ms")
        self.assertEqual(cr.format_value(-1_500.0, "us"), "-1.50 ms")

    def test_managed_server_preserves_startup_exception_and_cause(self) -> None:
        with tempfile.TemporaryDirectory() as tmp:
            fake_server = Path(tmp) / "fake-server"
            fake_server.write_text("#!/bin/sh\necho 'bind failed' >&2\nexit 42\n", encoding="utf-8")
            fake_server.chmod(0o755)
            err_buf = io.StringIO()
            with redirect_stderr(err_buf):
                with self.assertRaises(RuntimeError) as ctx:
                    with cr._managed_server(
                        fake_server,
                        listen_port=19999,
                        shards=None,
                        repo_root=Path(tmp),
                        env={"PATH": "/usr/bin:/bin"},
                    ):
                        pass
            self.assertIn("exited prematurely with code 42", str(ctx.exception))
            self.assertIn("bind failed", str(ctx.exception))
            self.assertIsInstance(ctx.exception.__cause__, RuntimeError)


if __name__ == "__main__":
    unittest.main()
