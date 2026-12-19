#!/usr/bin/env python3
"""Run reproducible analytical checks and emit comparable release evidence."""

from __future__ import annotations

import argparse
import base64
import json
import os
import re
import subprocess
import sys
import xml.etree.ElementTree as ET
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SUITES = {
    "reference": (
        "tests/core/test_core_semantics.py::test_core_equals_oracle",
        "tests/core/test_analytical_contract.py::test_margin_and_parent_shares_are_recomputed_at_each_level",
        "tests/core/test_analytical_contract.py::test_reference_comparison_rejects_rounding_of_exact_results",
    ),
    "cross_engine": (
        "tests/core/test_ts_emitter_conformance.py::test_emitted_sql_equals_oracle",
        "tests/core/test_ts_emitter_conformance.py::test_emitted_sql_conforms_to_every_vector",
        "tests/core/test_cross_backend.py::test_every_backend_equals_the_oracle",
        "tests/core/test_cross_backend.py::test_every_backend_conforms_to_the_vectors",
        "tests/core/test_analytical_contract.py::test_emitter_parent_denominator_survives_a_page_without_its_parent",
        "tests/core/test_analytical_contract.py::test_rank_population_can_be_filtered_before_or_after_ranking",
        "tests/core/test_client_core_parity.py::test_client_mode_equals_server_mode",
        "tests/core/test_client_core_parity.py::test_client_transport_serves_data_from_the_core",
        "tests/core/test_client_core_parity.py::test_unsafe_wasm_integer_cannot_fall_back_to_lossy_memory",
    ),
    "measure_contract": (
        "tests/core/test_measure_contract.py::test_local_measure_contract",
        "tests/core/test_measure_contract.py::test_emitted_measure_contract",
        "tests/core/test_measure_contract.py::test_local_fixed_point_measures_keep_low_digits",
        "tests/core/test_measure_contract.py::test_emitted_fixed_point_measures_keep_low_digits",
    ),
    "viewport_cache": (
        "tests/core/test_concurrent_reads.py",
        "tests/core/test_analytical_contract.py::test_analytical_values_survive_viewport_cache_expansion_and_record_order",
        "tests/core/test_pagination.py::test_pages_concatenate_to_the_unpaged_tree",
        "tests/core/test_pagination.py::test_snapshot_mode_binds_the_snapshot_not_the_revision",
    ),
    "live_history": (
        "tests/core/test_live_parity.py",
        "tests/test_streaming_diff_correctness.py::test_tier_b_revision_race_no_double_apply",
        "tests/test_streaming_diff_correctness.py::test_bootstrap_race_revision_100_101_102",
        "tests/test_streaming_diff_correctness.py::test_upsert_moves_row_across_hierarchy_group_and_pivot_column",
        "tests/test_streaming_diff_correctness.py::test_crash_recovery_server_epoch_discontinuity",
        "tests/test_streaming_diff_correctness.py::test_frozen_historical_export_vs_pause_live_and_expiry",
        "tests/test_streaming_diff_correctness.py::test_baseline_post_formula_margin_pp_pnl_explain_and_admission",
    ),
    "export": (
        "tests/test_flagship_download_oracle.py",
        "tests/core/test_client_core_parity.py::test_client_export_calculates_parent_shares_before_slicing",
        "tests/test_export_qualification_runtime.py::test_runtime_xlsx_preserves_values_beyond_excel_numeric_precision",
        "tests/test_runtime_export_job_runner.py::test_real_pivot_xlsx_export_job_pages_all_rows_with_group_headers",
    ),
}
ORACLE_SUITE = (
    # Timings require a dedicated benchmark host. Keep the correctness
    # gate strict about every selected test, including unexpected skips.
    "-m", "not performance",
    "tests/core/test_oracle_database.py",
    "tests/core/test_measure_contract.py::test_oracle_measure_contract",
    "tests/core/test_measure_contract.py::test_oracle_fixed_point_measures_keep_low_digits",
    "tests/core/test_oracle19_sql.py",
)
GENERATED = {"reference", "cross_engine"}
TEST_TARGET = 10_000


def summarize(path: Path, exit_code: int) -> dict[str, int | bool]:
    totals = {key: 0 for key in ("passed", "failed", "skipped", "generated", "capability_refusals")}
    if not path.is_file():
        return {**totals, "ok": False}
    report = ET.parse(path).getroot()
    for case in report.iter("testcase"):
        if case.find("skipped") is not None:
            totals["skipped"] += 1
        elif case.find("failure") is not None or case.find("error") is not None:
            totals["failed"] += 1
        else:
            totals["passed"] += 1
            if case.find("./properties/property[@name='capability_refusal']") is not None:
                totals["capability_refusals"] += 1
    for item in report.iter("property"):
        if item.get("name", "").startswith("hypothesis-statistics-"):
            decoded = base64.b64decode(item.get("value", "")).decode()
            generated = decoded.partition("during generate phase")[2].split("\n  - during ", 1)[0]
            match = re.search(r"(\d+) passing,", generated)
            totals["generated"] += int(match[1]) if match else 0
    return {**totals, "ok": exit_code == 0 and totals["passed"] > 0 and not (
        totals["failed"] or totals["skipped"]
    )}


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", choices=("smoke", "release"), default="smoke")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--oracle", action="store_true", help="Require live Oracle using PIVOT_TEST_ORACLE_URI")
    opts = parser.parse_args()
    if opts.oracle and not os.environ.get("PIVOT_TEST_ORACLE_URI"):
        parser.error("--oracle requires PIVOT_TEST_ORACLE_URI")
    target = TEST_TARGET if opts.profile == "release" else 1
    output = opts.output_dir.resolve()
    output.mkdir(parents=True, exist_ok=True)
    results = {}
    suites = {**SUITES, "oracle": ORACLE_SUITE} if opts.oracle else SUITES
    for name, targets in suites.items():
        xml_path = output / f"{name}.xml"
        xml_path.unlink(missing_ok=True)
        scale = "30" if opts.profile == "release" and name in GENERATED else "0.15"
        env = {**os.environ, "PIVOT_PROPERTY_SCALE": scale}
        run = subprocess.run(
            [sys.executable, "-m", "pytest", "-q", "--hypothesis-seed=20261201", "-o", "junit_family=xunit1",
             "--junitxml", str(xml_path), *targets],
            cwd=ROOT, env=env, check=False,
        )
        results[name] = summarize(xml_path, run.returncode)
    generated = sum(results[name]["generated"] for name in GENERATED)
    commit = subprocess.check_output(["git", "rev-parse", "HEAD"], cwd=ROOT, text=True).strip()
    dirty = bool(subprocess.check_output(["git", "status", "--porcelain", "--untracked-files=no"],
                                         cwd=ROOT, text=True).strip())
    ok = (generated >= target and all(results[name]["generated"] > 0 for name in GENERATED)
          and all(row["ok"] for row in results.values()))
    report = {"commit": commit, "working_tree_dirty": dirty, "profile": opts.profile, "oracle_required": opts.oracle,
              "passed": ok, "generated": generated, "generated_target": target, "suites": results}
    (output / "correctness.json").write_text(json.dumps(report, indent=2) + "\n", encoding="utf-8")
    revision = f"{commit} with local changes" if dirty else commit
    lines = ["# Analytical correctness results", "", f"Revision `{revision}` using the {opts.profile} profile.",
             "", (f"Result **{'PASS' if ok else 'FAIL'}** with {generated:,} generated reference and cross-engine "
                  f"examples against a target of {target:,}."), "",
             "Live Oracle is required." if opts.oracle else "This run omits live Oracle.", "",
             "| Suite | Passed | Failed | Skipped | Generated | Capability refusals within passes |",
             "|---|---:|---:|---:|---:|---:|"]
    lines.extend(f"| {name} | {row['passed']} | {row['failed']} | {row['skipped']} | {row['generated']} | "
                 f"{row['capability_refusals']} |"
                 for name, row in results.items())
    (output / "correctness.md").write_text("\n".join(lines) + "\n", encoding="utf-8")
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
