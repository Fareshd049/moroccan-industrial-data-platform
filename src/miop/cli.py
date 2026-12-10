"""Command-line entry point: ``python -m miop <command>`` or ``miop <command>``."""

from __future__ import annotations

import argparse
import json
import sys

from miop.common.config import get_settings
from miop.common.logging import get_logger


def _cmd_generate(args: argparse.Namespace) -> int:
    from miop.generators.settings import GeneratorConfig
    from miop.generators.writer import generate_all

    cfg = (
        GeneratorConfig.small(seed=args.seed or 7)
        if args.small
        else GeneratorConfig(**({"seed": args.seed} if args.seed else {}))
    )
    manifest = generate_all(cfg, get_settings().lake.root)
    print(json.dumps(manifest["row_counts"], indent=2))
    return 0


def _cmd_validate_sources(_: argparse.Namespace) -> int:
    from miop.generators.validate import summarise

    report = summarise(get_settings().lake.root)
    width = max(len(c["check"]) for c in report["checks"])
    print(f"{'CHECK':<{width}}  {'FOUND':>8}  {'INJECTED':>8}  STATUS")
    for c in report["checks"]:
        print(f"{c['check']:<{width}}  {c['violations']:>8}  {c['expected']:>8}  {c['status']}")
    print("\nALL CHECKS PASSED" if report["passed"] else "\nSOME CHECKS FAILED")
    return 0 if report["passed"] else 1


def _cmd_ingest(args: argparse.Namespace) -> int:
    from miop.ingestion.runner import run_ingestion

    results = run_ingestion(kinds=args.source, datasets=args.dataset, raise_on_failure=False)
    print(f"{'DATASET':<26}{'STATUS':<14}{'ROWS':>10}{'DUPS':>7}{'FILES+':>8}{'SKIPPED':>9}{'FAILED':>8}  WATERMARK")
    for r in results:
        d = r.to_dict()
        print(
            f"{r.dataset:<26}{d['status']:<14}{r.rows_ingested:>10}{r.duplicates_in_batch:>7}"
            f"{d['files_ingested']:>8}{d['files_skipped']:>9}{d['files_failed']:>8}  {r.watermark_after or ''}"
        )
        for f in r.failed:
            print(f"   ! {f.source}: {f.error}")
    return 1 if any(r.status in {"failed", "partial"} for r in results) else 0


def _cmd_seed_source_db(args: argparse.Namespace) -> int:
    from datetime import date

    from miop.source_db.seed import seed_source_db

    until = date.fromisoformat(args.until) if args.until else None
    print(json.dumps(seed_source_db(get_settings(), until), indent=2))
    return 0


def _cmd_silver(_: argparse.Namespace) -> int:
    from miop.processing.silver.job import run_silver

    metrics = run_silver()
    print(f"{'TABLE':<26}{'INPUT':>10}{'VALID':>10}{'REJECTED':>10}  TOP REASONS")
    for name, m in metrics.items():
        reasons = ", ".join(f"{k}={v}" for k, v in list(m["reject_reasons"].items())[:4])
        print(f"{name:<26}{m['input_rows']:>10}{m['valid_rows']:>10}{m['rejected_rows']:>10}  {reasons}")
    return 0


def _cmd_gold(_: argparse.Namespace) -> int:
    from miop.processing.gold.job import run_gold

    for name, n in run_gold().items():
        print(f"{name:<28}{n:>10}")
    return 0


def _cmd_load_warehouse(_: argparse.Namespace) -> int:
    from miop.warehouse.loader import load_warehouse

    for name, n in load_warehouse().items():
        print(f"warehouse.{name:<32}{n:>10}")
    return 0


def _cmd_quality(args: argparse.Namespace) -> int:
    from miop.quality.report import DataQualityGateError, run_quality

    try:
        report = run_quality(run_id=args.run_id, persist=args.persist, enforce=not args.no_enforce)
    except DataQualityGateError as exc:
        print(f"QUALITY GATE FAILED: {exc}")
        return 1
    s = report["summary"]
    print(
        f"status={report['status']} checks={s['checks']} passed={s['passed']} "
        f"errors={s['failed_errors']} warnings={s['failed_warnings']}"
    )
    for c in report["checks"]:
        if c["status"] == "fail":
            print(f"  [{c['severity']}] {c['check_name']}: observed={c['observed']} threshold={c['threshold']}")
    return 0


def _cmd_check_sources(_: argparse.Namespace) -> int:
    from miop.pipeline.checks import check_sources

    result = check_sources(get_settings(), raise_on_failure=False)
    print(json.dumps(result, indent=2))
    return 0 if all(v["ok"] for v in result.values()) else 1


def _cmd_dbt(args: argparse.Namespace) -> int:
    """Run dbt with the platform's environment (.env loaded, project/profiles dirs set)."""
    import os
    import shutil
    import subprocess
    from pathlib import Path

    settings = get_settings()  # loads .env into the environment for dbt's env_var()
    dbt_dir = settings.project_root / "dbt"
    dbt_bin = os.getenv("DBT_BIN") or shutil.which("dbt") or str(Path(sys.executable).with_name("dbt"))
    cmd = [dbt_bin, *args.dbt_args, "--project-dir", str(dbt_dir), "--profiles-dir", str(dbt_dir)]
    return subprocess.call(cmd, cwd=dbt_dir)


def _cmd_retention(args: argparse.Namespace) -> int:
    from miop.maintenance.retention import run_bronze_retention

    results = run_bronze_retention(retention_days=args.days, dry_run=args.dry_run)
    verb = "would delete" if args.dry_run else "deleted"
    for r in results:
        print(f"{r.dataset:<42} parts={r.parts:>5} {verb}={r.deleted_parts:>5} ({r.deleted_bytes / 1e6:7.1f} MB)")
    total = sum(r.deleted_bytes for r in results)
    print(f"total {verb}: {sum(r.deleted_parts for r in results)} parts, {total / 1e6:.1f} MB")
    return 0


def _cmd_vacuum(args: argparse.Namespace) -> int:
    from miop.maintenance.vacuum import run_vacuum

    results = run_vacuum(retention_hours=args.hours, dry_run=args.dry_run)
    for r in results:
        listed = "" if r.files_listed is None else f" files_to_delete={r.files_listed}"
        print(f"{r.table:<48} {r.bytes_before / 1e6:8.1f} MB -> {r.bytes_after / 1e6:8.1f} MB{listed}")
    before, after = sum(r.bytes_before for r in results), sum(r.bytes_after for r in results)
    print(f"total: {before / 1e6:.1f} MB -> {after / 1e6:.1f} MB")
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="miop", description="Moroccan Industrial Operations Data Platform")
    sub = parser.add_subparsers(dest="command", required=True)

    g = sub.add_parser("generate", help="generate synthetic source-system data")
    g.add_argument("--small", action="store_true", help="small dataset for tests / CI")
    g.add_argument("--seed", type=int, default=None)
    g.set_defaults(func=_cmd_generate)

    v = sub.add_parser("validate-sources", help="check keys / FKs / invariants of generated sources")
    v.set_defaults(func=_cmd_validate_sources)

    i = sub.add_parser("ingest", help="ingest sources into the Bronze layer")
    i.add_argument("--source", nargs="+", choices=["files", "api", "db"], default=["files", "api", "db"])
    i.add_argument("--dataset", nargs="+", default=None, help="restrict to these dataset names")
    i.set_defaults(func=_cmd_ingest)

    s = sub.add_parser("seed-source-db", help="load generated operations into the source_ops schema")
    s.add_argument("--until", default=None, help="only rows created up to this date (YYYY-MM-DD)")
    s.set_defaults(func=_cmd_seed_source_db)

    sub.add_parser("silver", help="Bronze -> Silver (PySpark)").set_defaults(func=_cmd_silver)
    sub.add_parser("gold", help="Silver -> Gold star schema & KPIs (PySpark)").set_defaults(func=_cmd_gold)
    sub.add_parser("load-warehouse", help="Gold -> PostgreSQL warehouse").set_defaults(func=_cmd_load_warehouse)

    q = sub.add_parser("quality", help="run the data quality suite (gate) and write the report")
    q.add_argument("--run-id", default=None)
    q.add_argument("--persist", action="store_true", help="also store results in audit.data_quality_results")
    q.add_argument("--no-enforce", action="store_true", help="report only, never fail")
    q.set_defaults(func=_cmd_quality)

    sub.add_parser("check-sources", help="check source availability").set_defaults(func=_cmd_check_sources)

    r = sub.add_parser("retention", help="delete superseded Bronze file deliveries older than the retention window")
    r.add_argument("--days", type=int, default=None, help="retention window (default: BRONZE_RETENTION_DAYS, 30)")
    r.add_argument("--dry-run", action="store_true", help="only report what would be deleted")
    r.set_defaults(func=_cmd_retention)

    vac = sub.add_parser("vacuum", help="Delta VACUUM of Silver, quarantine and Gold tables (PySpark)")
    vac.add_argument("--hours", type=int, default=None, help="retention (default: DELTA_VACUUM_RETENTION_HOURS, 168)")
    vac.add_argument("--dry-run", action="store_true", help="only list the files VACUUM would delete")
    vac.set_defaults(func=_cmd_vacuum)

    d = sub.add_parser("dbt", help="run dbt with platform settings, e.g. `miop dbt build`")
    d.add_argument("dbt_args", nargs=argparse.REMAINDER)
    d.set_defaults(func=_cmd_dbt)
    return parser


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    get_logger("miop.cli")  # initialise structured logging
    return int(args.func(args))


if __name__ == "__main__":
    sys.exit(main())
