"""Analytics queries. Only bind parameters are used (never string-formatted user input)."""

from __future__ import annotations

import json
from typing import Any

from miop.api.db import Database
from miop.common.config import get_settings
from miop.common.logging import get_logger

log = get_logger(__name__)


class NotFoundError(LookupError):
    """Requested entity does not exist (HTTP 404)."""


def fleet_summary(db: Database) -> dict[str, Any]:
    rows = db.fetch_all("SELECT * FROM marts.mart_fleet_summary ORDER BY department_id = 'ALL', department_id")
    if not rows:
        raise NotFoundError("fleet summary is empty - has the pipeline run?")
    fleet = next((r for r in rows if r["department_id"] == "ALL"), rows[-1])
    return {
        "period_start": fleet.get("period_start"),
        "period_end": fleet.get("period_end"),
        "fleet": fleet,
        "departments": [r for r in rows if r["department_id"] != "ALL"],
    }


def fuel_consumption(
    db: Database,
    year_month_from: str | None,
    year_month_to: str | None,
    department_id: str | None,
    vehicle_type: str | None,
    limit: int,
) -> list[dict[str, Any]]:
    return db.fetch_all(
        """
        SELECT year_month, department_id, department_name, vehicle_type, vehicle_category, vehicles,
               distance_km, engine_hours, fuel_l, fuel_cost_mad, fuel_l_per_100km, fuel_l_per_hour,
               consumption_vs_nominal
        FROM marts.mart_fuel_efficiency
        WHERE (%(ym_from)s::text IS NULL OR year_month >= %(ym_from)s)
          AND (%(ym_to)s::text IS NULL OR year_month <= %(ym_to)s)
          AND (%(dept)s::text IS NULL OR department_id = %(dept)s)
          AND (%(vtype)s::text IS NULL OR vehicle_type = %(vtype)s)
        ORDER BY year_month, department_id, vehicle_type
        LIMIT %(limit)s
        """,
        {
            "ym_from": year_month_from,
            "ym_to": year_month_to,
            "dept": department_id,
            "vtype": vehicle_type,
            "limit": limit,
        },
    )


def vehicle_performance(db: Database, vehicle_id: str) -> dict[str, Any]:
    card = db.fetch_all("SELECT * FROM marts.mart_vehicle_scorecard WHERE vehicle_id = %(v)s", {"v": vehicle_id})
    if not card:
        raise NotFoundError(f"vehicle {vehicle_id} not found")
    monthly = db.fetch_all(
        """
        SELECT year_month, distance_km, engine_hours, fuel_l, fuel_cost_mad, fuel_l_per_100km, fuel_l_per_hour,
               utilization_rate, downtime_days, maintenance_cost_mad, anomalous_transactions
        FROM marts.mart_fleet_monthly_performance
        WHERE vehicle_id = %(v)s
        ORDER BY year_month
        """,
        {"v": vehicle_id},
    )
    c = card[0]
    identity = {"vehicle_id", "vehicle_type", "vehicle_category", "department_name", "vehicle_age_years"}
    return {
        "vehicle_id": c["vehicle_id"],
        "vehicle_type": c["vehicle_type"],
        "vehicle_category": c["vehicle_category"],
        "department_name": c["department_name"],
        "vehicle_age_years": c.get("vehicle_age_years"),
        "totals": {k: v for k, v in c.items() if k not in identity},
        "monthly": monthly,
    }


def maintenance_summary(
    db: Database, year_month_from: str | None, year_month_to: str | None, by_department: bool
) -> list[dict[str, Any]]:
    dept_col = "department_name," if by_department else ""
    return db.fetch_all(
        f"""
        SELECT maintenance_type, {dept_col}
               sum(work_orders)::int AS work_orders,
               sum(open_work_orders)::int AS open_work_orders,
               round(sum(total_cost_mad), 2) AS total_cost_mad,
               round(sum(parts_cost_mad), 2) AS parts_cost_mad,
               round(sum(labor_cost_mad), 2) AS labor_cost_mad,
               round(sum(downtime_hours), 1) AS downtime_hours,
               round(sum(mttr_hours * work_orders) / nullif(sum(work_orders), 0), 2) AS mttr_hours
        FROM marts.mart_maintenance_summary
        WHERE (%(ym_from)s::text IS NULL OR year_month >= %(ym_from)s)
          AND (%(ym_to)s::text IS NULL OR year_month <= %(ym_to)s)
        GROUP BY maintenance_type {', department_name' if by_department else ''}
        ORDER BY total_cost_mad DESC
        """,
        {"ym_from": year_month_from, "ym_to": year_month_to},
    )


def fuel_anomalies(
    db: Database, severity: str | None, vehicle_id: str | None, anomaly_type: str | None, limit: int
) -> list[dict[str, Any]]:
    return db.fetch_all(
        """
        SELECT transaction_id, anomaly_type, severity, transaction_date, vehicle_id, vehicle_type,
               department_name, metric_value, threshold, quantity_l, amount_mad
        FROM marts.mart_fuel_anomalies
        WHERE (%(sev)s::text IS NULL OR severity = %(sev)s)
          AND (%(v)s::text IS NULL OR vehicle_id = %(v)s)
          AND (%(t)s::text IS NULL OR anomaly_type = %(t)s)
        ORDER BY transaction_date DESC, transaction_id
        LIMIT %(limit)s
        """,
        {"sev": severity, "v": vehicle_id, "t": anomaly_type, "limit": limit},
    )


def latest_quality_report(db: Database | None = None) -> dict[str, Any]:
    """Latest report file written by the pipeline; falls back to the audit table."""
    path = get_settings().reports_dir / "quality_report_latest.json"
    try:
        return json.loads(path.read_text(encoding="utf-8"))
    except FileNotFoundError:
        pass
    except (OSError, ValueError):  # unreadable (permissions) or half-written file: the audit table is authoritative
        log.warning("quality report file unreadable, using audit table", extra={"fields": {"path": str(path)}})
    if db is not None:
        rows = db.fetch_all(
            "SELECT run_id, check_name, layer, dataset, severity, status, observed, threshold, details, checked_at "
            "FROM audit.data_quality_results WHERE run_id = (SELECT run_id FROM audit.data_quality_results "
            "ORDER BY checked_at DESC LIMIT 1)"
        )
        if rows:
            errors = sum(r["status"] == "fail" and r["severity"] == "error" for r in rows)
            warns = sum(r["status"] == "fail" and r["severity"] == "warn" for r in rows)
            return {
                "run_id": rows[0]["run_id"],
                "generated_at": rows[0]["checked_at"],
                "status": "failed" if errors else ("passed_with_warnings" if warns else "passed"),
                "summary": {
                    "checks": len(rows),
                    "passed": sum(r["status"] == "pass" for r in rows),
                    "failed_errors": errors,
                    "failed_warnings": warns,
                },
                "checks": rows,
            }
    raise NotFoundError("no data quality report available yet")
