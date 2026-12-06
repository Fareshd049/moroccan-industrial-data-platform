"""Generator configuration."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date


@dataclass(frozen=True)
class GeneratorConfig:
    """Parameters of one synthetic data generation run.

    The defaults produce roughly 1 year of activity for ~560 vehicles:
    100k+ fuel transactions and ~1M telemetry pings. ``small()`` gives a tiny
    configuration for unit tests and CI.
    """

    seed: int = 20261206
    start_date: date = date(2025, 12, 1)
    end_date: date = date(2026, 11, 30)  # inclusive
    n_vehicles: int = 560
    driver_pool_factor: float = 1.25
    telemetry_interval_minutes: int = 60
    inject_defects: bool = True
    n_fraud_vehicles: int = 6

    @classmethod
    def small(cls, seed: int = 7) -> GeneratorConfig:
        """Small, fast configuration (tests / CI)."""
        return cls(
            seed=seed,
            start_date=date(2026, 1, 1),
            end_date=date(2026, 2, 28),
            n_vehicles=40,
            n_fraud_vehicles=2,
        )

    @property
    def n_days(self) -> int:
        return (self.end_date - self.start_date).days + 1
