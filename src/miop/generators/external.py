"""External data sources: regulated-style fuel price series and daily weather."""

from __future__ import annotations

import math
from datetime import date, timedelta

import numpy as np
import pandas as pd

from miop.generators.reference import CITY_CLIMATE, REGIONAL_PRICE_FACTOR, SITES
from miop.generators.settings import GeneratorConfig

REGIONS = sorted({s.region for s in SITES})


def build_fuel_prices(cfg: GeneratorConfig) -> pd.DataFrame:
    """Pump prices revised on the 1st and 16th of each month (MAD per litre).

    Diesel follows a bounded random walk around ~11.4 MAD/L; gasoline carries a
    ~1.9 MAD premium. Southern provinces are cheaper (tax exemptions).
    """
    rng = np.random.default_rng([cfg.seed, 2])
    start = cfg.start_date - timedelta(days=31)
    effective_dates: list[date] = []
    d = date(start.year, start.month, 1)
    while d <= cfg.end_date:
        for day in (1, 16):
            eff = date(d.year, d.month, day)
            if start <= eff <= cfg.end_date:
                effective_dates.append(eff)
        d = date(d.year + (d.month == 12), d.month % 12 + 1, 1)

    rows: list[dict[str, object]] = []
    diesel = 11.40
    for i, eff in enumerate(effective_dates):
        diesel = float(np.clip(diesel + rng.normal(0, 0.18), 10.3, 12.7))
        gasoline = diesel + 1.85 + rng.normal(0, 0.06)
        end = effective_dates[i + 1] - timedelta(days=1) if i + 1 < len(effective_dates) else None
        for region in REGIONS:
            factor = REGIONAL_PRICE_FACTOR.get(region, 1.0)
            spread = rng.normal(0, 0.03)
            for fuel_type, price in (("diesel", diesel), ("gasoline", gasoline)):
                rows.append(
                    {
                        "effective_date": eff.isoformat(),
                        "end_date": end.isoformat() if end else None,
                        "region": region,
                        "fuel_type": fuel_type,
                        "price_mad_per_l": round(price * factor + spread, 2),
                    }
                )
    df = pd.DataFrame(rows)
    df.insert(0, "price_id", np.arange(1, len(df) + 1))
    return df


def build_weather(cfg: GeneratorConfig) -> pd.DataFrame:
    """Daily weather per site city with a seasonal cycle peaking mid-July."""
    rng = np.random.default_rng([cfg.seed, 3])
    rows: list[dict[str, object]] = []
    for city, (t_mean, amp, rain_mm, wind) in CITY_CLIMATE.items():
        for i in range(cfg.n_days):
            day = cfg.start_date + timedelta(days=i)
            doy = day.timetuple().tm_yday
            season = math.cos(2 * math.pi * (doy - 200) / 365.25)  # +1 mid-July, -1 mid-January
            tmax = t_mean + amp * season + rng.normal(0, 2.2)
            tmin = tmax - rng.uniform(8, 13)
            wet_prob = (rain_mm / 365) / 6 * (1.6 - season)  # wetter in winter
            precip = float(rng.gamma(1.4, 6.0)) if rng.random() < min(wet_prob, 0.6) else 0.0
            wind_kmh = max(0.0, rng.normal(wind, 6))
            condition = (
                "rain"
                if precip > 2
                else "drizzle"
                if precip > 0
                else "windy"
                if wind_kmh > 40
                else "hot"
                if tmax > 35
                else "clear"
            )
            rows.append(
                {
                    "city": city,
                    "observation_date": day.isoformat(),
                    "temp_max_c": round(tmax, 1),
                    "temp_min_c": round(tmin, 1),
                    "precipitation_mm": round(precip, 1),
                    "wind_speed_kmh": round(wind_kmh, 1),
                    "condition": condition,
                }
            )
    return pd.DataFrame(rows)
