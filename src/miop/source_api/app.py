"""FastAPI app serving fuel prices and daily weather with pagination.

Run locally:  uvicorn miop.source_api.app:app --port 8001
Set ``SOURCE_API_FAILURE_RATE=0.2`` to inject random HTTP 503 responses and
exercise the retry/back-off logic of the ingestion client.
"""

from __future__ import annotations

import os
import random
from datetime import date
from functools import lru_cache
from typing import Annotated, Any

import pandas as pd
from fastapi import Depends, FastAPI, HTTPException, Query
from pydantic import BaseModel, Field

from miop.common.config import get_settings

app = FastAPI(
    title="Mock External Data Provider",
    version="1.0.0",
    description="Simulated third-party API: Moroccan pump prices and daily weather per city.",
)


class Page(BaseModel):
    data: list[dict[str, Any]]
    page: int
    page_size: int
    total: int
    next_page: int | None = Field(None, description="null on the last page")


@lru_cache(maxsize=1)
def _frames() -> dict[str, pd.DataFrame]:
    ext = get_settings().lake.sources / "external"
    prices = pd.read_csv(ext / "fuel_prices.csv", dtype={"end_date": "string"})
    weather = pd.read_csv(ext / "weather_daily.csv")
    return {"fuel_prices": prices, "weather": weather}


def _maybe_fail() -> None:
    rate = float(os.getenv("SOURCE_API_FAILURE_RATE", "0"))
    if rate > 0 and random.random() < rate:
        raise HTTPException(status_code=503, detail="Upstream temporarily unavailable, retry later")


def _paginate(df: pd.DataFrame, page: int, page_size: int) -> Page:
    total = len(df)
    start = (page - 1) * page_size
    chunk = df.iloc[start : start + page_size]
    records = chunk.astype(object).where(chunk.notna(), None).to_dict(orient="records")
    return Page(
        data=records,
        page=page,
        page_size=page_size,
        total=total,
        next_page=page + 1 if start + page_size < total else None,
    )


PageNo = Annotated[int, Query(ge=1)]
PageSize = Annotated[int, Query(ge=1, le=1000)]


@app.get("/health")
def health() -> dict[str, str]:
    return {"status": "ok"}


@app.get("/v1/fuel-prices", response_model=Page, dependencies=[Depends(_maybe_fail)])
def fuel_prices(
    effective_from: date | None = None,
    region: str | None = None,
    fuel_type: str | None = Query(None, pattern="^(diesel|gasoline)$"),
    page: PageNo = 1,
    page_size: PageSize = 200,
) -> Page:
    """Pump price revisions, filterable by effective date (incremental extraction key)."""
    df = _frames()["fuel_prices"]
    if effective_from:
        df = df[df["effective_date"] >= effective_from.isoformat()]
    if region:
        df = df[df["region"] == region]
    if fuel_type:
        df = df[df["fuel_type"] == fuel_type]
    return _paginate(df.sort_values(["effective_date", "price_id"]), page, page_size)


@app.get("/v1/weather/daily", response_model=Page, dependencies=[Depends(_maybe_fail)])
def weather_daily(
    date_from: date | None = None,
    date_to: date | None = None,
    city: str | None = None,
    page: PageNo = 1,
    page_size: PageSize = 500,
) -> Page:
    """Daily weather observations per city."""
    df = _frames()["weather"]
    if date_from and date_to and date_from > date_to:
        raise HTTPException(status_code=422, detail="date_from must be <= date_to")
    if date_from:
        df = df[df["observation_date"] >= date_from.isoformat()]
    if date_to:
        df = df[df["observation_date"] <= date_to.isoformat()]
    if city:
        df = df[df["city"].str.lower() == city.lower()]
    return _paginate(df.sort_values(["observation_date", "city"]), page, page_size)
