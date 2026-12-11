"""One-off backfill of electricity statistics older than the polling window.

This module fetches usage in month-sized requests and turns it into the same
streams as the regular import. It does not talk to the recorder.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any, Iterable, Mapping

from .electricity_statistics import (
    ElectricityBuild,
    HourlyEnergy,
    build_charge_type_usage,
    build_daily_cost,
    build_hourly_consumption,
)

MAX_BACKFILL_DAYS = 800
REQUEST_PAUSE_SECONDS = 1.0


@dataclass(frozen=True)
class Backfill:
    """Merged streams for one service, plus what each request returned."""

    built: ElectricityBuild
    tariffs: dict[str, tuple[str, list[HourlyEnergy]]]
    chunks: list[dict[str, Any]]
    costs: dict[str, tuple[str, list[HourlyEnergy]]]


def month_chunks(start: date, end: date) -> list[tuple[date, date]]:
    """Split ``start``..``end`` (inclusive) into calendar-month pieces."""
    chunks: list[tuple[date, date]] = []
    current = start
    while current <= end:
        next_month = (current.replace(day=1) + timedelta(days=32)).replace(day=1)
        last = min(end, next_month - timedelta(days=1))
        chunks.append((current, last))
        current = last + timedelta(days=1)
    return chunks


def _row_day(row: Mapping[str, Any], key: str = "readDate") -> date | None:
    raw = str(row.get(key) or "").split("T", 1)[0].replace("/", "-")
    try:
        return datetime.strptime(raw, "%Y-%m-%d").date()
    except ValueError:
        return None


async def async_collect_backfill(
    client: Any,
    *,
    identifier: str,
    account_service_id: Any,
    meters: Iterable[Mapping[str, Any]],
    tz: Any,
    start: date,
    today: date,
    pause: float = REQUEST_PAUSE_SECONDS,
) -> Backfill:
    """Fetch ``start`` through yesterday and build the statistic streams.

    Any failed request raises, so a partial history is never written. Each month
    is built on its own: a replaced meter then cannot make every earlier day
    look as if one of its registers is missing.
    """
    usable = [meter for meter in meters if meter.get("serialNumber")]
    streams: dict[str, dict[datetime, float]] = {}
    tariffs: dict[str, tuple[str, dict[datetime, float]]] = {}
    skips: list[str] = []
    chunks: list[dict[str, Any]] = []
    costs: dict[str, tuple[str, dict[datetime, float]]] = {}
    smart = any(
        str(meter.get("meterReadType") or "").lower() != "basic" for meter in usable
    )

    for first, last in month_chunks(start, today - timedelta(days=1)):
        rows: list[dict[str, Any]] = []
        for meter in usable:
            if chunks or rows:
                await asyncio.sleep(pause)
            payload = await client.get_usage(
                identifier=identifier,
                serial_number=str(meter["serialNumber"]),
                account_service_id=account_service_id,
                is_smart=str(meter.get("meterReadType") or "").lower() != "basic",
                # Ask one day past the chunk in case the portal excludes toDate.
                date_range=(first, last + timedelta(days=1)),
            )
            data = payload.get("data") if isinstance(payload, Mapping) else None
            if not isinstance(data, list) or payload.get("success") is False:
                raise ValueError(f"GloBird returned no usage list for {first} to {last}")
            rows.extend(
                row
                for row in data
                if isinstance(row, dict)
                and (day := _row_day(row)) is not None
                and first <= day <= last
            )

        if account_service_id is not None:
            await asyncio.sleep(pause)
            payload = await client.get_cost_detail(
                account_service_id=account_service_id,
                identifier=identifier,
                is_smart=smart,
                date_range=(first, last + timedelta(days=1)),
            )
            data = payload.get("data") if isinstance(payload, Mapping) else None
            if not isinstance(data, list) or payload.get("success") is False:
                raise ValueError(f"GloBird returned no cost list for {first} to {last}")
            cost_rows = [
                row
                for row in data
                if isinstance(row, dict)
                and (day := _row_day(row, "date")) is not None
                and first <= day <= last
            ]
            for stream, (label, points) in build_daily_cost(cost_rows, tz, today=today).items():
                costs.setdefault(stream, (label, {}))[1].update(
                    (p.start, p.kwh) for p in points
                )

        built = build_hourly_consumption(rows, tz, today=today)
        for stream, points in built.streams.items():
            streams.setdefault(stream, {}).update((p.start, p.kwh) for p in points)
        for stream, (label, points) in build_charge_type_usage(rows, tz, today=today).items():
            tariffs.setdefault(stream, (label, {}))[1].update(
                (p.start, p.kwh) for p in points
            )
        skips.extend(built.skips)
        chunks.append(
            {
                "from": first.isoformat(),
                "to": last.isoformat(),
                "days_with_data": len({_row_day(row) for row in rows}),
            }
        )

    def points_of(hours: dict[datetime, float]) -> list[HourlyEnergy]:
        return [HourlyEnergy(when, kwh) for when, kwh in sorted(hours.items())]

    return Backfill(
        built=ElectricityBuild(
            streams={s: points_of(h) for s, h in streams.items()},
            skips=tuple(skips),
        ),
        tariffs={s: (label, points_of(h)) for s, (label, h) in tariffs.items()},
        chunks=chunks,
        costs={s: (label, points_of(h)) for s, (label, h) in costs.items()},
    )
