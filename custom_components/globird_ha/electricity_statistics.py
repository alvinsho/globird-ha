"""Convert cached GloBird electricity intervals into hourly energy statistics.

The portal keeps about 31 days of interval readings (5, 15 or 30 minutes).
This module turns those readings into hourly consumption for Home Assistant
external statistics. It does not talk to the portal or the recorder.

A reading older than the cached window cannot be revised from here: once it
scrolls out of the portal payload, later imports leave the stored hour as it
was. Revisions that are still inside the cache are applied by rebuilding the
cumulative sum from the last stored hour before the cache.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
from typing import Any, Iterable, Mapping
import re

from .const import DOMAIN

STREAM_GRID = "grid_import"
STREAM_GENERAL = "general_import"
STREAM_CONTROLLED = "controlled_import"
STREAM_EXPORT = "solar_export"

STREAM_LABELS = {
    STREAM_GRID: "Grid import",
    STREAM_GENERAL: "General import",
    STREAM_CONTROLLED: "Controlled load",
    STREAM_EXPORT: "Solar feed in",
}

COST_UNIT = "AUD"
COST_STREAMS = {
    "SUPPLY": ("cost_supply", "Supply cost"),
    "USAGE": ("cost_usage", "Usage cost"),
    "SOLAR": ("cost_solar", "Solar feed in credit"),
}
COST_OTHER = ("cost_other", "Other charges and credits")

BASELINE_LOOKBACK = timedelta(days=400)
SUM_TOLERANCE = 1e-6

_STATISTIC_ID = re.compile(r"^[a-z0-9_]+(?<!_):(?!_)(?!.*__)[a-z0-9_]+(?<!_)$")


@dataclass(frozen=True)
class HourlyEnergy:
    """Consumption during one UTC hour."""

    start: datetime
    kwh: float


@dataclass(frozen=True)
class ElectricityBuild:
    """Hourly streams and non-sensitive reasons for skipped register-days."""

    streams: dict[str, list[HourlyEnergy]]
    skips: tuple[str, ...]


def safe_statistic_suffix(raw_id: Any, fallback: str) -> str:
    """Return a recorder-safe statistic id suffix.

    Same character rules as the gas statistic ids: lowercase, no repeated
    underscores, and a letter as the first character.
    """
    raw = str(raw_id or fallback).strip().lower()
    safe = re.sub(r"[^a-z0-9_]+", "_", raw).strip("_")
    if not safe:
        safe = re.sub(r"[^a-z0-9_]+", "_", fallback.lower()).strip("_")
    if not safe:
        return "service"
    safe = re.sub(r"_+", "_", safe)
    if not safe[0].isalpha():
        safe = f"svc_{safe}"
    return safe.strip("_") or "service"


def statistic_id_for(entry_id: str, service_id: str, stream: str) -> str:
    """Return a service-scoped external statistic id."""
    suffix = safe_statistic_suffix(
        f"{entry_id}_service_{service_id}_{stream}",
        "service",
    )
    return f"{DOMAIN}:{suffix}"


def statistic_name(
    stream: str,
    *,
    service_count: int,
    service_index: int,
    stream_label: str | None = None,
) -> str:
    """Return the Energy Dashboard label for one stream."""
    label = f"GloBird {stream_label or STREAM_LABELS[stream]}"
    if service_count > 1:
        return f"{label} ({service_index + 1})"
    return label


def daily_graph_notification_id(entry_id: str, service_id: str) -> str:
    """Return a stable persistent-notification id for one electricity service."""
    entry = safe_statistic_suffix(entry_id, "entry")
    service = safe_statistic_suffix(service_id, "service")
    return f"{DOMAIN}_daily_usage_graph_{entry}_{service}"


def daily_usage_graph_yaml(statistic_id: str) -> str:
    """Return a statistics-graph card with ``statistic_id`` already filled in."""
    return (
        "type: statistics-graph\n"
        "title: Daily grid import\n"
        "chart_type: bar\n"
        "period: day\n"
        "days_to_show: 30\n"
        "stat_types:\n"
        "  - change\n"
        "entities:\n"
        f"  - {statistic_id}\n"
    )


def statistic_metadata(statistic_id: str, name: str, mean_type: Any) -> dict[str, Any]:
    """Return Home Assistant 2026.11 external-statistic metadata for energy."""
    domain, _, _object_id = statistic_id.partition(":")
    return {
        "has_sum": True,
        "mean_type": mean_type,
        "name": name,
        "source": domain,
        "statistic_id": statistic_id,
        "unit_class": "energy",
        "unit_of_measurement": "kWh",
    }


def cost_statistic_metadata(
    statistic_id: str, name: str, mean_type: Any
) -> dict[str, Any]:
    """Return external-statistic metadata for a money amount."""
    metadata = statistic_metadata(statistic_id, name, mean_type)
    metadata["unit_class"] = None
    metadata["unit_of_measurement"] = COST_UNIT
    return metadata


def validate_external_statistic(
    metadata: Mapping[str, Any],
    points: Iterable[tuple[datetime, float]],
) -> None:
    """Reject a batch the 2026.11 recorder external-statistics API would reject.

    ``async_add_external_statistics`` requires a ``domain:object`` id whose
    source matches the domain, an aware top-of-hour timestamp, ``unit_class``,
    and ``mean_type``. Energy statistics use ``kWh`` with a sum and no mean.
    """
    statistic_id = str(metadata.get("statistic_id") or "")
    if _STATISTIC_ID.match(statistic_id) is None:
        raise ValueError(f"Invalid statistic_id: {statistic_id}")
    domain, _, _object_id = statistic_id.partition(":")
    if metadata.get("source") != domain:
        raise ValueError("Statistic source must match the statistic id domain")
    unit = (metadata.get("unit_class"), metadata.get("unit_of_measurement"))
    if unit not in {("energy", "kWh"), (None, COST_UNIT)}:
        raise ValueError("Electricity statistics require energy in kWh or cost in AUD")
    if metadata.get("has_sum") is not True:
        raise ValueError("Electricity statistics require has_sum")
    mean_type = metadata.get("mean_type")
    mean_value = getattr(mean_type, "value", mean_type)
    if mean_value != 0:
        raise ValueError("Electricity statistics require mean_type NONE")

    previous: datetime | None = None
    for start, _total in points:
        if start.tzinfo is None or start.utcoffset() is None:
            raise ValueError("Naive timestamp: electricity statistics require a timezone")
        if start.minute or start.second or start.microsecond:
            raise ValueError("Electricity statistic timestamps must be the top of the hour")
        utc_start = start.astimezone(timezone.utc)
        if previous is not None and utc_start <= previous:
            raise ValueError("Electricity statistic timestamps must be strictly increasing")
        previous = utc_start


def electricity_statistics_enabled(options: Mapping[str, Any] | None) -> bool:
    """Return whether electricity statistics should be imported.

    Missing options keep the historical default of importing, matching gas.
    An explicit false in the options flow turns the import off.
    """
    if not isinstance(options, Mapping) or "import_electricity_statistics" not in options:
        return True
    return bool(options.get("import_electricity_statistics"))


def iter_electricity_services(
    data: Mapping[str, Any] | None,
) -> list[tuple[str, list[dict[str, Any]]]]:
    """Return ``(service id, usage rows)`` for non-gas services with interval rows."""
    if not isinstance(data, Mapping):
        return []
    service_data = data.get("service_data")
    if not isinstance(service_data, Mapping):
        return []

    services: list[tuple[str, list[dict[str, Any]]]] = []
    for service_id in sorted(service_data, key=str):
        detail = service_data[service_id]
        if not isinstance(detail, Mapping):
            continue
        service = detail.get("service")
        service_type = ""
        if isinstance(service, Mapping):
            service_type = str(service.get("serviceType") or "")
        if "gas" in service_type.lower():
            continue
        usage = detail.get("usage")
        rows = usage.get("data") if isinstance(usage, Mapping) else None
        if not isinstance(rows, list):
            continue
        interval_rows = [row for row in rows if isinstance(row, dict)]
        if interval_rows:
            services.append((str(service_id), interval_rows))
    return services


def build_hourly_consumption(
    rows: Iterable[Mapping[str, Any]],
    tz: Any,
    *,
    today: date | None,
) -> ElectricityBuild:
    """Aggregate portal interval rows into hourly import and solar export streams."""
    parsed, skips = _parse_register_days(rows, tz, today=today)
    if not parsed:
        return ElectricityBuild(streams={}, skips=tuple(skips))

    required: dict[str, set[tuple[str, str]]] = {
        STREAM_GENERAL: set(),
        STREAM_CONTROLLED: set(),
        STREAM_GRID: set(),
        STREAM_EXPORT: set(),
    }
    for (_day, suffix, serial), register in parsed.items():
        if register.role != "export":
            required[STREAM_GRID].add((suffix, serial))
        required[_stream_for_role(register.role)].add((suffix, serial))

    buckets: dict[str, dict[datetime, float]] = {
        stream: {} for stream in required if required[stream]
    }
    days = sorted({day for day, _suffix, _serial in parsed})
    for day in days:
        present = {
            (suffix, serial): register
            for (register_day, suffix, serial), register in parsed.items()
            if register_day == day
        }
        for stream, needed in required.items():
            if not needed:
                continue
            if not needed <= set(present):
                missing = sorted(suffix for suffix, _serial in needed - set(present))
                skips.append(
                    f"{day.isoformat()} {stream}: missing register {', '.join(missing)}"
                )
                continue
            for suffix, serial in needed:
                for point in present[(suffix, serial)].hours:
                    bucket = buckets[stream]
                    bucket[point.start] = bucket.get(point.start, 0.0) + point.kwh

    streams = {
        stream: [
            HourlyEnergy(start, round(kwh, 6))
            for start, kwh in sorted(hours.items())
        ]
        for stream, hours in buckets.items()
        if hours
    }
    return ElectricityBuild(streams=streams, skips=tuple(dict.fromkeys(skips)))


def build_charge_type_usage(
    rows: Iterable[Mapping[str, Any]],
    tz: Any,
    *,
    today: date | None,
) -> dict[str, tuple[str, list[HourlyEnergy]]]:
    """Return daily import per tariff period as ``{stream: (label, points)}``.

    The interval array on a row covers the whole register-day and is repeated on
    every time-of-use row, so it cannot be split by tariff. The row's ``usage``
    can: it is that charge type's total for the day. Each total is stored as one
    point in the first hour of the local day.
    """
    totals: dict[str, dict[date, float]] = {}
    labels: dict[str, str] = {}
    unusable: set[tuple[str, date]] = set()
    for row in rows:
        role = _register_role(row)
        if role is None or role == "export":
            continue
        charge_type = " ".join(str(row.get("chargeType") or "").split())
        slug = re.sub(r"[^a-z0-9]+", "_", charge_type.lower()).strip("_")
        parsed_day = _parse_day(row.get("readDate"))
        if not slug or parsed_day is None:
            continue
        if today is not None and parsed_day >= today:
            continue
        stream = f"tou_{slug}"
        labels.setdefault(stream, charge_type)
        quality = str(row.get("minQualityMethod") or "").strip().upper()
        try:
            usage = float(row.get("usage"))
        except (TypeError, ValueError):
            usage = None
        if quality == "E" or usage is None or not 0 <= usage < float("inf"):
            unusable.add((stream, parsed_day))
            continue
        days = totals.setdefault(stream, {})
        days[parsed_day] = days.get(parsed_day, 0.0) + usage

    result: dict[str, tuple[str, list[HourlyEnergy]]] = {}
    for stream in sorted(totals):
        points = [
            HourlyEnergy(_first_hour_of_day(day, tz), round(kwh, 6))
            for day, kwh in sorted(totals[stream].items())
            if (stream, day) not in unusable
        ]
        if points:
            result[stream] = (labels[stream], points)
    return result


def build_daily_cost(
    rows: Iterable[Mapping[str, Any]],
    tz: Any,
    *,
    today: date | None,
) -> dict[str, tuple[str, list[HourlyEnergy]]]:
    """Return daily cost per category as ``{stream: (label, points)}``.

    Amounts keep the portal's sign, so a solar credit is negative. A day with
    only the fixed supply charge is not billed yet and is left out. The points
    reuse ``HourlyEnergy``, with ``kwh`` holding dollars.
    """
    days: dict[date, list[tuple[str, float]]] = {}
    for row in rows:
        parsed_day = _parse_day(row.get("date"))
        if parsed_day is None or (today is not None and parsed_day >= today):
            continue
        try:
            amount = float(row.get("amount"))
        except (TypeError, ValueError):
            continue
        if not float("-inf") < amount < float("inf"):
            continue
        category = str(row.get("chargeCategory") or "").strip().upper()
        days.setdefault(parsed_day, []).append((category, amount))

    totals: dict[tuple[str, str], dict[date, float]] = {}
    for day, entries in days.items():
        if all(category == "SUPPLY" for category, _amount in entries):
            continue
        for category, amount in entries:
            by_day = totals.setdefault(COST_STREAMS.get(category, COST_OTHER), {})
            by_day[day] = by_day.get(day, 0.0) + amount

    return {
        stream: (
            label,
            [
                HourlyEnergy(_first_hour_of_day(day, tz), round(amount, 6))
                for day, amount in sorted(by_day.items())
            ],
        )
        for (stream, label), by_day in sorted(totals.items())
    }


def _first_hour_of_day(day: date, tz: Any) -> datetime:
    """Return the first whole UTC hour at or after local midnight."""
    start = datetime(day.year, day.month, day.day, tzinfo=tz).astimezone(timezone.utc)
    hour = start.replace(minute=0, second=0, microsecond=0)
    return hour if hour == start else hour + timedelta(hours=1)


def plan_statistic_update(
    baseline: float,
    desired: Iterable[HourlyEnergy],
    stored_sums: Iterable[tuple[datetime, float]],
) -> list[tuple[datetime, float]] | None:
    """Return cumulative ``(start, sum)`` points to write.

    ``None`` means the stored sums already match this snapshot. Hours that are
    already stored, but absent from the current portal window, keep their
    previous consumption so a short payload cannot erase them. A newly arrived
    or corrected hour changes that hour and every later cumulative sum.
    """
    desired_map = {_as_utc(point.start): point.kwh for point in desired}
    stored = sorted((_as_utc(start), total) for start, total in stored_sums)
    stored_consumption: dict[datetime, float] = {}
    previous = baseline
    for start, total in stored:
        stored_consumption[start] = total - previous
        previous = total

    hours = sorted(set(desired_map) | set(stored_consumption))
    if not hours:
        return None

    stored_by_start = dict(stored)
    cumulative = baseline
    planned: list[tuple[datetime, float]] = []
    changed = False
    for start in hours:
        consumption = desired_map[start] if start in desired_map else stored_consumption[start]
        cumulative += consumption
        planned.append((start, cumulative))
        stored_total = stored_by_start.get(start)
        if stored_total is None or abs(stored_total - cumulative) > SUM_TOLERANCE:
            changed = True
    if not changed:
        return None
    return planned


@dataclass(frozen=True)
class _RegisterDay:
    role: str
    hours: tuple[HourlyEnergy, ...]


def _parse_register_days(
    rows: Iterable[Mapping[str, Any]],
    tz: Any,
    *,
    today: date | None,
) -> tuple[dict[tuple[date, str, str], _RegisterDay], list[str]]:
    grouped: dict[tuple[date, str, str, str], list[Mapping[str, Any]]] = {}
    skips: list[str] = []
    for row in rows:
        role = _register_role(row)
        if role is None:
            continue
        parsed_day = _parse_day(row.get("readDate"))
        suffix = str(row.get("suffix") or "").strip().upper()
        if parsed_day is None or not suffix:
            continue
        if today is not None and parsed_day >= today:
            skips.append(f"{parsed_day.isoformat()} {suffix}: local day is not complete")
            continue
        quality = str(row.get("minQualityMethod") or "").strip().upper()
        if quality == "E":
            skips.append(f"{parsed_day.isoformat()} {suffix}: estimated reading")
            continue
        serial = str(row.get("serial") or "").strip()
        grouped.setdefault((parsed_day, suffix, serial, role), []).append(row)

    parsed: dict[tuple[date, str, str], _RegisterDay] = {}
    for (day, suffix, serial, role), group in grouped.items():
        arrays: list[list[float]] = []
        rejected = False
        for row in group:
            values = _usage_array(row.get("usageArray"))
            label = f"{day.isoformat()} {suffix}"
            if values is None:
                skips.append(f"{label}: non-numeric interval")
                rejected = True
                break
            if any(value < 0 for value in values):
                skips.append(f"{label}: negative interval")
                rejected = True
                break
            arrays.append(values)
        if rejected or not arrays:
            continue
        if any(candidate != arrays[0] for candidate in arrays[1:]):
            skips.append(
                f"{day.isoformat()} {suffix}: time-of-use rows have different interval arrays"
            )
            continue
        if (
            interval_minutes_for(len(arrays[0]), day, tz) is None
            and _flat_day_interval_minutes(len(arrays[0]), day, tz) is None
        ):
            skips.append(
                f"{day.isoformat()} {suffix}: {len(arrays[0])} intervals for a "
                f"{local_day_minutes(day, tz)}-minute day"
            )
            continue
        hours = _intervals_to_hours(day, arrays[0], tz)
        if hours is None:
            skips.append(f"{day.isoformat()} {suffix}: interval timestamps are ambiguous")
            continue
        register_key = (day, suffix, serial)
        if register_key in parsed and parsed[register_key].role != role:
            skips.append(f"{day.isoformat()} {suffix}: conflicting register classification")
            parsed.pop(register_key)
            continue
        parsed[register_key] = _RegisterDay(role=role, hours=tuple(hours))
    return parsed, skips


def local_day_minutes(day: date, tz: Any) -> int:
    """Return the length of a local civil day in minutes, including DST."""
    start = datetime(day.year, day.month, day.day, tzinfo=tz)
    next_day = day + timedelta(days=1)
    end = datetime(next_day.year, next_day.month, next_day.day, tzinfo=tz)
    return int(
        (end.astimezone(timezone.utc) - start.astimezone(timezone.utc)).total_seconds()
        // 60
    )


def expected_interval_count(day: date, tz: Any) -> int:
    """Return 48, 46, or 50 half-hours for a local civil day."""
    start = datetime(day.year, day.month, day.day, tzinfo=tz)
    next_day = day + timedelta(days=1)
    end = datetime(next_day.year, next_day.month, next_day.day, tzinfo=tz)
    delta = end.utcoffset() - start.utcoffset()
    if delta == timedelta(0):
        return 48
    if delta == timedelta(hours=1):
        return 46
    if delta == timedelta(hours=-1):
        return 50
    return -1


ACCEPTED_INTERVAL_MINUTES = (5, 15, 30)


def interval_minutes_for(count: int, day: date, tz: Any) -> int | None:
    """Return 5, 15, or 30 when ``count`` fills the local civil day exactly."""
    minutes = local_day_minutes(day, tz)
    if count <= 0 or minutes % count:
        return None
    interval = minutes // count
    if interval not in ACCEPTED_INTERVAL_MINUTES:
        return None
    return interval


def _local_interval_starts(day: date, tz: Any, interval_minutes: int) -> list[datetime]:
    """Return civil interval starts in portal array order.

    Spring-forward days omit the missing 02:00 hour. Autumn fallback days emit
    02:00 twice, first at the pre-transition offset and then at the
    post-transition offset. The walk is in UTC so a wall-time timedelta cannot
    collide the spring gap with 03:00.
    """
    start = datetime(day.year, day.month, day.day, tzinfo=tz)
    next_day = day + timedelta(days=1)
    end = datetime(next_day.year, next_day.month, next_day.day, tzinfo=tz)
    slots: list[datetime] = []
    current = start.astimezone(timezone.utc)
    finish = end.astimezone(timezone.utc)
    step = timedelta(minutes=interval_minutes)
    while current < finish:
        slots.append(current.astimezone(tz))
        current += step
    return slots


def _intervals_to_hours(
    day: date,
    values: list[float],
    tz: Any,
) -> list[HourlyEnergy] | None:
    interval = interval_minutes_for(len(values), day, tz)
    if interval is None:
        return _flat_day_to_hours(day, values, tz)
    slots = _local_interval_starts(day, tz, interval)
    if len(slots) != len(values):
        return None
    totals: dict[datetime, float] = {}
    for slot, value in zip(slots, values):
        hour = slot.replace(minute=0, second=0, microsecond=0)
        utc_hour = hour.astimezone(timezone.utc)
        if utc_hour.minute or utc_hour.second or utc_hour.microsecond:
            return None
        totals[utc_hour] = totals.get(utc_hour, 0.0) + float(value)
    expected_hours = local_day_minutes(day, tz) // 60
    if expected_hours not in {23, 24, 25} or len(totals) != expected_hours:
        return None
    return [HourlyEnergy(start, kwh) for start, kwh in sorted(totals.items())]


def _flat_day_interval_minutes(count: int, day: date, tz: Any) -> int | None:
    """Return the interval when a DST day was sent as an ordinary 24-hour day."""
    if local_day_minutes(day, tz) == 1440 or count <= 0 or 1440 % count:
        return None
    interval = 1440 // count
    return interval if interval in ACCEPTED_INTERVAL_MINUTES else None


def _flat_day_to_hours(
    day: date,
    values: list[float],
    tz: Any,
) -> list[HourlyEnergy] | None:
    """Place 24 hours of wall-clock readings onto a 23 or 25 hour local day.

    The daily total is preserved. Readings in the hour skipped by spring forward
    land in the following hour. The repeated autumn hour gets its readings once,
    and its second occurrence is stored as zero.
    """
    interval = _flat_day_interval_minutes(len(values), day, tz)
    if interval is None:
        return None
    totals = {
        slot.astimezone(timezone.utc): 0.0
        for slot in _local_interval_starts(day, tz, 60)
    }
    if any(start.minute for start in totals):
        return None
    for index, value in enumerate(values):
        wall_hour = datetime(
            day.year, day.month, day.day, index * interval // 60, tzinfo=tz
        )
        # A skipped wall time resolves forward; a repeated one to its first pass.
        utc_hour = wall_hour.astimezone(timezone.utc)
        if utc_hour not in totals:
            return None
        totals[utc_hour] += float(value)
    return [HourlyEnergy(start, kwh) for start, kwh in sorted(totals.items())]


def _register_role(row: Mapping[str, Any]) -> str | None:
    """Return ``general``, ``controlled``, ``export``, or None for unknown rows."""
    suffix = str(row.get("suffix") or "").strip().upper()
    if not suffix:
        return None
    if suffix.startswith("B"):
        return "export"
    category = str(row.get("chargeCategoryCode") or "").strip().upper()
    charge_type = str(row.get("chargeType") or "").strip().lower()
    export_markers = ("export", "feed-in", "feed in")
    if any(marker in category.lower() for marker in export_markers) or any(
        marker in charge_type for marker in export_markers
    ):
        return "export"
    if category in {"CONTROL", "CONTROLLED_LOAD"} or suffix == "E2":
        return "controlled"
    return "general"


def _stream_for_role(role: str) -> str:
    if role == "export":
        return STREAM_EXPORT
    if role == "controlled":
        return STREAM_CONTROLLED
    return STREAM_GENERAL


def _parse_day(value: Any) -> date | None:
    if not value:
        return None
    raw = str(value).split("T", 1)[0]
    for fmt in ("%Y/%m/%d", "%Y-%m-%d"):
        try:
            return datetime.strptime(raw, fmt).date()
        except ValueError:
            continue
    return None


def _usage_array(value: Any) -> list[float] | None:
    if not isinstance(value, list) or not value:
        return None
    try:
        return [float(item) for item in value]
    except (TypeError, ValueError):
        return None


def _as_utc(value: datetime) -> datetime:
    if value.tzinfo is None:
        raise ValueError("Naive timestamp")
    return value.astimezone(timezone.utc)
