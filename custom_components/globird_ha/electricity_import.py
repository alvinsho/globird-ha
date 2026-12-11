"""Import cached GloBird electricity intervals into recorder statistics.

Gas statistics stay in ``sensor.py``. A failure here is logged and does not
affect sensor updates or the gas importer.
"""

from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta, timezone
import logging
from typing import Any

from homeassistant.config_entries import ConfigEntry
from homeassistant.core import HomeAssistant
from homeassistant.util import dt as dt_util

from .api import select_meters_for_service
from .electricity_backfill import MAX_BACKFILL_DAYS, async_collect_backfill
from .electricity_statistics import (
    BASELINE_LOOKBACK,
    STREAM_GRID,
    STREAM_LABELS,
    ElectricityBuild,
    HourlyEnergy,
    build_charge_type_usage,
    build_daily_cost,
    cost_statistic_metadata,
    build_hourly_consumption,
    daily_graph_notification_id,
    daily_usage_graph_yaml,
    electricity_statistics_enabled,
    iter_electricity_services,
    plan_statistic_update,
    statistic_id_for,
    statistic_metadata,
    statistic_name,
    validate_external_statistic,
)

_LOGGER = logging.getLogger(__name__)

# The regular import and a backfill both rebuild running totals, so only one
# may read and write them at a time.
_PUBLISH_LOCK = asyncio.Lock()


def async_setup_electricity_statistics(
    hass: HomeAssistant,
    entry: ConfigEntry,
    coordinator: Any,
) -> Any:
    """Subscribe to cached coordinator data and return an unload callback.

    The import runs as one config-entry background task, so a reload cancels
    it. A refresh that arrives while it is running schedules one follow-up
    instead of stacking another task.
    """
    import_task: asyncio.Task[None] | None = None
    pending_follow_up = False

    async def _import_once() -> None:
        if not electricity_statistics_enabled(getattr(entry, "options", None)):
            _LOGGER.debug("Electricity statistics import is disabled")
            return
        try:
            async with _PUBLISH_LOCK:
                await async_import_coordinator_data(hass, entry, coordinator.data)
        except Exception:  # noqa: BLE001 - keep sensor and gas updates alive.
            _LOGGER.exception("Electricity statistics import failed")

    async def _import_loop() -> None:
        nonlocal pending_follow_up
        while True:
            pending_follow_up = False
            await _import_once()
            if not pending_follow_up:
                return

    def _schedule(*_args: Any) -> None:
        nonlocal import_task, pending_follow_up
        if import_task is not None and not import_task.done():
            pending_follow_up = True
            return
        import_task = entry.async_create_background_task(
            hass,
            _import_loop(),
            "globird_ha electricity statistics import",
        )

    unsubscribe_listener = coordinator.async_add_listener(_schedule)
    _schedule()

    def _unload() -> None:
        unsubscribe_listener()
        if import_task is not None:
            import_task.cancel()

    return _unload


async def async_import_coordinator_data(
    hass: HomeAssistant,
    entry: ConfigEntry,
    data: dict[str, Any] | None,
) -> None:
    """Publish electricity statistics for every cached electricity service."""
    tz = dt_util.get_time_zone(hass.config.time_zone)
    if tz is None:
        _LOGGER.warning(
            "Electricity statistics skipped because the Home Assistant timezone is unavailable"
        )
        return

    services = iter_electricity_services(data)
    today = datetime.now(tz).date()
    for index, (service_id, rows) in enumerate(services):
        try:
            built = build_hourly_consumption(rows, tz, today=today)
            tariffs = build_charge_type_usage(rows, tz, today=today)
        except Exception:  # noqa: BLE001 - one service must not block another.
            _LOGGER.exception("Electricity statistics could not be converted")
            continue
        try:
            costs = build_daily_cost(_cost_rows(data, service_id), tz, today=today)
        except Exception:  # noqa: BLE001 - cost must not block energy.
            _LOGGER.exception("Electricity cost could not be converted")
            costs = {}
        for skip in built.skips:
            _LOGGER.warning("Skipped electricity intervals: %s", skip)
        await _async_publish_service(
            hass,
            entry_id=entry.entry_id,
            service_id=service_id,
            service_index=index,
            service_count=len(services),
            built=built,
            tariffs=tariffs,
            costs=costs,
        )


def _cost_rows(data: Any, service_id: str) -> list[dict[str, Any]]:
    """Return the cached cost rows for one service."""
    for key, detail in data["service_data"].items():
        if str(key) == service_id:
            cost = detail.get("cost")
            rows = cost.get("data") if isinstance(cost, dict) else None
            return [row for row in rows or [] if isinstance(row, dict)]
    return []


async def _async_publish_service(
    hass: HomeAssistant,
    *,
    entry_id: str,
    service_id: str,
    service_index: int,
    service_count: int,
    built: ElectricityBuild,
    tariffs: dict[str, tuple[str, list[HourlyEnergy]]],
    costs: dict[str, tuple[str, list[HourlyEnergy]]],
) -> None:
    streams = [
        (stream, label, built.streams.get(stream) or [])
        for stream, label in STREAM_LABELS.items()
    ]
    streams.extend(
        (stream, label, points) for stream, (label, points) in tariffs.items()
    )
    streams.extend(
        (stream, label, points) for stream, (label, points) in costs.items()
    )
    for stream, label, desired in streams:
        if not desired:
            continue
        statistic_id = statistic_id_for(entry_id, service_id, stream)
        make_metadata = (
            cost_statistic_metadata if stream in costs else statistic_metadata
        )
        metadata = make_metadata(
            statistic_id,
            statistic_name(
                stream,
                service_count=service_count,
                service_index=service_index,
                stream_label=label,
            ),
            _mean_type_none(),
        )
        try:
            wrote, first_import = await _async_publish_stream(hass, metadata, desired)
        except Exception:  # noqa: BLE001 - leave the other streams and gas untouched.
            _LOGGER.exception(
                "Electricity statistics import failed for %s",
                stream,
            )
            continue
        if wrote:
            _LOGGER.info(
                "Imported %s electricity statistics: %d hourly points from %s through %s",
                stream,
                len(desired),
                desired[0].start.isoformat(),
                desired[-1].start.isoformat(),
            )
            if first_import and stream == STREAM_GRID:
                _notify_daily_usage_graph(hass, entry_id, service_id, statistic_id)
        else:
            _LOGGER.debug("Electricity statistics for %s are unchanged", stream)


async def _async_publish_stream(
    hass: HomeAssistant,
    metadata: dict[str, Any],
    desired: list[HourlyEnergy],
) -> tuple[bool, bool]:
    """Write one stream and say whether this was the first import.

    ``first_import`` is true when the recorder had no prior or stored points
    for this statistic, so a later refresh does not notify again.
    """
    statistic_id = str(metadata["statistic_id"])
    window_start = desired[0].start
    # Read everything after the window too: changing an earlier hour changes
    # every later running total, including ones past the last desired point.
    window_end = max(
        desired[-1].start, datetime.now(timezone.utc)
    ) + timedelta(days=1)
    stored = await _async_read_sums(hass, statistic_id, window_start, window_end)
    prior = await _async_read_sums(
        hass,
        statistic_id,
        window_start - BASELINE_LOOKBACK,
        window_start,
    )
    first_import = not prior and not stored
    baseline = prior[-1][1] if prior else 0.0
    planned = plan_statistic_update(baseline, desired, stored)
    if planned is None:
        return False, first_import
    validate_external_statistic(metadata, planned)
    _write_statistics(hass, metadata, planned)
    return True, first_import


async def _async_read_sums(
    hass: HomeAssistant,
    statistic_id: str,
    start: datetime,
    end: datetime,
) -> list[tuple[datetime, float]]:
    """Read hourly sums for ``start <= timestamp < end``.

    The recorder instance executor is required. Calling
    ``statistics_during_period`` directly makes Home Assistant report that the
    integration accessed the database outside that executor.
    """
    from homeassistant.components.recorder import get_instance
    from homeassistant.components.recorder.statistics import statistics_during_period

    result = await get_instance(hass).async_add_executor_job(
        statistics_during_period,
        hass,
        start,
        end,
        {statistic_id},
        "hour",
        None,
        {"sum"},
    )
    rows = result.get(statistic_id, [])
    points: list[tuple[datetime, float]] = []
    for row in rows:
        total = row.get("sum")
        if total is None:
            continue
        points.append((_statistic_start(row["start"]), float(total)))
    return points


def _statistic_start(value: Any) -> datetime:
    """Return an aware UTC hour start from a recorder statistics row.

    Home Assistant 2026.11 returns ``start`` as a Unix timestamp in seconds.
    A datetime is accepted as well so older rows and tests still match.
    """
    if isinstance(value, datetime):
        start_at = value
    elif isinstance(value, (int, float)):
        start_at = datetime.fromtimestamp(value, timezone.utc)
    else:
        raise TypeError(f"Unsupported statistic start: {type(value).__name__}")
    if start_at.tzinfo is None:
        start_at = start_at.replace(tzinfo=timezone.utc)
    return start_at.astimezone(timezone.utc)


def _write_statistics(
    hass: HomeAssistant,
    metadata: dict[str, Any],
    planned: list[tuple[datetime, float]],
) -> None:
    from homeassistant.components.recorder.models import StatisticData
    from homeassistant.components.recorder.statistics import async_add_external_statistics

    async_add_external_statistics(
        hass,
        metadata,
        [
            StatisticData(start=start, state=total, sum=total)
            for start, total in planned
        ],
    )


def _mean_type_none() -> Any:
    from homeassistant.components.recorder.models import StatisticMeanType

    return StatisticMeanType.NONE


def _notify_daily_usage_graph(
    hass: HomeAssistant,
    entry_id: str,
    service_id: str,
    statistic_id: str,
) -> None:
    """Show a one-time persistent notification with paste-ready card YAML."""
    from homeassistant.components import persistent_notification

    yaml_text = daily_usage_graph_yaml(statistic_id)
    message = (
        "Open a dashboard, click Edit, then **+** (Add card), pick **Manual**, "
        "and paste this YAML:\n\n"
        f"```yaml\n{yaml_text}```"
    )
    persistent_notification.async_create(
        hass,
        message,
        title="GloBird daily usage graph",
        notification_id=daily_graph_notification_id(entry_id, service_id),
    )


async def async_backfill_electricity(
    hass: HomeAssistant,
    entry: ConfigEntry,
    coordinator: Any,
    *,
    start: date,
    dry_run: bool,
) -> dict[str, Any]:
    """Import usage from ``start`` through yesterday, once.

    With ``dry_run`` the portal is queried and summarised but nothing is saved.
    """
    tz = dt_util.get_time_zone(hass.config.time_zone)
    if tz is None:
        raise ValueError("The Home Assistant time zone is unavailable")
    today = datetime.now(tz).date()
    if not today - timedelta(days=MAX_BACKFILL_DAYS) <= start < today:
        raise ValueError(
            f"start_date must be before today and within {MAX_BACKFILL_DAYS} days"
        )

    data = coordinator.data or {}
    services = iter_electricity_services(data)
    results: list[dict[str, Any]] = []
    for index, (service_id, _rows) in enumerate(services):
        detail = next(
            value
            for key, value in data["service_data"].items()
            if str(key) == service_id
        )
        service = detail.get("service") or {}
        meters = select_meters_for_service(service, detail.get("read_meters"))
        identifier = service.get("siteIdentifier")
        if not identifier or not meters:
            raise ValueError("A service has no meter details yet; try again later")
        found = await async_collect_backfill(
            coordinator.client,
            identifier=str(identifier),
            account_service_id=service.get("accountServiceId"),
            meters=meters,
            tz=tz,
            start=start,
            today=today,
        )
        if not dry_run:
            async with _PUBLISH_LOCK:
                await _async_publish_service(
                    hass,
                    entry_id=entry.entry_id,
                    service_id=service_id,
                    service_index=index,
                    service_count=len(services),
                    built=found.built,
                    tariffs=found.tariffs,
                    costs=found.costs,
                )
        series = dict(found.built.streams)
        series.update({s: points for s, (_label, points) in found.tariffs.items()})
        money = {s: points for s, (_label, points) in found.costs.items()}
        results.append(
            {
                "requests": found.chunks,
                "skipped_register_days": len(found.built.skips),
                "skipped": list(found.built.skips),
                "series": {
                    stream: {
                        "first": points[0].start.astimezone(tz).date().isoformat(),
                        "last": points[-1].start.astimezone(tz).date().isoformat(),
                        "kwh": round(sum(p.kwh for p in points), 3),
                    }
                    for stream, points in series.items()
                    if points
                },
                "cost": {
                    stream: {
                        "first": points[0].start.astimezone(tz).date().isoformat(),
                        "last": points[-1].start.astimezone(tz).date().isoformat(),
                        "days": len(points),
                        "aud": round(sum(p.kwh for p in points), 2),
                    }
                    for stream, points in money.items()
                    if points
                },
            }
        )
    return {"dry_run": dry_run, "services": results}


__all__ = [
    "async_backfill_electricity",
    "async_import_coordinator_data",
    "async_setup_electricity_statistics",
]
