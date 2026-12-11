"""GloBird HA integration."""
from __future__ import annotations

import logging

import voluptuous as vol

from homeassistant.config_entries import ConfigEntry
from homeassistant.const import Platform
from homeassistant.core import HomeAssistant, ServiceCall, SupportsResponse
from homeassistant.exceptions import HomeAssistantError
from homeassistant.helpers import config_validation as cv

from .const import DOMAIN
from .coordinator import GloBirdCoordinator
from .electricity_import import (
    async_backfill_electricity,
    async_setup_electricity_statistics,
)

_LOGGER = logging.getLogger(__name__)

PLATFORMS = [Platform.SENSOR]

SERVICE_BACKFILL = "backfill_usage"
BACKFILL_SCHEMA = vol.Schema(
    {
        vol.Required("start_date"): cv.date,
        vol.Optional("dry_run", default=False): cv.boolean,
    }
)


async def async_setup_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Set up GloBird HA from a config entry."""
    hass.data.setdefault(DOMAIN, {})

    coordinator = GloBirdCoordinator(hass, entry)
    await coordinator.async_config_entry_first_refresh()

    hass.data[DOMAIN][entry.entry_id] = coordinator
    await hass.config_entries.async_forward_entry_setups(entry, PLATFORMS)

    entry.async_on_unload(async_setup_electricity_statistics(hass, entry, coordinator))
    entry.async_on_unload(entry.add_update_listener(async_update_options))
    _async_register_backfill(hass)
    return True


def _async_register_backfill(hass: HomeAssistant) -> None:
    """Register the backfill action once for all config entries."""
    if hass.services.has_service(DOMAIN, SERVICE_BACKFILL):
        return

    async def _backfill(call: ServiceCall) -> dict:
        accounts = []
        for entry_id, coordinator in list(hass.data.get(DOMAIN, {}).items()):
            entry = hass.config_entries.async_get_entry(entry_id)
            try:
                accounts.append(
                    await async_backfill_electricity(
                        hass,
                        entry,
                        coordinator,
                        start=call.data["start_date"],
                        dry_run=call.data["dry_run"],
                    )
                )
            except Exception as err:
                _LOGGER.exception("GloBird usage backfill failed")
                raise HomeAssistantError(f"GloBird backfill failed: {err}") from err
        return {"accounts": accounts}

    hass.services.async_register(
        DOMAIN,
        SERVICE_BACKFILL,
        _backfill,
        schema=BACKFILL_SCHEMA,
        supports_response=SupportsResponse.OPTIONAL,
    )


async def async_update_options(hass: HomeAssistant, entry: ConfigEntry) -> None:
    """Reload the integration when options change."""
    await hass.config_entries.async_reload(entry.entry_id)


async def async_unload_entry(hass: HomeAssistant, entry: ConfigEntry) -> bool:
    """Unload a config entry."""
    unload_ok = await hass.config_entries.async_unload_platforms(entry, PLATFORMS)
    if unload_ok:
        coordinator: GloBirdCoordinator = hass.data[DOMAIN].pop(entry.entry_id)
        await coordinator.async_shutdown()
        if not hass.data[DOMAIN]:
            hass.services.async_remove(DOMAIN, SERVICE_BACKFILL)
    return unload_ok

