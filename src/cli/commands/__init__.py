"""Aggregates every command module's CommandSpec list into one registry."""

from __future__ import annotations

from cli.commands import (
    area_supply_demand,
    catalog_admin,
    data_checks,
    gold,
    hjks,
    jepx,
    jma,
    metadata_admin,
    occto,
    occto_area_demand,
    open_meteo,
    power_usage,
    silver_admin,
    storage,
    supply_demand,
)
from cli.registry import CommandSpec

ALL_COMMANDS: list[CommandSpec] = [
    storage.COMMAND,
    *jepx.COMMANDS,
    *jma.COMMANDS,
    *occto.COMMANDS,
    *power_usage.COMMANDS,
    *supply_demand.COMMANDS,
    *area_supply_demand.COMMANDS,
    *hjks.COMMANDS,
    *occto_area_demand.COMMANDS,
    *open_meteo.COMMANDS,
    *silver_admin.COMMANDS,
    *metadata_admin.COMMANDS,
    *catalog_admin.COMMANDS,
    *data_checks.COMMANDS,
    *gold.COMMANDS,
]
