"""Company table for the supply_demand_actuals datasets (Tohoku/Chugoku/Shikoku).

The three companies differ only in the scraper class and the raw/bronze/silver
functions they call, so both the CLI (``cli/commands/supply_demand.py``) and the
orchestrator (``orchestration/pl_supply_demand_actuals.py``) read one row each
from here instead of keeping their own copy.
"""

from __future__ import annotations

from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

from pipeline.bronze.source_to_bronze_supply_demand_actuals_chugoku import (
    run_source_to_bronze_supply_demand_actuals_chugoku,
)
from pipeline.bronze.source_to_bronze_supply_demand_actuals_shikoku import (
    run_source_to_bronze_supply_demand_actuals_shikoku,
)
from pipeline.bronze.source_to_bronze_supply_demand_actuals_tohoku import (
    run_source_to_bronze_supply_demand_actuals_tohoku,
)
from pipeline.raw.source_to_raw_supply_demand_actuals_chugoku import (
    ChugokuSupplyDemandActualsScraper,
    run_source_to_raw_supply_demand_actuals_chugoku,
)
from pipeline.raw.source_to_raw_supply_demand_actuals_shikoku import (
    ShikokuSupplyDemandActualsScraper,
    run_source_to_raw_supply_demand_actuals_shikoku,
)
from pipeline.raw.source_to_raw_supply_demand_actuals_tohoku import (
    TohokuSupplyDemandActualsScraper,
    run_source_to_raw_supply_demand_actuals_tohoku,
)
from pipeline.silver.bronze_to_silver_supply_demand_actuals_chugoku import (
    run_bronze_to_silver_supply_demand_actuals_chugoku,
)
from pipeline.silver.bronze_to_silver_supply_demand_actuals_shikoku import (
    run_bronze_to_silver_supply_demand_actuals_shikoku,
)
from pipeline.silver.bronze_to_silver_supply_demand_actuals_tohoku import (
    run_bronze_to_silver_supply_demand_actuals_tohoku,
)


@dataclass(frozen=True)
class SdaCompany:
    key: str  # lowercase, used in command names and the company= log field
    label: str  # capitalized, used in scrape log messages
    scraper_cls: Callable[[], Any]
    scrape: Callable[..., Any]
    ingest: Callable[..., int]
    to_silver: Callable[..., Any]


SDA_COMPANIES = (
    SdaCompany(
        key="tohoku",
        label="Tohoku",
        scraper_cls=TohokuSupplyDemandActualsScraper,
        scrape=run_source_to_raw_supply_demand_actuals_tohoku,
        ingest=run_source_to_bronze_supply_demand_actuals_tohoku,
        to_silver=run_bronze_to_silver_supply_demand_actuals_tohoku,
    ),
    SdaCompany(
        key="chugoku",
        label="Chugoku",
        scraper_cls=ChugokuSupplyDemandActualsScraper,
        scrape=run_source_to_raw_supply_demand_actuals_chugoku,
        ingest=run_source_to_bronze_supply_demand_actuals_chugoku,
        to_silver=run_bronze_to_silver_supply_demand_actuals_chugoku,
    ),
    SdaCompany(
        key="shikoku",
        label="Shikoku",
        scraper_cls=ShikokuSupplyDemandActualsScraper,
        scrape=run_source_to_raw_supply_demand_actuals_shikoku,
        ingest=run_source_to_bronze_supply_demand_actuals_shikoku,
        to_silver=run_bronze_to_silver_supply_demand_actuals_shikoku,
    ),
)
