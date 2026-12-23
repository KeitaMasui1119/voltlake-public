"""What the supply_demand_actuals layers share: the company table.

Tohoku, Chugoku and Shikoku each publish one DATE,TIME,実績(万kW) CSV per
calendar year that grows by a day's rows daily. They differ only in where the
file lives, how it is named, how many lines precede the header, and whether a
second column (Shikoku's 供給力想定値) follows the demand. Those differences
are data, kept here, so that raw, bronze and silver are one implementation
each and ``--company`` / ``company=`` picks the row (same shape as
``area_supply_demand_common.py``).
"""

from __future__ import annotations

from dataclasses import dataclass

DATASET_PREFIX = "supply_demand_actuals"
OBJECT_PREFIX = f"raw/{DATASET_PREFIX}"


@dataclass(frozen=True)
class SdaCompany:
    """Where one company's year CSV lives and what its bronze/silver carry."""

    key: str  # lowercase, used in command names, table names and the log
    label: str  # capitalized, used in log messages
    url_template: str  # {year} is the calendar year
    file_name_template: str  # {year} is the calendar year
    # Lines before the DATE,TIME header: "<UPDATE line>" alone (1), or followed
    # by a blank line (2).
    header_skip_rows: int
    # Bronze/silver columns beyond actual_demand_10k_kw.
    extra_columns: tuple[str, ...] = ()

    @property
    def dataset_name(self) -> str:
        return f"{DATASET_PREFIX}_{self.key}"

    @property
    def object_prefix(self) -> str:
        return f"{OBJECT_PREFIX}/{self.key}"

    @property
    def bronze_table(self) -> str:
        return f"bronze.{self.dataset_name}"

    @property
    def silver_table(self) -> str:
        return f"silver.{self.dataset_name}"

    def url(self, year: int) -> str:
        return self.url_template.format(year=year)

    def file_name(self, year: int) -> str:
        return self.file_name_template.format(year=year)


SDA_COMPANIES = (
    SdaCompany(
        key="tohoku",
        label="Tohoku",
        url_template=(
            "https://setsuden.nw.tohoku-epco.co.jp/common/demand/juyo_{year}_tohoku.csv"
        ),
        file_name_template="juyo_{year}_tohoku.csv",
        header_skip_rows=1,
    ),
    SdaCompany(
        key="chugoku",
        label="Chugoku",
        url_template="https://www.energia.co.jp/nw/jukyuu/sys/juyo-{year}.csv",
        file_name_template="juyo-{year}.csv",
        header_skip_rows=2,
    ),
    SdaCompany(
        key="shikoku",
        label="Shikoku",
        url_template="https://www.yonden.co.jp/nw/denkiyoho/csv/juyo_shikoku_{year}.csv",
        file_name_template="juyo_shikoku_{year}.csv",
        header_skip_rows=2,
        extra_columns=("supply_capacity_forecast_10k_kw",),
    ),
)

SDA_COMPANY_BY_KEY: dict[str, SdaCompany] = {c.key: c for c in SDA_COMPANIES}


def get_company(key: str) -> SdaCompany:
    """The company row for ``key``, or a ValueError naming the known keys."""
    try:
        return SDA_COMPANY_BY_KEY[key]
    except KeyError:
        known = sorted(SDA_COMPANY_BY_KEY)
        raise ValueError(
            f"Unknown supply_demand_actuals company: {key!r} (expected one of {known})"
        ) from None
