"""What the power_usage (でんき予報 daily snapshot) layers share: the companies.

Hokuriku, Chubu, Okinawa and the others in AREAS publish the same daily snapshot report,
``juyo_NN_YYYYMMDD.csv`` (NN is the area number): today's and tomorrow's peak
supply and forecast blocks, an hourly table and a 5-minute table of demand and
solar output. The parser reads it by block order and position, not by header
text, so it serves all three unchanged; what differs is only where each file
lives and from when. Those differences are data, kept here.

Hokuriku's values are the constants its modules had before they served more
than one company, character for character: its raw keys, ingestion-log dataset
name and table names are unchanged, so what is already stored still lines up.

Design: docs/design/power-usage-areas.md.
"""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date

from common.repo_paths import ICEBERG_SCHEMA_ROOT

DATASET_PREFIX = "power_usage"
TABLE_NAMES: tuple[str, ...] = ("daily_summary", "hourly", "interval5")


@dataclass(frozen=True)
class PowerUsageArea:
    """Where one company's daily snapshot lives and from when it exists."""

    area: str  # lowercase English, as in JEPX and JMA
    area_no: str  # the NN of juyo_NN_YYYYMMDD.csv
    url_template: str  # {date_label} is YYYYMMDD
    earliest_date: date
    # For a company whose older days are not at url_template but bundled one
    # ZIP per month: the ZIP's URL ({ym} is YYYYMM), the member that holds a
    # day ({ym}, {date_label}), and the first day that has a daily file. The
    # ZIP is used only for a day before that one, and only when the daily URL
    # answers 404: a recent day missing from the daily URL is a failure, not a
    # reason to take the ZIP's copy, which may be an older revision.
    monthly_zip_url_template: str | None = None
    monthly_zip_member_template: str | None = None
    daily_files_from: date | None = None
    # How many calendar months one ZIP covers: 1 (Chubu, {period} is YYYYMM) or
    # 3 (Hokkaido, one per quarter, {period} is e.g. 202504-06). Both URL
    # templates also take {ym}, the day's own YYYYMM.
    zip_months: int = 1
    # Trailing values in each 5-minute row beyond demand and solar output that
    # are read but not kept. Tokyo adds solar as a whole-percent share of
    # demand, which the two kept values give back.
    interval5_ignored_columns: int = 0
    # Loads whose files turned out to hold another company's report, each by the
    # start of its raw keys' ingested_at. Raw and bronze keep them; silver does
    # not read them.
    rejected_loads: tuple[str, ...] = ()

    @property
    def dataset_name(self) -> str:
        return f"{DATASET_PREFIX}_{self.area}"

    @property
    def object_prefix(self) -> str:
        return f"raw/{DATASET_PREFIX}/{self.area}"

    @property
    def label(self) -> str:
        return f"{self.area.capitalize()} power_usage"

    def file_name(self, target_date: date) -> str:
        return f"juyo_{self.area_no}_{target_date.strftime('%Y%m%d')}.csv"

    def url(self, target_date: date) -> str:
        return self.url_template.format(date_label=target_date.strftime("%Y%m%d"))

    def monthly_zip(self, target_date: date) -> tuple[str, str] | None:
        """The (ZIP URL, member name) holding ``target_date``, if any.

        None for a company without monthly ZIPs, and for a day on or after
        ``daily_files_from``: that day's only source is its daily file.
        """
        if self.monthly_zip_url_template is None:
            return None
        if self.monthly_zip_member_template is None:
            return None
        if self.daily_files_from is not None and target_date >= self.daily_files_from:
            return None
        fields = {
            "ym": target_date.strftime("%Y%m"),
            "period": self._zip_period(target_date),
            "date_label": target_date.strftime("%Y%m%d"),
        }
        return (
            self.monthly_zip_url_template.format(**fields),
            self.monthly_zip_member_template.format(**fields),
        )

    def _zip_period(self, target_date: date) -> str:
        if self.zip_months == 1:
            return target_date.strftime("%Y%m")
        first = (target_date.month - 1) // self.zip_months * self.zip_months + 1
        last = first + self.zip_months - 1
        return f"{target_date.year}{first:02d}-{last:02d}"

    def table_identifier(self, namespace: str, table: str) -> str:
        return f"{namespace}.{self.dataset_name}_{table}"

    def schema_dir(self, layer: str) -> str:
        return str(ICEBERG_SCHEMA_ROOT / layer / self.dataset_name)

    def schema_path(self, layer: str, table: str) -> str:
        return f"{self.schema_dir(layer)}/{self.dataset_name}_{table}.csv"


AREAS: dict[str, PowerUsageArea] = {
    config.area: config
    for config in (
        PowerUsageArea(
            area="hokkaido",
            area_no="01",
            url_template=(
                "https://denkiyoho.hepco.co.jp/area/data/juyo_01_{date_label}.csv"
            ),
            # The oldest quarterly ZIP on the download page (2026-12-18). The
            # page says data since 2016-04, but ZIPs are listed from 2021-04.
            earliest_date=date(2021, 4, 1),
            # The daily URL keeps about one day (2026-12-18: yesterday 200, the
            # day before 404), so there is no daily_files_from: any day whose
            # daily file answers 404 is read from its quarter's ZIP, current
            # quarter included (it holds up to yesterday).
            monthly_zip_url_template=(
                "https://denkiyoho.hepco.co.jp/area/data/zip/"
                "{period}_hokkaido_denkiyohou.zip"
            ),
            monthly_zip_member_template="juyo_01_{date_label}.csv",
            zip_months=3,
        ),
        PowerUsageArea(
            area="tokyo",
            area_no="03",
            # Not linked from the download page, which lists the monthly ZIPs
            # below; found by pattern and read on 2026-12-18. It answered 200
            # back to 2024-04-01 and 404 for 2023-04-01 and earlier.
            url_template=(
                "https://www.tepco.co.jp/forecast/html/images/juyo_03_{date_label}.csv"
            ),
            # The oldest monthly ZIP on the download page (202203 is a 404).
            earliest_date=date(2022, 4, 1),
            # As Hokkaido: no daily_files_from, a 404 on the daily URL means
            # the ZIP, which holds every day up to yesterday.
            monthly_zip_url_template=(
                "https://www.tepco.co.jp/forecast/html/images/{period}_power_usage.zip"
            ),
            monthly_zip_member_template="{date_label}_power_usage.csv",
            interval5_ignored_columns=1,
        ),
        PowerUsageArea(
            area="hokuriku",
            area_no="05",
            url_template=(
                "https://www.rikuden.co.jp/nw/denki-yoho/csv/juyo_05_{date_label}.csv"
            ),
            # The oldest day the site still serves (2026-12-30): 404 before it.
            earliest_date=date(2020, 12, 31),
            # A bulk load from local copies, 2020-04-01..2025-12-12. All of it is
            # Okinawa's report (docs/design/gold-dbt.md).
            rejected_loads=("20260815T",),
        ),
        PowerUsageArea(
            area="chubu",
            area_no="04",
            url_template=(
                "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
                "juyo_04_{date_label}.csv"
            ),
            # The monthly ZIPs start in 2019-04; the daily files on 2024-09-23.
            earliest_date=date(2019, 4, 1),
            monthly_zip_url_template=(
                "https://powergrid.chuden.co.jp/denki_yoho_content_data/"
                "download_csv/{ym}_power_usage.zip"
            ),
            monthly_zip_member_template="{ym}_power_usage/{date_label}_power_usage.csv",
            daily_files_from=date(2024, 9, 23),
        ),
        PowerUsageArea(
            area="okinawa",
            area_no="10",
            url_template="https://www.okiden.co.jp/denki2/juyo_10_{date_label}.csv",
            # 2016-04-01 answered 200 on 2026-11-28; the true first day is not known.
            earliest_date=date(2016, 4, 1),
        ),
        PowerUsageArea(
            area="chugoku",
            area_no="07",
            url_template=(
                "https://www.energia.co.jp/nw/jukyuu/sys/juyo_07_{date_label}.csv"
            ),
            # 2023-04-01 was read on 2026-12-05; the true first day is not known.
            earliest_date=date(2023, 4, 1),
        ),
        PowerUsageArea(
            area="kansai",
            area_no="06",
            url_template=(
                "https://www.kansai-td.co.jp/yamasou/juyo_06_{date_label}.csv"
            ),
            # Daily files seem to be removed as they age (2026-11-01 answered 200
            # and 2025-04-01 404 on 2026-12-05). Older days are in monthly ZIPs,
            # which are not wired up: a fixed daily_files_from would not describe
            # a moving limit.
            earliest_date=date(2026, 11, 1),
        ),
    )
}
