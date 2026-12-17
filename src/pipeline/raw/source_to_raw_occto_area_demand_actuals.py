"""OCCTO area demand actuals (需要実績・日別) source-to-raw scraping and upload.

Source: 電力広域的運営推進機関 系統情報サービス (occtonet3.occto.or.jp). The
daily demand CSV holds every hour of every one of the ten areas plus the
ten-area total, so one file covers Kyushu as well -- whose own site forbids
programmatic access and is never contacted.

The CSV is behind a session web app. One fetch is five requests in one
session (verified live 2026-12-15):

  GET  LOGIN_login                       (creates the session; skipping it
                                          gets a "timed out" answer)
  POST CF01S010C?fwExtention.pathInfo=…  (opens the download screen)
  POST CF01S010C  actionSubType=print    (AJAX; answers a requestToken)
  POST CF01S010C  actionSubType=ok       (AJAX; answers a downloadKey and a
                                          new requestToken)
  POST CF01S010C  actionSubType=download (the CSV)

The AJAX answers report errors as HTTP 200 with ``returnCode`` /
``errMessage`` / ``interceptorErr``, so each is checked before the next
request. A pause separates every request. A range that reaches past the last
published day is not an error: the file simply has no rows for those days.

Design: docs/design/occto-area-demand-actuals.md.
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date, datetime, timedelta
from typing import Any

import requests

from common.http_scraper import BaseHttpScraper, RequestSpec, reject_html_body
from common.raw_ingestion_log import append_ingestion_log_entry
from common.storage_client import ObjectStorageClient
from common.utils import gen_uuid, get_now_utc, resolve_default_target_date
from pipeline.raw.source_to_raw_jma_forecast import JST

logger = logging.getLogger(__name__)

DATASET_NAME = "occto_area_demand_actuals"
OBJECT_PREFIX = "raw/occto/area_demand_actuals"

BASE_URL = "https://occtonet3.occto.or.jp/public/dfw/RP11/OCCTO/SD/"
SCREEN_ID = "CF01S010C"  # 情報ダウンロード
FORM_ID = "CF01S010P"
AREA_TAB = "1"  # エリア・広域ブロック情報
DAILY_DEMAND_ACTUALS = "12"  # 需要実績・日別
# Checkbox name -> value: the ten areas, north to south, and the ten-area total.
AREA_CHECKBOXES: Mapping[str, str] = {
    "hkd": "01",
    "thk": "02",
    "tko": "03",
    "chb": "04",
    "hkr": "05",
    "kns": "06",
    "cgk": "07",
    "skk": "08",
    "kys": "09",
    "oki": "10",
    "areaSum": "11",
}
REQUEST_DATE_FORMAT = "%Y/%m/%d"
# The server's own limit is unknown; seven days were fetched in one request.
MAX_DAYS_PER_REQUEST = 31
DEFAULT_WINDOW_DAYS = 7
SUCCESS_RETURN_CODE = "0"
AJAX_HEADERS: Mapping[str, str] = {
    "sdReqType": "AJAX",
    "X-Requested-With": "XMLHttpRequest",
}


class OcctoGridInfoError(RuntimeError):
    """The site answered, but with an error instead of the next step."""


@dataclass(frozen=True)
class OcctoAreaDemandConfig:
    base_url: str = BASE_URL
    timeout_seconds: int = 60
    # Seconds to wait before each request after the first: the flow is five
    # requests, and they are never sent back to back.
    request_interval_seconds: float = 2.0


@dataclass(frozen=True)
class ScrapedRange:
    """One downloaded CSV covering ``from_date`` .. ``to_date``."""

    from_date: date
    to_date: date
    file_name: str
    body: bytes
    source_url: str
    content_type: str = "text/csv"


def file_name_for(from_date: date, to_date: date) -> str:
    return f"demand_actuals_daily_{from_date.isoformat()}_{to_date.isoformat()}.csv"


def validate_date_range(from_date: date, to_date: date) -> None:
    if from_date > to_date:
        raise ValueError(f"from_date {from_date} is after to_date {to_date}")
    days = (to_date - from_date).days + 1
    if days > MAX_DAYS_PER_REQUEST:
        raise ValueError(
            f"{days} days requested; one request covers at most "
            f"{MAX_DAYS_PER_REQUEST} (split a backfill into several runs)"
        )


def resolve_default_date_range(now: datetime) -> tuple[date, date]:
    """D-7..D-1 in JST, like the other daily datasets."""
    to_date = resolve_default_target_date(now)
    return to_date - timedelta(days=DEFAULT_WINDOW_DAYS - 1), to_date


class OcctoAreaDemandScraper(BaseHttpScraper):
    """Downloads the daily demand actuals CSV for a range of dates."""

    def __init__(
        self,
        config: OcctoAreaDemandConfig | None = None,
        session: requests.Session | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        self.config = config or OcctoAreaDemandConfig()
        super().__init__(timeout_seconds=self.config.timeout_seconds, session=session)
        self._sleep = sleep
        self._requests_sent = 0

    @property
    def screen_url(self) -> str:
        return f"{self.config.base_url}{SCREEN_ID}"

    def build_request(self, target_at: datetime) -> RequestSpec:
        raise NotImplementedError(
            "The CSV covers a date range behind a token flow; use scrape()"
        )

    def _send(self, spec: RequestSpec) -> requests.Response:
        if self._requests_sent:
            self._sleep(self.config.request_interval_seconds)
        self._requests_sent += 1
        return self._execute(spec)

    def prepare(self, target_at: datetime) -> None:
        """Create the session and open the download screen."""
        self._send(RequestSpec(method="GET", url=f"{self.config.base_url}LOGIN_login"))
        self._send(
            RequestSpec(
                method="POST",
                url=self.screen_url,
                params={"fwExtention.pathInfo": SCREEN_ID, "fwExtention.prgbrh": "0"},
            )
        )

    def _form(
        self,
        sub_type: str,
        from_date: date,
        to_date: date,
        *,
        request_token: str = "",
        download_key: str = "",
    ) -> dict[str, Any]:
        return {
            "fwExtention.actionType": "reference",
            "fwExtention.actionSubType": sub_type,
            "fwExtention.pagingTargetTable": "",
            "fwExtention.pathInfo": SCREEN_ID,
            "fwExtention.prgbrh": "0",
            "fwExtention.formId": FORM_ID,
            "fwExtention.jsonString": "",
            "ajaxToken": "",
            "requestToken": request_token,
            "requestTokenBk": "",
            "transitionContextKey": "DEFAULT",
            "tabSntk": AREA_TAB,
            "downloadKey": download_key,
            "areaDataKnd": DAILY_DEMAND_ACTUALS,
            "areaNngpFrom": from_date.strftime(REQUEST_DATE_FORMAT),
            "areaNngpTo": to_date.strftime(REQUEST_DATE_FORMAT),
            **AREA_CHECKBOXES,
        }

    def _ajax(self, sub_type: str, data: dict[str, Any]) -> Mapping[str, Any]:
        """Send one AJAX step and return its form header, or raise on an error."""
        response = self._send(
            RequestSpec(
                method="POST",
                url=self.screen_url,
                headers=dict(AJAX_HEADERS),
                data=data,
            )
        )
        try:
            root = response.json()["root"]
        except (ValueError, KeyError, TypeError) as error:
            raise OcctoGridInfoError(
                f"The {sub_type} step did not answer the expected JSON"
            ) from error
        problem = root.get("interceptorErr") or root.get("errMessage")
        if problem or root.get("returnCode") != SUCCESS_RETURN_CODE:
            raise OcctoGridInfoError(
                f"The {sub_type} step was refused (returnCode="
                f"{root.get('returnCode')!r}): "
                f"{json.dumps(problem, ensure_ascii=False)}"
            )
        header = (root.get("bizRoot") or {}).get("header") or {}
        return header

    @staticmethod
    def _header_value(header: Mapping[str, Any], name: str, sub_type: str) -> str:
        value = (header.get(name) or {}).get("value")
        if not value:
            raise OcctoGridInfoError(f"The {sub_type} step answered no {name}")
        return str(value)

    def scrape(self, from_date: date, to_date: date) -> ScrapedRange:
        """Run the five-request flow and return the CSV bytes as served."""
        validate_date_range(from_date, to_date)
        self._requests_sent = 0
        self.prepare(datetime.combine(from_date, datetime.min.time(), tzinfo=JST))

        printed = self._ajax("print", self._form("print", from_date, to_date))
        token = self._header_value(printed, "requestToken", "print")

        checked = self._ajax(
            "ok", self._form("ok", from_date, to_date, request_token=token)
        )
        token = self._header_value(checked, "requestToken", "ok")
        download_key = self._header_value(checked, "downloadKey", "ok")

        response = self._send(
            RequestSpec(
                method="POST",
                url=self.screen_url,
                data=self._form(
                    "download",
                    from_date,
                    to_date,
                    request_token=token,
                    download_key=download_key,
                ),
            )
        )
        reject_html_body(
            response.content,
            source=f"{self.screen_url} (download {from_date}..{to_date})",
            hint="The system may be under maintenance.",
        )
        return ScrapedRange(
            from_date=from_date,
            to_date=to_date,
            file_name=file_name_for(from_date, to_date),
            body=response.content,
            source_url=self.screen_url,
        )


@dataclass(frozen=True)
class RawSnapshotResult:
    object_key: str
    sha256: str
    content_length: int


def _range_prefix(from_date: date, to_date: date) -> str:
    return (
        f"{OBJECT_PREFIX}/target_range={from_date.isoformat()}_{to_date.isoformat()}/"
    )


def run_source_to_raw_occto_area_demand_actuals(
    storage_client: ObjectStorageClient,
    scraper: OcctoAreaDemandScraper,
    bucket_name: str,
    *,
    from_date: date,
    to_date: date,
    execution_id: str | None = None,
    clock: Callable[[], datetime] = get_now_utc,
) -> RawSnapshotResult:
    """Download the range and save it as a new snapshot, pending for bronze.

    Every run saves: the range moves every day, so a file is almost never the
    same as the last one, and bronze appends only the rows that changed. The
    key is new each time (``ingested_at=``) and is never rewritten.
    """
    execution_id = execution_id or gen_uuid()
    scraped = scraper.scrape(from_date, to_date)
    sha256 = hashlib.sha256(scraped.body).hexdigest()

    ingested_at = clock()
    range_prefix = _range_prefix(from_date, to_date)
    snapshot_prefix = (
        f"{range_prefix}ingested_at={ingested_at.strftime('%Y%m%dT%H%M%S')}"
    )
    object_key = f"{snapshot_prefix}/{scraped.file_name}"
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=object_key,
        body=scraped.body,
        content_type=scraped.content_type,
    )
    metadata = {
        "source": "電力広域的運営推進機関 系統情報サービス",
        "source_url": scraped.source_url,
        "data_kind": "需要実績(日別)",
        "from_date": from_date.isoformat(),
        "to_date": to_date.isoformat(),
        "file_name": scraped.file_name,
        "ingested_at": ingested_at.isoformat(),
        "sha256": sha256,
        "content_length": len(scraped.body),
        "charset": "cp932",
    }
    storage_client.upload_bytes(
        bucket_name=bucket_name,
        object_name=f"{snapshot_prefix}/metadata.json",
        body=json.dumps(metadata, ensure_ascii=False, indent=2).encode(),
        content_type="application/json",
    )
    # scope_prefix: two runs over different ranges on the same day must not
    # clear each other's latest flag.
    append_ingestion_log_entry(
        storage_client,
        bucket_name,
        dataset=DATASET_NAME,
        ingested_at=ingested_at,
        file_hash=sha256,
        file_path=object_key,
        content_length=len(scraped.body),
        execution_id=execution_id,
        snapshot_date=ingested_at.astimezone(JST).date().isoformat(),
        scope_prefix=range_prefix,
    )
    logger.info(
        "OCCTO area demand actuals saved: %s..%s, %d bytes, sha256=%.8s, key=%s",
        from_date,
        to_date,
        len(scraped.body),
        sha256,
        object_key,
    )
    return RawSnapshotResult(
        object_key=object_key, sha256=sha256, content_length=len(scraped.body)
    )
