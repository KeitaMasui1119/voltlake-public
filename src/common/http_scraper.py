"""Shared HTTP scraper primitives for pipeline modules."""

from __future__ import annotations

import logging
import random
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import requests

logger = logging.getLogger(__name__)

_HTML_PREFIXES = (b"<!doctype html", b"<html")
_UTF8_BOM = b"\xef\xbb\xbf"
_SNIFF_BYTES = 256


class UnexpectedHtmlResponseError(ValueError):
    """A download answered with an HTML page where a data file was expected."""


def reject_html_body(body: bytes, *, source: str, hint: str = "") -> None:
    """Raise if a downloaded body is an HTML page rather than a data file.

    Some sites answer 200 with an HTML page ("no data", an error screen)
    instead of failing the request, so `raise_for_status()` cannot catch it.
    Saving that page as a raw snapshot would only fail later in bronze, after
    the manifest and ingestion log already point at it. Sniffs the first
    bytes only: a CSV cell may legitimately start with "<".
    """
    head = body[:_SNIFF_BYTES].removeprefix(_UTF8_BOM).lstrip().lower()
    if head.startswith(_HTML_PREFIXES):
        message = f"{source} returned an HTML page instead of the expected data file"
        raise UnexpectedHtmlResponseError(f"{message}. {hint}" if hint else message)


# Statuses worth another try: the server or a proxy had a bad moment (5xx) or asked
# us to slow down (429). Any other 4xx is the request's fault and repeating it
# cannot help.
RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})
_RETRYABLE_EXCEPTIONS = (requests.Timeout, requests.ConnectionError)


@dataclass(frozen=True)
class RetryPolicy:
    """How a scraper retries one HTTP request (docs/design/http-retry.md).

    ``max_attempts`` counts the first try, so 3 means two retries. The pause
    before retry ``n`` is ``base_delay_seconds * 2 ** (n - 1)`` plus up to
    ``jitter_fraction`` of itself, so scrapers started together do not retry in
    step.
    """

    max_attempts: int = 3
    base_delay_seconds: float = 2.0
    jitter_fraction: float = 0.25

    def delay_before_retry(self, retry_number: int) -> float:
        """Seconds to wait before retry ``retry_number`` (1 for the first)."""
        delay = self.base_delay_seconds * 2 ** (retry_number - 1)
        return delay + random.uniform(0.0, delay * self.jitter_fraction)  # noqa: S311 -- jitter, not security


@dataclass(frozen=True)
class RequestSpec:
    """HTTP request definition for a scraper run."""

    method: str
    url: str
    headers: dict[str, str] | None = None
    params: dict[str, Any] | None = None
    data: dict[str, Any] | None = None


class BaseHttpScraper(ABC):
    """Abstract base class for HTTP-based scrapers."""

    def __init__(
        self,
        *,
        timeout_seconds: int = 30,
        session: requests.Session | None = None,
        retry_policy: RetryPolicy | None = None,
    ) -> None:
        self.timeout_seconds = timeout_seconds
        self.session = session or requests.Session()
        self.retry_policy = retry_policy or RetryPolicy()

    @abstractmethod
    def build_request(self, target_at: datetime) -> RequestSpec:
        """Build an HTTP request specification for the target time."""

    def prepare(self, target_at: datetime) -> None:
        """Perform preparatory requests before build_request() is called.

        Default is a no-op. Scrapers that must establish session state
        (cookies, disclaimer agreement, form tokens) before the main
        request can be built should override this and issue requests
        through self.session; build_request() then only needs to
        construct the final RequestSpec.
        """
        return None

    def send_with_retry(
        self, send: Callable[[], requests.Response]
    ) -> requests.Response:
        """Call ``send`` until it gives a usable response or attempts run out.

        A timeout, a dropped connection, or a 429/5xx answer is retried after
        a pause. Anything else (a 4xx, an unrelated exception) comes straight
        back, and so does the last failure once ``max_attempts`` is used up --
        the caller sees the real error, never a swallowed one. A retryable
        status is returned as a response, not raised, so the caller's
        ``raise_for_status()`` decides what it means.
        """
        policy = self.retry_policy
        for attempt in range(1, policy.max_attempts + 1):
            is_last = attempt == policy.max_attempts
            try:
                response = send()
            except _RETRYABLE_EXCEPTIONS as error:
                if is_last:
                    raise
                reason = f"{type(error).__name__}: {error}"
            else:
                if response.status_code not in RETRYABLE_STATUS_CODES or is_last:
                    return response
                reason = f"HTTP {response.status_code}"
            delay = policy.delay_before_retry(attempt)
            logger.warning(
                "HTTP request failed (%s); retrying in %.1fs (attempt %d/%d)",
                reason,
                delay,
                attempt + 1,
                policy.max_attempts,
            )
            time.sleep(delay)
        raise AssertionError("unreachable: the last attempt returns or raises")

    def _execute(self, spec: RequestSpec) -> requests.Response:
        """Execute a pre-built RequestSpec and return the raw response."""
        response = self.send_with_retry(
            lambda: self.session.request(
                method=spec.method,
                url=spec.url,
                headers=spec.headers,
                params=spec.params,
                data=spec.data,
                timeout=self.timeout_seconds,
            )
        )
        response.raise_for_status()
        return response

    def fetch_response(self, target_at: datetime) -> requests.Response:
        """Execute request and return the raw response."""
        self.prepare(target_at)
        spec = self.build_request(target_at)
        return self._execute(spec)

    def fetch(self, target_at: datetime) -> bytes:
        """Execute request and return response bytes."""
        return self.fetch_response(target_at).content

    def close(self) -> None:
        """Close the underlying HTTP session."""
        self.session.close()

    def __enter__(self) -> BaseHttpScraper:
        """Enable context manager usage."""
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        """Close session when exiting context manager."""
        self.close()
