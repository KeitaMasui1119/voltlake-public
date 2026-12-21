"""Retry an Iceberg commit that lost a race to another writer.

With a SQL catalog each machine writes its own copy of the catalog, so two
writers never meet in one. On Basin Catalog (Iceberg REST) they do, and a
commit made from metadata another writer has since replaced is refused
(docs/design/basin-catalog-migration.md, P2).

PyIceberg 0.12 retries a refused commit itself (`commit.retry.num-retries`, 4
by default, waiting 100 ms, 200 ms, 400 ms, 800 ms), but a Basin commit takes
seconds, so two writers exhaust that and it raises CommitFailedException (Basin
PoC check 2: the log shows all four internal retries, then the failure). Its
retry also rebases the same rows without reading the table again, which is
fine for a blind append or a window replace and wrong for a write that decided
its rows by reading the table first: such a table needs those retries off.

retry_commit() runs the whole attempt again, not only the write: an attempt
must load the table afresh and redo every read its write depends on, so a
retry never writes what a stale read decided. It retries the two exceptions
PyIceberg guarantees left nothing committed -- CommitFailedException and
ValidationException (an overwrite whose window another writer changed) -- and
never CommitStateUnknownException: that commit may have landed, and running it
again could write the rows twice.
"""

from __future__ import annotations

import random
import time
from collections.abc import Callable

from pyiceberg.catalog import Catalog
from pyiceberg.exceptions import CommitFailedException, ValidationException
from pyiceberg.table import Table

from common.utils import get_logger

logger = get_logger(__name__)

# Each attempt already includes PyIceberg's own retries (a few seconds on Basin).
# In the PoC five outer attempts absorbed every conflict two writers produced;
# more than that is a pile-up worth failing.
COMMIT_MAX_ATTEMPTS = 5
_BACKOFF_BASE_SECONDS = 1.0


def retry_commit[T](
    attempt: Callable[[], T],
    *,
    what: str,
    max_attempts: int = COMMIT_MAX_ATTEMPTS,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Run ``attempt`` until it commits, at most ``max_attempts`` times.

    ``what`` names the table in the log. After the last failure the last
    CommitFailedException or ValidationException is raised; any other exception
    is raised at once.
    """
    for attempt_no in range(1, max_attempts + 1):
        try:
            return attempt()
        except CommitFailedException, ValidationException:
            if attempt_no == max_attempts:
                raise
            delay = _BACKOFF_BASE_SECONDS * 2 ** (attempt_no - 1)
            delay *= 1 + random.random() / 2  # noqa: S311 - jitter, not crypto
            logger.warning(
                "Commit to %s lost a race with another writer (attempt %d/%d); "
                "retrying in %.1fs",
                what,
                attempt_no,
                max_attempts,
                delay,
            )
            sleep(delay)
    raise AssertionError("unreachable: the loop returns or raises")


INTERNAL_RETRIES_PROPERTY = "commit.retry.num-retries"


def _without_internal_retries(table: Table) -> Table:
    """Turn PyIceberg's own commit retry off for this table, once.

    That retry rebases the same rows onto newer metadata without reading the
    table again, so a write whose rows were decided by a read would be applied
    on a decision another writer has since made stale. A table property, so it
    holds for every writer; it is committed only when not already "0".
    """
    if table.properties.get(INTERNAL_RETRIES_PROPERTY) == "0":
        return table
    with table.transaction() as txn:
        txn.set_properties({INTERNAL_RETRIES_PROPERTY: "0"})
    logger.info("Turned PyIceberg's internal commit retry off for %s", table.name())
    return table


def retry_read_then_write[T](
    catalog: Catalog,
    identifier: str,
    attempt: Callable[[Table], T],
    *,
    max_attempts: int = COMMIT_MAX_ATTEMPTS,
    sleep: Callable[[float], None] = time.sleep,
) -> T:
    """Run a write that reads the table first, retrying it whole on a lost race.

    For bronze, which appends only the rows (or files) the table does not hold
    yet. Each try loads the table afresh and hands it to ``attempt``, which must
    do its reads and its write on that table, so a retry decides again from
    what is there now (docs/design/basin-catalog-migration.md, P2b).
    """

    def one_try() -> T:
        table = _without_internal_retries(catalog.load_table(identifier))
        return attempt(table)

    return retry_commit(
        one_try, what=identifier, max_attempts=max_attempts, sleep=sleep
    )
