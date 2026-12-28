"""Log an orchestrated run's steps and turn a failed step into a non-zero exit."""

from __future__ import annotations

import logging
from collections.abc import Sequence

from orchestration.pipeline_result import PipelineStepResult, has_failed_step

logger = logging.getLogger(__name__)


def report_step_results(results: Sequence[PipelineStepResult]) -> None:
    """Log every step, then exit 1 if any failed.

    A failed step that only reached the log would still exit 0, and the
    scheduled workflows go by the exit code.
    """
    for result in results:
        logger.info(
            "Orchestrator step result: step=%s, status=%s, detail=%s",
            result.name,
            result.status,
            result.detail,
        )
    if has_failed_step(results):
        raise SystemExit(1)
