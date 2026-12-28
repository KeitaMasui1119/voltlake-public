"""One orchestrated run's id, its step results, and its row in the run log.

The first five orchestrators each spell this bookkeeping out inline: mint a
run id, keep the step in flight and its start time so a raised exception is
recorded against the step that raised it, and write the steps to
``metadata.pipeline_run_log`` on both the success and the failure path. The
orchestrators added for HJKS, area supply-demand and OCCTO area demand share
this class instead of a fourth and fifth copy.

``record()`` looks ``record_pipeline_run`` up on its module at call time, so a
test that patches ``orchestration.pipeline_run_log.record_pipeline_run`` keeps
every run away from a live catalog.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime

from common.utils import gen_uuid, get_now_utc
from orchestration import pipeline_run_log
from orchestration.pipeline_result import (
    PipelineStepResult,
    failed_step_result,
    stamp_step_timing,
)


@dataclass
class RecordedRun:
    """Step results of one run, timed and written to the run log once.

    Usage, mirroring the inline orchestrators::

        run = RecordedRun(pipeline_name=..., catalog_name=..., target_scope=...)
        try:
            run.start("source_to_raw")
            ...
            run.finish(PipelineStepResult(...))
        except Exception as error:
            run.fail(error)
            run.record()
            raise
        run.record()
        return run.results

    ``run_id`` is what every layer stamps as ``execution_id`` (raw ingestion
    log, bronze, silver), so a run in the log joins to every row it wrote.
    """

    pipeline_name: str
    catalog_name: str
    target_scope: str
    run_id: str = field(default_factory=gen_uuid)
    results: list[PipelineStepResult] = field(default_factory=list)
    _step: str = "start"
    _started_at: datetime = field(default_factory=get_now_utc)

    def start(self, step: str) -> None:
        """Note the step about to run and when it started."""
        self._step = step
        self._started_at = get_now_utc()

    def finish(self, result: PipelineStepResult) -> PipelineStepResult:
        """Keep a step's result, timed from the last ``start()``."""
        stamped = stamp_step_timing(result, started_at=self._started_at)
        self.results.append(stamped)
        return stamped

    def fail(self, error: BaseException) -> None:
        """Keep the step in flight as failed, with the exception as its detail."""
        self.finish(failed_step_result(self._step, error))

    def record(self) -> int:
        """Write the run's steps to the run log; reports rather than raises."""
        if not self.results:
            return 0
        return pipeline_run_log.record_pipeline_run(
            run_id=self.run_id,
            pipeline_name=self.pipeline_name,
            target_scope=self.target_scope,
            results=self.results,
            catalog_name=self.catalog_name,
        )
