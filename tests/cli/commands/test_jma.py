"""Tests for cli/commands/jma.py's scrape-jma-forecast and run-jma-orchestrator wiring.

The scheduled workflow runs this command and nothing else watches it, so the
exit code is the only way a failed office reaches a human: one office failing
has to fail the run, while the other offices are still saved (that part is
covered in tests/pipeline/jma/test_source_to_raw_jma_forecast.py).
"""

from __future__ import annotations

from datetime import date
from unittest.mock import MagicMock

import pytest

import main as main_module
from cli.commands import ALL_COMMANDS
from cli.commands import jma as jma_commands
from orchestration.pipeline_result import PipelineStepResult
from pipeline.jma.source_to_raw_jma_forecast import JMAOfficeResult
from pipeline.jma.source_to_raw_jma_xml import JMAXmlResult

ARGV = ["main.py", "scrape-jma-forecast"]


@pytest.fixture
def scraper(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    """Stand in for the storage client and the HTTP scraper, and expose the latter."""
    fake_scraper = MagicMock()
    monkeypatch.setattr(jma_commands, "ObjectStorageClient", MagicMock())
    monkeypatch.setattr(jma_commands, "JMAForecastScraper", lambda: fake_scraper)
    monkeypatch.setattr("sys.argv", ARGV)
    return fake_scraper


def _results(*statuses: str) -> list[JMAOfficeResult]:
    return [
        JMAOfficeResult(office_code=f"{i:06d}", status=status)  # type: ignore[arg-type]
        for i, status in enumerate(statuses)
    ]


def test_the_command_is_registered() -> None:
    assert "scrape-jma-forecast" in {spec.name for spec in ALL_COMMANDS}


def test_the_bucket_defaults_to_dev(
    monkeypatch: pytest.MonkeyPatch, scraper: MagicMock
) -> None:
    # Arrange
    seen: dict[str, object] = {}

    def _run(**kwargs: object) -> list[JMAOfficeResult]:
        seen.update(kwargs)
        return _results("saved")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_forecast", _run)

    # Act
    main_module.main()

    # Assert
    assert seen["bucket_name"] == "jp-power-grid-dev"


def test_every_office_saved_or_skipped_exits_cleanly(
    monkeypatch: pytest.MonkeyPatch, scraper: MagicMock
) -> None:
    # Arrange
    calls: list[dict[str, object]] = []

    def _run(**kwargs: object) -> list[JMAOfficeResult]:
        calls.append(kwargs)
        return _results("saved", "skipped", "skipped")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_forecast", _run)

    # Act: returning at all is the pass; SystemExit would be a failure.
    main_module.main()

    # Assert: the run happened, so a handler that never reached it cannot pass.
    assert len(calls) == 1
    scraper.close.assert_called_once()


def test_one_failed_office_exits_nonzero(
    monkeypatch: pytest.MonkeyPatch, scraper: MagicMock
) -> None:
    """A partial run must not look clean: the missed forecast is gone for good."""
    # Arrange
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_forecast",
        lambda **_: _results("saved", "failed", "saved"),
    )

    # Act / Assert
    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1


def test_the_scraper_is_closed_even_when_the_run_raises(
    monkeypatch: pytest.MonkeyPatch, scraper: MagicMock
) -> None:
    # Arrange
    def _boom(**_: object) -> list[JMAOfficeResult]:
        raise RuntimeError("storage unreachable")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_forecast", _boom)

    # Act
    with pytest.raises(RuntimeError):
        main_module.main()

    # Assert
    scraper.close.assert_called_once()


# --- run-jma-orchestrator ---


ORCHESTRATOR_ARGV = ["main.py", "run-jma-orchestrator"]


def _steps(*statuses: str) -> list[PipelineStepResult]:
    return [
        PipelineStepResult(name=f"step{i}", status=status, detail="")
        for i, status in enumerate(statuses)
    ]


def _patch_orchestrator(
    monkeypatch: pytest.MonkeyPatch, results: list[PipelineStepResult]
) -> list[dict[str, object]]:
    calls: list[dict[str, object]] = []

    def _run(**kwargs: object) -> list[PipelineStepResult]:
        calls.append(kwargs)
        return results

    monkeypatch.setattr(jma_commands, "run_jma_orchestrated_pipeline", _run)
    return calls


def test_the_orchestrator_command_is_registered() -> None:
    assert "run-jma-orchestrator" in {spec.name for spec in ALL_COMMANDS}


def test_the_orchestrator_exits_nonzero_when_a_step_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """A failed step that only reaches the run log would still exit 0."""
    monkeypatch.setattr("sys.argv", ORCHESTRATOR_ARGV)
    _patch_orchestrator(monkeypatch, _steps("success", "failed", "skipped"))

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1


def test_the_orchestrator_exits_cleanly_when_nothing_failed(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sys.argv", ORCHESTRATOR_ARGV)
    calls = _patch_orchestrator(monkeypatch, _steps("skipped", "skipped", "skipped"))

    main_module.main()

    assert len(calls) == 1


def test_the_orchestrator_passes_its_options_to_the_pipeline(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(
        "sys.argv",
        [
            *ORCHESTRATOR_ARGV,
            "--allow-duplicate-source",
            "--from-date",
            "2026-11-01",
            "--to-date",
            "2026-11-02",
        ],
    )
    calls = _patch_orchestrator(monkeypatch, _steps("success"))

    main_module.main()

    assert calls[0]["bucket_name"] == "jp-power-grid-dev"
    assert calls[0]["catalog_name"] == "dlh_basin"
    assert calls[0]["allow_duplicate_source"] is True
    assert calls[0]["silver_from_date"] == date(2026, 11, 1)
    assert calls[0]["silver_to_date"] == date(2026, 11, 2)


def test_the_orchestrator_defaults_to_every_forecast_date(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sys.argv", ORCHESTRATOR_ARGV)
    calls = _patch_orchestrator(monkeypatch, _steps("success"))

    main_module.main()

    assert calls[0]["silver_from_date"] is None
    assert calls[0]["silver_to_date"] is None
    assert calls[0]["from_raw"] is False


def test_the_orchestrator_can_start_from_raw(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("sys.argv", [*ORCHESTRATOR_ARGV, "--from-raw"])
    calls = _patch_orchestrator(monkeypatch, _steps("skipped", "success", "success"))

    main_module.main()

    assert calls[0]["from_raw"] is True


# --- scrape-jma-xml ---------------------------------------------------------


@pytest.fixture
def xml_scraper(monkeypatch: pytest.MonkeyPatch) -> MagicMock:
    fake_scraper = MagicMock()
    monkeypatch.setattr(jma_commands, "ObjectStorageClient", MagicMock())
    monkeypatch.setattr(jma_commands, "JMAXmlScraper", lambda: fake_scraper)
    return fake_scraper


def _xml_results(*statuses: str) -> list[JMAXmlResult]:
    return [
        JMAXmlResult(file_name=f"f{i}.xml", office_code="130000", status=status)  # type: ignore[arg-type]
        for i, status in enumerate(statuses)
    ]


def test_the_xml_command_is_registered() -> None:
    assert "scrape-jma-xml" in {spec.name for spec in ALL_COMMANDS}


def test_the_xml_command_defaults_to_the_long_feed_and_the_dev_bucket(
    monkeypatch: pytest.MonkeyPatch, xml_scraper: MagicMock
) -> None:
    seen: dict[str, object] = {}

    def _run(**kwargs: object) -> list[JMAXmlResult]:
        seen.update(kwargs)
        return _xml_results("saved")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_xml", _run)
    monkeypatch.setattr("sys.argv", ["main.py", "scrape-jma-xml"])

    main_module.main()

    assert seen["bucket_name"] == "jp-power-grid-dev"
    assert seen["feed"] == "long"
    xml_scraper.close.assert_called_once()


def test_the_xml_command_can_read_the_high_frequency_feed(
    monkeypatch: pytest.MonkeyPatch, xml_scraper: MagicMock
) -> None:
    seen: dict[str, object] = {}
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_xml",
        lambda **kw: seen.update(kw) or _xml_results("saved"),
    )
    monkeypatch.setattr(
        "sys.argv", ["main.py", "scrape-jma-xml", "--feed", "high-frequency"]
    )

    main_module.main()

    assert seen["feed"] == "high-frequency"


def test_one_failed_report_makes_the_xml_command_exit_nonzero(
    monkeypatch: pytest.MonkeyPatch, xml_scraper: MagicMock
) -> None:
    """The run retries it next time only if someone sees it failed."""
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_xml",
        lambda **_: _xml_results("saved", "failed", "skipped"),
    )
    monkeypatch.setattr("sys.argv", ["main.py", "scrape-jma-xml"])

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 1
    xml_scraper.close.assert_called_once()


def test_an_unreachable_feed_exits_nonzero_and_closes_the_scraper(
    monkeypatch: pytest.MonkeyPatch, xml_scraper: MagicMock
) -> None:
    def _down(**_: object) -> list[JMAXmlResult]:
        raise ConnectionError("feed down")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_xml", _down)
    monkeypatch.setattr("sys.argv", ["main.py", "scrape-jma-xml"])

    with pytest.raises(ConnectionError):
        main_module.main()

    xml_scraper.close.assert_called_once()


# --- scrape-jma-xml --run-log-catalog ----------------------------------------


@pytest.fixture
def xml_run_log(monkeypatch: pytest.MonkeyPatch) -> list[dict[str, object]]:
    """Capture run log writes; treat every catalog but dlh_dev as REST."""
    from orchestration import pipeline_run_log

    calls: list[dict[str, object]] = []
    monkeypatch.setattr(
        pipeline_run_log,
        "record_pipeline_run",
        lambda **kw: calls.append(kw) or len(kw["results"]),  # type: ignore[arg-type]
    )
    monkeypatch.setattr(jma_commands, "is_sql_catalog", lambda name: name == "dlh_dev")
    return calls


def test_without_a_run_log_catalog_the_xml_command_writes_no_run_log(
    monkeypatch: pytest.MonkeyPatch,
    xml_scraper: MagicMock,
    xml_run_log: list[dict[str, object]],
) -> None:
    seen: dict[str, object] = {}
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_xml",
        lambda **kw: seen.update(kw) or _xml_results("saved"),
    )
    monkeypatch.setattr("sys.argv", ["main.py", "scrape-jma-xml"])

    main_module.main()

    assert xml_run_log == []
    assert seen["execution_id"] is None


def test_the_xml_run_is_recorded_under_the_id_on_its_raw_log_rows(
    monkeypatch: pytest.MonkeyPatch,
    xml_scraper: MagicMock,
    xml_run_log: list[dict[str, object]],
) -> None:
    seen: dict[str, object] = {}
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_xml",
        lambda **kw: seen.update(kw) or _xml_results("saved", "skipped"),
    )
    monkeypatch.setattr(
        "sys.argv", ["main.py", "scrape-jma-xml", "--run-log-catalog", "dlh_basin"]
    )

    main_module.main()

    (call,) = xml_run_log
    assert call["run_id"] == seen["execution_id"]
    assert call["pipeline_name"] == "jma_forecast_xml"
    assert call["catalog_name"] == "dlh_basin"
    (step,) = call["results"]  # type: ignore[misc]
    assert step.status == "success"
    assert "saved=1" in step.detail


def test_a_failed_xml_report_is_a_failed_step_in_the_run_log(
    monkeypatch: pytest.MonkeyPatch,
    xml_scraper: MagicMock,
    xml_run_log: list[dict[str, object]],
) -> None:
    monkeypatch.setattr(
        jma_commands,
        "run_source_to_raw_jma_xml",
        lambda **_: _xml_results("saved", "failed"),
    )
    monkeypatch.setattr(
        "sys.argv", ["main.py", "scrape-jma-xml", "--run-log-catalog", "dlh_basin"]
    )

    with pytest.raises(SystemExit):
        main_module.main()

    (step,) = xml_run_log[0]["results"]  # type: ignore[misc]
    assert step.status == "failed"


def test_an_unreachable_feed_is_recorded_before_it_is_re_raised(
    monkeypatch: pytest.MonkeyPatch,
    xml_scraper: MagicMock,
    xml_run_log: list[dict[str, object]],
) -> None:
    def _down(**_: object) -> list[JMAXmlResult]:
        raise ConnectionError("feed down")

    monkeypatch.setattr(jma_commands, "run_source_to_raw_jma_xml", _down)
    monkeypatch.setattr(
        "sys.argv", ["main.py", "scrape-jma-xml", "--run-log-catalog", "dlh_basin"]
    )

    with pytest.raises(ConnectionError):
        main_module.main()

    (step,) = xml_run_log[0]["results"]  # type: ignore[misc]
    assert step.status == "failed"
    assert step.detail == "ConnectionError: feed down"
    xml_scraper.close.assert_called_once()


def test_a_sqlite_run_log_catalog_is_refused_before_any_download(
    monkeypatch: pytest.MonkeyPatch,
    xml_scraper: MagicMock,
    xml_run_log: list[dict[str, object]],
) -> None:
    """Without a restore before and a backup after, a SQLite write would split
    the catalog from storage."""
    called: list[object] = []
    monkeypatch.setattr(
        jma_commands, "run_source_to_raw_jma_xml", lambda **kw: called.append(kw)
    )
    monkeypatch.setattr(
        "sys.argv", ["main.py", "scrape-jma-xml", "--run-log-catalog", "dlh_dev"]
    )

    with pytest.raises(SystemExit) as exit_info:
        main_module.main()

    assert exit_info.value.code == 2
    assert called == []
    assert xml_run_log == []
