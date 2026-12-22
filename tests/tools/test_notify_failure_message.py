"""The Slack text for a failed run: tools/notify_failure_message.py.

The log lines below are trimmed from real failures (2026-12-20 to 12-22).
"""

from __future__ import annotations

import json
from pathlib import Path

import notify_failure_message as nfm
import pytest

TS = "2026-12-21T19:53:41.4912345Z "

BEHIND_LOG = "\n".join(
    [
        f"{TS}##[group]Run uv run --locked python src/main.py restore-catalog",
        f"{TS}2026-12-21 19:53:41,491 | ERROR | BEHIND bronze.power_usage_hokkaido"
        "_daily_summary: catalog -> s3://b/x/01384.metadata.json, newest on storage"
        " -> s3://b/x/01385.metadata.json",
        f"{TS}2026-12-21 19:53:41,491 | ERROR | BEHIND bronze.power_usage_hokkaido"
        "_hourly: catalog -> a, newest on storage -> b",
        f"{TS}2026-12-21 19:53:41,491 | ERROR | BEHIND bronze.power_usage_hokkaido"
        "_interval5: catalog -> a, newest on storage -> b",
        f"{TS}2026-12-21 19:53:41,491 | ERROR | Catalog 'dlh_dev' is not in sync "
        "with storage. Inspect the tables above.",
        f"{TS}##[error]Process completed with exit code 1.",
    ]
)

HJKS_403_LOG = "\n".join(
    [
        f"{TS}Traceback (most recent call last):",
        f'{TS}  File "src/main.py", line 10, in <module>',
        f"{TS}requests.exceptions.HTTPError: 403 Client Error: Forbidden for url: "
        "https://hjks.jepx.or.jp/hjks/outages;jsessionid=FHSaURPErvsdslEX",
        f"{TS}##[error]Process completed with exit code 1.",
    ]
)

DNS_LOG = "\n".join(
    [
        f"{TS}urllib3.exceptions.NameResolutionError: HTTPSConnection(host='x.jp', "
        "port=443): Failed to resolve 'x.jp'",
        f"{TS}urllib3.exceptions.MaxRetryError: HTTPSConnectionPool(host='x.jp'): "
        "Max retries exceeded",
        f"{TS}requests.exceptions.ConnectionError: HTTPSConnectionPool(host='x.jp')"
        ": Max retries exceeded",
        f"{TS}##[error]Failed companies: tohoku",
    ]
)

RUN = nfm.RunInfo(
    event_name="workflow_run",
    workflow_name="JMA pipeline",
    conclusion="failure",
    head_branch="main",
    trigger="schedule",
    started_at="2026-12-21T19:51:56Z",
    run_url="https://github.com/o/r/actions/runs/1",
)


def _job(job_id: int, conclusion: str, steps: list[tuple[str, str]]) -> dict:
    return {
        "id": job_id,
        "name": "JMA raw to silver (R2 dev)",
        "conclusion": conclusion,
        "started_at": "2026-12-21T19:51:58Z",
        "completed_at": "2026-12-21T19:53:45Z",
        "steps": [{"name": n, "conclusion": c} for n, c in steps],
    }


FAILED_JOBS = {
    "jobs": [
        _job(
            7,
            "failure",
            [
                ("Set up job", "success"),
                ("Restore the catalog DB", "failure"),
                ("Back up", "skipped"),
            ],
        ),
        _job(8, "skipped", []),
    ]
}


def test_the_message_names_the_failed_step_errors_and_advice() -> None:
    jobs = nfm.failed_jobs(FAILED_JOBS)

    text = nfm.build_message(RUN, jobs, {"7": BEHIND_LOG})

    assert text is not None
    assert text.startswith(":rotating_light: *JMA pipeline* が failure で終了")
    assert "失敗: JMA raw to silver (R2 dev) › Restore the catalog DB" in text
    assert "BEHIND bronze.power_usage_hokkaido_daily_summary ほか2件" in text
    assert "対処の目安: カタログのずれです" in text
    assert "開始: 2026-12-22 04:51 JST(2分)" in text
    assert text.endswith("<https://github.com/o/r/actions/runs/1|runを開く>")


def test_the_last_exception_of_a_traceback_comes_first_without_its_session_id() -> None:
    lines = nfm.error_lines(HJKS_403_LOG)

    assert lines[0] == (
        "requests.exceptions.HTTPError: 403 Client Error: Forbidden for url: "
        "https://hjks.jepx.or.jp/hjks/outages"
    )
    assert all("jsessionid" not in line for line in lines)
    assert all("exit code" not in line for line in lines)
    assert nfm.hint_for([HJKS_403_LOG], "failure") is not None


def test_a_dns_failure_gets_its_own_advice() -> None:
    assert "名前解決" in (nfm.hint_for([DNS_LOG], "failure") or "")
    assert len(nfm.error_lines(DNS_LOG)) <= nfm.MAX_ERROR_LINES


def test_only_the_exit_code_is_kept_when_nothing_else_is_found() -> None:
    log = f"{TS}some output\n{TS}##[error]Process completed with exit code 2."

    assert nfm.error_lines(log) == ["Process completed with exit code 2."]


def test_long_lines_are_cut() -> None:
    log = f"{TS}##[error]" + "x" * 500

    (line,) = nfm.error_lines(log)
    assert len(line) == nfm.MAX_LINE_CHARS


def test_markup_from_the_log_is_escaped() -> None:
    jobs = nfm.failed_jobs(FAILED_JOBS)
    log = f"{TS}##[error]<!channel> & friends"

    text = nfm.build_message(RUN, jobs, {"7": log}) or ""

    assert "&lt;!channel&gt; &amp; friends" in text
    assert "<!channel>" not in text


def test_without_jobs_or_logs_the_short_notice_still_goes_out() -> None:
    text = nfm.build_message(RUN, [], {})

    assert text is not None
    assert "失敗:" not in text
    assert "```" not in text
    assert "開始: 2026-12-22 04:51 JST /" in text


def test_a_manual_run_posts_the_test_message() -> None:
    run = nfm.RunInfo(event_name="workflow_dispatch", this_run_url="https://u")

    assert nfm.build_message(run, [], {}) == (
        ":white_check_mark: voltlake-public の失敗通知のテストです (<https://u|run>)"
    )


STOPPED_JOBS = {
    "jobs": [
        _job(
            9,
            "cancelled",
            [
                ("Set up job", "success"),
                ("Restore the catalog DB", "success"),
                ("Expire snapshots, silver then gold then bronze", "cancelled"),
            ],
        )
    ]
}
PENDING_CANCELLED_JOBS = {"jobs": [_job(10, "cancelled", [])]}


def test_a_job_killed_at_its_time_limit_is_told() -> None:
    run = nfm.RunInfo(
        event_name="workflow_run",
        workflow_name="Iceberg maintenance",
        conclusion="cancelled",
        started_at="2026-12-19T20:35:32Z",
        run_url="https://u",
    )
    jobs = nfm.failed_jobs(STOPPED_JOBS, include_stopped=True)
    log = f"{TS}##[error]The operation was canceled."

    text = nfm.build_message(run, jobs, {"9": log}) or ""

    assert "› Expire snapshots, silver then gold then bronze" in text
    assert "時間切れか手動のキャンセル" in text


def test_a_run_cancelled_while_pending_is_not_told() -> None:
    run = nfm.RunInfo(event_name="workflow_run", conclusion="cancelled")
    jobs = nfm.failed_jobs(PENDING_CANCELLED_JOBS, include_stopped=True)

    assert jobs == []
    assert nfm.build_message(run, jobs, {}) is None


def test_cancelled_jobs_are_ignored_unless_asked_for() -> None:
    assert nfm.failed_jobs(STOPPED_JOBS) == []


@pytest.mark.parametrize("jobs_text", ["not json", "[]"])
def test_the_cli_tolerates_an_unreadable_jobs_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    jobs_text: str,
) -> None:
    jobs = tmp_path / "jobs.json"
    jobs.write_text(jobs_text, encoding="utf-8")
    monkeypatch.setenv("EVENT_NAME", "workflow_run")
    monkeypatch.setenv("WORKFLOW_NAME", "HJKS pipeline")
    monkeypatch.setenv("CONCLUSION", "failure")

    assert nfm.main(["--jobs", str(jobs), "--logs-dir", str(tmp_path / "none")]) == 0
    assert "*HJKS pipeline* が failure で終了" in capsys.readouterr().out


def test_the_cli_reads_logs_by_job_id(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "jobs.json").write_text(json.dumps(FAILED_JOBS), encoding="utf-8")
    logs = tmp_path / "logs"
    logs.mkdir()
    (logs / "7.txt").write_text(BEHIND_LOG, encoding="utf-8")
    monkeypatch.setenv("EVENT_NAME", "workflow_run")
    monkeypatch.setenv("CONCLUSION", "failure")

    nfm.main(["--jobs", str(tmp_path / "jobs.json"), "--logs-dir", str(logs)])

    assert "BEHIND" in capsys.readouterr().out


def test_a_cancelled_run_with_nothing_started_prints_nothing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    jobs = tmp_path / "jobs.json"
    jobs.write_text(json.dumps(PENDING_CANCELLED_JOBS), encoding="utf-8")
    monkeypatch.setenv("EVENT_NAME", "workflow_run")
    monkeypatch.setenv("CONCLUSION", "cancelled")

    nfm.main(["--jobs", str(jobs)])

    assert capsys.readouterr().out == ""
