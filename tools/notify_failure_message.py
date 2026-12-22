"""Build the Slack text for a failed workflow run (notify-failure.yml).

The first version of the notice named only the workflow, its conclusion and a
link, so every failure meant opening the run to see why (2026-12-22). This
adds which job and step failed, up to three error lines from that job's log,
and, for the failures seen so far, what usually fixes them.

Standard library only: the notifier runs it with the runner's python3, without
installing the project. Every input is optional, so a run whose jobs or logs
could not be fetched still gets the short notice.

    python3 tools/notify_failure_message.py --jobs jobs.json --logs-dir logs/

reads the run's details from the environment (see ``RunInfo.from_env``) and
prints the message.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import sys
from collections.abc import Iterable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from pathlib import Path

JST = timedelta(hours=9)
MAX_ERROR_LINES = 3
MAX_LINE_CHARS = 200
FAILED = ("failure", "timed_out")
# A job killed at its timeout-minutes ends `cancelled`, not `timed_out`: the
# 2026-12-20 Iceberg maintenance run did, and no notice went out.
STOPPED = ("cancelled",)

# "2026-12-21T19:53:41.4912345Z " at the start of every Actions log line.
_TIMESTAMP = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z ")
_ANSI = re.compile(r"\x1b\[[0-9;]*m")
# A session id or query string in a URL says nothing about the failure.
_URL_NOISE = re.compile(r"(;jsessionid=|\?)[^\s'\")]*")
_ERROR_LINE = re.compile(
    r"\| ERROR \||^##\[error\]|^[A-Za-z_][\w.]*(?:Error|Exception|Exit)\b.*:"
)
_EXIT_CODE_ONLY = re.compile(r"^##\[error\]Process completed with exit code \d+\.?$")
_BEHIND = re.compile(r"BEHIND (\S+?):")
_EXCEPTION = re.compile(r"^[A-Za-z_][\w.]*(?:Error|Exception)")

# (pattern in the log, advice). The first that matches is shown.
HINTS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"CatalogBackupConflictError"),
        "latest.db が先に進んでいます。"
        "restore-catalog --force のあと verify-catalog --repair",
    ),
    (
        re.compile(r"BEHIND |not in sync with storage"),
        "カタログのずれです。手元の書き込みが止まっていれば Production admin の "
        "verify-catalog(apply)で直り、次の実行で取り戻せます",
    ),
    (
        re.compile(r"NameResolutionError|Failed to resolve"),
        "取得先サイトの名前解決エラー(サイト側)です。次の実行で取り直します",
    ),
    (
        re.compile(r"403 Client Error|HTTP 403"),
        "取得先サイトが 403 で断りました(サイト側)。次の実行で取り直します",
    ),
)
STOPPED_HINT = (
    "時間切れか手動のキャンセルで止められました。途中まで書いていれば、"
    "カタログのずれに注意(次の実行が復元で止まります)"
)


@dataclass(frozen=True)
class RunInfo:
    event_name: str = ""
    workflow_name: str = ""
    conclusion: str = ""
    head_branch: str = ""
    trigger: str = ""
    started_at: str = ""
    run_url: str = ""
    run_attempt: str = "1"
    this_run_url: str = ""

    @classmethod
    def from_env(cls, env: dict[str, str]) -> RunInfo:
        return cls(
            event_name=env.get("EVENT_NAME", ""),
            workflow_name=env.get("WORKFLOW_NAME", ""),
            conclusion=env.get("CONCLUSION", ""),
            head_branch=env.get("HEAD_BRANCH", ""),
            trigger=env.get("TRIGGER", ""),
            started_at=env.get("STARTED_AT", ""),
            run_url=env.get("RUN_URL", ""),
            run_attempt=env.get("RUN_ATTEMPT", "1") or "1",
            this_run_url=env.get("THIS_RUN_URL", ""),
        )


@dataclass(frozen=True)
class FailedJob:
    job_id: str
    name: str
    conclusion: str
    failed_steps: tuple[str, ...]
    started_at: str | None
    completed_at: str | None


def escape(text: str) -> str:
    """Slack mrkdwn treats & < > as markup."""
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _parse_time(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        return datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return None


def _ran(job: dict) -> bool:
    """Whether the job got past setting up, i.e. did any of its own work."""
    return any(
        step.get("name") != "Set up job"
        and step.get("conclusion") in ("success", *FAILED, *STOPPED)
        for step in job.get("steps", [])
    )


def failed_jobs(
    jobs_payload: dict, *, include_stopped: bool = False
) -> list[FailedJob]:
    """The failed or timed-out jobs of a run, from the API's jobs listing.

    With `include_stopped`, also the jobs that were cancelled after they had
    started work (a timeout or a hand cancel). A run the concurrency group
    cancelled while it was still pending never starts a job, so it gives none.
    """
    wanted = FAILED + STOPPED if include_stopped else FAILED
    result = []
    for job in jobs_payload.get("jobs", []):
        conclusion = job.get("conclusion")
        if conclusion not in wanted:
            continue
        if conclusion in STOPPED and not _ran(job):
            continue
        steps = tuple(
            step.get("name", "")
            for step in job.get("steps", [])
            if step.get("conclusion") in wanted
        )
        result.append(
            FailedJob(
                job_id=str(job.get("id", "")),
                name=job.get("name", ""),
                conclusion=job.get("conclusion", ""),
                failed_steps=steps,
                started_at=job.get("started_at"),
                completed_at=job.get("completed_at"),
            )
        )
    return result


def clean_line(line: str) -> str:
    line = _ANSI.sub("", line.rstrip("\r\n"))
    line = _TIMESTAMP.sub("", line)
    line = _URL_NOISE.sub("", line)
    return line.strip()


def error_lines(log_text: str, limit: int = MAX_ERROR_LINES) -> list[str]:
    """Up to `limit` distinct error lines, most telling first.

    BEHIND lines (one per table) are folded into one. "Process completed with
    exit code" is kept only when nothing else was found.
    """
    found: list[str] = []
    behind: list[str] = []
    exit_codes: list[str] = []
    for raw in log_text.splitlines():
        line = clean_line(raw)
        if not _ERROR_LINE.search(line):
            continue
        match = _BEHIND.search(line)
        if match:
            behind.append(match.group(1))
            continue
        if _EXIT_CODE_ONLY.match(line):
            exit_codes.append(line.removeprefix("##[error]"))
            continue
        # Drop the timestamp and level a Python log line starts with.
        if "| ERROR |" in line:
            line = line.split("| ERROR |", 1)[1].strip()
        line = line.removeprefix("##[error]").strip()
        if line and line not in found:
            found.append(line)

    lines = []
    if behind:
        rest = f" ほか{len(behind) - 1}件" if len(behind) > 1 else ""
        lines.append(f"BEHIND {behind[0]}{rest}")
    # The last exception of a traceback is the one that names the cause.
    exceptions = [line for line in found if _EXCEPTION.match(line)]
    others = [line for line in found if line not in exceptions]
    lines.extend(exceptions[-1:] + others + exceptions[:-1])
    if not lines:
        lines.extend(exit_codes[:1])
    return [_truncate(line) for line in lines[:limit]]


def _truncate(line: str) -> str:
    return line if len(line) <= MAX_LINE_CHARS else line[: MAX_LINE_CHARS - 1] + "…"


def hint_for(texts: Iterable[str], conclusion: str) -> str | None:
    joined = "\n".join(texts)
    for pattern, advice in HINTS:
        if pattern.search(joined):
            return advice
    if conclusion in ("timed_out", *STOPPED):
        return STOPPED_HINT
    return None


def _jst_stamp(value: str) -> str:
    parsed = _parse_time(value)
    if parsed is None:
        return value
    return (parsed.astimezone(UTC) + JST).strftime("%Y-%m-%d %H:%M JST")


def _duration(jobs: list[FailedJob]) -> str | None:
    starts = [t for t in (_parse_time(j.started_at) for j in jobs) if t]
    ends = [t for t in (_parse_time(j.completed_at) for j in jobs) if t]
    if not starts or not ends:
        return None
    minutes = round((max(ends) - min(starts)).total_seconds() / 60)
    return f"{max(minutes, 1)}分"


def build_message(
    run: RunInfo, jobs: list[FailedJob], logs: dict[str, str]
) -> str | None:
    """The Slack text, or None when there is nothing to tell.

    `logs` maps a failed job's id to its log text. A cancelled run is told only
    when one of its jobs had started work (`failed_jobs(include_stopped=True)`
    found one): the dlh-dev-catalog group cancels a pending run it replaces,
    which is expected and not worth a message.
    """
    if run.event_name == "workflow_dispatch":
        return (
            ":white_check_mark: voltlake-public の失敗通知のテストです "
            f"(<{run.this_run_url}|run>)"
        )
    if run.conclusion in STOPPED and not jobs:
        return None

    attempt = f" (attempt {run.run_attempt})" if run.run_attempt != "1" else ""
    name = escape(run.workflow_name)
    conclusion = escape(run.conclusion)
    lines = [f":rotating_light: *{name}* が {conclusion} で終了{attempt}"]

    for job in jobs[:2]:
        where = escape(job.name)
        if job.failed_steps:
            where += " › " + escape(", ".join(job.failed_steps))
        lines.append(f"失敗: {where}")

    errors: list[str] = []
    for job in jobs[:2]:
        for line in error_lines(logs.get(job.job_id, "")):
            if line not in errors:
                errors.append(line)
    errors = errors[:MAX_ERROR_LINES]
    if errors:
        lines.append("```" + "\n".join(escape(e) for e in errors) + "```")

    advice = hint_for([*logs.values(), *errors], run.conclusion)
    if advice:
        lines.append(f"対処の目安: {escape(advice)}")

    started = _jst_stamp(run.started_at)
    duration = _duration(jobs)
    when = f"{started}({duration})" if duration else started
    branch = escape(run.head_branch)
    lines.append(f"開始: {when} / ブランチ: {branch} / 起動: {escape(run.trigger)}")
    lines.append(f"<{run.run_url}|runを開く>")
    return "\n".join(lines)


def _read_jobs(path: Path | None, *, include_stopped: bool) -> list[FailedJob]:
    if path is None or not path.is_file():
        return []
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except ValueError:
        return []
    if not isinstance(payload, dict):
        return []
    return failed_jobs(payload, include_stopped=include_stopped)


def _read_logs(directory: Path | None) -> dict[str, str]:
    if directory is None or not directory.is_dir():
        return {}
    return {
        path.stem: path.read_text(encoding="utf-8", errors="replace")
        for path in directory.glob("*.txt")
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(
        description="Build the Slack text for a failed workflow run."
    )
    parser.add_argument("--jobs", type=Path, help="the run's jobs listing (JSON)")
    parser.add_argument(
        "--logs-dir", type=Path, help="one <job id>.txt per failed job's log"
    )
    args = parser.parse_args(argv)
    run = RunInfo.from_env(dict(os.environ))
    jobs = _read_jobs(args.jobs, include_stopped=run.conclusion in STOPPED)
    message = build_message(run, jobs, _read_logs(args.logs_dir))
    # Nothing printed means nothing to post.
    if message is not None:
        print(message)
    return 0


if __name__ == "__main__":
    sys.exit(main())
