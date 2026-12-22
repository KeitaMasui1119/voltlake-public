---
name: ship
description: Commit the current work on a feature branch, push, open a PR, wait for CI, squash-merge it and delete the branch. Stops at the first failure. Use when the user says "ship it", "/ship", or asks to commit, push, merge and clean up in one go.
disable-model-invocation: true
---

# /ship

Take the work on the current feature branch to `main`: gates, commit, push, PR, CI, merge, cleanup.
The user running `/ship` is the authorization for every step below, **and for nothing else**:
no deploys, no force pushes, no merging a red PR.

## 0. Preconditions (stop and say why if any fails)

- `git branch --show-current` is not `main`. `CLAUDE.md` forbids editing on `main`; if the work was
  done there, stop and tell the user (do not move it silently).
- There is something to ship: uncommitted changes, or commits ahead of `main`.
- Files that must not be committed are not staged: `.env`, `.dev.vars`, `*.pem`, `local_catalog/`.
  Stage by name or `git add -A` only after `git status --porcelain` shows nothing like those.
- If the change has a design doc (`docs/design/*.md`) whose `Status` is not `approved`, stop: the
  Codex review (`/codex-review`) has not passed. Do not run the review from here.

## 1. Quality gates

Run `uv run nox` (lint, format_check, typecheck, test, worker, audit). Save the output to a temp file.
Any session failing: stop, report the failing part of the output, change nothing else.

## 2. Commit

- One commit unless the user said otherwise. Conventional Commits: `feat|fix|refactor|docs|test|chore|perf|ci: <what>`,
  a short body that says *why*. English, matching `git log` in this repository.
- End the message with the attribution lines given in the session's system-reminder (Co-Authored-By
  and Claude-Session), when present.
- Pre-commit hooks may rewrite files (end-of-file fixer). If the commit fails because a hook changed
  files, re-add and commit again once; if it fails twice, stop and report.

## 3. Push and open the PR

- `git push -u origin <branch>`.
- `gh pr create --base main` with: a Summary (what and why, what is deliberately out of scope), a Test plan
  with checked boxes for what was run and unchecked ones for what needs a person (deploys, post-merge
  checks), and the attribution line for PR bodies from the session's system-reminder.
- Print the PR URL.

## 4. Wait for CI

Poll `gh pr checks <n>` until nothing is pending (about 20 s apart, give up after about 10 minutes and
report what is still pending).

- **All pass** → step 5.
- **Any fails** → stop. Show the failing check names and the tail of `gh run view --log-failed` for the
  first one. Do not merge, do not retry blindly, do not push fixes unasked.

## 5. Merge and clean up

- `gh pr merge <n> --squash --delete-branch`.
- `git checkout main && git pull`, then confirm the local branch is gone (`git branch --list`).
- Report the new `main` commit.

## 6. Report

Say what was merged (PR number, `main` commit), and list what is **still manual**, taken from the PR's
unchecked test-plan boxes: for a Worker change, that the `Deploy Worker` run the merge started
succeeded (`gh run list --workflow deploy-worker.yml --limit 1`), and any check that needs a
scheduled window to pass.

## Never, from this skill

- `wrangler deploy`, or anything else that changes a running service by hand (the merge itself
  starting `deploy-worker.yml` is expected).
- `git push --force`, `--no-verify`, or skipping a failing gate.
- Merging with a red or still-pending check, or with the design doc not `approved`.
- Editing code to make a gate pass: that is a separate, visible step the user asked for.
