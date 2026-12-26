#!/usr/bin/env bash
# Decide whether the nightly mutation and Bats suites have to run (scheduled.yml).
#
# Usage: nightly-plan.sh >> "$GITHUB_OUTPUT"
# Reads GITHUB_REPOSITORY, GITHUB_SHA and GITHUB_EVENT_NAME, and calls `gh api` with GH_TOKEN. Prints `needed=false`
# when the latest run of scheduled.yml that ran both suites on this commit passed them, and `needed=true` otherwise:
# a failure after a success counts, so a green night always means that the suites pass. A run started by hand always
# runs them, and so does a night on which the earlier runs cannot be read.
# Exit status: 0 always; the only output on standard output is the `needed=` line.
set -euo pipefail

runs="repos/${GITHUB_REPOSITORY-}/actions/workflows/scheduled.yml/runs?head_sha=${GITHUB_SHA-}&status=completed&per_page=100"
# A weekly run and a night that skips both suites say nothing about them, so the jobs decide and not the run.
verdict='[.jobs[] | select(.name == "Mutation tests" or .name == "Makefile tests (Bats)") | .conclusion]
  | if . == ["success", "success"] then "passed" elif all(. == "skipped") then "skipped" else "failed" end'

needed=true
if [ "${GITHUB_EVENT_NAME-}" = schedule ]; then
  if ids=$(gh api "$runs" --jq '.workflow_runs[].id'); then
    # GitHub lists the newest run first.
    for id in $ids; do
      result=$(gh api "repos/${GITHUB_REPOSITORY}/actions/runs/${id}/jobs?per_page=100" --jq "$verdict") || result=unreadable
      [ "$result" != skipped ] || continue
      [ "$result" != passed ] || needed=false
      break
    done
  else
    echo 'nightly-plan.sh: the earlier runs could not be read; running the suites' >&2
  fi
fi

echo "needed=${needed}"
