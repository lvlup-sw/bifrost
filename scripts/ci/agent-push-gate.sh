#!/usr/bin/env bash
# Claude Code PreToolUse hook, registered in .claude/settings.json. Before a Bash command that
# pushes (git push, gh pr create, gh stack push or submit), run scripts/ci/fast-gates.sh.
# Exit 2 blocks the command, and Claude Code shows stderr to the agent.
set -uo pipefail

command=$(python3 -I -c 'import json, sys; print(json.load(sys.stdin).get("tool_input", {}).get("command", ""))') || exit 0

pushes='(^|[^[:alnum:]_./-])(git([[:space:]]+(-[Cc][[:space:]]+[^[:space:]]+|--?[^[:space:]]+))*[[:space:]]+push|gh[[:space:]]+(pr[[:space:]]+create|stack[[:space:]]+(push|submit)))([[:space:]]|$)'
grep -Eq "$pushes" <<<"$command" || exit 0

root=$(git rev-parse --show-toplevel 2>/dev/null) || exit 0
[[ -f "$root/scripts/ci/fast-gates.sh" ]] || exit 0

if ! output=$(bash "$root/scripts/ci/fast-gates.sh" 2>&1); then
  {
    echo 'Push blocked: scripts/ci/fast-gates.sh failed. These are the same checks the Buildkite PR build runs.'
    echo 'Fix the findings below, commit, and push again.'
    tail -n 80 <<<"$output"
  } >&2
  exit 2
fi
