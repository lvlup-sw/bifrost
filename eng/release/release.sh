#!/usr/bin/env bash
# Release one tag with one command (#434).
#
#   eng/release/release.sh TAG [--plan] [--yes] [--branch NAME] [--timeout MINUTES]
#
# TAG is a product tag (v4.1.0-rc.7) or a contracts tag (bifrost-contracts-v0.21.4).
# The command does the steps that docs/operations/service-release.md describes, in order:
#
#   1. plan      Check the tag against eng/release/contract.json and the registries. Find the
#                package ids that are new to nuget.org and npm.
#   2. declare   Open a PR that sets eng/release/candidate.json to the tag and the new ids.
#                For a product tag the same commit rolls every PublicAPI baseline, so the
#                tag lists its whole public API as shipped (scripts/check-public-api-rolled.sh).
#   3. merge     Post /bk and /approve, wait for buildkite/bifrost-pr and the approval on the
#                PR head, then squash-merge. The merge is the release authority.
#   4. tag       Wait for bifrost-release to prove and pack main and create the tag.
#   5. approve   Wait for the publish workflow. Ask once, then approve its pending deployment.
#   6. confirm   Wait for the publish run, for every package on nuget.org and npm, and for a
#                published GitHub release with its assets.
#
# Each step checks the live state first and skips work that is already done, so run the same
# command again to resume after an interruption. --plan stops after step 1 and changes nothing.
# --yes approves the deployment without the prompt.
#
# Needs git, gh (REST only), jq and curl, a gh login that may push a branch, comment and merge,
# and a clean checkout of lvlup-sw/bifrost. The /bk and /approve comments work only for an
# enrolled maintainer and a repository admin.
set -euo pipefail

nuget_url=${BIFROST_RELEASE_NUGET_URL:-https://api.nuget.org/v3-flatcontainer}
npm_url=${BIFROST_RELEASE_NPM_URL:-https://registry.npmjs.org}
poll=${BIFROST_RELEASE_POLL_SECONDS:-30}

die() { echo "release: $*" >&2; exit 1; }
say() { echo "==> $*" >&2; }

usage() {
  sed -n '2,4p' "$0" | sed 's/^# \{0,1\}//' >&2
  exit 2
}

tag="" plan_only=false yes=false branch="" timeout=90
while (($#)); do
  case "$1" in
    --plan) plan_only=true ;;
    --yes) yes=true ;;
    --branch) branch=${2:?--branch needs a name}; shift ;;
    --timeout) timeout=${2:?--timeout needs minutes}; shift ;;
    -h|--help) usage ;;
    -*) die "unknown option $1" ;;
    *) [[ -z "$tag" ]] || die "give one tag"; tag=$1 ;;
  esac
  shift
done
[[ -n "$tag" ]] || usage
for tool in git gh jq curl; do
  command -v "$tool" >/dev/null || die "$tool is not on PATH"
done

root=$(git rev-parse --show-toplevel)
contract="$root/eng/release/contract.json"
roster="$root/eng/release/roster.json"
[[ -f "$contract" && -f "$roster" ]] || die "run this in a checkout of lvlup-sw/bifrost"
repo=$(jq -er .repository "$contract")
pipeline=$(jq -er '.buildkite.organization + "/" + .buildkite.pipeline_slug' "$contract")
deadline=$((SECONDS + timeout * 60))
branch=${branch:-release/$tag}

# The profile is the one whose tag prefix is the longest prefix of the tag, so that
# bifrost-contracts-v0.21.4 selects bifrost-contracts and not a profile with prefix v.
profile=$(jq -er --arg tag "$tag" '
  [.profiles | to_entries[] | select(.value.tag_prefix as $p | $tag | startswith($p))]
  | sort_by(.value.tag_prefix | length) | last | .key // empty' "$contract") \
  || die "$tag has no release profile in eng/release/contract.json"
prefix=$(jq -er --arg p "$profile" '.profiles[$p].tag_prefix' "$contract")
workflow=$(jq -er --arg p "$profile" '.profiles[$p].workflow' "$contract")
version=${tag#"$prefix"}
[[ "$version" =~ ^[0-9]+\.[0-9]+\.[0-9]+(-[0-9A-Za-z.-]+)?$ ]] || die "$tag does not end in a SemVer version"

# Wait until the named function succeeds, or stop at the deadline.
wait_for() {
  local what=$1
  shift
  until "$@"; do
    ((SECONDS < deadline)) || die "timed out after $timeout minutes waiting for $what. Run the same command again to resume."
    sleep "$poll"
  done
}

# Print the HTTP status of a GET request.
http_status() {
  curl -sS -o /dev/null -w '%{http_code}' --retry 3 "$1"
}

nuget_index() { echo "$nuget_url/$(tr '[:upper:]' '[:lower:]' <<<"$1")/index.json"; }
npm_doc() { echo "$npm_url/${1/\//%2f}"; }

# Print the roster ids of the profile that a registry serves: nuget and npm rows, once each.
profile_ids() {
  jq -r --arg p "$profile" '.[$p][] | select(.kind == "nuget" or .kind == "npm") | "\(.kind) \(.id)"' "$roster" | sort -u
}

# Succeed when the registry lists this version of the package.
published() {
  local kind=$1 id=$2 lower
  lower=$(tr '[:upper:]' '[:lower:]' <<<"$version")
  if [[ "$kind" == npm ]]; then
    curl -fsS --retry 3 "$(npm_doc "$id")" 2>/dev/null | jq -e --arg v "$version" '.versions | has($v)' >/dev/null
  else
    curl -fsS --retry 3 "$(nuget_index "$id")" 2>/dev/null | jq -e --arg v "$lower" '.versions | index($v)' >/dev/null
  fi
}

tag_exists() {
  git ls-remote --exit-code origin "refs/tags/$tag" >/dev/null 2>&1
}

step_plan() {
  say "Plan $tag: profile $profile, version $version, workflow $workflow"
  if [[ "$profile" != product ]]; then
    local pinned
    pinned=$(jq -er .version "$root/contracts/package.json")
    [[ "$version" == "$pinned" ]] || die "contracts/package.json pins $pinned. The contracts pack refuses $version."
  fi
  new_ids=()
  local kind id status
  while read -r kind id; do
    if [[ "$kind" == npm ]]; then status=$(http_status "$(npm_doc "$id")"); else status=$(http_status "$(nuget_index "$id")"); fi
    case "$status" in
      404) new_ids+=("$id") ;;
      200) if published "$kind" "$id"; then die "$id $version is already on the registry"; fi ;;
      *) die "the registry answered HTTP $status for $id" ;;
    esac
  done < <(profile_ids)
  candidate=$(jq -n --arg tag "$tag" '{tag: $tag} + (if $ARGS.positional == [] then {} else {new_package_ids: $ARGS.positional} end)' \
    --args ${new_ids[@]+"${new_ids[@]}"})
  say "New package ids: ${new_ids[*]:-none}"
  echo "$candidate"
}

# The number of the open PR from the release branch, or nothing.
open_pr() {
  gh api "repos/$repo/pulls?state=open&head=${repo%%/*}:$branch" --jq '.[0].number // empty'
}

main_candidate() {
  git fetch -q origin main
  git show origin/main:eng/release/candidate.json 2>/dev/null | jq -c . || true
}

step_declare() {
  if [[ "$(main_candidate)" == "$(jq -c . <<<"$candidate")" ]]; then
    say "main already declares $tag"
    return
  fi
  pr=$(open_pr)
  if [[ -n "$pr" ]]; then
    say "Reuse PR #$pr from $branch"
    return
  fi
  [[ -z "$(git -C "$root" status --porcelain)" ]] || die "the working tree has changes. Commit or stash them first."
  local work
  work=$(mktemp -d)
  git -C "$root" worktree add -q --detach "$work" origin/main
  echo "$candidate" >"$work/eng/release/candidate.json"
  local paths=(eng/release/candidate.json) rolled=""
  if [[ "$profile" == product ]]; then
    (cd "$work" && python3 scripts/ship-public-api.py --all) >&2
    paths+=(src)
    # shellcheck disable=SC2016 # The backticks are Markdown code spans, not command substitutions.
    rolled=' It rolls every `PublicAPI.Unshipped.txt` into `PublicAPI.Shipped.txt`, so the tag lists its whole public API as shipped.'
  fi
  git -C "$work" commit -q -m "release: Declare $tag" -- "${paths[@]}"
  git -C "$work" push -q origin "HEAD:refs/heads/$branch"
  git -C "$root" worktree remove --force "$work"
  local body
  # shellcheck disable=SC2016 # The backticks are Markdown code spans, not command substitutions.
  body=$(printf '## Background\n\nThis PR declares %s. After it merges, `%s` proves and packs main, creates the tag only if both pass, and publishes from the tag build.\n\n## Design Decisions\n\nNone.\n\n## Changes\n\n- `eng/release/candidate.json` names %s and the new package ids: %s.%s\n\n## Verification Performed\n\n- `eng/release/release.sh %s --plan` checked the profile and asked the registries for each roster id.\n\n## Post-Merge Operations\n\n- Approve the `bifrost-unified-publish` deployment when the publish workflow asks.\n' \
    "$tag" "$pipeline" "$tag" "${new_ids[*]:-none}" "$rolled" "$tag")
  pr=$(gh api "repos/$repo/pulls" -f title="release: Declare $tag" -f head="$branch" -f base=main -f body="$body" --jq .number)
  say "Opened https://github.com/$repo/pull/$pr"
}

head_sha() { gh api "repos/$repo/pulls/$pr" --jq .head.sha; }

# Post a command comment unless this user already posted it after the head commit.
comment_once() {
  local text=$1 sha=$2 since me
  since=$(gh api "repos/$repo/commits/$sha" --jq .commit.committer.date)
  me=$(gh api user --jq .login)
  if gh api "repos/$repo/issues/$pr/comments?per_page=100" \
      --jq "[.[] | select(.user.login == \"$me\" and .body == \"$text\" and .created_at >= \"$since\")] | length > 0" | grep -qx true; then
    return
  fi
  gh api "repos/$repo/issues/$pr/comments" -f body="$text" >/dev/null
  say "Posted $text on #$pr"
}

pr_checked() {
  local state
  state=$(gh api "repos/$repo/commits/$1/statuses" --jq '[.[] | select(.context == "buildkite/bifrost-pr")][0].state // "missing"')
  [[ "$state" == failure || "$state" == error ]] && die "buildkite/bifrost-pr failed on $1. Fix the PR, then run the command again."
  [[ "$state" == success ]]
}

pr_approved() {
  gh api "repos/$repo/pulls/$pr/reviews?per_page=100" \
    --jq "[.[] | select(.commit_id == \"$1\" and .state == \"APPROVED\")] | length > 0" | grep -qx true
}

step_merge() {
  [[ -n "${pr:-}" ]] || return 0
  local sha
  sha=$(head_sha)
  comment_once /bk "$sha"
  comment_once /approve "$sha"
  say "Wait for buildkite/bifrost-pr and an approval on $sha"
  wait_for "buildkite/bifrost-pr on #$pr" pr_checked "$sha"
  wait_for "an approval on #$pr" pr_approved "$sha"
  gh api -X PUT "repos/$repo/pulls/$pr/merge" -f sha="$sha" -f merge_method=squash \
    -f commit_title="release: Declare $tag (#$pr)" -f commit_message="" >/dev/null
  say "Merged #$pr"
}

step_tag() {
  tag_exists && { say "$tag exists"; return; }
  say "Wait for $pipeline to prove, pack and tag main: https://buildkite.com/$pipeline/builds?branch=main"
  wait_for "$pipeline to create $tag" tag_exists
  say "$pipeline created $tag"
}

# Print the newest publish run for the tag as JSON, or nothing.
publish_run() {
  gh api "repos/$repo/actions/workflows/$workflow/runs?event=workflow_dispatch&branch=$tag&per_page=5" \
    --jq '.workflow_runs[0] // empty | {id, status, conclusion, html_url}'
}

run_started() { [[ -n "$(publish_run)" ]]; }

run_waiting_or_done() {
  local status
  status=$(publish_run | jq -r .status)
  [[ "$status" == waiting || "$status" == completed ]]
}

run_done() { [[ "$(publish_run | jq -r .status)" == completed ]]; }

step_approve() {
  say "Wait for the $workflow run of $tag"
  wait_for "the $workflow run of $tag" run_started
  wait_for "the deployment of $tag" run_waiting_or_done
  local run id
  run=$(publish_run)
  id=$(jq -r .id <<<"$run")
  [[ "$(jq -r .status <<<"$run")" == waiting ]] || return 0
  local environments
  environments=$(gh api "repos/$repo/actions/runs/$id/pending_deployments" --jq '[.[] | select(.current_user_can_approve) | .environment.id]')
  [[ "$(jq length <<<"$environments")" -gt 0 ]] || die "you cannot approve the pending deployment of $(jq -r .html_url <<<"$run"). Ask a reviewer of the environment."
  if [[ "$yes" != true ]]; then
    local answer
    read -r -p "Publish $tag to the registries now? Approve the deployment of $(jq -r .html_url <<<"$run") [y/N] " answer </dev/tty
    [[ "$answer" == [yY]* ]] || die "the deployment was not approved. Run the same command again to approve it."
  fi
  jq -n --argjson ids "$environments" --arg c "Approved by eng/release/release.sh for $tag" \
    '{environment_ids: $ids, state: "approved", comment: $c}' |
    gh api -X POST "repos/$repo/actions/runs/$id/pending_deployments" --input - >/dev/null
  say "Approved the deployment of $tag"
}

all_published() {
  local kind id
  while read -r kind id; do
    published "$kind" "$id" || return 1
  done < <(profile_ids)
}

release_done() {
  gh api "repos/$repo/releases/tags/$tag" --jq '.draft == false and (.assets | length) > 0' 2>/dev/null | grep -qx true
}

step_confirm() {
  wait_for "the $workflow run of $tag to finish" run_done
  local run
  run=$(publish_run)
  [[ "$(jq -r .conclusion <<<"$run")" == success ]] || die "the $workflow run of $tag ended $(jq -r .conclusion <<<"$run"): $(jq -r .html_url <<<"$run")"
  say "Wait for every $profile package at $version on nuget.org and npm"
  wait_for "the registries to serve $version" all_published
  wait_for "a published GitHub release with assets for $tag" release_done
  say "Released $tag: https://github.com/$repo/releases/tag/$tag"
}

pr=""
if tag_exists; then
  say "$tag exists. Skip to the publish."
else
  step_plan
  [[ "$plan_only" == true ]] && exit 0
  step_declare
  step_merge
  step_tag
fi
[[ "$plan_only" == true ]] && exit 0
step_approve
step_confirm
