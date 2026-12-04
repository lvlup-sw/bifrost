"""Download strictly scoped Buildkite artifacts, then independently inspect the certified archives."""
import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import time
from uuid import UUID

from packages import ARCHIVE_LIMIT, METADATA_LIMIT, canonical, expected_files, read_json, release_version, require, snapshot


MANIFEST = "strategos-release-manifest.json"
PACK_LIST = "strategos-packages.json"
IDENTITY = read_json(Path(__file__).with_name("repository-cutover.json").read_bytes())


def uuid(value):
    require(isinstance(value, str) and str(UUID(value)) == value, "Expected canonical UUID")
    return value


def git(*args):
    return subprocess.check_output(["git", *args], text=True).strip()


class Build:
    def __init__(self, number, token):
        require(re.fullmatch("[1-9][0-9]{0,9}", number), "Invalid Buildkite build number")
        require(token and not any(c in token for c in "\r\n"), "Missing Buildkite read credential")
        self.url = "https://api.buildkite.com/v2/organizations/lvlup-sw/pipelines/strategos-release/builds/" + number
        self.token = token

    def get(self, path, limit):
        # curl strips Authorization on cross-origin redirects. Only the artifact download may redirect.
        return subprocess.run(
            ["curl", "--fail", "--silent", "--show-error", "--retry", "3", "--max-time", "90",
             "--proto", "=https", "--proto-redir", "=https", "--max-filesize", str(limit), "--header", "@-",
             *(["--location"] if path.endswith("/download") else []), self.url + path],
            input=("Authorization: Bearer " + self.token + "\n").encode(), stdout=subprocess.PIPE, check=True,
        ).stdout

    def artifacts(self, job, names):
        # A release step has at most 39 files. Refuse an unexpected second page or a duplicate filename.
        rows = read_json(self.get(f"/jobs/{job}/artifacts?per_page=100", 2**20))
        require(isinstance(rows, list) and len(rows) == len(names) < 100, "Unexpected artifact count")
        require(all(r["state"] == "finished" and r["job_id"] == job for r in rows), "Unfinished or foreign artifact")
        result = {r["path"]: uuid(r["id"]) for r in rows}
        require(set(result) == set(names), "Artifact names differ from the reviewed roster")
        return result

    def download(self, job, artifact, limit):
        return self.get(f"/jobs/{job}/artifacts/{artifact}/download", limit)


def passed_jobs(build, commit, tag, number, build_id, pipeline_id):
    require(build["id"] == build_id and build["number"] == int(number) and build["commit"] == commit and
            build["branch"] == tag and build.get("tag") in (None, tag) and build.get("source") == "webhook" and
            not build.get("pull_request") and build["state"] == "passed" and build["pipeline"]["id"] == pipeline_id and
            build["pipeline"]["slug"] == "strategos-release", "Build does not match the admitted tag or pipeline")
    jobs = {}
    for job in build["jobs"]:
        if job["type"] == "waiter" or job.get("retried") is True:
            continue
        key = job["step_key"]
        require(job["type"] == "script" and key not in jobs and job["state"] == "passed" and
                type(job.get("exit_status")) is int and job["exit_status"] == 0 and job["soft_failed"] is False,
                "Release job did not pass")
        jobs[key] = uuid(job["id"])
    require({"release-admission", "release-pack", "release-handoff"} <= jobs.keys(), "Missing release jobs")
    return jobs


def verify(profile, target, env):
    tag, commit, number = env["RELEASE_TAG"], env["RELEASE_COMMIT"], env["RELEASE_BUILD_NUMBER"]
    version = release_version(profile, tag)
    build_id, pipeline_id = uuid(env["RELEASE_BUILD_ID"]), uuid(env["BIFROST_RELEASE_PIPELINE_ID"])
    require(env["GITHUB_REPOSITORY"] == IDENTITY["repository"] and
            env["GITHUB_REPOSITORY_ID"] == str(IDENTITY["survivor_repository_id"]) and
            env["GITHUB_EVENT_NAME"] == "workflow_dispatch" and env["GITHUB_REF"] == "refs/tags/" + tag and
            re.fullmatch("[a-f0-9]{40}", commit) and env["GITHUB_SHA"] == commit == git("rev-parse", "HEAD"),
            "Dispatched ref or repository differs from the survivor")
    tag_ref = "refs/tags/" + tag
    require(git("rev-parse", tag_ref + "^{commit}") == commit and
            commit in git("rev-list", "--first-parent", "refs/remotes/origin/main").splitlines(),
            "Tag does not identify a first-parent commit")
    require(re.fullmatch("[a-f0-9]{64}", env["RELEASE_MANIFEST_SHA256"]), "Invalid manifest digest")
    client = Build(number, env["BUILDKITE_RELEASE_READ_TOKEN"])
    deadline = time.monotonic() + 900
    while True:
        build = read_json(client.get("?include_retried_jobs=true", 8 * 2**20))
        if build["state"] not in ("scheduled", "creating", "running"):
            break
        require(time.monotonic() < deadline, "Build did not finish")
        time.sleep(10)

    jobs = passed_jobs(build, commit, tag, number, build_id, pipeline_id)
    handoff, pack = jobs["release-handoff"], jobs["release-pack"]
    published = client.artifacts(handoff, [MANIFEST])
    raw = client.download(handoff, published[MANIFEST], METADATA_LIMIT)
    require(hashlib.sha256(raw).hexdigest() == env["RELEASE_MANIFEST_SHA256"], "Handoff digest differs")
    manifest = read_json(raw)
    require(raw == canonical(manifest) and manifest["schema"] == "lvlup-strategos-release-manifest/v1" and
            manifest["release_class"] == ("prerelease" if "-" in version else "stable") and
            (manifest["repository"], manifest["repository_id"], manifest["tag"], manifest["tag_object"],
             manifest["commit"], manifest["version"], manifest["profile"]) ==
            (IDENTITY["repository"], IDENTITY["survivor_repository_id"], tag, git("rev-parse", tag_ref), commit, version, profile),
            "Handoff is for a different release")
    require(manifest["buildkite"] == dict(organization="lvlup-sw", pipeline_slug="strategos-release",
            pipeline_id=pipeline_id, build_id=build_id, build_number=int(number), pack_job_id=pack, handoff_job_id=handoff),
            "Manifest job identities differ")
    proofs = manifest["certification"]
    require(isinstance(proofs, list) and proofs and all(jobs.get(p["suite"]) == p["job_id"] for p in proofs) and
            len(proofs) == len({p["suite"] for p in proofs}) and
            {p["suite"] for p in proofs} == set(jobs) - {"release-admission", "release-pack", "release-handoff"},
            "Certification jobs differ from the passed build")
    files = expected_files(profile, version)
    archives = client.artifacts(pack, [PACK_LIST, *files])
    record = client.download(pack, archives[PACK_LIST], METADATA_LIMIT)
    target.mkdir()
    for name in files:
        (target / name).write_bytes(client.download(pack, archives[name], ARCHIVE_LIMIT))
    checked = snapshot(target, profile, tag, commit)
    require(record == canonical(checked) and checked["packages"] == manifest["packages"],
            "Packed bytes differ from the certified handoff")
    (target / PACK_LIST).write_bytes(record)
    (target / MANIFEST).write_bytes(raw)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile", choices=("product", "strategos-contracts", "bifrost-contracts"))
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    verify(args.profile, args.directory, os.environ)
