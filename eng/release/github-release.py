"""Create or resume a GitHub release, rejecting any substituted or unexpected asset."""
import hashlib
import os
from pathlib import Path
import subprocess
import sys

from packages import read_json, require


def finish(directory, tag):
    def gh(*args):
        return subprocess.check_output(["gh", *args])

    manifest = read_json((directory / "strategos-release-manifest.json").read_bytes())
    require(manifest["tag"] == tag and manifest["commit"] == os.environ["RELEASE_COMMIT"], "Release identity changed")
    files = {p.name: hashlib.sha256(p.read_bytes()).hexdigest() for p in directory.iterdir()}
    require(all(files[row["file"]] == row["sha256"] for row in manifest["packages"]), "Release asset changed")
    args = ("release", "view", tag, "--json", "tagName,isDraft,assets")
    probe = subprocess.run(["gh", *args], capture_output=True)
    if probe.returncode:
        require(b"release not found" in probe.stderr.lower() or b"http 404" in probe.stderr.lower(),
                "Could not read the GitHub release")
        gh("release", "create", tag, "--verify-tag", "--draft", "--generate-notes",
           *(["--prerelease", "--latest=false"] if manifest["release_class"] == "prerelease" else []))
    info = read_json(gh(*args))
    require(info["tagName"] == tag, "GitHub release tag differs")
    present = set()
    for asset in info["assets"]:
        name = asset["name"]
        require(name in files and asset.get("digest") == "sha256:" + files[name],
                "Existing GitHub release asset differs from the certified release")
        present.add(name)
    for name in sorted(files.keys() - present):
        require(info["isDraft"], "Published GitHub release is incomplete")
        gh("release", "upload", tag, str(directory / name))
    complete = read_json(gh(*args))
    require(complete["tagName"] == tag and len(complete["assets"]) == len(files) and
            {a["name"]: a["digest"] for a in complete["assets"]} == {k: "sha256:" + v for k, v in files.items()},
            "GitHub release assets differ from the certified upload")
    if complete["isDraft"]:
        gh("release", "edit", tag, "--draft=false")


if __name__ == "__main__":
    finish(Path(sys.argv[1]), os.environ["RELEASE_TAG"])
