"""Publish only the certified files and verify registry bytes before releasing on GitHub."""
import argparse
import base64
import hashlib
import os
from pathlib import Path
import subprocess
import tempfile
import time
from urllib.error import HTTPError
from urllib.parse import quote, urlsplit
from urllib.request import urlopen
from zipfile import ZipFile

from packages import ARCHIVE_LIMIT, METADATA_LIMIT, canonical, read_json, require, snapshot

NUGET = "https://api.nuget.org/v3/index.json"
NPM = "https://registry.npmjs.org"


def fetch(url, limit):
    try:
        with urlopen(url, timeout=60) as response:
            data = response.read(limit + 1)
    except HTTPError as error:
        if error.code == 404:
            return None
        raise
    require(len(data) <= limit, "Registry response exceeded the archive limit")
    return data


def matches_nuget(path, data):
    if path.read_bytes() == data:
        return True
    if path.suffix != ".nupkg":
        return False
    # NuGet's repository signature covers a digest of the original unsigned ZIP.
    with tempfile.TemporaryDirectory() as tmp:
        remote = Path(tmp) / path.name
        remote.write_bytes(data)
        with ZipFile(remote) as archive:
            if archive.namelist().count(".signature.p7s") != 1 or archive.getinfo(".signature.p7s").file_size > METADATA_LIMIT:
                return False
            signature = archive.read(".signature.p7s")
        subprocess.run(["dotnet", "nuget", "verify", "--all", str(remote)], check=True)
        content = subprocess.check_output(["openssl", "cms", "-verify", "-binary", "-noverify", "-inform", "DER"],
                                          input=signature)
        digest = base64.b64encode(hashlib.sha256(path.read_bytes()).digest())
        return content.split() == [b"Version:1", b"2.16.840.1.101.3.4.2.1-Hash:" + digest]


def served(row, path):
    name, version = row["id"].lower(), row["version"]
    if row["kind"] == "npm":
        info = fetch(f"{NPM}/{quote(name, safe='@')}/{version}", METADATA_LIMIT)
        if info is None:
            return False
        dist = read_json(info)["dist"]
        require(dist["integrity"] == "sha512-" + base64.b64encode(hashlib.sha512(path.read_bytes()).digest()).decode() and
                dist.get("attestations", {}).get("provenance", {}).get("predicateType"),
                "The published npm archive differs or lacks provenance")
        url = urlsplit(dist["tarball"])
        require(url.scheme == "https" and url.netloc == "registry.npmjs.org", "Unknown npm artifact origin")
        data = fetch(url.geturl(), ARCHIVE_LIMIT)
        require(data is not None and hashlib.sha256(data).hexdigest() == row["sha256"], "Published tarball differs")
        return True
    if row["kind"] == "symbols":
        url = f"https://www.nuget.org/api/v2/symbolpackage/{name}/{version}"
    else:
        url = f"https://api.nuget.org/v3-flatcontainer/{name}/{version}/{name}.{version}.nupkg"
    data = fetch(url, ARCHIVE_LIMIT)
    if data is None:
        return False
    require(matches_nuget(path, data), f"Registry archive differs from the certified file {path.name}")
    return True


def publish(directory, profile, tag, commit):
    manifest = read_json((directory / "strategos-release-manifest.json").read_bytes())
    record = snapshot(directory, profile, tag, commit)
    require((directory / "strategos-packages.json").read_bytes() == canonical(record) and
            record["packages"] == manifest["packages"], "The downloaded job artifact differs from certification")
    # Preflight all identities before the first write. Replay already committed matching packages.
    rows = sorted(record["packages"], key=lambda row: row["kind"] == "symbols")
    needed = [row for row in rows if not served(row, directory / row["file"])]
    for row in needed:
        path = directory / row["file"]
        if row["kind"] == "npm":
            command = ["npm", "publish", str(path), "--access", "public", "--registry", NPM, "--ignore-scripts", "--provenance"]
            if "-" in row["version"]:
                command.extend(["--tag", "next"])
        else:
            command = ["dotnet", "nuget", "push", str(path), "--source", NUGET, "--api-key", os.environ["NUGET_API_KEY"]]
            if row["kind"] == "nuget":
                command.append("--no-symbols")
        outcome = subprocess.run(command, check=False)
        # A lost push response must be reconciled against the same immutable file.
        if outcome.returncode:
            require(served(row, path), f"Registry did not confirm {path.name}")
    for row in needed:
        deadline = time.monotonic() + 900
        while not served(row, directory / row["file"]):
            require(time.monotonic() < deadline, f"Registry verification timed out for {row['file']}")
            time.sleep(15)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("profile")
    parser.add_argument("directory", type=Path)
    args = parser.parse_args()
    publish(args.directory, args.profile, os.environ["RELEASE_TAG"], os.environ["RELEASE_COMMIT"])
