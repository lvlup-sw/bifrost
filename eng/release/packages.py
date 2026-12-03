#!/usr/bin/env python3
"""Record and verify the exact archives that the Strategos release controller certifies."""

import argparse
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile
import xml.etree.ElementTree as ET
import zipfile

ROSTER = Path(__file__).with_name("roster.json")
LIST_SCHEMA = "lvlup-strategos-packages/v1"
TAG_PREFIXES = {"product": "v", "strategos-contracts": "contracts-v", "bifrost-contracts": "bifrost-contracts-v"}
VERSION = re.compile(r"(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)\.(0|[1-9][0-9]*)(?:-([0-9a-z-]+(?:\.[0-9a-z-]+)*))?")
REVISION = re.compile(r"[0-9a-f]{40}")
ARCHIVE_LIMIT = 64 * 1024 * 1024
METADATA_LIMIT = 1024 * 1024


def require(condition, message):
    if not condition:
        raise ValueError(message)


def read_json(raw):
    def unique(items):
        result = {}
        for key, value in items:
            require(key not in result, f"Duplicate JSON member: {key}")
            result[key] = value
        return result

    return json.loads(raw, object_pairs_hook=unique)


def canonical(value):
    return (json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=True) + "\n").encode()


def release_version(profile, tag):
    prefix = TAG_PREFIXES[profile]
    require(tag.startswith(prefix), f"The {profile} profile requires a {prefix} tag")
    version = tag.removeprefix(prefix)
    match = VERSION.fullmatch(version)
    require(match is not None and len(version) <= 127, "The tag does not have a normalized release version")
    require(not any(part.isdecimal() and len(part) > 1 and part.startswith("0")
                    for part in (match[4] or "").split(".")), "The tag has a leading-zero version component")
    return version


def archive_name(package_id, kind, version):
    if kind == "npm":
        return f"{package_id.removeprefix('@').replace('/', '-')}-{version}.tgz"
    suffix = {"nuget": "nupkg", "symbols": "snupkg"}[kind]
    return f"{package_id}.{version}.{suffix}"


def expected_files(profile, version):
    rows = read_json(ROSTER.read_bytes())[profile]
    names = {archive_name(row["id"], row["kind"], version): row for row in rows}
    require(len(names) == len(rows), "The release roster repeats an archive")
    return names


def inspect_nuget(path, symbols):
    with zipfile.ZipFile(path) as archive:
        entries = archive.infolist()
        require(len(entries) <= 4096 and len({entry.filename for entry in entries}) == len(entries),
                f"Ambiguous ZIP entries in {path.name}")
        nuspecs = [entry for entry in entries if entry.filename.endswith(".nuspec") and "/" not in entry.filename]
        require(len(nuspecs) == 1 and nuspecs[0].file_size <= METADATA_LIMIT, f"Expected one root nuspec in {path.name}")
        raw = archive.read(nuspecs[0])
        require(b"<!DOCTYPE" not in raw.upper(), f"Unexpected nuspec document type in {path.name}")
        metadata = ET.fromstring(raw).find("{*}metadata")
        require(metadata is not None, f"Missing nuspec metadata in {path.name}")
        package_types = metadata.findall("{*}packageTypes/{*}packageType")
        is_symbols = [entry.get("name") for entry in package_types] == ["SymbolsPackage"]
        require(is_symbols == symbols, f"Wrong package type in {path.name}")
        if not symbols:
            require(metadata.findtext("{*}license") == "Apache-2.0", f"Wrong license in {path.name}")
        repo = metadata.find("{*}repository")
        require(repo is not None and repo.get("url", "").removesuffix(".git") == "https://github.com/lvlup-sw/strategos",
                f"Wrong repository in {path.name}")
        return metadata.findtext("{*}id"), metadata.findtext("{*}version"), repo.get("commit")


def inspect_npm(path):
    with tarfile.open(path, "r:gz") as archive:
        manifests = [member for member in archive if member.name == "package/package.json"]
        require(len(manifests) == 1 and manifests[0].isfile() and manifests[0].size <= METADATA_LIMIT,
                f"Expected one package.json in {path.name}")
        with archive.extractfile(manifests[0]) as manifest:
            metadata = read_json(manifest.read())
        url = metadata.get("repository", {}).get("url", "").removeprefix("git+").removesuffix(".git")
        require(metadata.get("license") == "Apache-2.0" and url == "https://github.com/lvlup-sw/strategos",
                f"Wrong npm license or repository in {path.name}")
        return metadata.get("name"), metadata.get("version"), None


def archive_row(path, identity, version, commit):
    require(path.is_file() and not path.is_symlink(), f"Expected a regular archive: {path.name}")
    size = path.stat().st_size
    require(0 < size <= ARCHIVE_LIMIT, f"Invalid archive size: {path.name}")
    package_id, package_version, source = (inspect_npm(path) if identity["kind"] == "npm" else inspect_nuget(path, identity["kind"] == "symbols"))
    require((package_id, package_version) == (identity["id"], version), f"Wrong embedded archive identity: {path.name}")
    if identity["kind"] != "npm":
        require(source == commit, f"Wrong embedded repository commit in {path.name}")
    with path.open("rb") as archive:
        digest = hashlib.file_digest(archive, "sha256").hexdigest()
    return identity | {"file": path.name, "version": version, "size": size, "sha256": digest}


def read_wire_schemas(path, kind):
    if kind == "nuget":
        with zipfile.ZipFile(path) as archive:
            prefix = "contentFiles/any/any/schemas/"
            schemas = {item.filename.removeprefix(prefix): archive.read(item)
                       for item in archive.infolist() if item.filename.startswith(prefix) and item.filename.endswith(".json")}
    else:
        with tarfile.open(path, "r:gz") as archive:
            prefix = "package/schemas/"
            schemas = {}
            for item in archive:
                if item.name.startswith(prefix) and item.name.endswith(".json"):
                    name = item.name.removeprefix(prefix)
                    require(item.isfile() and name not in schemas and item.size <= METADATA_LIMIT, f"Invalid schema entry: {item.name}")
                    with archive.extractfile(item) as content:
                        schemas[name] = content.read()
    require(schemas, f"Wire archive has no schemas: {path.name}")
    return schemas


def snapshot(directory, profile, tag, commit):
    require(REVISION.fullmatch(commit) is not None, "The release commit must be a full SHA")
    version = release_version(profile, tag)
    expected = expected_files(profile, version)
    files = {path.name for path in directory.iterdir() if path.suffix in {".nupkg", ".snupkg", ".tgz"}}
    require(files == expected.keys(), f"Roster mismatch. Missing {sorted(expected.keys() - files)}. Unexpected {sorted(files - expected.keys())}.")
    rows = [archive_row(directory / name, expected[name], version, commit) for name in sorted(expected)]
    if profile == "bifrost-contracts":
        nuget = next(row for row in rows if row["kind"] == "nuget")
        npm = next(row for row in rows if row["kind"] == "npm")
        require(read_wire_schemas(directory / nuget["file"], "nuget") == read_wire_schemas(directory / npm["file"], "npm"),
                "The paired wire archives have different schema bytes")
    return {"schema": LIST_SCHEMA, "profile": profile, "tag": tag, "commit": commit, "version": version, "packages": rows}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("record", "verify"))
    parser.add_argument("--profile", required=True, choices=TAG_PREFIXES)
    parser.add_argument("--tag", required=True)
    parser.add_argument("--commit", required=True)
    parser.add_argument("--directory", required=True, type=Path)
    args = parser.parse_args()
    manifest = args.directory / "strategos-packages.json"
    try:
        actual = canonical(snapshot(args.directory, args.profile, args.tag, args.commit))
        if args.action == "record":
            with manifest.open("xb") as output:
                output.write(actual)
        else:
            require(manifest.read_bytes() == actual, "The archive bytes do not match the certified package manifest")
    except (ValueError, OSError, zipfile.BadZipFile, tarfile.TarError, ET.ParseError) as error:
        print(error, file=sys.stderr)
        return 1
    print(hashlib.sha256(actual).hexdigest())
    return 0


if __name__ == "__main__":
    sys.exit(main())
