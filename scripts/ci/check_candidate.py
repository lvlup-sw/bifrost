#!/usr/bin/env python3
"""Verify an isolated consumer's package pairing and installed bytes before starting a host."""
import argparse
import base64
import hashlib
import json
from pathlib import Path
import re
import sys
import tarfile
import xml.etree.ElementTree as ET
import zipfile

ROOT = Path(__file__).resolve().parents[2]
RUNTIME = "LevelUp.Bifrost"
CONTRACTS = RUNTIME + ".Contracts"

# NuGet records the signed package's content hash in .deps.json and the raw archive
# hash in .nupkg.sha512. Pin the verified NuGet.org archive and the content reported
# by "dotnet nuget verify --all" together. A change to either requires review.
SIGNED_CONTRACTS = {
    "0.33.0": (
        "sha512-RnT1Uc536MRGERcAnwIWfuM+6YdpFvAjNrzD4ZNQXjasx4tWHKHFyTLGcwJjjzZjyYSBMv+chwrh8InnoLwpmQ==",
        "sha512-2Fz+EgmTLZJ7nj5cA1MXRO+hurRyqcp/HkJDrLt0xhDLDHcQi/eYH/UR/yLPPIbmxPl7o4JCSbJzpdTttRo4xA==",
    ),
}


def integrity(path):
    with path.open("rb") as stream:
        digest = hashlib.file_digest(stream, "sha512").digest()
    return "sha512-" + base64.b64encode(digest).decode("ascii")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def contract_version():
    props = ET.parse(ROOT / "Directory.Packages.props")
    return props.findtext(".//BifrostProductContractsVersion")


def check_archive(key, item, path, packages):
    name, resolved = key.split("/")
    require(item["type"] == "package", f"{key} must be restored from an archive.")
    digest = integrity(path)
    if name == CONTRACTS:
        require(resolved in SIGNED_CONTRACTS, f"No verified signed archive for {key}.")
        archive_digest, content = SIGNED_CONTRACTS[resolved]
        require(archive_digest == digest, f"Signed archive digest mismatch for {key}.")
        require(item["sha512"] == content, f"NuGet content hash mismatch for {key}.")
    else:
        require(item["sha512"] == digest, f"Archive digest mismatch for {key}.")
    if packages is not None:
        cached = packages / name.lower() / resolved / path.name.lower()
        require(integrity(cached) == digest, f"Restored archive differs for {key}.")
    return digest


def check_assemblies(key, deps, target, path):
    with zipfile.ZipFile(path) as archive:
        if key.startswith(CONTRACTS + "/"):
            require(".signature.p7s" in archive.namelist(), f"Missing NuGet signature for {key}.")
        expected = {n for n in archive.namelist() if n.startswith("lib/net10.0/") and n.endswith(".dll")}
        actual = {n for n in target[key].get("runtime", {}) if n.endswith(".dll")}
        require(expected and actual == expected, f"Incomplete .NET 10 runtime assemblies for {key}.")
        for relative in sorted(actual):
            installed = deps.parent / Path(relative).name
            require(installed.read_bytes() == archive.read(relative), f"Installed bytes differ for {installed.name}.")
    return sorted(Path(n).name for n in actual)


def check_runtime(deps, feed, version, packages=None):
    data = json.loads(deps.read_text())
    target = data["targets"][data["runtimeTarget"]["name"]]
    product = {row["id"] for row in json.loads((ROOT / "eng/release/roster.json").read_text())["product"]}
    contract = contract_version()
    wanted = {name: version for name in product}
    wanted[CONTRACTS] = contract
    libraries = {k: v for k, v in data["libraries"].items() if k.split("/")[0].startswith(RUNTIME)}
    names = {k.split("/")[0] for k in libraries}
    require({RUNTIME, CONTRACTS} <= names, "The consumer must reference both runtime and Contracts.")
    for key in sorted(libraries):
        name, resolved = key.split("/")
        require(wanted.get(name) == resolved,
                f"Unsupported {key}. Use {RUNTIME} {version} and Contracts {contract} before starting any worker.")
    results = []
    for key, item in sorted(libraries.items()):
        name, resolved = key.split("/")
        path = feed / f"{name}.{resolved}.nupkg"
        digest = check_archive(key, item, path, packages)
        assemblies = check_assemblies(key, deps, target, path)
        results.append(dict(package=key, integrity=digest, contentHash=item["sha512"], assemblies=assemblies))
    return results


def check_node_files(workers, directory, archive):
    for entry in archive.getmembers():
        if not entry.isfile():
            continue
        source = archive.extractfile(entry)
        installed = directory / entry.name.removeprefix("package/")
        require(installed.resolve().is_relative_to(workers.resolve()), "File outside the workspace.")
        require(installed.read_bytes() == source.read(), f"Installed bytes differ for {entry.name}.")


def check_node_package(workers, packages, name, tarball, required):
    installs = {k: v for k, v in packages.items() if k.endswith("node_modules/" + name)}
    require(installs, f"Missing dependency {name}.")
    sri = integrity(tarball)
    with tarfile.open(tarball, "r:gz") as archive:
        manifest = json.load(archive.extractfile("package/package.json"))
        require((manifest["name"], manifest["version"]) == (name, required), f"Unsupported archive for {name}.")
        if name == "@lvlup-sw/bifrost":
            require(manifest["dependencies"][name + "-contracts"] == contract_version(),
                    "SDK requires a different Contracts version.")
        for relative, item in installs.items():
            require((item["version"], item["integrity"]) == (required, sri), f"Stale lock for {relative}.")
            check_node_files(workers, workers / relative, archive)
    return [dict(package=name, version=required, location=k, integrity=sri) for k in installs]


def check_node(workers, sdk, contracts, version):
    packages = json.loads((workers / "package-lock.json").read_text())["packages"]
    results = check_node_package(workers, packages, "@lvlup-sw/bifrost", sdk, version)
    results.extend(check_node_package(workers, packages, "@lvlup-sw/bifrost-contracts", contracts, contract_version()))
    return results


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--version", required=True)
    parser.add_argument("--deps", required=True, type=Path, help="Consumer .deps.json in the build output")
    parser.add_argument("--feed", required=True, type=Path, help="Flat directory of trusted product and Contracts packages")
    parser.add_argument("--packages", type=Path, help="Also compare the isolated NUGET_PACKAGES cache to the feed")
    parser.add_argument("--workers", type=Path)
    parser.add_argument("--sdk", type=Path)
    parser.add_argument("--contracts", type=Path)
    args = parser.parse_args()
    if not re.fullmatch(r"4\.2\.0-rc\.[1-9]\d*", args.version):
        parser.error("Use a 4.2.0 release candidate.")
    node = [args.workers, args.sdk, args.contracts]
    if any(node) and not all(node):
        parser.error("Supply --workers, --sdk and --contracts together.")
    try:
        results = check_runtime(args.deps, args.feed, args.version, args.packages)
        if all(node):
            results.extend(check_node(*node, args.version))
    except (OSError, ValueError, KeyError, TypeError, ET.ParseError, zipfile.BadZipFile, tarfile.TarError) as exc:
        print(f"Blocked before host startup. {exc}", file=sys.stderr)
        return 1
    print(json.dumps(dict(version=args.version, verified=results), indent=2))
    return 0


if __name__ == "__main__":
    sys.exit(main())
