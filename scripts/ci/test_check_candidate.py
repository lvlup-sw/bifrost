"""Synthetic consumer negatives for the offline, pre-start compatibility check."""
import io
import json
from pathlib import Path
import sys
import tarfile
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parent))
import check_candidate as verify  # noqa: E402


class ConsumerTests(unittest.TestCase):
    def setUp(self):
        base = TemporaryDirectory()
        self.addCleanup(base.cleanup)
        self.directory = Path(base.name)
        self.deps = self.directory / "App.deps.json"
        self.version = "4.2.0-rc.2"
        self.contract = verify.contract_version()
        self.data = {"runtimeTarget": {"name": "test"}, "targets": {"test": {}}, "libraries": {}}
        self.add_package(verify.RUNTIME, self.version)
        self.add_package(verify.CONTRACTS, self.contract)
        self.key = verify.CONTRACTS + "/" + self.contract
        self.archive = self.directory / f"{verify.CONTRACTS}.{self.contract}.nupkg"
        self.pin_fixture()

    def pin_fixture(self):
        content = "sha512-fixture-without-signature"
        self.data["libraries"][self.key]["sha512"] = content
        pin = {self.contract: (verify.integrity(self.archive), content)}
        self.enterContext(patch.dict(verify.SIGNED_CONTRACTS, pin, clear=True))

    def add_package(self, name, version):
        path = self.directory / f"{name}.{version}.nupkg"
        dll = name + ".dll"
        relative = "lib/net10.0/" + dll
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr(relative, version)
            if name == verify.CONTRACTS:
                archive.writestr(".signature.p7s", "fixture")
        (self.directory / dll).write_text(version)
        key = f"{name}/{version}"
        self.data["libraries"][key] = {"type": "package", "sha512": verify.integrity(path)}
        self.data["targets"]["test"][key] = {"runtime": {relative: {}}}

    def verify(self, packages=None):
        self.deps.write_text(json.dumps(self.data))
        return verify.check_runtime(self.deps, self.directory, self.version, packages)

    def test_matching_packages_and_copies(self):
        self.assertEqual(2, len(self.verify()))

    def test_changed_contract_archive_with_same_content_hash_is_refused(self):
        with zipfile.ZipFile(self.archive, "a") as archive:
            archive.writestr("extra", "changed")
        with self.assertRaisesRegex(ValueError, "Signed archive digest"):
            self.verify()

    def test_unsigned_contracts_are_refused_even_with_matching_pins(self):
        with zipfile.ZipFile(self.archive, "w") as archive:
            archive.writestr("lib/net10.0/" + verify.CONTRACTS + ".dll", self.contract)
        self.pin_fixture()
        with self.assertRaisesRegex(ValueError, "Missing NuGet signature"):
            self.verify()

    def test_content_cannot_be_replaced_with_raw_archive_hash(self):
        self.data["libraries"][self.key]["sha512"] = verify.integrity(self.archive)
        with self.assertRaisesRegex(ValueError, "NuGet content hash"):
            self.verify()

    def test_unreviewed_contracts_are_refused(self):
        with patch.dict(verify.SIGNED_CONTRACTS, clear=True), self.assertRaisesRegex(ValueError, "No verified"):
            self.verify()

    def test_cache_must_match_the_trusted_feed(self):
        packages = self.directory / "cache"
        for key in self.data["libraries"]:
            name, version = key.split("/")
            path = self.directory / f"{name}.{version}.nupkg"
            dest = packages / key.lower() / path.name.lower()
            dest.parent.mkdir(parents=True)
            dest.write_bytes(path.read_bytes())
        self.assertEqual(2, len(self.verify(packages)))
        (packages / self.key.lower() / self.archive.name.lower()).write_bytes(b"other")
        with self.assertRaisesRegex(ValueError, "Restored archive"):
            self.verify(packages)

    def test_deps_must_declare_every_packaged_assembly(self):
        with zipfile.ZipFile(self.archive, "a") as archive:
            archive.writestr("lib/net10.0/Bifrost.Platform.Contracts.dll", "also required")
        self.pin_fixture()
        with self.assertRaisesRegex(ValueError, "Incomplete"):
            self.verify()

    def test_mixed_release_is_refused_before_launch(self):
        self.add_package(verify.RUNTIME + ".Client", "4.1.0")
        with self.assertRaisesRegex(ValueError, "Unsupported"):
            self.verify()

    def test_changed_archive_is_refused(self):
        path = self.directory / f"{verify.RUNTIME}.{self.version}.nupkg"
        path.write_bytes(b"different package with the same name")
        with self.assertRaisesRegex(ValueError, "Archive digest"):
            self.verify()

    def test_changed_assembly_is_refused(self):
        (self.directory / (verify.RUNTIME + ".dll")).write_bytes(b"different assembly")
        with self.assertRaisesRegex(ValueError, "Installed bytes differ"):
            self.verify()

    def test_project_reference_cannot_substitute_for_package(self):
        self.data["libraries"][verify.RUNTIME + "/" + self.version]["type"] = "project"
        with self.assertRaisesRegex(ValueError, "archive"):
            self.verify()

    def test_missing_contracts_cannot_pass(self):
        del self.data["libraries"][verify.CONTRACTS + "/" + self.contract]
        with self.assertRaisesRegex(ValueError, "both runtime and Contracts"):
            self.verify()


class WorkerTests(unittest.TestCase):
    def setUp(self):
        self.workers = Path(self.enterContext(TemporaryDirectory()))
        self.version = "4.2.0-rc.2"
        self.packages = {}
        self.contract = self.create_package("@lvlup-sw/bifrost-contracts", verify.contract_version(), {})
        self.sdk = self.create_package(
            "@lvlup-sw/bifrost", self.version, {"@lvlup-sw/bifrost-contracts": verify.contract_version()})
        self.nested = "steward/node_modules/@lvlup-sw/bifrost"

    def create_package(self, name, version, dependencies):
        archive = self.workers / (name.split("/")[-1] + ".tgz")
        content = json.dumps(dict(name=name, version=version, dependencies=dependencies)).encode()
        with tarfile.open(archive, "w:gz") as package:
            info = tarfile.TarInfo("package/package.json")
            info.size = len(content)
            package.addfile(info, io.BytesIO(content))
        for base in ["node_modules/", "steward/node_modules/"]:
            folder = self.workers / (base + name)
            folder.mkdir(parents=True)
            (folder / "package.json").write_bytes(content)
            self.packages[base + name] = dict(version=version, integrity=verify.integrity(archive))
        return archive

    def verify(self):
        (self.workers / "package-lock.json").write_text(json.dumps(dict(packages=self.packages)))
        return verify.check_node(self.workers, self.sdk, self.contract, self.version)

    def test_nested_and_hoisted_copies_are_checked(self):
        self.assertEqual(4, len(self.verify()))

    def test_nested_stale_integrity_prevents_start(self):
        self.packages[self.nested]["integrity"] = verify.integrity(self.contract)
        with self.assertRaisesRegex(ValueError, "Stale lock"):
            self.verify()

    def test_nested_file_change_prevents_start_even_with_correct_lock(self):
        (self.workers / self.nested / "package.json").write_text("{}")
        with self.assertRaisesRegex(ValueError, "Installed bytes differ"):
            self.verify()


if __name__ == "__main__":
    unittest.main()
