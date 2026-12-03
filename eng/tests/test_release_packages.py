import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
import packages


class ReleasePackagesTests(unittest.TestCase):
    def test_archive_substitution_changes_snapshot_even_with_same_identity_and_length(self):
        commit = "c" * 40
        version = "1.2.3-beta.1"
        package_id = "LevelUp.Bifrost"
        nuspec = f'''<package><metadata><id>{package_id}</id><version>{version}</version>
            <license>Apache-2.0</license><repository url="https://github.com/lvlup-sw/strategos" commit="{commit}" />
            </metadata></package>'''
        filename = packages.archive_name(package_id, "nuget", version)
        with tempfile.TemporaryDirectory() as folder:
            directory = Path(folder)
            roster = directory / "roster.json"
            roster.write_text(json.dumps({"product": [{"id": package_id, "kind": "nuget"}]}))
            with patch.object(packages, "ROSTER", roster):
                with zipfile.ZipFile(directory / filename, "w") as archive:
                    archive.writestr("product.nuspec", nuspec)
                    archive.writestr("README.md", "first")
                original = packages.snapshot(directory, "product", "v" + version, commit)
                with zipfile.ZipFile(directory / filename, "w") as archive:
                    archive.writestr("product.nuspec", nuspec)
                    archive.writestr("README.md", "other")
                changed = packages.snapshot(directory, "product", "v" + version, commit)

        expected, actual = original["packages"][0], changed["packages"][0]
        self.assertEqual(expected["id"], actual["id"])
        self.assertEqual(expected["version"], actual["version"])
        self.assertEqual(expected["size"], actual["size"])
        self.assertNotEqual(expected["sha256"], actual["sha256"])
        self.assertNotEqual(packages.canonical(original), packages.canonical(changed))

    def test_certification_domains_are_disjoint(self):
        product = packages.expected_files("product", "1.2.3")
        strategos = packages.expected_files("strategos-contracts", "1.2.3")
        bifrost = packages.expected_files("bifrost-contracts", "1.2.3")
        self.assertFalse(product.keys() & strategos.keys() or product.keys() & bifrost.keys() or strategos.keys() & bifrost.keys())
        self.assertEqual({"nuget", "symbols", "npm"}, {entry["kind"] for entry in bifrost.values()})
        with self.assertRaises(ValueError):
            packages.release_version("product", "contracts-v1.2.3")
        with self.assertRaises(ValueError):
            packages.release_version("bifrost-contracts", "bifrost-contracts-v1.2.3-01")


if __name__ == "__main__":
    unittest.main()
