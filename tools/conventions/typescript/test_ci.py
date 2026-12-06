"""End-to-end adapter contracts, using a deterministic replacement for the JS tools."""

from contextlib import redirect_stdout
import io
import json
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest

import ci


DRIVER_JS = """
import fs from 'node:fs';
const args = process.argv.slice(2);
const option = name => args[args.indexOf(name) + 1];
const project = option('--project');
const paths = args.includes('--files-from') ? JSON.parse(fs.readFileSync(option('--files-from'))) : [];
if (args[0] === 'fix') {
  for (const path of paths) {
    const text = fs.readFileSync(path, 'utf8');
    fs.writeFileSync(path, text.replaceAll('BAD','GOOD'));
  }
  if (fs.existsSync('bad-driver')) fs.appendFileSync('config.json', 'unexpected');
}
fs.writeFileSync(option('--report'), JSON.stringify({project, paths}));
"""


class AdapterTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name) / "repo"
        self.root.mkdir()
        self.git("init", "-b", "main")
        self.git("config", "merge.directoryRenames", "false")
        self.git("config", "user.name", "Test")
        self.git("config", "user.email", "test@example.invalid")
        self.projects = []
        for name in ("first", "second"):
            self.projects.append(dict(id=name, root=".", sources=[name], writable=[name],
                                      typedSources=[name], tsconfig="config.json", excluded=[name + "/generated"],
                                      triggers=["shared"], install=[sys.executable, "-c", "pass"]))
            self.put(name + "/existing.ts", "const a = 1;\n")
        self.record()
        self.put(ci.DRIVER, DRIVER_JS)
        self.put("config.json", "{}")
        self.put("shared/data", "shared")
        self.commit()
        self.git("checkout", "-b", "feature")

    def record(self):
        self.put(ci.RECORD, json.dumps(dict(revision="1" * 40, projects=self.projects)))

    def git(self, *args):
        return ci.git(self.root, *args).decode().strip()

    def put(self, path, data):
        target = self.root / path
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(data)

    def commit(self):
        self.git("add", "-A")
        self.git("commit", "-m", "fixture")
        return self.git("rev-parse", "HEAD")

    def merge(self):
        self.head = self.commit()
        self.git("checkout", "main")
        self.put("first/base.ts", "BAD from base")
        self.base = self.commit()
        self.git("merge", "--no-ff", "feature", "-m", "Test merge")
        self.merge_sha = self.git("rev-parse", "HEAD")
        self.env = dict(BUILDKITE_COMMIT=self.merge_sha, BUILDKITE_REFSPEC="refs/pull/31/merge")

    def invoke(self, env=None):
        with redirect_stdout(io.StringIO()):
            status = ci.run(self.root, self.env if env is None else env)
        out = self.root / ci.OUTPUT
        return status, json.loads((out / "summary.json").read_text()), out / "fixes.patch"

    def test_patch_only_contains_pr_owned_files_and_applies_at_head(self):
        path = "first/file with space\nand newline.ts"
        self.put(path, "BAD\n")
        self.put("first/generated/excluded.ts", "BAD\n")
        self.merge()
        status, summary, patch = self.invoke()
        self.assertEqual(status, 1)
        self.assertEqual(summary["base"], self.base)
        self.assertEqual(summary["tested"], self.merge_sha)
        self.assertEqual(summary["patch"], {"status": "available", "appliesTo": self.head})
        self.assertEqual(summary["projects"][0]["fix"]["report"]["paths"], [path])
        self.assertEqual(self.git("diff", "--name-only"), "")
        self.git("checkout", "--detach", self.head)
        self.git("apply", "--check", str(patch))
        self.git("apply", str(patch))
        self.assertEqual((self.root / path).read_text(), "GOOD\n")

    def test_cross_project_rename_scans_both_projects_and_fixes_destination(self):
        self.git("mv", "first/existing.ts", "second/renamed.ts")
        self.merge()
        status, summary, patch = self.invoke()
        self.assertEqual(status, 0)
        first, second = summary["projects"]
        self.assertNotIn("fix", first)
        self.assertEqual(second["fix"]["report"]["paths"], ["second/renamed.ts"])
        self.assertFalse(patch.exists())

    def test_shared_config_and_deleted_source_scan_without_fixes_and_clear_stale_artifact(self):
        self.put("shared/data", "changed")
        (self.root / "first/existing.ts").unlink()
        self.merge()
        self.put(str(ci.OUTPUT / "fixes.patch"), "stale")
        status, summary, patch = self.invoke()
        self.assertEqual(status, 0)
        self.assertEqual([p["id"] for p in summary["projects"]], ["first", "second"])
        self.assertTrue(all("fix" not in p for p in summary["projects"]))
        self.assertFalse(patch.exists())

    def test_excluded_only_change_leaves_source_unmodified(self):
        self.put("first/generated/example.ts", "BAD")
        self.merge()
        status, summary, patch = self.invoke()
        self.assertEqual(status, 0)
        self.assertFalse(patch.exists())
        self.assertNotIn("fix", summary["projects"][0])

    def test_install_failure_still_reports_other_project(self):
        self.projects[0]["install"] = [sys.executable, "-c", "raise SystemExit(4)"]
        self.record()
        self.merge()
        status, summary, patch = self.invoke()
        self.assertEqual(status, 2)
        self.assertIn("error", summary["projects"][0])
        self.assertEqual(summary["projects"][1]["check"]["exit"], 0)
        self.assertFalse(patch.exists())

    def test_out_of_scope_driver_edits_suppress_patch(self):
        self.put("bad-driver", "")
        self.put("first/a.ts", "BAD")
        self.merge()
        status, summary, patch = self.invoke()
        self.assertEqual(status, 2)
        self.assertIn("config.json", summary["errors"][0])
        self.assertFalse(patch.exists())

    def test_wrong_commit_prevents_package_execution(self):
        self.put("first/a.ts", "BAD")
        self.merge()
        self.env["BUILDKITE_COMMIT"] = self.base
        status, summary, patch = self.invoke()
        self.assertEqual(status, 2)
        self.assertFalse(summary["projects"])
        self.assertFalse(patch.exists())

    def test_push_uses_read_only_check_even_on_a_merge(self):
        self.put("first/a.ts", "BAD")
        self.merge()
        status, summary, patch = self.invoke({"BUILDKITE_COMMIT": self.merge_sha})
        self.assertEqual(status, 0)
        self.assertEqual(summary["patch"]["status"], "not-applicable")
        self.assertEqual(summary["source"], self.merge_sha)
        self.assertFalse(patch.exists())

    def test_github_pull_request_validates_ref_and_parents(self):
        self.put("first/a.ts", "BAD")
        self.merge()
        event = Path(self.temp.name) / "event.json"
        event.write_text(json.dumps({"number": 42, "pull_request":
                                   {"head": {"sha": self.head}, "base": {"sha": self.base}}}))
        env = {"GITHUB_SHA": self.merge_sha, "GITHUB_EVENT_NAME": "pull_request",
               "GITHUB_EVENT_PATH": str(event), "GITHUB_REF": "refs/pull/42/merge"}
        self.assertEqual(self.invoke(env)[0], 1)
        event.write_text(event.read_text().replace(self.head, self.base))
        self.assertEqual(self.invoke(env)[0], 2)

    def test_shallow_checkout_gives_merge_feedback_and_explicitly_disables_patch(self):
        self.put("first/a.ts", "BAD")
        self.merge()
        shallow = self.root.parent / "shallow"
        subprocess.run(["git", "clone", "-q", "--depth=1", self.root.as_uri(), shallow], check=True)
        self.root = shallow
        status, summary, patch = self.invoke()
        self.assertEqual(status, 2)
        self.assertEqual(summary["source"], self.merge_sha)
        self.assertEqual(len(summary["projects"]), 2, summary)
        self.assertTrue(all("check" in p for p in summary["projects"]))
        self.assertTrue(summary["errors"])
        self.assertFalse(patch.exists())


if __name__ == "__main__":
    unittest.main()
