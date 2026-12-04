import base64
import hashlib
import io
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import patch
import zipfile

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "release"))
from handoff import passed_jobs, verify
from packages import canonical
from publish import matches_nuget


class SurvivorHandoffTests(unittest.TestCase):
    def test_legacy_repository_cannot_consume_the_survivors_handoff(self):
        env = dict(RELEASE_TAG="v3.0.0", RELEASE_COMMIT="0" * 40, RELEASE_BUILD_NUMBER="1",
                   RELEASE_BUILD_ID="00000000-0000-4000-8000-000000000001",
                   BIFROST_RELEASE_PIPELINE_ID="00000000-0000-4000-8000-000000000002",
                   GITHUB_REPOSITORY="lvlup-sw/bifrost", GITHUB_REPOSITORY_ID="1148478806")
        with self.assertRaisesRegex(ValueError, "differs from the survivor"):
            verify("product", Path("unused"), env)

    def test_build_rejects_soft_failure_or_replaced_handoff(self):
        jobs = [dict(type="script", step_key=k, id=f"00000000-0000-4000-8000-{i:012d}",
                     state="passed", exit_status=0, soft_failed=False)
                for i, k in enumerate(("release-admission", "release-pack", "release-handoff"))]
        build = dict(id="build", number=5, commit="commit", branch="tag", source="webhook", state="passed",
                     pipeline=dict(id="pipeline", slug="strategos-release"), jobs=jobs)
        args = (build, "commit", "tag", "5", "build", "pipeline")
        self.assertEqual(passed_jobs(*args)["release-pack"], jobs[1]["id"])
        jobs[2]["soft_failed"] = True
        with self.assertRaisesRegex(ValueError, "did not pass"):
            passed_jobs(*args)
        jobs[2]["retried"] = True
        with self.assertRaisesRegex(ValueError, "Missing release jobs"):
            passed_jobs(*args)

    def test_handoff_replays_only_the_manifest_and_archives_from_the_certified_jobs(self):
        commit, tag = "a" * 40, "v3.0.0"
        ids = [f"00000000-0000-4000-8000-{i:012d}" for i in range(6)]
        build_id, pipeline_id, admission, pack, handoff, suite = ids
        keys = ("release-admission", "release-pack", "release-handoff", "unit")
        jobs = [dict(type="script", step_key=k, id=jid, state="passed", exit_status=0, soft_failed=False)
                for k, jid in zip(keys, (admission, pack, handoff, suite))]
        build = dict(id=build_id, number=7, commit=commit, branch=tag, source="webhook", state="passed",
                     pipeline=dict(id=pipeline_id, slug="strategos-release"), jobs=jobs)
        filename = "product.nupkg"
        archive = b"certified archive bytes"
        expected_digest = hashlib.sha256(archive).hexdigest()
        record = {"packages": [{"file": filename, "sha256": expected_digest}]}
        manifest = canonical(dict(schema="lvlup-strategos-release-manifest/v1", repository="lvlup-sw/bifrost",
            repository_id=1128754495, tag=tag, tag_object=commit, commit=commit, version="3.0.0", profile="product",
            release_class="stable", buildkite=dict(organization="lvlup-sw", pipeline_slug="strategos-release",
                pipeline_id=pipeline_id, build_id=build_id, build_number=7, pack_job_id=pack, handoff_job_id=handoff),
            certification=[dict(suite="unit", job_id=suite)], packages=record["packages"]))
        env = dict(RELEASE_TAG=tag, RELEASE_COMMIT=commit, RELEASE_BUILD_NUMBER="7", RELEASE_BUILD_ID=build_id,
                   BIFROST_RELEASE_PIPELINE_ID=pipeline_id, GITHUB_REPOSITORY="lvlup-sw/bifrost",
                   GITHUB_REPOSITORY_ID="1128754495", GITHUB_EVENT_NAME="workflow_dispatch", GITHUB_REF="refs/tags/"+tag,
                   GITHUB_SHA=commit, RELEASE_MANIFEST_SHA256=hashlib.sha256(manifest).hexdigest(), BUILDKITE_RELEASE_READ_TOKEN="test")
        files = {(handoff, "strategos-release-manifest.json"): manifest, (pack, filename): archive,
                 (pack, "strategos-packages.json"): canonical(record)}
        def reinspect(directory, *_):
            digest = hashlib.sha256((directory / filename).read_bytes()).hexdigest()
            return {"packages": [{"file": filename, "sha256": digest}]}
        with tempfile.TemporaryDirectory() as temp, patch("handoff.git", return_value=commit), patch("handoff.Build") as factory, \
                patch("handoff.expected_files", return_value=[filename]), patch("handoff.snapshot", side_effect=reinspect):
            client = factory.return_value
            client.get.return_value = canonical(build)
            client.artifacts.side_effect = lambda job, names: {n: n for n in names if (job, n) in files}
            client.download.side_effect = lambda job, name, _: files[(job, name)]
            target = Path(temp) / "ok"
            verify("product", target, env)
            self.assertEqual((target / filename).read_bytes(), archive)
            files[(pack, filename)] = b"other archive bytes"
            with self.assertRaisesRegex(ValueError, "Packed bytes differ"):
                verify("product", Path(temp) / "substituted", env)

    def test_signed_registry_replay_must_authenticate_the_certified_unsigned_digest(self):
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            archive.writestr(".signature.p7s", b"fixture")
        with tempfile.TemporaryDirectory() as temp:
            local = Path(temp) / "product.nupkg"
            local.write_bytes(b"qualified")
            digest = base64.b64encode(hashlib.sha256(local.read_bytes()).digest())
            cms = b"Version:1\n\n2.16.840.1.101.3.4.2.1-Hash:" + digest
            with patch("publish.subprocess.run") as verify_signature, patch("publish.subprocess.check_output", return_value=cms):
                self.assertTrue(matches_nuget(local, stream.getvalue()))
                local.write_bytes(b"different")
                self.assertFalse(matches_nuget(local, stream.getvalue()))
                self.assertEqual(verify_signature.call_count, 2)
