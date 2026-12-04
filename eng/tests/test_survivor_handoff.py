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
