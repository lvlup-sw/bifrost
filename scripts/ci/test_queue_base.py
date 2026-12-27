"""Test lib.sh's comparison base with real commits. Run: python3 -I scripts/ci/test_queue_base.py"""
import os
from pathlib import Path
import subprocess
import tempfile
import unittest

LIB = Path(__file__).resolve().with_name('lib.sh')


class QueueBaseTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.repo = Path(directory.name)
        self.env = dict(PATH=os.environ['PATH'], HOME=directory.name, GIT_CONFIG_NOSYSTEM='1')
        self.git('init', '-q', '-b', 'main')
        self.git('config', 'user.name', 'Test')
        self.git('config', 'user.email', 'test@example.com')
        self.main = self.commit('baseline')
        self.git('update-ref', 'refs/remotes/origin/main', self.main)
        self.first = self.commit('first')
        self.second = self.commit('second')
        branch = f'gh-readonly-queue/main/pr-2-{self.first}'
        self.queue = dict(BUILDKITE_COMMIT=self.second, BUILDKITE_BRANCH=branch,
                          BUILDKITE_REFSPEC=f'refs/heads/{branch}')

    def git(self, *args):
        return subprocess.check_output(['git', *args], cwd=self.repo, env=self.env, text=True).strip()

    def commit(self, name):
        (self.repo / name).touch()
        self.git('add', name)
        self.git('commit', '-qm', name)
        return self.git('rev-parse', 'HEAD')

    def check(self, command='base_sha', *, fails=False, **env):
        result = subprocess.run(['bash', '-c', 'source "$1"; "$2"', 'bash', str(LIB), command],
                                cwd=self.repo, env={**self.env, **env}, text=True, capture_output=True)
        self.assertEqual(result.returncode, 1 if fails else 0, result.stderr)
        return result.stdout.strip()

    def test_queue_compares_the_whole_group(self):
        self.assertEqual(self.check(**self.queue), self.main)
        self.assertEqual(self.check('changed_files', **self.queue), 'first\nsecond')

    def test_ordinary_single_parent_needs_explicit_base(self):
        self.check(fails=True)
        self.assertEqual(self.check(BASE_SHA=self.first), self.first)

    def test_rejects_mismatched_queue_metadata(self):
        for change in [dict(BUILDKITE_COMMIT=self.first), dict(BUILDKITE_BRANCH='other')]:
            with self.subTest(change=change):
                self.check(fails=True, **{**self.queue, **change})
        for suffix in ['main/pr-2-short', f'other/pr-2-{self.first}', f'main/pr-2-{self.main}']:
            branch = f'gh-readonly-queue/{suffix}'
            with self.subTest(branch=branch):
                self.check(fails=True, BUILDKITE_COMMIT=self.second, BUILDKITE_BRANCH=branch,
                           BUILDKITE_REFSPEC=f'refs/heads/{branch}')

    def test_rejects_advanced_or_missing_trunk(self):
        self.git('update-ref', 'refs/remotes/origin/main', self.second)
        self.check(fails=True, **self.queue)
        self.git('update-ref', '-d', 'refs/remotes/origin/main')
        self.check(fails=True, **self.queue)

    def test_pr_merge_uses_first_parent_and_is_not_a_queue_squash(self):
        self.git('checkout', '-q', '--detach', self.first)
        self.git('merge', '-q', '--no-ff', '-m', 'tested merge', self.second)
        self.assertEqual(self.check(BUILDKITE_REFSPEC='refs/pull/2/merge'), self.first)
        self.queue['BUILDKITE_COMMIT'] = self.git('rev-parse', 'HEAD')
        self.check(fails=True, **self.queue)


if __name__ == '__main__':
    unittest.main()
