"""Test lib.sh's comparison base with real commits. Run: python3 -I scripts/ci/test_queue_base.py"""
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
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

    def ran_conventions_scripts(self, *args, **overrides):
        # Exercise the actual file selection with Git's default path quoting, without installing tools.
        tools = self.repo / 'bin'
        tools.mkdir(exist_ok=True)
        for name in ('dotnet', 'python3', 'npm'):
            executable = tools / name
            executable.write_text('#!/bin/sh\necho "$@"\n')
            executable.chmod(0o755)
        env = dict(self.env, PATH=str(tools) + os.pathsep + self.env['PATH'], **overrides)
        result = subprocess.check_output(['bash', LIB.with_name('conventions.sh'), *args],
                                         cwd=self.repo, env=env, text=True)
        return 'conventions:scripts' in result

    def test_conventions_scan_the_pr_or_whole_queue_group(self):
        parent = self.commit('earlier.MJS')
        tip = self.commit('later.txt')
        self.assertFalse(self.ran_conventions_scripts(parent))
        branch = f'gh-readonly-queue/main/pr-3-{parent}'
        self.assertTrue(self.ran_conventions_scripts(BUILDKITE_COMMIT=tip, BUILDKITE_BRANCH=branch,
                                                     BUILDKITE_REFSPEC=f'refs/heads/{branch}'))
        self.git('checkout', '-q', '--detach', self.main)
        self.git('merge', '-q', '--no-ff', '-m', 'tested merge', tip)
        self.assertTrue(self.ran_conventions_scripts(BUILDKITE_REFSPEC='refs/pull/3/merge'))

    def test_conventions_check_quoted_typescript_paths_and_renames(self):
        self.assertFalse(self.ran_conventions_scripts(self.first))
        for name in ('解析.ts', 'quoted"path.MJS', 'line\nbreak.cts', 'nested/view.tsx',
                     'contracts/sdk/package-lock.json'):
            with self.subTest(name=name):
                parent = self.git('rev-parse', 'HEAD')
                (self.repo / name).parent.mkdir(parents=True, exist_ok=True)
                added = self.commit(name)
                self.assertTrue(self.ran_conventions_scripts(parent))
                self.git('mv', name, name + '.txt')
                self.git('commit', '-qm', 'rename to text')
                self.assertTrue(self.ran_conventions_scripts(added))

    def test_local_selection_sees_quoted_and_renamed_sources_and_runs_all_for_line_breaks(self):
        tools = self.repo / 'bin'
        tools.mkdir()
        shutil.copyfile(LIB.with_name('local.sh'), self.repo / 'local.sh')
        # Use the real selector and planner without requiring PyYAML or a configured Buildkite agent.
        agent = tools / 'buildkite-agent'
        agent.write_text('#!/bin/sh\nexit 1\n')
        agent.chmod(0o755)
        (self.repo / 'local_pipeline.py').write_text(f"""
import json
import sys
sys.path.insert(0, {str(LIB.parent)!r})
import local_pipeline
local_pipeline.yaml_document = json.loads
sys.exit(local_pipeline.main())
""")
        display = tools / 'jq'
        display.write_text('#!/bin/sh\nexit 0\n')
        display.chmod(0o755)
        directory = self.repo / '.buildkite'
        directory.mkdir()
        (directory / 'pipeline.yml').write_text(json.dumps({
            'image': 'test',
            'steps': [
                {'key': 'conventions', 'command': 'check', 'if_changed': ['**/*.ts']},
                {'key': 'docs', 'command': 'docs', 'if_changed': ['docs/**']},
            ],
        }))
        cache = self.repo / 'cache'
        env = dict(self.env, PATH=str(tools) + os.pathsep + self.env['PATH'],
                   XDG_CACHE_HOME=str(cache), LOCAL_CI_ENGINE='true')

        def selected(base):
            result = subprocess.run(['bash', 'local.sh', '--list', '--no-fetch', '--base', base],
                                    cwd=self.repo, env=env, text=True, stdout=subprocess.PIPE,
                                    stderr=subprocess.STDOUT)
            self.assertEqual(result.returncode, 0, result.stdout)
            path, = cache.glob('bifrost-ci/*/plan.json')
            return [step['key'] for step in json.loads(path.read_text()) if not step['skip']]

        self.git('add', 'local.sh', 'local_pipeline.py', '.buildkite')
        initial = self.commit('setup')
        added = self.commit('解析".ts')
        self.assertEqual(selected(initial), ['conventions'])
        self.git('mv', '解析".ts', 'renamed.txt')
        renamed = self.commit('rename')
        self.assertEqual(selected(added), ['conventions'])
        self.commit('line\nbreak.txt')
        self.assertEqual(selected(renamed), ['conventions', 'docs'])

    def run_typescript(self, **overrides):
        env = dict(self.env, **self.queue, BUILDKITE_PIPELINE_SLUG='bifrost-pr-run', BASE_SHA=self.main)
        env.update(overrides)
        return subprocess.run(['bash', LIB.with_name('ts-conventions-queue.sh')], cwd=self.repo,
                              env=env, capture_output=True, text=True)

    def test_queue_scan_rejects_unverified_revisions_even_with_a_local_base(self):
        for change in [dict(BUILDKITE_PULL_REQUEST='2'), dict(BUILDKITE_REFSPEC='refs/pull/2/merge'),
                       dict(BUILDKITE_COMMIT=self.first), dict(BUILDKITE_BRANCH='other')]:
            with self.subTest(change=change):
                result = self.run_typescript(**change)
                self.assertEqual(result.returncode, 2, result.stderr)
                self.assertIn('error:', result.stderr)

    def test_a_queue_scan_that_cannot_start_does_not_look_like_findings(self):
        result = self.run_typescript()
        self.assertEqual(result.returncode, 2, result.stderr)

    def test_queue_scans_the_tested_commit_read_only_and_preserves_exit_codes(self):
        snapshot = Path('tools/conventions/typescript')
        target = self.repo / snapshot
        target.mkdir(parents=True)
        shutil.copyfile(LIB.parents[2] / snapshot / 'ci.py', target / 'ci.py')
        projects = [dict(id=name, root='.', install=[sys.executable, '-c', 'pass']) for name in ('wire', 'sdk')]
        (target.parent / 'enrollment.json').write_text(json.dumps(dict(revision='1' * 40, projects=projects)))
        (target / 'run.mjs').write_text("""
import fs from 'node:fs';
const args = process.argv.slice(2);
const option = flag => args[args.indexOf(flag) + 1];
fs.writeFileSync(option('--report'), JSON.stringify({command: args[0]}));
if (option('--project') === 'wire') process.exitCode = Number(fs.readFileSync('code', 'utf8'));
""")
        self.git('add', 'tools')
        out = self.repo / '.lvlup/ts-conventions'
        out.mkdir(parents=True)
        for code, status in enumerate(('clean', 'findings', 'incomplete')):
            with self.subTest(code=code):
                (out / 'fixes.patch').write_text('stale')
                (self.repo / 'code').write_text(str(code))
                parent = self.git('rev-parse', 'HEAD')
                tested = self.commit('code')
                branch = f'gh-readonly-queue/main/pr-3-{parent}'
                result = self.run_typescript(BUILDKITE_COMMIT=tested, BUILDKITE_BRANCH=branch,
                                             BUILDKITE_REFSPEC=f'refs/heads/{branch}')
                self.assertEqual(result.returncode, code, result.stderr)
                summary = json.loads((out / 'summary.json').read_text())
                self.assertEqual((summary['status'], summary['source'], summary['tested']), (status, tested, tested))
                self.assertEqual([(p['id'], p['check']['report']['command']) for p in summary['projects']],
                                 [('wire', 'check'), ('sdk', 'check')])
                self.assertFalse((out / 'fixes.patch').exists())
                self.assertEqual(self.git('diff', 'HEAD'), '')


if __name__ == '__main__':
    unittest.main()
