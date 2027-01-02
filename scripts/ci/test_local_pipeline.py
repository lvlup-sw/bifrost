"""Tests for scripts/ci/local_pipeline.py. Run: python3 -I scripts/ci/test_local_pipeline.py"""
import copy
import importlib.util
import json
import os
from pathlib import Path
import shutil
import subprocess
import sys
import tempfile
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parent))
import local_pipeline as lp  # noqa: E402

ROOT = Path(__file__).resolve().parents[2]


def matches(pattern, path):
    return bool(lp.glob_regex(pattern).match(path))


class GlobTests(unittest.TestCase):
    def test_star_stays_in_one_segment(self):
        self.assertTrue(matches('scripts/ci/schema-*', 'scripts/ci/schema-diff.sh'))
        self.assertFalse(matches('scripts/ci/schema-*', 'scripts/ci/schema/x.sh'))
        self.assertTrue(matches('Directory.*', 'Directory.Build.props'))
        self.assertFalse(matches('Directory.*', 'src/Directory.Build.props'))

    def test_double_star_crosses_segments(self):
        self.assertTrue(matches('src/**', 'src/Bifrost/Steps/Step.cs'))
        self.assertFalse(matches('src/**', 'samples/src/x.cs'))
        self.assertTrue(matches('**/*.cs', 'Program.cs'))
        self.assertTrue(matches('**/*.cs', 'src/a/b/Program.cs'))
        self.assertFalse(matches('**/*.cs', 'src/a/Program.csproj'))
        self.assertTrue(matches('a/**/b', 'a/b'))
        self.assertTrue(matches('a/**/b', 'a/x/y/b'))
        self.assertTrue(matches('tests/bifrost-*/**', 'tests/bifrost-one/run.sh'))

    def test_whole_path_only(self):
        self.assertFalse(matches('global.json', 'docs/global.json'))
        self.assertFalse(matches('src/*/*.csproj', 'src/A/B/c.csproj'))
        self.assertTrue(matches('src/*/*.csproj', 'src/A/A.csproj'))

    def test_question_sets_braces_escapes(self):
        self.assertTrue(matches('a?c', 'abc'))
        self.assertFalse(matches('a?c', 'a/c'))
        self.assertTrue(matches('[c-g]', '-'))
        self.assertFalse(matches('[c-g]', 'd'))
        self.assertTrue(matches('[^ab]x', 'cx'))
        self.assertFalse(matches('[^ab]x', 'ax'))
        self.assertTrue(matches('go.{mod,sum}', 'go.sum'))
        self.assertTrue(matches('{,src/}x', 'x'))
        self.assertTrue(matches('{a\\,b,c}', 'a,b'))
        self.assertTrue(matches('\\*', '*'))
        self.assertFalse(matches('\\*', 'x'))

    def test_include_exclude(self):
        rule = {'include': 'src/**', 'exclude': ['src/**/*.md']}
        self.assertTrue(lp.changed_matches(rule, ['src/a.cs']))
        self.assertFalse(lp.changed_matches(rule, ['src/README.md']))
        with self.assertRaises(ValueError):
            lp.changed_matches({'exclude': 'x'}, ['x'])


HAS_YAML = importlib.util.find_spec('yaml') is not None


class ParseAndPlanTests(unittest.TestCase):
    PIPELINE = """
image: ghcr.io/lvlup-sw/ci-worker-validation:stable
steps:
  - label: "Test"
    key: test
    command: scripts/ci/test.sh
    agents: { queue: pr-large }
    timeout_in_minutes: 45
    artifact_paths:
      - "ci-out/coverage/*.xml"
    if_changed: ["src/**"]
  - label: "Docs"
    key: docs
    commands:
      - npm ci
      - npm run build
    agents: ["queue=pr-small"]
    env: { NODE_ENV: production }
    if_changed: "docs/**"
  - group: "Release"
    key: release
    if_changed: ["eng/release/**"]
    steps:
      - key: release-dry-run
        command: scripts/ci/release-dry-run.sh
        image: ghcr.io/lvlup-sw/ci-worker-validation:stable@sha256:aaaa
        agents: { queue: pr-large }
  - wait
  - key: quality
    command: scripts/ci/quality.sh
    soft_fail: true
"""
    # The same pipeline as YAML would load it, so the tests run without PyYAML (the CI image has none).
    DOCUMENT = {
        'image': 'ghcr.io/lvlup-sw/ci-worker-validation:stable',
        'steps': [
            {'label': 'Test', 'key': 'test', 'command': 'scripts/ci/test.sh', 'agents': {'queue': 'pr-large'},
             'timeout_in_minutes': 45, 'artifact_paths': ['ci-out/coverage/*.xml'], 'if_changed': ['src/**']},
            {'label': 'Docs', 'key': 'docs', 'commands': ['npm ci', 'npm run build'], 'agents': ['queue=pr-small'],
             'env': {'NODE_ENV': 'production'}, 'if_changed': 'docs/**'},
            {'group': 'Release', 'key': 'release', 'if_changed': ['eng/release/**'], 'steps': [
                {'key': 'release-dry-run', 'command': 'scripts/ci/release-dry-run.sh',
                 'image': 'ghcr.io/lvlup-sw/ci-worker-validation:stable@sha256:aaaa', 'agents': {'queue': 'pr-large'}}]},
            'wait',
            {'key': 'quality', 'command': 'scripts/ci/quality.sh', 'soft_fail': True},
        ],
    }

    def applied(self, changed):
        document = copy.deepcopy(self.DOCUMENT)
        lp.apply_if_changed(document['steps'], changed)
        return document

    @unittest.skipUnless(HAS_YAML, 'PyYAML is not installed')
    def test_yaml_parse_matches_the_document(self):
        self.assertEqual(lp.parse(self.PIPELINE, ['src/a.cs']), self.applied(['src/a.cs']))

    def test_parse_marks_unmatched_steps_like_the_agent(self):
        doc = self.applied(['src/Bifrost/A.cs'])
        test, docs, group = doc['steps'][0], doc['steps'][1], doc['steps'][2]
        self.assertNotIn('skip', test)
        self.assertEqual(docs['skip'], lp.SKIP_REASON)
        self.assertEqual(group['skip'], lp.SKIP_REASON)
        self.assertEqual(test['if_changed'], ['src/**'])

    def test_plan_flattens_and_carries_fields(self):
        steps = lp.plan(self.applied(['src/Bifrost/A.cs']))
        self.assertEqual([s['key'] for s in steps], ['test', 'docs', 'release-dry-run', 'quality'])
        test, docs, release, quality = steps
        self.assertEqual((test['queue'], test['timeout'], test['skip']), ('pr-large', 45, ''))
        self.assertEqual(test['artifact_paths'], ['ci-out/coverage/*.xml'])
        self.assertEqual(docs['commands'], ['npm ci', 'npm run build'])
        self.assertEqual((docs['queue'], docs['env']), ('pr-small', {'NODE_ENV': 'production'}))
        self.assertEqual(docs['skip'], lp.SKIP_REASON)
        self.assertEqual(release['skip'], lp.SKIP_REASON, 'a skipped group skips its steps')
        self.assertTrue(release['image'].endswith('@sha256:aaaa'), 'a step image wins, digest kept')
        self.assertEqual(quality['image'], 'ghcr.io/lvlup-sw/ci-worker-validation:stable')
        self.assertTrue(quality['soft_fail'])

    def test_all_and_step_ignore_if_changed(self):
        doc = self.applied([])
        self.assertEqual([s['skip'] for s in lp.plan(copy.deepcopy(doc), run_all=True)], ['', '', '', ''])
        only = lp.plan(doc, keys=['docs'])
        self.assertEqual([(s['key'], s['skip']) for s in only], [('docs', '')])
        with self.assertRaises(ValueError):
            lp.plan(doc, keys=['nope'])

    def test_plan_reads_agent_dry_run_json(self):
        agent_json = {
            'image': 'ghcr.io/lvlup-sw/ci-worker-validation:stable',
            'steps': [
                {'key': 'a', 'command': 'true', 'agents': {'queue': 'pr-small'},
                 'if_changed': ['x/**'], 'skip': lp.SKIP_REASON},
                'wait',
                {'key': 'b', 'command': 'true', 'artifact_paths': 'one;two'},
            ],
        }
        steps = lp.plan(json.loads(json.dumps(agent_json)))
        self.assertEqual([(s['key'], s['skip']) for s in steps], [('a', lp.SKIP_REASON), ('b', '')])
        self.assertEqual(steps[1]['artifact_paths'], ['one', 'two'])


class LocalAgentTests(unittest.TestCase):
    def test_local_list_uses_an_isolated_agent_dry_run(self):
        with tempfile.TemporaryDirectory() as directory:
            self.check_agent(Path(directory))

    def check_agent(self, root):
        env = dict(PATH=str(root) + os.pathsep + os.environ["PATH"], HOME=str(root),
                   GIT_CONFIG_NOSYSTEM="1", LOCAL_CI_ENGINE="false", BUILDKITE_JOB_ID="inherited",
                   BUILDKITE_AGENT_ACCESS_TOKEN="inherited", BUILDKITE_AGENT_ENDPOINT="inherited")

        def run(*command):
            result = subprocess.run(command, cwd=root, capture_output=True, text=True, env=env)
            self.assertEqual(0, result.returncode, result.stderr)
            return result.stdout

        agent = root / "buildkite-agent"
        agent.write_text("""#!/bin/sh
set -eu
if [ "$1" = --version ]; then echo 'buildkite-agent version 3.115.0'; exit 0; fi
test "$1 $2 $3" = 'pipeline upload --dry-run'
test "$BUILDKITE_AGENT_ACCESS_TOKEN" = offline-parser
test "$BUILDKITE_AGENT_ENDPOINT" = http://127.0.0.1:1
test -z "${BUILDKITE_JOB_ID:-}"
cat .buildkite/pipeline.yml
""")
        agent.chmod(0o700)
        run("git", "init", "-q")
        run("git", "config", "user.name", "Local test")
        run("git", "config", "user.email", "test@localhost")
        run("git", "commit", "--quiet", "--allow-empty", "-m", "base")
        base = run("git", "rev-parse", "HEAD").strip()
        (root / ".buildkite").mkdir()
        pipeline = dict(image="ghcr.io/lvlup-sw/ci-worker-validation:stable", steps=[dict(key="dry", command="true")])
        (root / ".buildkite/pipeline.yml").write_text(json.dumps(pipeline))
        for name in ("local.sh", "local_pipeline.py"):
            shutil.copy(ROOT / "scripts/ci" / name, root / name)
        run("git", "add", ".buildkite", "local.sh", "local_pipeline.py")
        run("git", "commit", "--quiet", "-m", "add pipeline")
        result = run("bash", "local.sh", "--list", "--no-fetch", "--base", base)
        self.assertIn("dry", result)


class BenchDriverTests(unittest.TestCase):
    def test_the_step_of_a_product_change_builds_the_bench_drivers(self):
        """The coverage step runs for src/**, and bifrost.slnx does not have the drivers."""
        _, _, branch = (ROOT / 'scripts/ci/durable-validation.sh').read_text(encoding='utf-8').partition('coverage.sh --validation --build-only\n')
        self.assertIn('\n    bash scripts/ci/dispatch-benchmarks.sh drivers', branch.partition('\n  else\n')[0])


class RepositoryPipelineTests(unittest.TestCase):
    """The local-CI parity guard: every Buildkite PR step has a local twin that local.sh runs in the step's own image."""

    def test_changes_run_in_the_matching_local_and_ci_steps(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        for key, command, paths in [
            ('quality', 'scripts/ci/quality.sh', [
                'eng/api/workflow-vocabulary.yml', 'scripts/ci/workflow-vocabulary.py',
                'tests/Shared/WorkflowVocabularyChecker.cs', 'src/Bifrost/Services/Workflow.cs',
                'src/Bifrost.Contracts/Bifrost.Contracts.csproj', 'contracts/main.tsp',
            ]),
            ('contracts', 'scripts/ci/contracts.sh', [
                'src/Bifrost.Contracts/WireJson.cs', 'contracts/main.tsp',
            ]),
            ('schema-migrations', 'scripts/ci/durable-validation.sh schema-migrations', [
                'scripts/ci/workflow-preflight.sh',
                'docs/operations/service-release.md',
                'src/Shared/BifrostTransport/DiscoveryContracts.cs',
                'src/Bifrost.Platform.Contracts/fixtures/service-definition-v4/cases.json',
                'scripts/ci/services.sh',
                'scripts/ci/postgres-image.txt',
            ]),
            ('coverage', 'scripts/ci/durable-validation.sh source-with-coverage', [
                'scripts/ci/services.sh',
                'scripts/ci/postgres-image.txt',
                'src/Bifrost.Server.Sdk/Bifrost.Server.Sdk.csproj',
                'benchmarks/engines/postgres-dispatch/Shared/SuiteLoad.cs',
                'benchmarks/engines/postgres-dispatch/testdata/payloads.json',
                'benchmarks/engines/postgres-dispatch/CONTRACT.md',
            ]),
            ('dispatch-benchmarks', 'scripts/ci/dispatch-benchmarks.sh', [
                'benchmarks/engines/postgres-dispatch/DbosBench/suite.go',
                'benchmarks/engines/postgres-dispatch/profile.json',
                'verification/distributed-workflows/CombinerBench/Program.cs',
                'tests/Bifrost.DispatchBenchmarks.Tests/SuiteCountersTests.cs',
                'benchmarks/probes/azure-gate.sh',
                'benchmarks/probes/suite-site-data.py',
                'benchmarks/site/src/data/suites.json',
                'scripts/ci/services.sh',
                'scripts/ci/postgres-image.txt',
            ]),
            ('package-consumers', 'scripts/ci/durable-validation.sh installed-with-consumers', [
                'scripts/ci/services.sh',
                'scripts/ci/postgres-image.txt',
                'tests/Bifrost.Contracts.Tests/PaymentUnionTests.cs',
                'samples/Bifrost.SleepAndSignals/InvoiceReminderWorkflow.cs',
            ]),
        ]:
            for path in paths:
                with self.subTest(key=key, path=path):
                    step, = (s for s in lp.plan(lp.parse(text, [path])) if s['key'] == key)
                    self.assertFalse(step['skip'])
                    self.assertFalse(step['soft_fail'])
                    self.assertIn(command, step['commands'])

    def test_required_conventions_cover_typescript_inputs_on_every_branch(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        jobs = lp.yaml_document(text)['steps']
        step, = (s for s in jobs if isinstance(s, dict) and s.get('key') == 'conventions')
        self.assertEqual(step['command'], 'scripts/ci/conventions.sh')
        for condition in ('if', 'branches', 'soft_fail', 'skip'):
            self.assertNotIn(condition, step)
        extensions = ('ts', 'tsx', 'mts', 'cts', 'js', 'jsx', 'mjs', 'cjs')
        paths = [f'scripts/解析.{ext}' for ext in extensions] + [f'new.{ext.upper()}' for ext in extensions]
        paths += [f'{root}/{file}.json' for root in ('contracts', 'contracts/sdk')
                  for file in ('tsconfig', 'package', 'package-lock')]
        for path in paths:
            with self.subTest(path=path):
                self.assertTrue(lp.changed_matches(step['if_changed'], [path]))
        self.assertFalse(lp.changed_matches(step['if_changed'], ['docs/new.ts.md']))

    def test_typescript_checks_select_one_job_per_branch(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        doc = lp.parse(text, ['contracts/sdk/src/client.ts'])
        jobs = {step.get('key'): step for step in doc['steps'] if isinstance(step, dict)}
        pr, queue = jobs['ts-conventions'], jobs['ts-conventions-queue']
        self.assertEqual(pr['if'], r'build.branch !~ /^gh-readonly-queue\//')
        self.assertEqual(queue['if'], r'build.branch =~ /^gh-readonly-queue\//')
        self.assertEqual(pr['if_changed'], queue['if_changed'])
        self.assertEqual(pr['command'], 'bash tools/conventions/typescript/ci.sh')
        self.assertEqual(queue['command'], 'bash scripts/ci/ts-conventions-queue.sh')
        self.assertEqual(queue['soft_fail'], [{'exit_status': 1}])
        self.assertEqual(queue['artifact_paths'], ['.lvlup/ts-conventions/summary.json'])
        for options in ({}, {'run_all': True}, {'keys': [pr['key'], queue['key']]}):
            selected = [s['key'] for s in lp.plan(doc, **options) if s['key'].startswith('ts-conventions') and not s['skip']]
            self.assertEqual(selected, ['ts-conventions'])

    def test_every_step_resolves(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        steps = lp.plan(lp.parse(text, ['src/Bifrost/Bifrost.csproj']), run_all=True)
        self.assertTrue(steps)
        for step in steps:
            self.assertTrue(step['key'], f'step {step["label"]} needs a key so local.sh --step can name it')
            self.assertIn(step['queue'], ('pr-small', 'pr-large'), step['key'])
            self.assertTrue(step['image'].startswith('ghcr.io/lvlup-sw/ci-'), step['key'])
            self.assertTrue(step['commands'], f'step {step["key"]} needs a command for local.sh to run')

    def test_every_source_step_is_planned(self):
        """Every executable step in the file reaches the plan. The planner drops steps without commands, so read the file itself."""
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        structural = ('wait', 'block', 'input', 'trigger')
        source = []

        def visit(step):
            if not isinstance(step, dict) or any(field in step for field in structural):
                return
            if 'group' in step:
                for child in step.get('steps') or []:
                    visit(child)
                return
            source.append(step.get('key') or step.get('label') or repr(step))

        for step in lp.yaml_document(text).get('steps') or []:
            visit(step)
        planned = [step['key'] for step in lp.plan(lp.parse(text, []), run_all=True)]
        self.assertEqual(sorted(source), sorted(planned))


class PipelineCostGuardTests(unittest.TestCase):
    """Check 24.5 (U-24): canary PR vCPU-budget matrix, narrowed pr-large globs, shared compilation, and ratcheted timeouts."""

    QUEUE_VCPUS = {
        'pr-small': 2,
        'pr-medium': 8,
        'pr-large': 16,
    }

    def _active_steps(self, changed):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        return [s for s in lp.plan(lp.parse(text, changed)) if not s['skip']]

    def test_docs_pr_triggers_zero_pr_large_and_at_most_four_vcpus(self):
        active = self._active_steps(['docs/operations/local-ci.md'])
        pr_large = [s['key'] for s in active if s['queue'] == 'pr-large']
        total_vcpus = sum(self.QUEUE_VCPUS.get(s['queue'], 2) for s in active)
        self.assertEqual(pr_large, [], f'docs PR must trigger 0 pr-large jobs, got {pr_large}')
        self.assertLessEqual(total_vcpus, 4, f'docs PR exceeded 4 vCPUs: {[(s["key"], s["queue"]) for s in active]}')

    def test_release_metadata_pr_skips_coverage_package_consumers_and_samples(self):
        active = {s['key'] for s in self._active_steps(['eng/release/candidate.json', 'CHANGELOG.md'])}
        for forbidden in ('coverage', 'package-consumers', 'samples'):
            self.assertNotIn(forbidden, active, f'release metadata PR must not trigger {forbidden}')

    def test_ontology_pr_skips_durable_and_release_heavy_lanes(self):
        active = {s['key'] for s in self._active_steps(['src/Bifrost.Ontology/OntologyGraph.cs'])}
        for forbidden in ('schema-migrations', 'dispatch-benchmarks', 'queue-mutations', 'release-dry-run'):
            self.assertNotIn(forbidden, active, f'ontology PR must not trigger {forbidden}')

    def test_no_pr_large_step_has_bare_eng_docs_or_scripts_glob_without_exclude(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        doc = lp.yaml_document(text)
        bare_forbidden = {'eng/**', 'docs/**', 'scripts/**'}
        for step in doc['steps']:
            if not isinstance(step, dict) or lp.queue_of(step) != 'pr-large':
                continue
            rule = step.get('if_changed')
            if isinstance(rule, dict):
                include = set(lp.as_list(rule.get('include')))
                exclude = lp.as_list(rule.get('exclude'))
                if include & bare_forbidden:
                    self.assertTrue(exclude, f'{step.get("key")}: broad glob requires explicit exclude list')
            else:
                include = set(lp.as_list(rule))
                self.assertFalse(include & bare_forbidden, f'{step.get("key")}: bare broad glob without exclude: {include & bare_forbidden}')

    def test_zero_use_shared_compilation_false_in_scripts_and_buildkite(self):
        hits = []
        for root_name in ('scripts', '.buildkite'):
            for path in (ROOT / root_name).rglob('*'):
                if not path.is_file() or path.name == 'test_local_pipeline.py':
                    continue
                try:
                    content = path.read_text(encoding='utf-8')
                except UnicodeDecodeError:
                    continue
                if 'UseSharedCompilation=false' in content:
                    hits.append(str(path.relative_to(ROOT)))
        self.assertEqual(hits, [], f'UseSharedCompilation=false is forbidden under U-24: {hits}')

    def test_ratcheted_step_timeouts(self):
        text = (ROOT / '.buildkite/pipeline.yml').read_text(encoding='utf-8')
        steps = {
            s['key']: s
            for s in lp.yaml_document(text)['steps']
            if isinstance(s, dict) and 'key' in s
        }
        expected_max = {
            'coverage': 22,
            'package-consumers': 18,
            'release-dry-run': 18,
            'builder-api': 5,
            'samples': 10,
        }
        for key, ceiling in expected_max.items():
            self.assertLessEqual(
                steps[key]['timeout_in_minutes'],
                ceiling,
                f'{key} timeout {steps[key]["timeout_in_minutes"]}m exceeds ceiling {ceiling}m',
            )

    def test_coverage_lanes_keep_heavy_suites_parallel_across_runner_vcpu_counts(self):
        import coverage_roster as roster

        schedules = {}
        for cpus in (2, 4, 8):
            with tempfile.TemporaryDirectory() as directory:
                stub_dir = Path(directory)
                nproc_stub = stub_dir / 'nproc'
                nproc_stub.write_text(f'#!/bin/sh\necho {cpus}\n', encoding='utf-8')
                nproc_stub.chmod(0o700)
                dotnet_stub = stub_dir / 'dotnet'
                dotnet_stub.write_text('#!/bin/sh\necho "unexpected dotnet call during --print-schedule" >&2\nexit 99\n', encoding='utf-8')
                dotnet_stub.chmod(0o700)

                env = dict(os.environ, PATH=str(stub_dir) + os.pathsep + os.environ['PATH'])
                result = subprocess.run(
                    ['bash', 'scripts/ci/coverage.sh', '--print-schedule'],
                    cwd=ROOT,
                    capture_output=True,
                    text=True,
                    env=env,
                )
                self.assertEqual(0, result.returncode, f'nproc={cpus} failed: {result.stderr}')
                lines = [line.strip() for line in result.stdout.splitlines() if line.strip()]
                projects, solo, lanes = roster.parse_schedule_args(lines)
                roster.check_schedule(projects, solo, lanes)
                self.assertNotIn('Bifrost.Scenarios', solo, f'nproc={cpus}: Bifrost.Scenarios must not serialize in SOLO')
                schedules[cpus] = (solo, lanes)

        self.assertEqual(
            schedules[4],
            schedules[8],
            '4-vCPU pr-large coverage lanes must match 8-vCPU parallel lane membership instead of falling back to SOLO',
        )


if __name__ == '__main__':
    unittest.main()
