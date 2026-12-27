"""Read .buildkite/pipeline.yml the way PR admission does, for scripts/ci/local.sh.

Two subcommands:

  parse  Turn the pipeline file into the JSON that
         `buildkite-agent pipeline upload --dry-run --format json` prints, with
         `if_changed` applied to a list of changed files. local.sh uses the real
         agent when it is installed (3.115 or later) and this only as a fallback;
         it needs PyYAML.
  plan   Flatten that JSON into the command steps to run, in file order, with
         each step's own image, queue, timeout, env and artifact paths.

Glob rules follow https://buildkite.com/docs/pipelines/configure/glob-pattern-syntax.
"""
import argparse
import json
import re
import sys

SKIP_REASON = 'if_changed pattern did not match'
QUEUE_ONLY = r'build.branch =~ /^gh-readonly-queue\//'


def glob_regex(pattern):
    """Translate one Buildkite glob into an anchored regular expression."""
    out = []
    i = 0
    depth = 0
    n = len(pattern)
    while i < n:
        c = pattern[i]
        if c == '\\' and i + 1 < n:
            out.append(re.escape(pattern[i + 1]))
            i += 2
        elif pattern.startswith('**/', i) and (i == 0 or pattern[i - 1] in '/{,'):
            out.append('(?:.*/)?')
            i += 3
        elif pattern.startswith('**', i):
            out.append('.*')
            i += 2
        elif c == '*':
            out.append('[^/]*')
            i += 1
        elif c == '?':
            out.append('[^/]')
            i += 1
        elif c == '[':
            end = pattern.find(']', i + 2)
            if end < 0:
                out.append(re.escape(c))
                i += 1
                continue
            body = pattern[i + 1:end]
            negate = body.startswith('^')
            if negate:
                body = body[1:]
            chars = ''.join(re.escape(ch) for ch in body)
            out.append(f'[^{chars}/]' if negate else f'[{chars}]')
            i = end + 1
        elif c == '{':
            depth += 1
            out.append('(?:')
            i += 1
        elif c == ',' and depth:
            out.append('|')
            i += 1
        elif c == '}' and depth:
            depth -= 1
            out.append(')')
            i += 1
        else:
            out.append(re.escape(c))
            i += 1
    if depth:
        raise ValueError(f'unclosed brace in glob {pattern!r}')
    return re.compile('\\A' + ''.join(out) + '\\Z')


def as_list(value):
    if value is None:
        return []
    if isinstance(value, str):
        return [value]
    if isinstance(value, list) and all(isinstance(item, str) for item in value):
        return value
    raise ValueError(f'expected a glob or a list of globs, got {value!r}')


def changed_matches(rule, changed):
    """True when any changed file is included and not excluded by an if_changed value."""
    if isinstance(rule, dict):
        unknown = set(rule) - {'include', 'exclude'}
        if unknown or 'include' not in rule:
            raise ValueError(f'if_changed object needs include and may have exclude, got {sorted(rule)}')
        include, exclude = as_list(rule['include']), as_list(rule.get('exclude'))
    else:
        include, exclude = as_list(rule), []
    inc = [glob_regex(p) for p in include]
    exc = [glob_regex(p) for p in exclude]
    return any(any(r.match(path) for r in inc) and not any(r.match(path) for r in exc) for path in changed)


def apply_if_changed(steps, changed):
    for step in steps:
        if not isinstance(step, dict):
            continue
        if 'if_changed' in step and not step.get('skip') and not changed_matches(step['if_changed'], changed):
            step['skip'] = SKIP_REASON
        if 'group' in step:
            apply_if_changed(step.get('steps') or [], changed)


def yaml_document(pipeline_text):
    import yaml  # only the fallback parser needs it

    document = yaml.safe_load(pipeline_text)
    if not isinstance(document, dict) or not isinstance(document.get('steps'), list):
        raise ValueError('the pipeline file has no top-level steps list')
    return document


def parse(pipeline_text, changed):
    document = yaml_document(pipeline_text)
    apply_if_changed(document['steps'], changed)
    return document


def queue_of(step):
    agents = step.get('agents')
    if isinstance(agents, dict):
        return agents.get('queue')
    if isinstance(agents, list):
        for item in agents:
            if isinstance(item, str) and item.startswith('queue='):
                return item.split('=', 1)[1]
    return None


def env_of(step):
    env = step.get('env') or {}
    if isinstance(env, list):
        env = dict(item.split('=', 1) for item in env)
    return {str(k): str(v) for k, v in env.items()}


def commands_of(step):
    for field in ('command', 'commands'):
        value = step.get(field)
        if isinstance(value, str):
            return [value]
        if isinstance(value, list):
            return [str(item) for item in value]
    return []


def plan(document, keys=(), run_all=False):
    """Return the command steps in file order, each with what local.sh needs to run it."""
    top_image = document.get('image')
    out = []

    def visit(step, group_skip):
        if not isinstance(step, dict):
            return
        skip = step.get('skip') or group_skip
        if 'group' in step:
            for child in step.get('steps') or []:
                visit(child, skip)
            return
        commands = commands_of(step)
        if not commands:
            return
        if step.get('if') == QUEUE_ONLY:
            skip = 'requires a merge group; local.sh builds a two-parent PR merge'
        elif run_all or keys:
            skip = None
        artifacts = step.get('artifact_paths') or []
        if isinstance(artifacts, str):
            artifacts = [part for part in artifacts.split(';') if part]
        out.append({
            'key': step.get('key') or '',
            'label': step.get('label') or step.get('name') or step.get('key') or commands[0],
            'image': step.get('image') or top_image,
            'queue': queue_of(step),
            'timeout': step.get('timeout_in_minutes'),
            'soft_fail': bool(step.get('soft_fail')),
            'skip': (skip if isinstance(skip, str) else 'skipped') if skip else '',
            'commands': commands,
            'env': env_of(step),
            'artifact_paths': artifacts,
        })

    for step in document.get('steps') or []:
        visit(step, None)
    if keys:
        known = {step['key'] for step in out}
        missing = [key for key in keys if key not in known]
        if missing:
            raise ValueError(f'no command step with key {", ".join(missing)}; known: {", ".join(sorted(known))}')
        out = [step for step in out if step['key'] in keys]
    for step in out:
        if not step['image']:
            raise ValueError(f'step `{step["key"]}` has no image and the file has no top-level image')
    return out


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    sub = parser.add_subparsers(dest='command', required=True)
    p = sub.add_parser('parse', help='pipeline file to dry-run JSON (fallback parser)')
    p.add_argument('pipeline')
    p.add_argument('--changed-files-path', required=True)
    q = sub.add_parser('plan', help='dry-run JSON to the steps to run')
    q.add_argument('dry_run')
    q.add_argument('--step', action='append', default=[])
    q.add_argument('--all', action='store_true')
    args = parser.parse_args(argv)
    try:
        if args.command == 'parse':
            with open(args.changed_files_path, encoding='utf-8') as handle:
                changed = [line.strip() for line in handle if line.strip()]
            with open(args.pipeline, encoding='utf-8') as handle:
                result = parse(handle.read(), changed)
        else:
            with open(args.dry_run, encoding='utf-8') as handle:
                result = plan(json.load(handle), keys=args.step, run_all=args.all)
    except (OSError, ValueError) as exc:
        print(f'error: {exc}', file=sys.stderr)
        return 1
    except ImportError:
        print('error: the fallback parser needs PyYAML (pip install pyyaml), '
              'or install buildkite-agent 3.115 or later', file=sys.stderr)
        return 1
    json.dump(result, sys.stdout, indent=1)
    sys.stdout.write('\n')
    return 0


if __name__ == '__main__':
    sys.exit(main())
