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


def _strip_yaml_comment(line):
    in_single = False
    in_double = False
    i = 0
    while i < len(line):
        ch = line[i]
        if ch == '\\' and in_double:
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == '#' and not in_single and not in_double and (i == 0 or line[i - 1].isspace()):
            return line[:i].rstrip()
        i += 1
    return line.rstrip()


def _parse_yaml_scalar(raw):
    text = raw.strip()
    if text == '':
        return None
    if text.startswith("'") and text.endswith("'") and len(text) >= 2:
        return text[1:-1].replace("''", "'")
    if text.startswith('"') and text.endswith('"') and len(text) >= 2:
        return json.loads(text)
    if text in ('true', 'True', 'TRUE'):
        return True
    if text in ('false', 'False', 'FALSE'):
        return False
    if text in ('null', 'Null', 'NULL', '~'):
        return None
    if re.fullmatch(r'-?[0-9]+', text):
        return int(text)
    if text.startswith('[') and text.endswith(']'):
        inner = text[1:-1].strip()
        if not inner:
            return []
        return [_parse_yaml_scalar(part) for part in _split_inline_yaml(inner)]
    if text.startswith('{') and text.endswith('}'):
        inner = text[1:-1].strip()
        if not inner:
            return {}
        mapping = {}
        for part in _split_inline_yaml(inner):
            key, val = _split_yaml_key_value(part)
            mapping[key] = _parse_yaml_scalar(val)
        return mapping
    return text


def _split_inline_yaml(text):
    parts = []
    cur = []
    depth = 0
    in_single = False
    in_double = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == '\\' and in_double and i + 1 < len(text):
            cur.append(ch)
            cur.append(text[i + 1])
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif not in_single and not in_double:
            if ch in '[{':
                depth += 1
            elif ch in ']}':
                depth -= 1
            elif ch == ',' and depth == 0:
                parts.append(''.join(cur).strip())
                cur = []
                i += 1
                continue
        cur.append(ch)
        i += 1
    if cur:
        parts.append(''.join(cur).strip())
    return parts


def _split_yaml_key_value(text):
    in_single = False
    in_double = False
    i = 0
    while i < len(text):
        ch = text[i]
        if ch == '\\' and in_double:
            i += 2
            continue
        if ch == "'" and not in_double:
            in_single = not in_single
        elif ch == '"' and not in_single:
            in_double = not in_double
        elif ch == ':' and not in_single and not in_double and (i + 1 == len(text) or text[i + 1].isspace()):
            key = _parse_yaml_scalar(text[:i])
            return str(key), text[i + 1:].strip()
        i += 1
    return None


def _parse_yaml_stdlib(text):
    raw_lines = text.splitlines()
    tokens = []
    anchors = {}
    for idx, raw in enumerate(raw_lines):
        cleaned = _strip_yaml_comment(raw)
        if not cleaned.strip():
            continue
        indent = len(cleaned) - len(cleaned.lstrip(' '))
        tokens.append((indent, cleaned.lstrip(' '), idx))

    def split_anchor(val_text):
        if val_text.startswith('&'):
            parts = val_text.split(None, 1)
            return parts[0][1:], (parts[1] if len(parts) > 1 else '')
        return None, val_text

    def resolve_scalar_or_alias(val_text):
        if val_text.startswith('*'):
            name = val_text[1:].strip()
            if name in anchors:
                return json.loads(json.dumps(anchors[name]))
        return _parse_yaml_scalar(val_text)

    def parse_block(pos, min_indent):
        if pos >= len(tokens):
            return None, pos
        indent, content, _ = tokens[pos]
        if indent < min_indent:
            return None, pos
        if content == '-' or content.startswith('- '):
            return parse_list(pos, indent)
        if _split_yaml_key_value(content) is not None:
            return parse_dict(pos, indent)
        return resolve_scalar_or_alias(content), pos + 1

    def parse_block_scalar(start_idx, parent_indent, style):
        collected = []
        base_indent = None
        i = start_idx + 1
        while i < len(raw_lines):
            line = raw_lines[i]
            if not line.strip():
                collected.append('')
                i += 1
                continue
            lead = len(line) - len(line.lstrip(' '))
            if lead <= parent_indent:
                break
            if base_indent is None:
                base_indent = lead
            collected.append(line[min(lead, base_indent):])
            i += 1
        while collected and collected[-1] == '':
            collected.pop()
        joined = '\n'.join(collected) if style.startswith('|') else ' '.join(collected)
        if style.endswith('-'):
            return joined, i
        return (joined + '\n') if collected else '', i

    def skip_to_raw_line(pos, raw_limit):
        while pos < len(tokens) and tokens[pos][2] < raw_limit:
            pos += 1
        return pos

    def parse_value(val_text, pos, raw_idx, parent_indent, allow_same_indent_list):
        anchor, rest = split_anchor(val_text)
        if rest in ('|', '|-', '>', '>-'):
            val, next_raw = parse_block_scalar(raw_idx, parent_indent, rest)
            next_pos = skip_to_raw_line(pos + 1, next_raw)
        elif rest == '':
            if pos + 1 < len(tokens) and (
                tokens[pos + 1][0] > parent_indent
                or (allow_same_indent_list and tokens[pos + 1][0] == parent_indent and tokens[pos + 1][1].startswith('- '))
            ):
                val, next_pos = parse_block(pos + 1, tokens[pos + 1][0])
            else:
                val, next_pos = None, pos + 1
        else:
            val, next_pos = resolve_scalar_or_alias(rest), pos + 1
        if anchor is not None:
            anchors[anchor] = val
        return val, next_pos

    def parse_list(pos, base_indent):
        items = []
        while pos < len(tokens):
            indent, content, raw_idx = tokens[pos]
            if indent != base_indent or not (content == '-' or content.startswith('- ')):
                break
            rest = content[1:].lstrip(' ') if content.startswith('- ') else ''
            if rest == '':
                val, pos = parse_block(pos + 1, base_indent + 1)
                items.append(val)
                continue
            kv = _split_yaml_key_value(rest)
            if kv is not None:
                key, val_text = kv
                entry = {}
                item_indent = indent + 2
                entry[key], pos = parse_value(val_text, pos, raw_idx, item_indent, allow_same_indent_list=False)
                if pos < len(tokens) and tokens[pos][0] >= item_indent:
                    extra, pos = parse_dict(pos, tokens[pos][0])
                    entry.update(extra)
                items.append(entry)
                continue
            items.append(resolve_scalar_or_alias(rest))
            pos += 1
        return items, pos

    def parse_dict(pos, base_indent):
        mapping = {}
        while pos < len(tokens):
            indent, content, raw_idx = tokens[pos]
            if indent != base_indent:
                break
            kv = _split_yaml_key_value(content)
            if kv is None:
                break
            key, val_text = kv
            mapping[key], pos = parse_value(val_text, pos, raw_idx, base_indent, allow_same_indent_list=True)
        return mapping, pos

    result, _ = parse_block(0, 0)
    return result


def yaml_document(pipeline_text):
    try:
        import yaml  # use PyYAML when available, otherwise stdlib fallback
        document = yaml.safe_load(pipeline_text)
    except ModuleNotFoundError:
        document = _parse_yaml_stdlib(pipeline_text)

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
