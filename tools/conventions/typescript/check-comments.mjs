/** Apply the repository-policy parser to the consumer's owned source files. */
import fs from 'node:fs';
import path from 'node:path';
import { createRequire } from 'node:module';
import { execFileSync } from 'node:child_process';
import { parseArgs } from 'node:util';
import { repositoryScanner } from './comment-scanner.mjs';

const contract = JSON.parse(fs.readFileSync(new URL('./comment-placement.json', import.meta.url), 'utf8'));

function relative(name) {
  if (!name || path.isAbsolute(name) || name !== path.posix.normalize(name) ||
      name === '..' || name.startsWith('../') || name.includes('\0')) {
    throw new Error('Expected a normalized relative path: ' + JSON.stringify(name));
  }
  return name;
}

function matches(file, paths) {
  return paths.some(prefix => prefix === '.' || file === prefix || file.startsWith(prefix + '/'));
}

function select(root, args) {
  const lists = ['files-from', 'files-from0'].filter(key => args[key] !== undefined);
  if (lists.length > 1) throw new Error('Specify one file list');
  let files;
  if (lists.length) {
    const key = lists[0];
    files = fs.readFileSync(args[key], 'utf8').split(key === 'files-from0' ? '\0' : /\r?\n/).filter(Boolean);
  } else {
    files = execFileSync('git', ['ls-files', '--cached', '-z'], {
      cwd: root, encoding: 'utf8', maxBuffer: 64 * 1024 * 1024,
    }).split('\0').filter(Boolean);
  }
  files = [...new Set(files.map(relative))];
  if (Boolean(args.enrollment) !== Boolean(args.project)) throw new Error('Specify both enrollment and project');
  if (args.enrollment) {
    const manifest = JSON.parse(fs.readFileSync(path.join(root, relative(args.enrollment)), 'utf8'));
    const projects = manifest.projects.filter(project => project.id === args.project);
    if (projects.length !== 1) throw new Error('Expected one enrolled project named ' + args.project);
    const {sources, excluded} = projects[0];
    sources.forEach(relative);
    excluded.forEach(relative);
    files = files.filter(file => matches(file, sources) && !matches(file, excluded));
  }
  return files;
}

function checkExamples(scanner) {
  if (contract.ruleId !== 'comments/no-function-body' || contract.policyVersion !== 1 || !contract.cases.length) {
    throw new Error('Unsupported placement contract');
  }
  for (const example of contract.cases) {
    const result = scanner.scanFile({path: 'example.ts', text: example.typescript});
    if (result.errors.length || result.comments.filter(comment => comment.inFunction).length !== example.expected) {
      throw new Error('Placement contract mismatch: ' + example.id);
    }
  }
}

function main() {
  const {values: args} = parseArgs({options: {
    root: {type: 'string', default: '.'}, typescript: {type: 'string', default: 'typescript'},
    enrollment: {type: 'string'}, project: {type: 'string'}, 'self-test': {type: 'boolean'},
    'files-from': {type: 'string'}, 'files-from0': {type: 'string'},
  }});
  const root = fs.realpathSync(args.root);
  const require = createRequire(path.join(root, 'package.json'));
  const ts = require(args.typescript);
  const scanner = repositoryScanner(ts);
  checkExamples(scanner);
  if (args['self-test']) {
    console.log(contract.ruleId + ': ' + contract.cases.length + ' examples passed on TypeScript ' + ts.version);
    return 0;
  }
  let checked = 0;
  let findings = 0;
  for (const file of select(root, args)) {
    if (!scanner.extensions.has(path.extname(file).slice(1).toLowerCase())) continue;
    const absolute = path.join(root, file);
    if (absolute !== fs.realpathSync(absolute) || !fs.statSync(absolute).isFile()) {
      throw new Error('Expected a regular source file: ' + JSON.stringify(file));
    }
    const result = scanner.scanFile({path: file, text: fs.readFileSync(absolute, 'utf8')});
    if (result.errors.length) throw new Error(JSON.stringify(file) + ': ' + result.errors.join('\n'));
    checked++;
    for (const comment of result.comments.filter(comment => comment.inFunction)) {
      console.log(JSON.stringify(file) + ':' + comment.line + ':' + comment.column + ' ' + contract.ruleId);
      findings++;
    }
  }
  console.log(contract.ruleId + ': ' + findings + ' findings in ' + checked + ' files (TypeScript ' + ts.version + ')');
  return findings ? 1 : 0;
}

try {
  process.exitCode = main();
} catch (error) {
  console.error('comment placement: ' + error.message);
  process.exitCode = 2;
}
