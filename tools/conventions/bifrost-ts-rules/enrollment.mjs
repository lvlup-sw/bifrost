/**
 * The closed world of the TypeScript and JavaScript files. Each tracked file belongs to exactly one of three
 * sets: the sources of a typed project (`tools/conventions/enrollment.json`), the enrolled scripts, and the
 * generated or vendored exclusions (both in `tools/conventions/script-enrollment.json`). A file in no set,
 * a file in two sets and an entry that matches no file are BFT000 findings, so a new script cannot stay
 * outside the rules and a dead entry cannot stay in the list.
 */
import fs from "node:fs";
import path from "node:path";
import { execFileSync } from "node:child_process";

/** The enrollment of the typed projects, which the vendored convention runner also reads. */
export const projectEnrollmentPath = "tools/conventions/enrollment.json";

/** The enrollment of the authored scripts and the exclusions. */
export const scriptEnrollmentPath = "tools/conventions/script-enrollment.json";

/** The file extensions of the closed world. */
const sourcePattern = /\.(?:[cm]?[jt]s|[jt]sx)$/i;

/** Reads both enrollment files. */
export function loadEnrollment(root) {
  const projects = JSON.parse(fs.readFileSync(path.join(root, projectEnrollmentPath), "utf8")).projects;
  const scripts = JSON.parse(fs.readFileSync(path.join(root, scriptEnrollmentPath), "utf8"));
  return {
    projects,
    scripts: scripts.scripts,
    excluded: scripts.excluded.map((entry) => entry.path),
  };
}

/** Lists the TypeScript and JavaScript files that git tracks or would track, sorted. */
export function trackedSources(root) {
  const listed = execFileSync("git", ["ls-files", "--cached", "--others", "--exclude-standard", "-z"], {
    cwd: root,
    encoding: "utf8",
    maxBuffer: 64 * 1024 * 1024,
  });
  const files = new Set(listed.split("\0").filter((file) => sourcePattern.test(file)));
  return [...files].filter((file) => fs.existsSync(path.join(root, file))).sort();
}

/** True when the file is the entry, or lies below an entry that names a directory. */
function covers(entry, file) {
  const folder = entry.endsWith("/") ? entry : `${entry}/`;
  return file === entry || file.startsWith(folder);
}

/** True when the file is a source of the project and not one of its exclusions. */
function inProject(project, file) {
  return (
    project.sources.some((entry) => covers(entry, file)) && !project.excluded.some((entry) => covers(entry, file))
  );
}

/** Gives the names of the sets that hold one file. */
function setsOf(enrollment, scripts, file) {
  const sets = enrollment.projects.filter((project) => inProject(project, file)).map((project) => project.id);
  if (scripts.has(file)) {
    sets.push("scripts");
  }
  if (enrollment.excluded.some((entry) => covers(entry, file))) {
    sets.push("excluded");
  }
  return sets;
}

/** Creates one enrollment finding. */
function problem(file, message) {
  return { id: "BFT000", file, line: 1, column: 1, message, clause: "enrollment" };
}

/** Gives the finding of a file that is in no set or in more than one, or `undefined`. */
function membershipProblem(file, sets) {
  if (sets.length === 1) {
    return undefined;
  }
  if (sets.length === 0) {
    return problem(
      file,
      `This file is not enrolled; add it to 'scripts' in ${scriptEnrollmentPath}, or to the sources of a typed project.`,
    );
  }
  return problem(file, `This file is enrolled more than once (${sets.join(", ")}); keep one entry.`);
}

/** Returns the values repeated in one list. */
function duplicates(entries) {
  return entries.filter((entry, index) => entries.indexOf(entry) !== index);
}

/** Project roots must be live and have the same coverage in the type-aware convention runner. */
function projectProblems(project, files) {
  const { id, sources, typedSources = sources, excluded } = project;
  const dead = [...sources, ...excluded].filter((entry) => !files.some((file) => covers(entry, file)));
  const messages = [
    ...dead.map((entry) => `The ${id} entry '${entry}' matches no file.`),
    ...duplicates([...sources, ...excluded]).map((entry) => `The ${id} entry '${entry}' is listed twice.`),
  ];
  if (sources.length !== typedSources.length || sources.some((entry) => !typedSources.includes(entry))) {
    messages.push(`Both sources and typedSources of ${id} must cover every authored source.`);
  }
  if (!sources.length) messages.push(`The ${id} project has no enrolled sources.`);
  return messages.map((message) => problem(projectEnrollmentPath, message));
}

/** Gives the findings of the entries that match no tracked file, or that appear twice. */
function staleProblems(enrollment, files) {
  const tracked = new Set(files);
  const scripts = enrollment.scripts;
  const missing = scripts.filter((entry) => !tracked.has(entry));
  const repeated = duplicates(scripts);
  const dead = enrollment.excluded.filter((entry) => !files.some((file) => covers(entry, file)));
  return [
    ...missing.map((entry) => `The enrolled script '${entry}' does not exist; remove the entry.`),
    ...repeated.map((entry) => `The enrolled script '${entry}' is listed twice; keep one entry.`),
    ...dead.map((entry) => `The exclusion '${entry}' matches no file; remove the entry.`),
    ...duplicates(enrollment.excluded).map((entry) => `The exclusion '${entry}' is listed twice.`),
  ].map((message) => problem(scriptEnrollmentPath, message));
}

/**
 * Sorts the tracked files into their sets and reports each break of the closed world. Gives the files of
 * each typed project, the enrolled scripts that exist, and the findings.
 */
export function classify(enrollment, files) {
  const scripts = new Set(enrollment.scripts);
  const byProject = new Map(enrollment.projects.map((project) => [project.id, []]));
  const problems = enrollment.projects.flatMap((project) => projectProblems(project, files));
  if (byProject.size !== enrollment.projects.length) {
    problems.push(problem(projectEnrollmentPath, "A typed project is enrolled twice."));
  }
  for (const file of files) {
    const sets = setsOf(enrollment, scripts, file);
    const found = membershipProblem(file, sets);
    problems.push(...(found === undefined ? [] : [found]));
    byProject.get(sets[0])?.push(file);
  }
  return {
    byProject,
    scripts: files.filter((file) => scripts.has(file)),
    problems: [...problems, ...staleProblems(enrollment, files)],
  };
}
