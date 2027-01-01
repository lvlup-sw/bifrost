import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { checkScript, checkSource, checkSources, classify, maxControlFlowDepth } from "./bifrost-ts-rules.mjs";

const wire = "contracts/sdk/src/wire.ts";
const worker = "contracts/sdk/src/worker.ts";
const handler = "contracts/sdk/src/handler.ts";
const transport = "contracts/sdk/src/transport.ts";
const controller = "contracts/sdk/src/controller.ts";
const elsewhere = "contracts/sdk/src/fixture.ts";

/** Checks one typed source text and gives the rule ids of its findings. */
const typedIds = (text, file = elsewhere) => checkSource(file, text).map((finding) => finding.id);

/** Checks one script text and gives the clause of each BFT005 finding. */
const clauses = (text, file = "scripts/fixture.mjs") =>
  checkScript(file, text)
    .filter((finding) => finding.id === "BFT005")
    .map((finding) => finding.clause);

/** Wraps statements in a function, so a fixture has one callable root. */
const inFunction = (body) => `export function subject(a, b, c, items) {\n${body}\n}\n`;

/** Puts statements at level two: in the body of an \`if\` with an \`else\`, inside a loop. */
const atLevelTwo = (inner) =>
  inFunction(`for (const item of items) {\n if (item > a) {\n b += 1;\n ${inner}\n } else {\n c += 1;\n }\n}\nreturn a + b + c;`);

describe("BFT000 SuppressionAndEnrollmentGuard", () => {
  it("rejects each disable directive, in a line comment and in a block comment", () => {
    const broken = [
      "// oxlint-disable-next-line no-debugger",
      "/* eslint-disable */",
      "// eslint-disable-line no-console",
      "// @ts-ignore",
      "/* @ts-nocheck */",
      "/**",
      " * @ts-ignore",
      " */",
      "export const value = 1;",
    ].join("\n");
    const findings = checkScript("scripts/fixture.ts", broken);
    assert.deepEqual(
      findings.map((finding) => [finding.id, finding.line, finding.clause]),
      [
        ["BFT000", 1, "suppression"],
        ["BFT000", 2, "suppression"],
        ["BFT000", 3, "suppression"],
        ["BFT000", 4, "suppression"],
        ["BFT000", 5, "suppression"],
        ["BFT000", 7, "suppression"],
      ],
    );
  });

  it("rejects an expected-error directive without a reason and accepts one with a reason", () => {
    const broken = "// @ts-expect-error\nexport const first: number = 'a';\n/* @ts-expect-error */\nexport const second: number = 'b';\n";
    assert.deepEqual(
      checkScript("scripts/fixture.ts", broken).map((finding) => finding.line),
      [1, 3],
    );
    const legal = "// @ts-expect-error The table is read-only.\nexport const first: number = 'a';\n";
    assert.deepEqual(checkScript("scripts/fixture.ts", legal), []);
  });

  it("accepts a directive name in a string, in a template, in a regular expression and in the middle of a comment", () => {
    const legal = [
      "// Each `@ts-expect-error` fails the check when the write becomes legal.",
      "/** The rule rejects eslint-disable and oxlint-disable comments. */",
      'export const text = "// eslint-disable";',
      "export const template = `/* @ts-ignore */`;",
      "export const pattern = /\\/\\/ @ts-ignore/;",
    ].join("\n");
    assert.deepEqual(checkScript("scripts/fixture.ts", legal), []);
  });

  it("rejects a cast that hides a stream, a session or an abort signal from the typed rules", () => {
    const broken = `
      import type { ClientHttp2Session, ServerHttp2Stream } from "node:http2";
      export function hide(stream: ServerHttp2Stream, session: ClientHttp2Session, signal: AbortSignal) {
        const first = stream as any;
        const second = <unknown>session;
        const third: any = signal;
        return [first, second, third];
      }
    `;
    const findings = checkSource(elsewhere, broken);
    assert.deepEqual(
      findings.map((finding) => [finding.id, finding.clause]),
      [
        ["BFT000", "type-erasure"],
        ["BFT000", "type-erasure"],
        ["BFT000", "type-erasure"],
      ],
    );
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      export function keep(stream: ServerHttp2Stream, value: string) {
        const same: ServerHttp2Stream = stream;
        const other = value as unknown;
        return [same, other];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("rejects a supertype or structural annotation and cast, which hides the value as `any` does", () => {
    const broken = `
      import type { ClientHttp2Session, ServerHttp2Stream } from "node:http2";
      import type { EventEmitter } from "node:events";
      import type { Duplex } from "node:stream";
      export function hide(stream: ServerHttp2Stream, session: ClientHttp2Session, signal: AbortSignal) {
        const target: EventTarget = signal;
        const emitter: EventEmitter = stream;
        const peer = session as EventEmitter;
        const shaped: { on(name: string, listener: () => void): unknown; end(): void } = stream;
        const duplex: Duplex = stream;
        const blank: object = session;
        const lines: AsyncIterable<unknown> = stream;
        class Held {
          readonly target: EventTarget = signal;
        }
        return [target, emitter, peer, shaped, duplex, blank, lines, Held];
      }
    `;
    assert.deepEqual(typedIds(broken), Array(8).fill("BFT000"));
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { Readable } from "node:stream";
      import type { EventEmitter } from "node:events";
      export function keep(stream: ServerHttp2Stream, signal: AbortSignal | undefined, emitter: EventEmitter) {
        const source: Readable = stream;
        const state: { readonly aborted: boolean } | undefined = signal;
        const chunks: AsyncIterable<Buffer> = stream;
        const same: EventEmitter = emitter;
        const maybe: AbortSignal | null = signal ?? null;
        return [source, state, chunks, same, maybe];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("rejects a guarded value passed to a wider parameter of a repository function", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { EventEmitter } from "node:events";
      function untyped(value: any) { return value; }
      function listen(target: EventTarget) { return target; }
      function many(...values: unknown[]) { return values; }
      function bounded<T extends EventEmitter>(value: T) { return value; }
      class Holder { constructor(readonly value: unknown) {} }
      export function hide(stream: ServerHttp2Stream, signal: AbortSignal) {
        return [untyped(stream), listen(signal), many(1, signal), bounded(stream), new Holder(signal)];
      }
    `;
    assert.deepEqual(typedIds(broken), Array(5).fill("BFT000"));
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { Readable } from "node:stream";
      import { bindAbort } from "./wire.js";
      function read(source: Readable) { return source; }
      function same<T>(value: T) { return value; }
      function cancel(signal?: AbortSignal) { return signal; }
      function bytes(value: unknown) { return value; }
      export function keep(stream: ServerHttp2Stream, signal: AbortSignal, chunk: Buffer) {
        String(signal);
        bindAbort(signal, () => undefined);
        return [read(stream), same(stream), cancel(signal), bytes(chunk), Promise.resolve(signal)];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("keeps a generic parameter, alone or in a union, and a named iterable of bytes", () => {
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      interface ByteSource extends AsyncIterable<Buffer> {}
      function keep<T>(value?: T) { return value; }
      function settle<T>(value: T | PromiseLike<T>) { return value; }
      function pinned<T>(first: T, second: NoInfer<T>) { return [first, second]; }
      export function good<T>(stream: ServerHttp2Stream, signal: AbortSignal) {
        const source: ByteSource = stream;
        const cast = signal as T | undefined;
        return [keep(signal), settle(stream), pinned(signal, signal), source, cast];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      interface Lines extends AsyncIterable<string> {}
      export function bad(stream: ServerHttp2Stream) {
        const lines: Lines = stream;
        const direct: AsyncIterable<any> = stream;
        return [lines, direct];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT000", "BFT000"]);
  });

  it("compares each part of a union or intersection that stands beside a free type parameter", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { EventEmitter } from "node:events";
      function watch<T>(source: T | EventEmitter) { return source; }
      export function hide<T>(stream: ServerHttp2Stream, signal: AbortSignal): unknown[] {
        const first: EventEmitter | T = stream;
        const second = stream as T & EventEmitter;
        const third = (): T | EventTarget => signal;
        return [watch(stream), first, second, third];
      }
    `;
    assert.deepEqual(typedIds(broken), Array(4).fill("BFT000"));
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      function keep<T>(value: T | undefined) { return value; }
      function settle<T>(value: T | PromiseLike<T>) { return value; }
      function present<T>(value: NonNullable<T>) { return value; }
      export function good<T>(stream: ServerHttp2Stream, signal: AbortSignal) {
        const same = signal as T & {};
        return [keep(signal), settle(stream), present(signal), same];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("rejects the same widening by assignment, by a return type and by a parameter default", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { EventEmitter } from "node:events";
      export function assign(stream: ServerHttp2Stream, holder: { target?: EventTarget }, signal: AbortSignal) {
        let emitter: EventEmitter;
        emitter = stream;
        holder.target ??= signal;
        return emitter;
      }
      export function hide(stream: ServerHttp2Stream): EventEmitter { return stream; }
      export const arrow = (signal: AbortSignal): EventTarget => signal;
      export async function later(signal: AbortSignal): Promise<unknown> { return signal; }
      export function fallback(stream: ServerHttp2Stream, emitter: EventEmitter = stream) { return emitter; }
    `;
    assert.deepEqual(typedIds(broken), Array(6).fill("BFT000"));
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      import type { Readable } from "node:stream";
      export function assign(stream: ServerHttp2Stream, signal: AbortSignal) {
        let source: Readable;
        source = stream;
        let found;
        found = signal;
        let last = null;
        last = signal;
        return [source, found, last];
      }
      export function same(stream: ServerHttp2Stream): Readable { return stream; }
      export const aborted = (signal: AbortSignal): boolean => signal.aborted;
      export async function later(signal: AbortSignal): Promise<AbortSignal> { return signal; }
      export function generic<T>(value: T): T | undefined { return value; }
      export function fallback(signal: AbortSignal, other: AbortSignal = signal) { return other; }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("fails on malformed input and handles directives across every line terminator", () => {
    const malformed = checkScript("bad.mjs", "export function unfinished( {");
    assert.ok(malformed.some((finding) => finding.id === "BFT000" && finding.clause === "syntax"));
    const directives = "/* first line\r@ts-ignore */\n// @ts-expect-error ...\u2028// eslint-disable";
    assert.deepEqual(checkScript("bad.ts", directives).map((finding) => finding.line), [2, 3, 4]);
    const documented = "// @ts-expect-error 这是只读属性\nvalue.count = 0;";
    assert.deepEqual(checkScript("good.ts", documented), []);
  });

  it("rejects a stale typed source entry, duplicate projects and narrower typed coverage", () => {
    const project = { id: "typed", sources: ["src", "old"], typedSources: ["src"], excluded: [] };
    const registry = { projects: [project], scripts: [], excluded: [] };
    const result = classify(registry, ["src/one.ts"]);
    assert.deepEqual(result.problems.map((finding) => finding.id), ["BFT000", "BFT000"]);
    const repeated = classify({ ...registry, projects: [project, project] }, ["src/one.ts"]);
    assert.ok(repeated.problems.some((finding) => finding.message.includes("project is enrolled twice")));
  });

  it("keeps the enrollment a closed world", () => {
    const enrollment = {
      projects: [{ id: "typed", tsconfig: "pkg/tsconfig.json", sources: ["pkg/src"], excluded: ["pkg/src/generated.ts"] }],
      scripts: ["scripts/a.mjs", "scripts/gone.mjs", "scripts/a.mjs", "pkg/src/twice.ts"],
      excluded: ["vendor/", "pkg/src/generated.ts", "dead/"],
    };
    const files = ["pkg/src/generated.ts", "pkg/src/main.ts", "pkg/src/twice.ts", "scripts/a.mjs", "scripts/new.mjs", "vendor/lib.js"];
    const sorted = classify(enrollment, files);
    assert.deepEqual(sorted.byProject.get("typed"), ["pkg/src/main.ts", "pkg/src/twice.ts"]);
    assert.deepEqual(sorted.scripts, ["pkg/src/twice.ts", "scripts/a.mjs"]);
    assert.deepEqual(
      sorted.problems.map((problem) => [problem.id, problem.clause, problem.file, problem.message.split(";")[0]]),
      [
        ["BFT000", "enrollment", "pkg/src/twice.ts", "This file is enrolled more than once (typed, scripts)"],
        ["BFT000", "enrollment", "scripts/new.mjs", "This file is not enrolled"],
        ["BFT000", "enrollment", "tools/conventions/script-enrollment.json", "The enrolled script 'scripts/gone.mjs' does not exist"],
        ["BFT000", "enrollment", "tools/conventions/script-enrollment.json", "The enrolled script 'scripts/a.mjs' is listed twice"],
        ["BFT000", "enrollment", "tools/conventions/script-enrollment.json", "The exclusion 'dead/' matches no file"],
      ],
    );
    const clean = classify({ ...enrollment, scripts: ["scripts/a.mjs"], excluded: ["vendor/", "pkg/src/generated.ts"] }, [
      "pkg/src/generated.ts",
      "pkg/src/main.ts",
      "scripts/a.mjs",
      "vendor/lib.js",
    ]);
    assert.deepEqual(clean.problems, []);
  });
});

describe("BFT001 bounded stream reading, by static type", () => {
  it("rejects a data listener, Buffer.concat, a UTF-8 toString, a string decoder and a streaming text decoder", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      import { StringDecoder } from "node:string_decoder";
      export function bad(stream: ServerHttp2Stream, chunk: Buffer, parts: Buffer[], bytes: Uint8Array) {
        stream.on("data", (part: Buffer) => parts.push(part));
        stream.once("readable", () => undefined);
        const text = chunk.toString("utf8");
        const joined = Buffer.concat(parts);
        const decoder = new StringDecoder("utf8");
        const web = new TextDecoder().decode(bytes, { stream: true });
        return [text, joined, decoder, web];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT001", "BFT001", "BFT001", "BFT001", "BFT001", "BFT001"]);
  });

  it("checks a union of stream read events without classifying lifecycle events as reads", () => {
    const source = `
      import type { Readable } from "node:stream";
      export function attach(stream: Readable, incoming: "data" | "readable", done: "end" | "close") {
        stream.once(incoming, () => undefined);
        stream.once(done, () => undefined);
      }
    `;
    assert.deepEqual(typedIds(source), ["BFT001"]);
  });

  it("rejects the same reads through an alias, a cast and a renamed import", () => {
    const broken = `
      import type { ClientHttp2Stream } from "node:http2";
      import type { Readable } from "node:stream";
      import { StringDecoder as Decoder } from "node:string_decoder";
      export function bad(inbound: ClientHttp2Stream, body: Readable, payload: Buffer, parts: Buffer[]) {
        const source = inbound;
        source.addListener("data", () => undefined);
        const plain = body;
        plain["on"]("data", () => undefined);
        const bytes = payload;
        const text = bytes.toString();
        const B = Buffer;
        const joined = B.concat(parts);
        return [text, joined, new Decoder("utf8")];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT001", "BFT001", "BFT001", "BFT001", "BFT001"]);
  });

  it("resolves option aliases, member keys, bound methods and explicit receivers", () => {
    const broken = `
      import type { Readable } from "node:stream";
      export function bad(stream: Readable, bytes: Uint8Array) {
        const options = { ["stream"]: true };
        const member = "on";
        const listen = stream[member].bind(stream);
        listen("data", () => undefined);
        stream.once.call(stream, "readable", () => undefined);
        const append = Buffer.concat;
        return [new TextDecoder().decode(bytes, options), append([bytes])];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT001", "BFT001", "BFT001", "BFT001"]);
  });

  it("keeps the name fallback for an untyped value", () => {
    const broken = `
      export function bad(stream: any, chunk: any) {
        stream.on("data", () => undefined);
        return chunk.toString("utf8");
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT001", "BFT001"]);
  });

  it("accepts the reads inside BoundedUtf8StreamReader of wire.ts, and other encodings and events elsewhere", () => {
    const owner = `
      import type { ServerHttp2Stream } from "node:http2";
      import { StringDecoder } from "node:string_decoder";
      export class BoundedUtf8StreamReader {
        static read(stream: ServerHttp2Stream, parts: Buffer[]) {
          stream.on("data", (part: Buffer) => parts.push(part));
          const decoder = new StringDecoder("utf8");
          return Buffer.concat(parts).toString("utf8") + decoder.end();
        }
      }
    `;
    assert.deepEqual(typedIds(owner, wire), []);
    const legal = `
      import type { ServerHttp2Stream } from "node:http2";
      export function good(stream: ServerHttp2Stream, digest: Buffer, bytes: Uint8Array, count: number) {
        stream.on("error", () => undefined);
        stream.once("close", () => undefined);
        return [digest.toString("hex"), new TextDecoder().decode(bytes), count.toString(), [1].concat([2])];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("accepts a union of binary encodings, and rejects a union that can select UTF-8 or an unknown encoding", () => {
    const encode = (type) => `export const encode = (digest: Buffer, encoding: ${type}) => digest.toString(encoding);`;
    assert.deepEqual(typedIds(encode('"hex" | "base64"')), []);
    for (const type of ['"hex" | "utf8"', '"hex" | "UTF-8"', '"hex" | undefined', "BufferEncoding"]) {
      assert.deepEqual(typedIds(encode(type)), ["BFT001"], type);
    }
  });

  it("rejects a class with the name of the owner in another file", () => {
    const spoof = `
      export class BoundedUtf8StreamReader {
        static join(parts: Buffer[]) {
          return Buffer.concat(parts);
        }
      }
    `;
    assert.deepEqual(typedIds(spoof), ["BFT001"]);
  });
});

/** Checks one expression over a worker job and an attempt controller. */
const fenced = (expression) =>
  typedIds(`
    import type { WorkerJob } from "./handler.js";
    import type { AttemptController } from "./worker.js";
    export const run = (attempt: AttemptController, work: WorkerJob, context: never, flag: boolean, other: any) =>
      ${expression};
  `);

describe("BFT002 fenced attempts, by declaration", () => {
  it("rejects WorkerJob.run and a worker callback outside runFenced", () => {
    const broken = `
      import type { WorkerJob } from "./handler.js";
      export async function bad(job: WorkerJob, callbacks: any, context: never) {
        await job.run({}, context);
        await callbacks.recordEffect("k", {});
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT002", "BFT002"]);
  });

  it("rejects WorkerJob.run through an alias and on an untyped job", () => {
    const broken = `
      import type { WorkerJob } from "./handler.js";
      export async function bad(job: WorkerJob, context: never, untyped: { job: any }) {
        const work = job;
        await work.run({}, context);
        await untyped.job.run({});
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT002", "BFT002"]);
  });

  it("accepts the calls inside a runFenced callback, and a run method of another type", () => {
    const legal = `
      import type { WorkerJob } from "./handler.js";
      interface Task { run(input: unknown): unknown }
      export async function good(attempt: any, job: WorkerJob, callbacks: any, task: Task, context: never) {
        await attempt.runFenced(async () => {
          await job.run({}, context);
          await callbacks.recordEffect("k", {});
        });
        return task.run({});
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("does not count eager execution or a detached callback as a fence", () => {
    const broken = `
      import type { WorkerJob } from "./handler.js";
      export function bad(job: WorkerJob, context: never, attempt: any) {
        const execute = job.run;
        attempt.runFenced(job["run"]({}, context));
        attempt.runFenced(() => setTimeout(() => execute({}, context), 1));
        return attempt.runFenced((() => job.run({}, context)));
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT002", "BFT002"]);
  });

  it("finds the operation of an indirect runFenced call, and not its receiver", () => {
    assert.deepEqual(fenced("attempt.runFenced.call(attempt, async () => work.run({}, context))"), []);
    assert.deepEqual(fenced("attempt.runFenced.apply(attempt, [async () => work.run({}, context)])"), []);
    assert.deepEqual(fenced("attempt.runFenced.call((async () => work.run({}, context)) as any, other)"), ["BFT002"]);
  });

  it("follows the results of a conditional operation, and not its condition or a nested call", () => {
    const callback = "async () => work.run({}, context)";
    assert.deepEqual(fenced(`attempt.runFenced(flag ? ${callback} : other)`), []);
    assert.deepEqual(fenced(`attempt.runFenced(flag ? other : (flag ? other : ${callback}))`), []);
    assert.deepEqual(fenced(`attempt.runFenced((${callback}) ? other : other)`), ["BFT002"]);
    assert.deepEqual(fenced(`attempt.runFenced(flag ? other(${callback}) : other)`), ["BFT002"]);
  });

  it("rejects a runFenced of another class as a fence", () => {
    const spoof = `
      import type { WorkerJob } from "./handler.js";
      class Loose { runFenced<T>(operation: () => T): T { return operation(); } }
      export function bad(job: WorkerJob, context: never) {
        return new Loose().runFenced(() => job.run({}, context));
      }
    `;
    assert.deepEqual(typedIds(spoof), ["BFT002"]);
  });
});

describe("BFT003 session listeners, by static type", () => {
  it("rejects a listener on a client or server session, also through an alias", () => {
    const broken = `
      import type { ClientHttp2Session, Http2Session } from "node:http2";
      export function bad(session: ClientHttp2Session, peer: Http2Session) {
        session.on("close", () => undefined);
        const connection = peer;
        connection.once("goaway", () => undefined);
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT003", "BFT003"]);
  });

  it("keeps the name fallback for an untyped session", () => {
    const broken = `
      export function bad(session: any) {
        session.on("close", () => undefined);
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT003"]);
  });

  it("rejects a listener with a signal option, which an event emitter ignores", () => {
    const broken = `
      export function bad(session: any, signal: AbortSignal) {
        session.on("close", () => undefined, { signal });
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT003"]);
  });

  it("accepts a listener on a server or on another emitter, and bindSessionListener of transport.ts", () => {
    const legal = `
      import type { Http2Server } from "node:http2";
      import type { EventEmitter } from "node:events";
      export function good(server: Http2Server, emitter: EventEmitter) {
        server.on("session", () => undefined);
        emitter.on("close", () => undefined);
      }
    `;
    assert.deepEqual(typedIds(legal), []);
    const owner = `
      import type { ClientHttp2Session } from "node:http2";
      export function bindSessionListener(session: ClientHttp2Session, listener: () => void) {
        session.on("close", listener);
      }
    `;
    assert.deepEqual(typedIds(owner, transport), []);
    assert.deepEqual(typedIds(owner), ["BFT003"]);
  });
});

describe("BFT004 response and iteration ownership, by static type", () => {
  it("rejects respond, end, close, for await and a non-destroying iterator on a stream", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      export async function bad(serverStream: ServerHttp2Stream) {
        for await (const chunk of serverStream) {
          void chunk;
        }
        serverStream.respond({ ":status": 200 });
        serverStream.end();
        serverStream.close();
        return serverStream.iterator({ destroyOnReturn: false });
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT004", "BFT004", "BFT004", "BFT004", "BFT004"]);
  });

  it("rejects the worker.ts bypass: an alias of the stream, or of its iterator, under for await", () => {
    const broken = `
      import type { ServerHttp2Stream } from "node:http2";
      export async function lines(stream: ServerHttp2Stream) {
        const source = stream;
        for await (const chunk of source) {
          void chunk;
        }
        const out = stream;
        out.end();
      }
      export async function upcast(source: AsyncIterable<Buffer | string>, web: AsyncIterable<Uint8Array>) {
        for await (const chunk of source) {
          void chunk;
        }
        for await (const chunk of web) {
          void chunk;
        }
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT004", "BFT004", "BFT004", "BFT004"]);
  });

  it("keeps the name fallback for an untyped stream", () => {
    const broken = `
      export async function bad(serverStream: any, other: any) {
        serverStream.respond({ ":status": 200 });
        return other.iterator({ destroyOnReturn: false });
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT004", "BFT004"]);
  });

  it("accepts the calls inside Http2Responder of worker.ts and BoundedUtf8StreamReader of wire.ts", () => {
    const responder = `
      import type { ServerHttp2Stream } from "node:http2";
      export class Http2Responder {
        static write(stream: ServerHttp2Stream) {
          stream.respond({ ":status": 200 });
          stream.end();
        }
      }
    `;
    assert.deepEqual(typedIds(responder, worker), []);
    assert.deepEqual(typedIds(responder), ["BFT004", "BFT004"]);
    const reader = `
      import type { ClientHttp2Stream } from "node:http2";
      export class BoundedUtf8StreamReader {
        static async read(stream: ClientHttp2Stream) {
          for await (const chunk of stream.iterator({ destroyOnReturn: false })) {
            void chunk;
          }
          stream.close();
        }
      }
    `;
    assert.deepEqual(typedIds(reader, wire), []);
  });

  it("accepts end and close on a value that is not a stream, and for await over values that are not bytes", () => {
    const legal = `
      interface Sink { end(): void; close(): void }
      export async function good(sink: Sink, lines: AsyncIterable<string>) {
        for await (const line of lines) {
          void line;
        }
        sink.end();
        sink.close();
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });
});

describe("BFT005 ZeroArrowControlFlowRule", () => {
  it("has a fixed limit of two levels", () => {
    assert.equal(maxControlFlowDepth, 2);
  });

  it("accepts two levels of each control-flow statement", () => {
    const legal = inFunction(`
      for (const item of items) {
        if (item > a) {
          b += item;
        } else {
          c += item;
        }
      }
      while (a < b) {
        switch (c) {
          case 1:
            a += 1;
            break;
          default:
            a += 2;
        }
      }
      try {
        do {
          a += 1;
        } while (a < c);
      } catch {
        for (const key in items) {
          b += key.length;
        }
      } finally {
        if (a > b) {
          c = 0;
        }
      }
      return a + b + c;
    `);
    assert.deepEqual(clauses(legal), []);
  });

  const third = ["if (c) { a += 1; }", "for (;;) { a += 1; }", "for (const x of items) { a += x; }", "for (const k in items) { a += 1; }", "while (c) { a += 1; }", "do { a += 1; } while (c);", "switch (c) { default: a += 1; }", "try { a += 1; } catch { b += 1; } finally { c += 1; }"];
  for (const statement of third) {
    it(`rejects a third level opened by '${statement.split(" ")[0]}'`, () => {
      assert.deepEqual(clauses(atLevelTwo(statement)), ["depth"]);
    });
  }

  it("counts an else block, a catch block and a finally block as one level each", () => {
    const viaElse = inFunction("for (const item of items) {\n if (item > a) {\n b += 1;\n } else {\n if (c) { a += 1; }\n a += 2;\n }\n}\nreturn a;");
    const viaCatch = inFunction("for (const item of items) {\n try {\n b += item;\n } catch {\n if (c) { a += 1; }\n a += 2;\n }\n}\nreturn a;");
    const viaFinally = inFunction("for (const item of items) {\n try {\n b += item;\n } finally {\n if (c) { a += 1; }\n a += 2;\n }\n}\nreturn a;");
    assert.deepEqual([viaElse, viaCatch, viaFinally].map((text) => clauses(text)), [["depth"], ["depth"], ["depth"]]);
    const oneTry = inFunction("for (const item of items) {\n if (item > a) {\n b += 1;\n } else {\n try { a += 1; } catch { b += 1; } finally { c += 1; }\n }\n}\nreturn a;");
    assert.deepEqual(clauses(oneTry), ["depth"]);
  });

  it("adds no level for a guard, for an else-if chain and for the first conditional expression", () => {
    const legal = inFunction(`
      for (const item of items) {
        if (item === undefined) continue;
        if (item < 0) {
          throw new RangeError("negative");
        }
        if (item > a) {
          if (item > b) break;
          a = item > c ? item : c;
        } else if (item > c) {
          b += item;
        } else if (item > 1) {
          c += item;
        }
        a += 1;
      }
      return a;
    `);
    assert.deepEqual(clauses(legal), []);
  });

  it("reports the first level past the limit once, and not the levels below it", () => {
    const broken = atLevelTwo("while (c) {\n if (a) { for (;;) { a += 1; } }\n c -= 1;\n }");
    assert.deepEqual(clauses(broken), ["depth"]);
  });

  it("counts a function inside a nested block, and not a function at level zero", () => {
    assert.deepEqual(clauses(atLevelTwo("setTimeout(() => { a += 1; }, 1);")), ["depth"]);
    assert.deepEqual(clauses(atLevelTwo("function local() { a += 1; }")), ["depth"]);
    const legal = inFunction("const later = () => {\n for (const item of items) {\n if (item > a) {\n b += 1;\n c += 1;\n }\n a += 1;\n }\n};\nreturn later;");
    assert.deepEqual(clauses(legal), []);
    const nestedOnce = inFunction("if (a) {\n b += 1;\n setTimeout(() => {\n for (const item of items) {\n c += item;\n }\n }, 1);\n}\nreturn a + c;");
    assert.deepEqual(clauses(nestedOnce), ["depth"]);
  });

  for (const name of ["map", "filter", "reduce", "flatMap", "forEach", "some", "every", "find"]) {
    it(`counts the callback of ${name} as a loop body`, () => {
      assert.deepEqual(clauses(atLevelTwo(`items.${name}((x) => x > item);`)), ["depth"]);
      const atTwo = inFunction(`for (const item of items) {\n items.${name}((x) => x > item);\n}\nreturn a;`);
      assert.deepEqual(clauses(atTwo), []);
      const chained = inFunction(`return items.${name}((x) => items.filter((y) => items.map((z) => x + y + z)));`);
      assert.deepEqual(clauses(chained), ["depth"]);
    });
  }

  it("adds no level for a named function passed to a higher-order method, and one for a callback in parentheses", () => {
    assert.deepEqual(clauses(atLevelTwo("items.forEach(console.log);")), []);
    assert.deepEqual(clauses(atLevelTwo("items.forEach(((x) => { a += x; }));")), ["depth"]);
  });

  it("counts each inline callback selected by a conditional exactly once", () => {
    const deep = "(rows) => { for (const row of rows) for (const value of row) use(value); }";
    assert.deepEqual(clauses(inFunction(`items.forEach(a ? ${deep} : fallback);`)), ["depth"]);
    assert.deepEqual(clauses(inFunction(`items.forEach(a ? fallback : (${deep}));`)), ["depth"]);
    const shallow = "(rows) => { for (const row of rows) use(row); }";
    assert.deepEqual(clauses(inFunction(`items.forEach(a ? ${shallow} : ${shallow});`)), []);
    assert.deepEqual(clauses(atLevelTwo("items.map(a ? convert : fallback);")), []);
  });

  it("counts a conditional expression inside another one", () => {
    assert.deepEqual(clauses(atLevelTwo("c = item > 1 ? 1 : item > 2 ? 2 : 3;")), ["depth"]);
    assert.deepEqual(clauses(atLevelTwo("c = item > 1 ? 1 : 3;")), []);
    const legal = inFunction("for (const item of items) {\n c = item > 1 ? 1 : item > 2 ? 2 : 3;\n}\nreturn a ? (b ? 1 : (c ? 2 : 3)) : 4;");
    assert.deepEqual(clauses(legal), []);
    const fourDeep = inFunction("return a ? 1 : b ? 2 : c ? 3 : items ? 4 : 5;");
    assert.deepEqual(clauses(fourDeep), ["depth"]);
  });

  it("starts each member of a class, and the module, at level zero", () => {
    const legal = `
      for (const name of ["a", "b"]) {
        if (name === "a") {
          console.log(name);
          console.log(name);
        }
        class Local {
          handler = () => {
            for (const item of [1]) {
              if (item) {
                console.log(item);
                console.log(item);
              }
              console.log(item);
            }
          };
          run(items) {
            for (const item of items) {
              if (item) {
                console.log(item);
                console.log(item);
              }
              console.log(item);
            }
          }
        }
        console.log(Local);
      }
    `;
    assert.deepEqual(clauses(legal), []);
  });

  it("rejects an else after a body that always leaves", () => {
    const broken = inFunction(`
      if (a) {
        return 1;
      } else if (b) {
        throw new Error("b");
      } else {
        c += 1;
      }
      for (const item of items) {
        if (item) continue;
        else c += item;
      }
      switch (c) {
        case 1:
          return 1;
        default:
          if (b) {
            process.exit(1);
          } else {
            c = 2;
          }
      }
      return c;
    `);
    assert.deepEqual(clauses(broken), ["else-after-jump", "else-after-jump", "else-after-jump", "else-after-jump"]);
  });

  it("accepts an else after a body that can reach its end", () => {
    const legal = inFunction(`
      if (a) {
        if (b) return 1;
        c += 1;
      } else {
        c += 2;
      }
      if (b) {
        switch (c) {
          case 1:
            break;
          default:
            return 2;
        }
      } else {
        c += 3;
      }
      if (c) {
        for (const item of items) {
          return item;
        }
      } else {
        c += 4;
      }
      return c;
    `);
    assert.deepEqual(clauses(legal), []);
  });

  it("treats a break to a label inside the body as a reachable end, and a break to an outer label as a jump", () => {
    const inside = inFunction("if (a) { done: { if (b) break done; return; } } else { use(); }");
    const outside = inFunction("done: { if (a) { if (b) break done; return; } else { use(); } }");
    const nested = inFunction("done: { if (a) { inner: { if (b) break done; return; } } else { use(); } }");
    assert.deepEqual(clauses(inside), []);
    assert.deepEqual(clauses(outside), ["else-after-jump"]);
    assert.deepEqual(clauses(nested), ["else-after-jump"]);
  });

  it("treats a conditional switch break as a reachable end and fallthrough into return as a jump", () => {
    const reachable = inFunction("if (a) { switch (b) { default: if (c) break; return c; } } else { use(); }");
    const leaves = inFunction("if (a) { switch (b) { case 1: use(); default: return c; } } else { use(); }");
    assert.deepEqual(clauses(reachable), []);
    assert.deepEqual(clauses(leaves), ["else-after-jump"]);
  });

  it("does not let optional braces, empty statements or parenthesized returns hide a tail wrapper", () => {
    assert.deepEqual(clauses(inFunction("for (const item of items) if (item) { use(); next(); }")), ["tail-wrapping-if"]);
    assert.deepEqual(clauses(inFunction("if (a) { use(); next(); } ; return (null);")), ["tail-wrapping-if"]);
    assert.deepEqual(clauses(inFunction("if (a) { use(); next(); } return void update();")), []);
  });

  it("counts an explicit Array prototype call and leaves a non-callback argument alone", () => {
    const third = atLevelTwo("Array.prototype.map.call(items, (x) => x);");
    assert.deepEqual(clauses(third), ["depth"]);
    const second = inFunction("items.map(convert, () => { for (const x of items) use(x); });");
    assert.deepEqual(clauses(second), []);
  });

  it("rejects a staircase if, and accepts joined conditions and an inner if with an else", () => {
    const broken = inFunction("if (a) {\n if (b) {\n c += 1;\n }\n}\nif (a) if (b) c += 2;\nreturn c;");
    assert.deepEqual(clauses(broken), ["staircase-if", "staircase-if"]);
    const legal = inFunction("if (a && b) {\n c += 1;\n}\nif (a) {\n if (b) {\n c += 2;\n } else {\n c += 3;\n }\n c += 4;\n}\nreturn c;");
    assert.deepEqual(clauses(legal), []);
  });

  it("rejects an if that wraps the tail of a callable, of a loop, and of a body before a literal return", () => {
    const callable = inFunction("a += 1;\nif (b) {\n c += 1;\n c += 2;\n}");
    const loop = inFunction("for (const item of items) {\n a += item;\n if (item > b) {\n c += 1;\n c += 2;\n }\n}\nreturn c;");
    const beforeReturn = inFunction("if (a) {\n for (const item of items) {\n c += item;\n }\n}\nreturn undefined;");
    const beforeBareReturn = inFunction("if (a) {\n b += 1;\n c += 1;\n}\nreturn;");
    const arrow = "export const subject = (a, b) => {\n if (a) {\n b.push(1);\n b.push(2);\n }\n return null;\n};\n";
    assert.deepEqual([callable, loop, beforeReturn, beforeBareReturn, arrow].map((text) => clauses(text)), [
      ["tail-wrapping-if"],
      ["tail-wrapping-if"],
      ["tail-wrapping-if"],
      ["tail-wrapping-if"],
      ["tail-wrapping-if"],
    ]);
  });

  it("finds the last executable if before a local declaration or a loop continue", () => {
    const local = inFunction("if (a) { use(); next(); } function use() {}");
    const loop = inFunction("for (const item of items) { if (item) { use(); next(); } continue; }");
    const other = inFunction("if (a) { use(); next(); } function use() {} log();");
    assert.deepEqual(clauses(local), ["tail-wrapping-if"]);
    assert.deepEqual(clauses(loop), ["tail-wrapping-if"]);
    assert.deepEqual(clauses(other), []);
  });

  it("accepts one conditional side effect at the tail, an if with an else, and an if before a computed return", () => {
    const legal = inFunction("a += 1;\nif (b) {\n c += 1;\n}");
    const withElse = inFunction("if (b) {\n c += 1;\n c += 2;\n} else {\n c += 3;\n}");
    const computed = inFunction("if (b) {\n c += 1;\n c += 2;\n}\nreturn a + c;");
    const inverted = inFunction("for (const item of items) {\n if (item <= b) continue;\n c += 1;\n c += 2;\n}\nreturn c;");
    const moduleTail = "const flag = process.argv.length > 2;\nif (flag) {\n console.log(1);\n console.log(2);\n}\n";
    assert.deepEqual([legal, withElse, computed, inverted, moduleTail].map((text) => clauses(text)), [[], [], [], [], []]);
  });

  it("applies to TypeScript and to JavaScript files alike", () => {
    const broken = "export function subject(items: number[]): number {\n let total = 0;\n for (const item of items) {\n if (item > 0) {\n total += 1;\n items.forEach((x) => { total += x; });\n }\n total += 2;\n }\n return total;\n}\n";
    assert.deepEqual(clauses(broken, "benchmarks/site/src/lib/fixture.ts"), ["depth"]);
    assert.deepEqual(
      checkSource(elsewhere, broken).map((finding) => [finding.id, finding.clause]),
      [["BFT005", "depth"]],
    );
  });
});

describe("BFT006 AbortSignalOwnership, by static type", () => {
  it("rejects add and remove on an abort signal, through an optional chain and an alias, and onabort", () => {
    const broken = `
      export function bad(signal: AbortSignal, controller: AbortController, maybe: AbortSignal | undefined, event: string) {
        const listener = (): void => undefined;
        signal.addEventListener("abort", listener, { once: true });
        signal.removeEventListener("abort", listener);
        controller.signal.addEventListener(event, listener);
        maybe?.addEventListener("abort", listener);
        const alias = signal;
        alias.addEventListener("abort", listener);
        signal.onabort = listener;
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT006", "BFT006", "BFT006", "BFT006", "BFT006", "BFT006"]);
  });

  it("rejects computed onabort assignments and constant listener-method aliases", () => {
    const broken = `
      export function bad(signal: AbortSignal) {
        const key = "onabort";
        signal[key] ??= () => undefined;
        signal["onabort"] = null;
        const add = "addEventListener";
        signal[add]("abort", () => undefined);
        signal.removeEventListener.apply(signal, ["abort", () => undefined]);
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT006", "BFT006", "BFT006", "BFT006"]);
  });

  it("rejects an abort listener on an untyped value", () => {
    const broken = `
      export function bad(request: any) {
        request.signal.addEventListener("abort", () => undefined);
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT006"]);
  });

  it("rejects an abort listener through a plain EventTarget and through the helpers of node:events", () => {
    const broken = `
      import { addAbortListener, on, once } from "node:events";
      import events from "node:events";
      export function bad(target: EventTarget, signal: AbortSignal) {
        target.addEventListener("abort", () => undefined);
        const listen = addAbortListener;
        listen(signal, () => undefined);
        events.addAbortListener(signal, () => undefined);
        return [once(signal, "abort"), on(signal, "abort"), events.once(target, "abort")];
      }
    `;
    assert.deepEqual(typedIds(broken), Array(6).fill("BFT006"));
    const legal = `
      import { once, type EventEmitter } from "node:events";
      export function good(emitter: EventEmitter, target: EventTarget, signal: AbortSignal) {
        emitter.once("abort", () => undefined);
        target.removeEventListener("message", () => undefined);
        return [once(emitter, "abort"), once(emitter, "drain", { signal }), once(target, "message")];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("accepts the listeners inside bindAbort and linkAbortController of wire.ts, and listeners of other targets", () => {
    const owner = `
      export function bindAbort(signal: AbortSignal, onAbort: () => void) {
        signal.addEventListener("abort", onAbort, { once: true });
        return () => signal.removeEventListener("abort", onAbort);
      }
      export function linkAbortController(parent: AbortSignal) {
        const child = new AbortController();
        parent.addEventListener("abort", () => child.abort(parent.reason));
        return child;
      }
    `;
    assert.deepEqual(typedIds(owner, wire), []);
    assert.deepEqual(typedIds(owner), ["BFT006", "BFT006", "BFT006"]);
    const legal = `
      export function good(target: EventTarget, signal: AbortSignal) {
        target.addEventListener("message", () => undefined);
        signal.throwIfAborted();
        return signal.aborted;
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });
});

describe("BFT007 CanonicalTransportAndExpiryKeys", () => {
  it("rejects a hand-built transport header bag and a verifyTransport call with it", () => {
    const broken = `
      import { transportHeaders, verifyTransport, type TransportKeys } from "./wire.js";
      export function bad(keys: TransportKeys, request: Request, body: Uint8Array) {
        const bag: Record<string, string> = {};
        for (const name of Object.values(transportHeaders)) {
          bag[name] = request.headers.get(name) ?? "";
        }
        return verifyTransport(keys, bag, request.method, "/", body);
      }
      export function alsoBad() {
        const names = transportHeaders;
        const found: string[] = [];
        for (const key in names) {
          found.push(key);
        }
        return [found, Object.keys(names), Object.entries(names)];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT007", "BFT007", "BFT007", "BFT007", "BFT007"]);
  });

  it("accepts verifyTransport with HTTP/2 headers, verifyFetchTransport, and the bag inside wire.ts", () => {
    const legal = `
      import type { IncomingHttpHeaders } from "node:http2";
      import { transportHeaders, verifyFetchTransport, verifyTransport, type TransportKeys } from "./wire.js";
      export function good(keys: TransportKeys, headers: IncomingHttpHeaders, request: Request, body: Uint8Array) {
        const tenant = request.headers.get(transportHeaders.tenant);
        return [tenant, verifyTransport(keys, headers, "POST", "/", body), verifyFetchTransport(keys, request.headers, "POST", "/", body)];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
    const owner = `
      export const transportHeaders = { tenant: "x-bifrost-tenant" } as const;
      export function verifyTransport(headers: Readonly<Record<string, string>>): boolean {
        return Object.keys(headers).length > 0;
      }
      export function verifyFetchTransport(headers: Headers): boolean {
        const bag: Record<string, string> = {};
        for (const name of Object.values(transportHeaders)) {
          bag[name] = headers.get(name) ?? "";
        }
        return verifyTransport(bag);
      }
    `;
    assert.deepEqual(typedIds(owner, wire), []);
  });

  it("finds aliases of the verifier and Object methods, asserted header bags, and parenthesized offsets", () => {
    const broken = `
      import type { IncomingHttpHeaders } from "node:http2";
      import { transportHeaders, verifyTransport, type TransportKeys } from "./wire.js";
      export function bad(keys: TransportKeys, body: Uint8Array, key: string) {
        const verify = verifyTransport;
        const entries = Object.entries;
        const bag: Record<string, string> = {};
        verify(keys, bag as IncomingHttpHeaders, "POST", "/", body);
        return [entries(transportHeaders), key.slice((7), 23)];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT007", "BFT007", "BFT007"]);
  });

  it("rejects a string slice that starts at a literal offset of two or more", () => {
    const broken = `
      export function bad(expiry: string, pending: string, untyped: any) {
        const first = Number(expiry.slice(7, 23));
        const digits = expiry.substring(8, 24);
        const key = pending.slice(8);
        return [first, digits, key, untyped.slice(7, 23)];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT007", "BFT007", "BFT007", "BFT007"]);
  });

  it("checks string constraints and branded expiry keys without treating generic arrays as strings", () => {
    const source = `
      type IndexKey = string & { readonly __expiry: true };
      export function parse<T extends string, U extends string[]>(key: T, index: IndexKey, rows: U) {
        const generic = Number(key.slice(8, 24));
        const branded = Number(index.slice(8, 24));
        return [generic, branded, rows.slice(8, 24)];
      }
    `;
    assert.deepEqual(typedIds(source), ["BFT007", "BFT007"]);
  });

  it("rejects a fixed-width field that two literals cut from the end of a string", () => {
    const broken = `
      export function bad(key: string, untyped: any) {
        const start = -20;
        const stamp = Number(key.slice(-20, -4));
        return [stamp, key.slice(start, -4), key.substr(-20, 16), untyped.slice(-20, -4)];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT007", "BFT007", "BFT007", "BFT007"]);
    const legal = `
      export function good(token: string, width: number, rows: string[]) {
        return [token.slice(-4), token.slice(-width, -1), rows.slice(-20, -4), token.slice(0, -4)];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("rejects a header bag that declares IncomingHttpHeaders and is an object literal", () => {
    const broken = `
      import type { IncomingHttpHeaders } from "node:http2";
      import { transportHeaders, verifyTransport, type TransportKeys } from "./wire.js";
      export function bad(keys: TransportKeys, request: Request, body: Uint8Array) {
        const bag: IncomingHttpHeaders = {};
        for (const name of [transportHeaders.tenant, transportHeaders.signature]) {
          bag[name] = request.headers.get(name) ?? "";
        }
        const alias = bag;
        return [verifyTransport(keys, alias, "POST", "/", body), verifyTransport(keys, {} as IncomingHttpHeaders, "POST", "/", body)];
      }
    `;
    assert.deepEqual(typedIds(broken), ["BFT007", "BFT007"]);
    const legal = `
      import type { IncomingHttpHeaders } from "node:http2";
      import { verifyTransport, type TransportKeys } from "./wire.js";
      export function good(keys: TransportKeys, request: { headers: IncomingHttpHeaders }, body: Uint8Array) {
        const headers: IncomingHttpHeaders = request.headers;
        const { headers: taken } = request;
        return [verifyTransport(keys, headers, "POST", "/", body), verifyTransport(keys, taken, "POST", "/", body)];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("accepts a slice by a named length, a slice from 0 or 1, an array slice, and ExpiryIndexKey of controller.ts", () => {
    const legal = `
      const prefix = "expires/";
      export function good(key: string, token: string, args: string[], untyped: any) {
        return [key.slice(prefix.length), token.slice(1), token.slice(0, 8), token.slice(-4), args.slice(2), untyped.slice(2)];
      }
    `;
    assert.deepEqual(typedIds(legal), []);
    const owner = `
      export const ExpiryIndexKey = {
        parseTimestamp(indexKey: string): number {
          return Number(indexKey.slice(8, 24));
        },
      } as const;
    `;
    assert.deepEqual(typedIds(owner, controller), []);
    assert.deepEqual(typedIds(owner), ["BFT007"]);
  });
});

describe("BFT008 UniversalLifecycleAndRetryCeremonyRule", () => {
  it("rejects a try/finally and a finally on a promise", () => {
    const broken = `
      export async function bad(open: () => { close(): void }, work: Promise<void>) {
        const resource = open();
        try {
          await work;
        } finally {
          resource.close();
        }
        return work.finally(() => resource.close());
      }
    `;
    const findings = checkSource(elsewhere, broken);
    assert.deepEqual(
      findings.map((finding) => [finding.id, finding.clause]),
      [
        ["BFT008", "teardown"],
        ["BFT008", "teardown"],
      ],
    );
  });

  it("rejects a loop whose try/catch or promise catch lets it go on", () => {
    const broken = `
      export async function bad(call: () => Promise<number>, limit: number, sleep: (ms: number) => Promise<void>) {
        for (let attempt = 0; attempt < limit; attempt += 1) {
          try {
            return await call();
          } catch {
            await sleep(100);
          }
        }
        while (limit > 0) {
          try {
            return await call();
          } catch (error) {
            if (limit === 1) throw error;
            continue;
          }
        }
        do {
          const value = await call().catch(() => undefined);
          if (value !== undefined) return value;
        } while (limit > 0);
        return 0;
      }
    `;
    const findings = checkSource(elsewhere, broken);
    assert.deepEqual(
      findings.map((finding) => [finding.id, finding.clause]),
      [
        ["BFT008", "retry"],
        ["BFT008", "retry"],
        ["BFT008", "retry"],
      ],
    );
  });

  it("accepts a try/catch outside a loop, a catch that always leaves the loop, and one try per item", () => {
    const legal = `
      export async function good(call: () => Promise<number>, items: number[], limit: number) {
        try {
          await call();
        } catch {
          return -1;
        }
        for (let index = 0; index < limit; index += 1) {
          try {
            await call();
          } catch (error) {
            throw new Error("failed", { cause: error });
          }
        }
        let failures = 0;
        for (const item of items) {
          try {
            await call();
          } catch {
            failures += item;
          }
        }
        return call().catch(() => failures);
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("rejects conditional retry and restricts settlement ownership to a promise finally", () => {
    const broken = `
      export function releaseWhenSettled(work: Promise<void>, release: () => void, again: boolean) {
        while (again) {
          try { release(); } catch { if (again) continue; return; }
        }
        try { return work.finally(release); } finally { release(); }
      }
    `;
    const findings = checkSource("contracts/sdk/src/lifecycle.ts", broken);
    assert.deepEqual(findings.map((finding) => [finding.id, finding.clause]), [
      ["BFT008", "retry"],
      ["BFT008", "teardown"],
    ]);
  });

  it("distinguishes a labeled retry from a labeled exit before the final throw", () => {
    const loop = (jump) => `
      export function run(again: boolean, work: () => void) {
        attempt: while (again) {
          try { return work(); }
          catch (error) { if (error instanceof RangeError) ${jump} attempt; throw error; }
        }
      }
    `;
    assert.deepEqual(typedIds(loop("continue")), ["BFT008"]);
    assert.deepEqual(typedIds(loop("break")), []);
  });

  it("rejects a labeled break that stays inside the loop", () => {
    const inside = (handler) => `
      export function run(again: boolean, work: () => void) {
        while (again) {
          attempt: {
            try { work(); } catch (error) { ${handler} }
          }
        }
      }
    `;
    assert.deepEqual(typedIds(inside("break attempt;")), ["BFT008"]);
    assert.deepEqual(typedIds(inside("if (error instanceof RangeError) break attempt; throw error;")), ["BFT008"]);
    assert.deepEqual(typedIds(inside("done: { if (again) break done; throw error; }")), ["BFT008"]);
    assert.deepEqual(typedIds(inside("throw error;")), []);
  });

  it("accepts teardown inside the canonical scope helpers, and rejects their names in another file", () => {
    const helpers = `
      export function bindAbort(run: () => void, stop: () => void) {
        try {
          run();
        } finally {
          stop();
        }
      }
      export class BoundedUtf8StreamReader {
        static async readFetch(reader: { read(): Promise<void>; releaseLock(): void }) {
          try {
            await reader.read();
          } finally {
            reader.releaseLock();
          }
        }
      }
    `;
    assert.deepEqual(typedIds(helpers, wire), []);
    assert.deepEqual(typedIds(helpers), ["BFT008", "BFT008"]);
    const attempt = `
      export class AttemptController {
        async runFenced(operation: () => Promise<void>, settled: Promise<void>) {
          await operation();
          return settled.finally(() => undefined);
        }
      }
    `;
    assert.deepEqual(typedIds(attempt, handler), []);
    assert.deepEqual(typedIds(attempt), ["BFT008"]);
  });
});

describe("BFT009 CleanBreakRule", () => {
  it("rejects @deprecated JSDoc tags in scripts and typed sources while allowing strings", () => {
    const broken = [
      "/**",
      " * @deprecated Use startWorkflow instead.",
      " */",
      "export function oldStart() {",
      "  return 1;",
      "}",
    ].join("\n");
    assert.deepEqual(
      checkScript("scripts/fixture.mjs", broken).map((finding) => [finding.id, finding.line, finding.clause]),
      [["BFT009", 2, "deprecated"]],
    );
    const legal = 'export const note = "@deprecated is forbidden in comments";\n';
    assert.deepEqual(checkScript("scripts/fixture.mjs", legal), []);
  });

  it("rejects Legacy, Backcompat, and Deprecated declarations and coexisting V1/V2 siblings", () => {
    const broken = `
      export interface LegacyWorkStatus {
        readonly state: string;
      }
      export function applyBackcompatMode() {
        return true;
      }
      export interface JobAttemptHistoryV1 {
        readonly count: number;
      }
      export interface JobAttemptHistoryV2 {
        readonly count: number;
        readonly finished: number;
      }
      export interface ReceiptV1 {
        readonly id: string;
      }
    `;
    const findings = checkSource(elsewhere, broken);
    assert.deepEqual(
      findings.map((finding) => [finding.id, finding.clause]),
      [
        ["BFT009", "legacy-name"],
        ["BFT009", "legacy-name"],
        ["BFT009", "multi-version"],
        ["BFT009", "multi-version"],
      ],
    );
  });
});

describe("the tool", () => {
  it("keeps receiver types for destructured methods, including renamed bindings and explicit receivers", () => {
    const source = `
      import type { Readable } from "node:stream";
      import type { WorkerJob, AttemptContext } from "./handler.js";
      import { transportHeaders } from "./wire.js";
      export function act(job: WorkerJob, context: AttemptContext, stream: Readable, signal: AbortSignal) {
        const { concat } = Buffer;
        const append = concat;
        append([]);
        const { run: execute } = job;
        execute({}, context);
        const { iterator } = stream;
        iterator.call(stream, { destroyOnReturn: false });
        const { ["addEventListener"]: on } = signal;
        on.call(signal, "abort", () => undefined);
        const { values } = Object;
        return values(transportHeaders);
      }
      export function run({ run }: WorkerJob, context: AttemptContext) {
        return run({}, context);
      }
    `;
    assert.deepEqual(typedIds(source), ["BFT001", "BFT002", "BFT004", "BFT006", "BFT007", "BFT002"]);
    const legal = `
      export function other({ run }: { run(): void }, items: string[], target: EventTarget) {
        run();
        const { addEventListener: on } = target;
        on.call(target, "message", () => undefined);
        const { concat } = items;
        return concat.call(items, "value");
      }
    `;
    assert.deepEqual(typedIds(legal), []);
  });

  it("checks several sources in one program and orders the findings by file and position", () => {
    const findings = checkSources({
      "contracts/sdk/src/second.ts": "export function b(signal: AbortSignal) {\n  signal.onabort = null;\n}\n",
      "contracts/sdk/src/first.ts": "export function a(parts: Buffer[]) {\n  return Buffer.concat(parts);\n}\n",
    });
    assert.deepEqual(
      findings.map((finding) => [finding.file, finding.line, finding.column, finding.id]),
      [
        ["contracts/sdk/src/first.ts", 2, 10, "BFT001"],
        ["contracts/sdk/src/second.ts", 2, 3, "BFT006"],
      ],
    );
  });
});
