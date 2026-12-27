import assert from "node:assert/strict";
import { describe, it } from "node:test";
import { checkSource } from "./bifrost-ts-rules.mjs";

describe("bifrost-ts-rules (BFT001–BFT004)", () => {
  it("BFT001 rejects raw stream.on('data'), Buffer.concat, and chunk.toString('utf8') outside BoundedUtf8StreamReader", () => {
    const broken = `
      export function bad(stream: any, chunk: Buffer, parts: Buffer[]) {
        stream.on("data", (c: Buffer) => parts.push(c));
        const text = chunk.toString("utf8");
        return Buffer.concat(parts).toString() + text;
      }
    `;
    const ids = checkSource("contracts/sdk/src/broken.ts", broken).map(f => f.id);
    assert.deepEqual(ids, ["BFT001", "BFT001", "BFT001"]);

    const valid = `
      export class BoundedUtf8StreamReader {
        read(stream: any, chunk: Buffer, parts: Buffer[]) {
          stream.on("data", (c: Buffer) => parts.push(c));
          const text = chunk.toString("utf8");
          return Buffer.concat(parts).toString() + text;
        }
      }
    `;
    assert.deepEqual(checkSource("contracts/sdk/src/valid.ts", valid), []);
  });

  it("BFT002 rejects job.run and worker callbacks outside AttemptController.runFenced", () => {
    const broken = `
      export async function bad(job: any, callbacks: any) {
        await job.run({});
        await callbacks.recordEffect("k", {});
      }
    `;
    const ids = checkSource("contracts/sdk/src/broken.ts", broken).map(f => f.id);
    assert.deepEqual(ids, ["BFT002", "BFT002"]);

    const valid = `
      export async function good(attempt: any, job: any, callbacks: any) {
        await attempt.runFenced(async () => {
          await job.run({});
          await callbacks.recordEffect("k", {});
        });
      }
    `;
    assert.deepEqual(checkSource("contracts/sdk/src/valid.ts", valid), []);
  });

  it("BFT003 rejects ClientHttp2Session.on without AbortSignal or disposable listener helper", () => {
    const broken = `
      export function bad(session: any) {
        session.on("close", () => {});
      }
    `;
    assert.deepEqual(
      checkSource("contracts/sdk/src/broken.ts", broken).map(f => f.id),
      ["BFT003"],
    );

    const valid = `
      export function good(session: any, signal: AbortSignal) {
        session.on("close", () => {}, { signal });
      }
      export function bindSessionListener(session: any, fn: () => void) {
        session.on("close", fn);
      }
    `;
    assert.deepEqual(checkSource("contracts/sdk/src/valid.ts", valid), []);
  });

  it("BFT004 rejects raw for-await over stream and raw stream.respond/end/close outside Http2Responder", () => {
    const broken = `
      export async function bad(serverStream: any) {
        for await (const chunk of serverStream) {
          void chunk;
        }
        serverStream.respond({ ":status": 200 });
        serverStream.end();
      }
    `;
    assert.deepEqual(
      checkSource("contracts/sdk/src/broken.ts", broken).map(f => f.id),
      ["BFT004", "BFT004", "BFT004"],
    );

    const valid = `
      export class Http2Responder {
        async write(serverStream: any) {
          serverStream.respond({ ":status": 200 });
          serverStream.end();
        }
      }
      export class BoundedUtf8StreamReader {
        async read(serverStream: any) {
          for await (const chunk of serverStream.iterator({ destroyOnReturn: false })) {
            void chunk;
          }
        }
      }
    `;
    assert.deepEqual(checkSource("contracts/sdk/src/valid.ts", valid), []);
  });
});
