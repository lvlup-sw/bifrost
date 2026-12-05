// Exercise the same stdio LSP formatting request an editor sends on save.
import assert from "node:assert/strict";
import fs from "node:fs";
import path from "node:path";
import { spawn } from "node:child_process";
import { pathToFileURL } from "node:url";

export async function editorFormat(repo, file) {
  const uri = pathToFileURL(path.join(repo, file)).href;
  const rootUri = pathToFileURL(repo).href;
  const input = fs.readFileSync(path.join(repo, file), "utf8");
  const child = spawn(process.execPath, [path.join(repo, "node_modules/oxfmt/bin/oxfmt"), "--lsp"], { cwd: repo });
  const pending = new Map();
  let index = 0;
  let buffer = Buffer.alloc(0);
  let stderr = "";
  child.stderr.on("data", chunk => { stderr += chunk; });
  function send(body) {
    const data = Buffer.from(JSON.stringify({ jsonrpc: "2.0", ...body }));
    child.stdin.write(`Content-Length: ${data.length}\r\n\r\n`);
    child.stdin.write(data);
  }
  function request(method, params) {
    const id = ++index;
    return new Promise((resolve, reject) => {
      pending.set(id, { resolve, reject });
      send({ method, params, id });
    });
  }
  child.stdout.on("data", chunk => {
    buffer = Buffer.concat([buffer, chunk]);
    while (true) {
      const header = buffer.indexOf("\r\n\r\n");
      if (header < 0) break;
      const size = Number(/Content-Length:\s*(\d+)/i.exec(buffer.subarray(0, header).toString())[1]);
      const end = header + 4 + size;
      if (buffer.length < end) break;
      const msg = JSON.parse(buffer.subarray(header + 4, end));
      buffer = buffer.subarray(end);
      const waiter = pending.get(msg.id);
      if (msg.method && msg.id !== undefined) {
        send({ id: msg.id, result: msg.method === "workspace/configuration" ? msg.params.items.map(() => ({})) : null });
      } else if (waiter) {
        pending.delete(msg.id);
        if (msg.error) waiter.reject(new Error(msg.error.message));
        else waiter.resolve(msg.result);
      }
    }
  });
  const timer = setTimeout(() => child.kill("SIGKILL"), 10000);
  child.on("exit", (code, signal) => {
    for (const { reject } of pending.values()) reject(new Error(`Oxfmt LSP exited ${signal || code}: ${stderr}`));
  });
  try {
    await request("initialize", { processId: process.pid, rootUri, capabilities: {},
      workspaceFolders: [{ uri: rootUri, name: "fixture" }] });
    send({ method: "initialized", params: {} });
    send({ method: "textDocument/didOpen", params: { textDocument: { uri, languageId: "typescript", version: 1, text: input } } });
    const edits = await request("textDocument/formatting", { textDocument: { uri }, options: { insertSpaces: true, tabSize: 4 } });
    assert.ok(Array.isArray(edits), "Expected Oxfmt document formatting edits");
    const offsets = [0];
    for (let i = 0; i < input.length; i++) if (input[i] === "\n") offsets.push(i + 1);
    const offset = pos => (offsets[pos.line] ?? input.length) + pos.character;
    let output = input;
    for (const edit of edits.sort((a, b) => offset(b.range.start) - offset(a.range.start))) {
      output = output.slice(0, offset(edit.range.start)) + edit.newText + output.slice(offset(edit.range.end));
    }
    return output;
  } finally {
    clearTimeout(timer);
    child.stdin.end();
    child.kill();
  }
}
