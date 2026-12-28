#!/usr/bin/env python3
"""Heuristic inventory: per .cs file, LOC, arrow-shape suspects and raw plumbing counts."""
import os, re, subprocess, sys, json
ROOT = sys.argv[1]
files = subprocess.run(["git", "ls-files", "*.cs"], cwd=ROOT, capture_output=True, text=True).stdout.split()
CTRL = re.compile(r"^(\s*)(if|for|foreach|while|switch|try|lock|do|else|using\s*\(|await foreach|catch|finally)\b")
PLUMB = {
 "addWithValue": re.compile(r"\.AddWithValue\("),
 "isDbNull": re.compile(r"IsDBNull"),
 "rawOpen": re.compile(r"OpenConnectionAsync|\.OpenConnection\(|CreateConnection\(|new NpgsqlConnection"),
 "arrayPool": re.compile(r"ArrayPool<[^>]+>\.Shared\.(Rent|Return)"),
 "linkedCts": re.compile(r"CreateLinkedTokenSource|\.CancelAfter\(|new CancellationTokenSource\([^)]"),
 "semaphore": re.compile(r"new SemaphoreSlim"),
 "jsonWriter": re.compile(r"new Utf8JsonWriter|\[ThreadStatic\]"),
 "rootClone": re.compile(r"RootElement\.Clone\(\)"),
 "tzc": re.compile(r"TrailingZeroCount"),
 "sha": re.compile(r"SHA256\.(HashData|Create)"),
 "tryFinally": re.compile(r"^\s*finally\b"),
 "npgsqlArray": re.compile(r"NpgsqlDbType\.Array"),
 "dsBuilder": re.compile(r"NpgsqlDataSourceBuilder|NpgsqlDataSource\.Create"),
 "commit": re.compile(r"\.CommitAsync\(|\.Commit\(\)"),
 "locations0": re.compile(r"Locations\[0\]|ConstructorArguments\[\d\]"),
}
out = []
for f in files:
    if "/Generated/" in f or f.endswith(".g.cs") or "/bin/" in f or "/obj/" in f:
        continue
    try:
        text = open(os.path.join(ROOT, f), encoding="utf-8", errors="replace").read()
    except OSError:
        continue
    lines = text.split("\n")
    # member indentation: file-scoped namespace -> members at 4; block namespace -> 8. Estimate from first method-like line.
    base = 4
    if re.search(r"^namespace [\w.]+\s*$", text, re.M) or re.search(r"^namespace [\w.]+\s*\{", text, re.M):
        base = 8
    deep = 0; elsejump = 0; maxd = 0
    prev_jump_indent = None
    for i, l in enumerate(lines):
        m = CTRL.match(l)
        if m:
            ind = len(m.group(1).replace("\t", "    "))
            d = (ind - base - 4) // 4 + 1  # depth of this statement's block (1 = top-level in method)
            if d > maxd: maxd = d
            if d >= 3 and m.group(2) not in ("else", "catch", "finally"):
                deep += 1
            if m.group(2) == "else":
                # look back for jump just before closing brace
                j = i - 1
                while j > 0 and lines[j].strip() in ("}", ""): j -= 1
                if re.match(r"\s*(return\b|throw\b|continue;|break;)", lines[j]): elsejump += 1
    rec = {"file": f, "loc": len(lines), "deep": deep, "maxDepth": maxd, "elseAfterJump": elsejump}
    tot = 0
    for k, rx in PLUMB.items():
        c = sum(1 for l in lines if rx.search(l))
        rec[k] = c; tot += c
    rec["plumb"] = tot
    out.append(rec)
json.dump(out, open(sys.argv[2], "w"))
