#!/usr/bin/env python3
"""Move public API from PublicAPI.Unshipped.txt to PublicAPI.Shipped.txt.

A product tag must point at a commit whose every PublicAPI.Unshipped.txt holds no entry
(scripts/check-public-api-rolled.sh). eng/release/release.sh runs ``--all`` in the PR that
declares the tag, so the tagged commit already lists its whole surface in Shipped:

  * an added line moves to Shipped;
  * a ``*REMOVED*X`` line removes X from Shipped and is dropped.

With TAG instead of ``--all``, only the lines that TAG's Shipped or Unshipped lists move. This
repairs a tag that was cut before its baselines rolled; a line added after TAG stays in Unshipped.

Usage: scripts/ship-public-api.py --all
       scripts/ship-public-api.py [TAG]   (TAG defaults to the newest v* tag reachable from HEAD)
"""

import subprocess
import sys
from pathlib import Path

HEADER = "#nullable enable"
ROOT = Path(subprocess.run(["git", "rev-parse", "--show-toplevel"], capture_output=True, text=True, check=True).stdout.strip())
REMOVED = "*REMOVED*"


def git(*args: str, check: bool = True) -> subprocess.CompletedProcess:
    return subprocess.run(["git", *args], capture_output=True, text=True, check=check)


def lines(text: str) -> list[str]:
    return [line for line in text.splitlines() if line.strip() and line.strip() != HEADER]


def at_tag(tag: str, path: Path) -> set[str]:
    shown = git("show", f"{tag}:{path.relative_to(ROOT).as_posix()}", check=False)
    return set(lines(shown.stdout)) if shown.returncode == 0 else set()


def write(path: Path, entries: list[str]) -> None:
    path.write_text("\n".join([HEADER, *entries]) + "\n", encoding="utf-8")


def ship(directory: Path, tag: str | None) -> int:
    shipped_path, unshipped_path = directory / "PublicAPI.Shipped.txt", directory / "PublicAPI.Unshipped.txt"
    shipped = lines(shipped_path.read_text(encoding="utf-8"))
    unshipped = lines(unshipped_path.read_text(encoding="utf-8"))
    if tag is None:
        moved = list(unshipped)
    else:
        released = at_tag(tag, shipped_path) | at_tag(tag, unshipped_path)
        moved = [line for line in unshipped if line in released]
    if not moved:
        return 0
    removed = {line[len(REMOVED):] for line in moved if line.startswith(REMOVED)}
    added = [line for line in moved if not line.startswith(REMOVED)]
    kept = [line for line in shipped if line not in removed]
    write(shipped_path, kept + sorted((line for line in set(added) if line not in kept), key=str.casefold))
    write(unshipped_path, [line for line in unshipped if line not in moved])
    return len(moved)


def main() -> int:
    root = ROOT
    if len(sys.argv) > 2:
        print(__doc__.rsplit("Usage:", 1)[1].strip(), file=sys.stderr)
        return 2
    tag: str | None
    if sys.argv[1:] == ["--all"]:
        tag = None
    else:
        tag = sys.argv[1] if len(sys.argv) > 1 else git("-C", str(root), "describe", "--tags", "--abbrev=0", "--match", "v*").stdout.strip()
        if git("rev-parse", "--verify", "--quiet", f"refs/tags/{tag}", check=False).returncode != 0:
            print(f"error: no tag {tag}", file=sys.stderr)
            return 2
    total = 0
    for unshipped in sorted(root.glob("src/*/PublicAPI/*/PublicAPI.Unshipped.txt")):
        directory = unshipped.parent
        if not (directory / "PublicAPI.Shipped.txt").exists():
            print(f"error: {directory.relative_to(root)} has no PublicAPI.Shipped.txt", file=sys.stderr)
            return 1
        count = ship(directory, tag)
        if count:
            print(f"{directory.relative_to(root)}: shipped {count} line(s)")
            total += count
    print(f"Shipped {total} line(s)" + (" for the release commit." if tag is None else f" released in {tag}."))
    return 0


if __name__ == "__main__":
    sys.exit(main())
