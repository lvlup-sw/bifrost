#!/usr/bin/env python3
"""Move the public API a release shipped from PublicAPI.Unshipped.txt to PublicAPI.Shipped.txt.

scripts/check-unshipped-against-tag.sh fails while an Unshipped line was already in the newest v* tag's
baselines. Run this after a release, with that tag, to satisfy it:

  * a line in Unshipped that the tag's Shipped or Unshipped lists moves to Shipped;
  * a ``*REMOVED*X`` line the tag's Unshipped lists removes X from Shipped and is dropped;
  * a line added after the tag stays in Unshipped.

Usage: scripts/ship-public-api.py [TAG]   (TAG defaults to the newest v* tag reachable from HEAD)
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


def ship(directory: Path, tag: str) -> int:
    shipped_path, unshipped_path = directory / "PublicAPI.Shipped.txt", directory / "PublicAPI.Unshipped.txt"
    shipped = lines(shipped_path.read_text(encoding="utf-8"))
    unshipped = lines(unshipped_path.read_text(encoding="utf-8"))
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
    print(f"Shipped {total} line(s) released in {tag}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
