"""Reference payload generator of CONTRACT.md section 7. Writes payloads.json, which every driver checks against."""
import hashlib
import json
from pathlib import Path

MASK = (1 << 64) - 1
GOLDEN = 0x9E3779B97F4A7C15
ALPHABET = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_"
FIXED = '"status":"open",'


class SplitMix64:
    def __init__(self, seed, index):
        self.state = (seed ^ (index * GOLDEN)) & MASK

    def next(self):
        self.state = (self.state + GOLDEN) & MASK
        z = self.state
        z = ((z ^ (z >> 30)) * 0xBF58476D1CE4E5B9) & MASK
        z = ((z ^ (z >> 27)) * 0x94D049BB133111EB) & MASK
        return z ^ (z >> 31)


def payload(kind, seed, index, size):
    """`random`: every character is drawn. `json`: characters are drawn only in blocks 0, 4, 8, ... of 16 characters."""
    source = SplitMix64(seed, index)
    return "".join(
        ALPHABET[source.next() & 63] if kind == "random" or (at // 16) % 4 == 0 else FIXED[at % 16]
        for at in range(size)
    )


def checksum(text):
    return hashlib.sha256(text.encode()).hexdigest()[:16]


def vectors():
    rows = []
    for kind in ("json", "random"):
        for index in (0, 1, 9999):
            for size in (64, 100, 4096, 32768):
                text = payload(kind, 657, index, size)
                rows.append({"kind": kind, "seed": 657, "index": index, "size": size, "head": text[:80], "checksum": checksum(text)})
    return rows


if __name__ == "__main__":
    Path(__file__).with_name("payloads.json").write_text(json.dumps(vectors(), indent=1) + "\n", encoding="utf-8")
