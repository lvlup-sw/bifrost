#!/usr/bin/env python3
"""Publish a PostgreSQL archive file atomically to an independently mounted POSIX store."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile


WAL_NAME = re.compile(r"(?:[A-F0-9]{24}(?:\.[A-F0-9]{8}\.backup|\.partial)?|[A-F0-9]{8}\.history)\Z")


def wal_name(value):
    if not WAL_NAME.fullmatch(value):
        raise ValueError("Invalid PostgreSQL archive file name")
    return value


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").digest()


def fsync_directory(path):
    descriptor = os.open(path, os.O_RDONLY | os.O_DIRECTORY)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


def publish(store, name, source):
    target = store / wal_name(name)
    expected = digest(source)
    with tempfile.NamedTemporaryFile(dir=store, prefix=".archive-", delete=False) as temporary:
        staged = Path(temporary.name)
        try:
            with source.open("rb") as original:
                shutil.copyfileobj(original, temporary)
            temporary.flush()
            os.fsync(temporary.fileno())
            if digest(staged) != expected:
                raise ValueError("Archive source changed during transfer")
            try:
                os.link(staged, target)
            except FileExistsError:
                if target.is_symlink() or digest(target) != expected:
                    raise ValueError("Archive already contains different bytes at this name") from None
            fsync_directory(store)
        finally:
            staged.unlink()


def restore(store, name, target):
    archived = store / wal_name(name)
    if not archived.is_file() or archived.is_symlink():
        raise ValueError("Requested PostgreSQL archive file is absent")
    with archived.open("rb") as source, target.open("wb") as output:
        shutil.copyfileobj(source, output)
        output.flush()
        os.fsync(output.fileno())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("operation", choices=("publish", "restore"))
    parser.add_argument("store", type=Path)
    parser.add_argument("name")
    parser.add_argument("path", type=Path)
    args = parser.parse_args()
    try:
        (publish if args.operation == "publish" else restore)(args.store, args.name, args.path)
    except ValueError as error:
        print(str(error), file=sys.stderr)
        return 1
    except OSError:
        print("PostgreSQL archive transfer failed", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
