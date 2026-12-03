#!/usr/bin/env python3
"""Verify the exact encrypted object versions referenced by a restored inventory."""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import secrets
import stat
import sys

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM


IDENTIFIER = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._:-]{0,127}\Z")
DIGEST = re.compile(r"[0-9a-f]{64}\Z")
REFERENCE_FIELDS = {"object_id", "version", "key_id", "length", "sha256"}
MAX_FIXTURE_SIZE = 16 * 1024 * 1024


def metadata(object_id, version, key_id, payload):
    return dict(object_id=object_id, version=version, key_id=key_id,
                length=len(payload), sha256=hashlib.sha256(payload).hexdigest())


def validate(reference):
    if not isinstance(reference, dict) or reference.keys() != REFERENCE_FIELDS:
        raise ValueError("unexpected reference shape")
    for key in ("object_id", "version", "key_id"):
        value = reference[key]
        if not isinstance(value, str) or not IDENTIFIER.fullmatch(value):
            raise ValueError(f"invalid {key}")
    length = reference["length"]
    if type(length) is not int or not 0 <= length <= MAX_FIXTURE_SIZE:
        raise ValueError("length outside verified fixture bounds")
    digest = reference["sha256"]
    if not isinstance(digest, str) or not DIGEST.fullmatch(digest):
        raise ValueError("invalid SHA-256")


def paths(reference, objects, keys):
    identity = [reference[key] for key in ("object_id", "version", "key_id")]
    associated = json.dumps(identity, separators=(",", ":")).encode()
    object_name = hashlib.sha256(associated).hexdigest()
    return objects / object_name, keys / reference["key_id"], associated


def regular_bytes(path, maximum):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb") as stream:
        if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
            raise ValueError("expected regular file")
        value = stream.read(maximum + 1)
    if len(value) > maximum:
        raise ValueError("file exceeds verified bound")
    return value


def seal(reference, payload, objects, keys):
    validate(reference)
    target, key_path, associated = paths(reference, objects, keys)
    key = regular_bytes(key_path, 32)
    if len(key) != 32:
        raise ValueError("expected AES-256 key")
    nonce = secrets.token_bytes(12)
    ciphertext = nonce + AESGCM(key).encrypt(nonce, payload, associated)
    with os.fdopen(os.open(target, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(ciphertext)
        stream.flush()
        os.fsync(stream.fileno())
    return target


def verify(inventory, objects, keys):
    if not isinstance(inventory, list) or not inventory:
        raise ValueError("expected a nonempty restored reference inventory")
    verified = 0
    failures = []
    for index, reference in enumerate(inventory):
        try:
            validate(reference)
            target, key_path, associated = paths(reference, objects, keys)
            key = regular_bytes(key_path, 32)
            if len(key) != 32:
                raise ValueError("expected AES-256 key")
            ciphertext = regular_bytes(target, MAX_FIXTURE_SIZE + 28)
            if len(ciphertext) < 28:
                raise ValueError("truncated encrypted object")
            plaintext = AESGCM(key).decrypt(ciphertext[:12], ciphertext[12:], associated)
            if len(plaintext) != reference["length"]:
                raise ValueError("object length differs from restored reference")
            if hashlib.sha256(plaintext).hexdigest() != reference["sha256"]:
                raise ValueError("object digest differs from restored reference")
            verified += 1
        except FileNotFoundError as error:
            failures.append({"reference": index, "reason": f"missing {Path(error.filename).parent.name}"})
        except InvalidTag:
            failures.append({"reference": index, "reason": "authenticated decryption failed"})
        except (OSError, ValueError) as error:
            failures.append({"reference": index, "reason": str(error)})
    return {"referenced": len(inventory), "verified": verified, "failures": failures,
            "integrity_passed": not failures}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("inventory", type=Path)
    parser.add_argument("objects", type=Path)
    parser.add_argument("keys", type=Path)
    arguments = parser.parse_args()
    try:
        report = verify(json.loads(arguments.inventory.read_text()), arguments.objects, arguments.keys)
    except (OSError, ValueError) as error:
        report = {"integrity_passed": False, "failures": [{"reason": str(error)}]}
    print(json.dumps(report, indent=2))
    return 0 if report["integrity_passed"] else 1


if __name__ == "__main__":
    sys.exit(main())
