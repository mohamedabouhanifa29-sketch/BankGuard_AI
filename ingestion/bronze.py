"""Lossless CSV blocks for the local Spark cluster."""
from hashlib import sha256
from pathlib import Path

BLOCK = 2 * 1024 * 1024


def blocks(path, expected):
    digest = sha256()
    with Path(path).open("rb") as source:
        number = 0
        while payload := source.read(BLOCK):
            digest.update(payload)
            yield (expected, number, payload)
            number += 1
    if not number or digest.hexdigest() != expected:
        raise ValueError("CSV original absent, vide ou différent du manifeste")
