"""Run each durable delivery transition in a fresh process."""
from pathlib import Path
import subprocess
import sys
from uuid import uuid4


def main(node):
    run = uuid4().hex
    stores = [Path.cwd() / f"{role}-{run}.db" for role in ("outbox", "inbox")]
    for phase in ("enqueue", "receive", "abort-business", "commit-business", "settle", "verify"):
        result = subprocess.run([node, phase, *stores], timeout=20)
        expected = 0 if phase == "verify" else 42
        if result.returncode != expected:
            raise SystemExit(f"{phase} exited {result.returncode}, expected {expected}. Stores: {stores}")
    for store in stores:
        for suffix in ("", "-wal", "-shm"):
            Path(str(store) + suffix).unlink(missing_ok=True)


if __name__ == "__main__":
    main(*sys.argv[1:])
