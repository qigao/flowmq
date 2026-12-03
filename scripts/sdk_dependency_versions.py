"""Record the producer's selected SDK versions for CMake consumers."""
from pathlib import Path
import re
import sys


def write_versions(output, base, cmeta, utils, cnet):
    lines = []
    for name, version in (("base", base), ("cmeta", cmeta), ("utils", utils), ("cnet", cnet)):
        if not re.fullmatch(r"[0-9]+\.[0-9]+\.[0-9]+", version):
            raise ValueError(f"{name} requires an exact SDK version, got {version!r}")
        lines.append(f'set(_flowmq_{name}_version "{version}")')
    Path(output).write_text("\n".join(lines) + "\n", encoding="utf-8")


if __name__ == "__main__":
    write_versions(*sys.argv[1:])
