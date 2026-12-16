"""Compare complete wheel sets and fresh imports in isolated Linux virtualenvs."""

import argparse
import hashlib
import json
import subprocess
from pathlib import Path
from zipfile import ZipFile

PROBE = """
import sys, time, resource
start = time.perf_counter()
__import__(sys.argv[1])
elapsed = time.perf_counter() - start
print(elapsed * 1000, resource.getrusage(resource.RUSAGE_SELF).ru_maxrss / 1024, len(sys.modules))
"""


def inspect_wheels(paths):
    results = {}
    for path in paths:
        with ZipFile(path) as archive:
            assert archive.testzip() is None
            results[path.name] = {
                "bytes": path.stat().st_size,
                "unpacked": sum(item.file_size for item in archive.infolist()),
                "sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
    return results


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--stack", nargs=4, action="append", required=True,
                        metavar=("LABEL", "PYTHON", "MODULE", "WHEEL_OR_DIR"))
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    data = {}
    for label, _, _, location in args.stack:
        path = Path(location)
        wheels = inspect_wheels(sorted(path.glob("*.whl")) if path.is_dir() else [path])
        if not wheels:
            parser.error("empty wheel directory")
        data[label] = {"wheels": wheels, "imports": []}
    for i in range(9):
        offset = i % len(args.stack)
        for label, python, module, _ in args.stack[offset:] + args.stack[:offset]:
            output = subprocess.check_output([python, "-I", "-c", PROBE, module], text=True)
            ms, rss, modules = output.split()
            data[label]["imports"].append(dict(ms=float(ms), peak_mib=float(rss), modules=int(modules)))
    args.output.write_text(json.dumps(data, indent=2) + "\n", encoding="utf8")


if __name__ == "__main__":
    main()
