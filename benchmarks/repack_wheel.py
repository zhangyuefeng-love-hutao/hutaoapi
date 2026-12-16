"""Optional release step. Use Zopfli deflate, preserving every file including RECORD."""

import copy
import sys
import zipfile
from pathlib import Path
from unittest.mock import patch

import zopfli.zlib


class Deflate:
    def __init__(self):
        self.data = bytearray()

    def compress(self, data):
        self.data.extend(data)
        return b""

    def flush(self):
        # ZIP uses raw DEFLATE without the zlib header or Adler-32 trailer.
        return zopfli.zlib.compress(bytes(self.data), numiterations=15)[2:-4]


def pack(source, output):
    if source.resolve() == output.resolve() or source.name != output.name:
        raise ValueError("use a separate directory and preserve the wheel name")
    with zipfile.ZipFile(source) as old:
        with zipfile.ZipFile(output, "x") as new:
            for item in old.infolist():
                data = old.read(item)
                with patch.object(zipfile, "_get_compressor", lambda *args: Deflate()):
                    new.writestr(copy.copy(item), data, compress_type=zipfile.ZIP_DEFLATED)
        with zipfile.ZipFile(output) as check:
            assert old.namelist() == check.namelist()
            assert all(old.read(name) == check.read(name) for name in old.namelist())
    print(source.stat().st_size, output.stat().st_size)


if __name__ == "__main__":
    pack(Path(sys.argv[1]), Path(sys.argv[2]))
