"""Measure Linux server RSS while streaming multipart uploads and FileResponse downloads."""

import argparse
import asyncio
import hashlib
import http.client
import json
import subprocess
import sys
import tempfile
from contextlib import closing
from pathlib import Path

from concurrency import peak_rss


MIB = 1024 * 1024
BLOCK = bytes(range(256)) * 256
PREFIX = (b'--rss-test\r\nContent-Disposition: form-data; name="file"; filename="data.bin"\r\n'
          b'Content-Type: application/octet-stream\r\n\r\n')
SUFFIX = b"\r\n--rss-test--\r\n"


async def serve(size):
    from hutaoapi.rust import File, FileResponse, HutaoAPI, UploadFile

    app = HutaoAPI(max_upload_bytes=size + MIB)
    with tempfile.TemporaryDirectory() as directory:
        source = Path(directory) / "data.bin"
        with source.open("wb") as output:
            for _ in range(size // len(BLOCK)):
                output.write(BLOCK)

        @app.post("/upload")
        async def upload(file: UploadFile = File()):
            digest = hashlib.sha256()
            while chunk := await file.read(len(BLOCK)):
                digest.update(chunk)
            return {"size": file.size, "rolled": file.file.rolled, "sha256": digest.hexdigest()}

        @app.get("/download")
        async def download():
            return FileResponse(source)

        @app.get("/health")
        async def health():
            return True

        async with app.listen(port=0) as port:
            print(port, flush=True)
            await asyncio.Future()


def upload(client, size, digest):
    client.putrequest("POST", "/upload")
    client.putheader("Content-Type", "multipart/form-data; boundary=rss-test")
    client.putheader("Content-Length", str(len(PREFIX) + size + len(SUFFIX)))
    client.endheaders()
    client.send(PREFIX)
    for _ in range(size // len(BLOCK)):
        client.send(BLOCK)
    client.send(SUFFIX)
    response = client.getresponse()
    if response.status != 200 or json.load(response) != {"size": size, "rolled": True, "sha256": digest}:
        raise RuntimeError("Upload length, digest or spool check failed")


def download(client, size, digest):
    client.request("GET", "/download")
    response = client.getresponse()
    if response.status != 200 or int(response.getheader("Content-Length")) != size:
        raise RuntimeError("Download status or length mismatch")
    sha = hashlib.sha256()
    received = 0
    while block := response.read(len(BLOCK)):
        sha.update(block)
        received += len(block)
    if received != size or sha.hexdigest() != digest:
        raise RuntimeError("Download body length or digest mismatch")


def measure(operation, size):
    expected = hashlib.sha256()
    for _ in range(size // len(BLOCK)):
        expected.update(BLOCK)
    with subprocess.Popen([sys.executable, __file__, "--serve", "--sizes", str(size // MIB)],
                          stdout=subprocess.PIPE, text=True) as server:
        try:
            port = int(server.stdout.readline())
            with closing(http.client.HTTPConnection("127.0.0.1", port, timeout=20)) as client:
                client.request("GET", "/health")
                if client.getresponse().read() != b"true":
                    raise RuntimeError("Warmup failed")
                before = peak_rss(server.pid)
                operation(client, size, expected.hexdigest())
                after = peak_rss(server.pid)
                return {"payload_bytes": size, "vmhwm_before_mib": before, "vmhwm_after_mib": after,
                        "increase_mib": after - before, "sha256": expected.hexdigest()}
        finally:
            server.terminate()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sizes", default="16,128")
    parser.add_argument("--serve", action="store_true", help=argparse.SUPPRESS)
    args = parser.parse_args()
    sizes = [int(size) * MIB for size in args.sizes.split(",")]
    if min(sizes) < MIB:
        parser.error("File sizes (MiB) must be positive")
    if args.serve:
        asyncio.run(serve(sizes[0]))
    else:
        print(json.dumps({"python": sys.version.split()[0], "io_block_bytes": len(BLOCK),
                          "spool_threshold_bytes": MIB,
                          "upload": [measure(upload, size) for size in sizes],
                          "download": [measure(download, size) for size in sizes]}, indent=2))
