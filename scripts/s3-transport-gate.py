#!/usr/bin/env python3
"""Run the ignored S3 barrier test through a switchable, TLS-transparent tunnel."""

import argparse
import asyncio
from contextlib import suppress
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory


async def tunnel(reader, client, destinations, gate):
    upstream = None
    pumps = []
    try:
        request = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=5)
        method, target, _ = request.split(b"\r\n", 1)[0].split()
        if method != b"CONNECT" or target not in destinations:
            return

        def blocked():
            if not (gate / "offline").exists():
                return False
            (gate / "interrupted").touch()
            return True

        if blocked():
            return
        host = target.decode().removesuffix(":443")
        remote, upstream = await asyncio.wait_for(asyncio.open_connection(host, 443), timeout=10)
        client.write(b"HTTP/1.1 200 Connection Established\r\n\r\n")
        await client.drain()

        async def relay(source, destination):
            while data := await source.read(65536):
                if blocked():
                    return
                destination.write(data)
                await destination.drain()

        pumps = [
            asyncio.create_task(relay(reader, upstream)),
            asyncio.create_task(relay(remote, client)),
        ]
        await asyncio.wait(pumps, return_when=asyncio.FIRST_COMPLETED)
    except (OSError, ValueError, asyncio.IncompleteReadError, asyncio.LimitOverrunError, TimeoutError):
        pass
    finally:
        for pump in pumps:
            pump.cancel()
        await asyncio.gather(*pumps, return_exceptions=True)
        client.close()
        if upstream is not None:
            upstream.close()


async def run(binary, kernel):
    test_name = "s3_transport_outage_preserves_and_retries_the_pending_barrier"
    if kernel:
        test_name = f"ublk_{test_name}"
    listing = await asyncio.create_subprocess_exec(
        binary, "--exact", "--ignored", "--list", test_name,
        stdout=asyncio.subprocess.PIPE,
    )
    try:
        output, _ = await asyncio.wait_for(listing.communicate(), timeout=10)
    finally:
        if listing.returncode is None:
            with suppress(ProcessLookupError):
                listing.kill()
            await listing.wait()
    if listing.returncode != 0 or f"{test_name}: test".encode() not in output.splitlines():
        print(f"Required test is missing from {binary}: {test_name}", file=sys.stderr)
        return 1
    if "AWS_WEB_IDENTITY_TOKEN_FILE" in os.environ:
        print("The S3-only gate requires exported session credentials. Unset "
              "AWS_WEB_IDENTITY_TOKEN_FILE before running it.", file=sys.stderr)
        return 1
    region = os.environ["AWS_REGION"]
    bucket = os.environ["VERSIONFS_S3_CONFORMANCE_BUCKET"]
    host = f"s3.{region}.amazonaws.com"
    destinations = {f"{host}:443".encode(), f"{bucket}.{host}:443".encode()}
    with TemporaryDirectory(prefix="versionfs-s3-gate-") as directory:
        gate = Path(directory)
        server = await asyncio.start_server(
            lambda reader, writer: tunnel(reader, writer, destinations, gate),
            host="127.0.0.1",
            port=0,
        )
        port = server.sockets[0].getsockname()[1]
        environment = os.environ | {
            "AWS_PROXY_URL": f"http://127.0.0.1:{port}",
            "AWS_PROXY_EXCLUDES": "",
            "VERSIONFS_TEST_S3_GATE_DIRECTORY": str(gate),
        }
        async with server:
            process = await asyncio.create_subprocess_exec(
                binary,
                "--exact", "--ignored", "--nocapture",
                test_name,
                env=environment,
            )
            try:
                return await asyncio.wait_for(process.wait(), timeout=300)
            finally:
                if process.returncode is None:
                    with suppress(ProcessLookupError):
                        process.kill()
                    await process.wait()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("binary", help="path to the fault_campaigns test executable")
    parser.add_argument("--kernel", action="store_true", help="run the privileged ublk case")
    args = parser.parse_args()
    sys.exit(asyncio.run(run(args.binary, args.kernel)))
