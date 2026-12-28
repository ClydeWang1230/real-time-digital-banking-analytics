"""Forward the broker's localhost address inside the local Airflow worker."""

import asyncio
import os
import socket
import sys


async def copy_stream(reader, writer):
    while data := await reader.read(64 * 1024):
        writer.write(data)
        await writer.drain()
    writer.write_eof()


async def forward(client_reader, client_writer):
    upstream_writer = None
    copies = []
    try:
        upstream_reader, upstream_writer = await asyncio.wait_for(
            asyncio.open_connection("host.docker.internal", 9092), timeout=5
        )
        copies = [
            asyncio.create_task(copy_stream(client_reader, upstream_writer)),
            asyncio.create_task(copy_stream(upstream_reader, client_writer)),
        ]
        await asyncio.gather(*copies)
    except (OSError, TimeoutError) as exc:
        print(f"Local Kafka forwarding: {exc}", file=sys.stderr, flush=True)
    finally:
        for task in copies:
            task.cancel()
        await asyncio.gather(*copies, return_exceptions=True)
        client_writer.close()
        if upstream_writer is not None:
            upstream_writer.close()


async def serve(listener):
    async with await asyncio.start_server(forward, sock=listener) as server:
        await server.serve_forever()


def main():
    # Bind before starting Celery so a port conflict fails at container startup.
    with socket.create_server(("127.0.0.1", 9092)) as listener:
        if os.fork() == 0:
            asyncio.run(serve(listener))
            return
    # The PID tracked by dumb-init becomes the original Airflow entrypoint.
    # The helper is confined to this container and exits with it.
    os.execv("/entrypoint", ["/entrypoint", *sys.argv[1:]])


if __name__ == "__main__":
    main()
