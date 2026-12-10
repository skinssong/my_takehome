"""Serve the DuckDB web UI through a small TCP proxy.

The UI extension binds to 127.0.0.1:4213 inside the container. Docker port
publishing cannot reach a loopback-only listener, so this process forwards a
host-published port to the UI server. WebSocket traffic passes through the same
TCP connection.
"""

from __future__ import annotations

import os
import socket
import threading

import duckdb

UI_PORT = int(os.environ.get("DUCKDB_UI_UPSTREAM_PORT", "4213"))
PROXY_PORT = int(os.environ.get("DUCKDB_UI_PORT", "4213"))
WAREHOUSE = os.environ.get("WEATHER_DUCKDB_PATH", "/data/warehouse/weather.duckdb")


def bind_host() -> str:
    for info in socket.getaddrinfo(socket.gethostname(), None, socket.AF_INET):
        address = info[4][0]
        if not address.startswith("127."):
            return address
    return "0.0.0.0"


def pipe(source: socket.socket, target: socket.socket) -> None:
    try:
        while data := source.recv(65536):
            target.sendall(data)
    except OSError:
        pass
    finally:
        try:
            target.shutdown(socket.SHUT_WR)
        except OSError:
            pass


def handle(client: socket.socket) -> None:
    try:
        upstream = socket.create_connection(("127.0.0.1", UI_PORT))
    except OSError:
        client.close()
        return

    threads = [
        threading.Thread(target=pipe, args=(client, upstream), daemon=True),
        threading.Thread(target=pipe, args=(upstream, client), daemon=True),
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()
    client.close()
    upstream.close()


def main() -> None:
    connection = duckdb.connect(WAREHOUSE)
    connection.execute("INSTALL ui")
    connection.execute("LOAD ui")
    print(connection.execute("CALL start_ui()").fetchall(), flush=True)

    server = socket.socket()
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind((bind_host(), PROXY_PORT))
    server.listen(16)
    print(f"serving DuckDB UI on http://localhost:{PROXY_PORT}/", flush=True)

    while True:
        client, _ = server.accept()
        threading.Thread(target=handle, args=(client,), daemon=True).start()


if __name__ == "__main__":
    main()
