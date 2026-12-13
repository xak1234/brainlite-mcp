"""A private loopback mirror using the production ASGI factory and measured embedding transport."""
from __future__ import annotations

import asyncio
import json
import signal
import socket
import sys
from functools import partial
from pathlib import Path
from unittest.mock import patch

import uvicorn

from brainlite.app import create_app
from brainlite.config import load_config
from brainlite.search import Search
from stage1_perf import CountingTransport


def main() -> None:
    # Uvicorn restores and replays SIGTERM after graceful shutdown. Preserve the metrics flush.
    signal.signal(signal.SIGTERM, lambda *_: None)
    config = load_config(Path("/etc/brainlite.toml"))
    with socket.socket(fileno=int(sys.argv[1])) as sock, socket.socket() as closed:
        host, port = sock.getsockname()
        if host != "127.0.0.1" or config["server"]["host"] != host:
            raise ValueError("Expected loopback benchmark server")
        config["server"].update(mode="mirror", port=port, public_url=f"http://127.0.0.1:{port}")
        # An actual refused TCP connection. This override is private to this process.
        closed.bind((host, 0))
        transport = CountingTransport(closed.getsockname()[1] if sys.argv[2] == "down" else None)
        with patch("brainlite.app.Search", partial(Search, transport=transport)):
            app = create_app(config)
        runner = uvicorn.Server(uvicorn.Config(app, access_log=False, proxy_headers=False,
                                               log_level="critical", log_config=None))
        try:
            asyncio.run(runner.serve(sockets=[sock]))
        finally:
            Path(sys.argv[3]).write_text(json.dumps({"headers_ms": transport.header_times,
                                                     "failures": transport.failures}))


if __name__ == "__main__":
    main()
