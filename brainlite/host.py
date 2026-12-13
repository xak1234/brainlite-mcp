"""Select the matching systemd manager and bounded journal transport."""
from __future__ import annotations

import asyncio
import os
import pwd
import re
import shlex
import subprocess
import sys
from collections.abc import AsyncIterator
from pathlib import Path

from .config import DEFAULT_CONFIG, config_path


def systemctl() -> tuple[str, ...]:
    return ("/usr/bin/systemctl",) if config_path() == DEFAULT_CONFIG else ("/usr/bin/systemctl", "--user")


async def journal_lines(kind: str) -> AsyncIterator[bytes]:
    usage = kind == "usage"
    local = len(systemctl()) == 2
    process = None
    writer = None
    try:
        if local:
            if usage:
                args = [str(Path(sys.prefix) / "share/brainlite/deploy/brainlite-usage-journal"), "--user"]
            else:
                args = ["journalctl", "--user", "--quiet", "--no-pager", "-p", "warning", "-n", "50",
                        "-o", "json", "--output-fields=MESSAGE,PRIORITY,_SYSTEMD_USER_UNIT,UNIT", "-u", "brainlite*"]
            process = await asyncio.create_subprocess_exec(*args, stdout=asyncio.subprocess.PIPE,
                        stderr=asyncio.subprocess.DEVNULL, limit=16384)
            assert process.stdout is not None
            reader = process.stdout
        else:
            reader, writer = await asyncio.open_unix_connection(f"/run/brainlite-{kind}-journal.sock", limit=16384)
        while line := await reader.readline():
            yield line
        if process is not None and await process.wait():
            raise OSError("journal reader failed")
    finally:
        if writer is not None:
            writer.close()
            await writer.wait_closed()
        if process is not None and process.returncode is None:
            process.kill()
            await process.wait()


def unit_text(path, root, cfg, system):
    def quote(s):
        return '"' + str(s).replace('\\', '\\\\').replace('"', '\\"').replace('%', '%%').replace('$', '$$') + '"'
    text = path.read_text().replace(" --port 3005 ", f' --port {cfg["server"]["port"]} ')
    if not system:
        text = "\n".join(line for line in text.splitlines() if not line.startswith(
            ("User=", "Group=", "ProtectHome=", "ProtectSystem=", "PrivateTmp=", "PrivateDevices=", "ReadWritePaths=",
             "RestrictAddressFamilies=", "IPAddress", "Wants=", "After="))) + "\n"
        text = text.replace("multi-user.target", "default.target")
    # Rewrite complete systemd arguments so spaces and literal specifier characters remain data.
    text = re.sub(r'/srv/brainlite/[^ \n]+', lambda m: quote(root / m[0].removeprefix('/srv/brainlite/')), text)
    conf = DEFAULT_CONFIG if system else root / "brainlite.toml"
    text = text.replace('WorkingDirectory=' + quote(root / "app"), 'WorkingDirectory=' + str(root).replace('%', '%%'))
    return text.replace('EnvironmentFile=/etc/brainlite.env', 'Environment=' + quote("BRAINLITE_CONFIG=" + str(conf))
                        + '\nEnvironmentFile=' + str(conf.with_name("brainlite.env")).replace('%', '%%'))


def local_linger_notice() -> None:
    owner = pwd.getpwuid(os.getuid()).pw_name
    result = subprocess.run(["loginctl", "show-user", owner, "-p", "Linger"], capture_output=True, text=True, check=False)
    if result.stdout.strip() == "Linger=no":
        print(f"User services stop at logout. To keep them running, use:\nloginctl enable-linger {shlex.quote(owner)}")
