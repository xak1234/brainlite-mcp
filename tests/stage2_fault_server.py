"""Run the normal ASGI app on the test clone with filesystem fault injection."""

import json
import os
import sys
import time
from pathlib import Path
from typing import Any

import uvicorn

from brainlite.config import load_config

ROOT = Path("/srv/brainlite/stage2-test")
TARGET_REPOS = ROOT / "repos"


def main() -> None:
    config_path = Path(os.environ["BRAINLITE_CONFIG"])
    config = load_config(config_path)
    controls = Path(sys.argv[1]).resolve(strict=True)
    if (
        config_path != ROOT / "brainlite.toml"
        or controls.parent != ROOT
        or Path(config["storage"]["repos_dir"]).resolve() != TARGET_REPOS
        or config["server"]["mode"] != "live"
        or config["server"]["port"] != 13005
    ):
        raise RuntimeError("Isolated write-test configuration required")
    command = controls / "command.json"
    reached = controls / "reached"
    attempts = controls / "attempts"
    real_fsync, real_replace = os.fsync, os.replace

    def command_for(path: Path) -> tuple[str, Path] | None:
        if not command.is_file() or not path.is_relative_to(TARGET_REPOS / "benchtmp"):
            return None
        spec = json.loads(command.read_bytes())
        final = TARGET_REPOS / "benchtmp" / (spec["slug"] + ".md")
        if path != final and (
            path.parent != final.parent or not path.name.startswith(final.name + ".tmp-")
        ):
            return None
        return spec["mode"], final

    def pause() -> None:
        reached.touch()
        # The driver kills only its own child PID. A broken driver cannot hang forever.
        time.sleep(20)
        raise TimeoutError("Test driver did not interrupt the process")

    def fsync(fd: Any) -> None:
        real_fsync(fd)
        if command.is_file():
            number = fd if isinstance(fd, int) else fd.fileno()
            target = Path(os.readlink(f"/proc/self/fd/{number}"))
            action = command_for(target)
            if action and action[0] == "after_temp_fsync" and target != action[1]:
                pause()

    def replace(src, dst, **kwargs):
        target = Path(dst)
        action = command_for(target)
        if action and target == action[1]:
            if action[0] == "rename_error":
                with attempts.open("ab") as counter:
                    counter.write(b".")
                raise OSError("Injected final rename failure")
            if action[0] == "before_rename":
                pause()
        result = real_replace(src, dst, **kwargs)
        if action and target == action[1] and action[0] == "after_rename":
            pause()
        return result

    os.fsync = fsync
    os.replace = replace
    uvicorn.run(
        "brainlite.app:app",
        host="127.0.0.1",
        port=13005,
        access_log=False,
        proxy_headers=False,
        log_level="warning",
        log_config=None,
    )


if __name__ == "__main__":
    main()
