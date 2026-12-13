#!/usr/bin/env bash
set -euo pipefail
umask 077
cd -- "$(dirname -- "$0")"
if [[ $(uname -sm) != 'Linux x86_64' || ! -d /run/systemd/system ]]; then
    echo 'Use Linux x86-64 with systemd (Ubuntu 24.04 or WSL2 with systemd).' >&2
    exit 1
fi
command -v git >/dev/null || { echo 'Install git first.' >&2; exit 1; }
python3.12 -B -c 'import sys; assert sys.version_info[:2] == (3,12)' || { echo 'Install Python 3.12 with venv support.' >&2; exit 1; }
root=$(python3.12 -B -m brainlite.install --bootstrap-path "$@")
for arg in "$@"; do
    case "$arg" in
        --dry-run|--help) exec python3.12 -B -m brainlite.install "$@" ;;
        --uninstall) exec "${root}/venv/bin/python" -B -m brainlite.install "$@" ;;
    esac
done
if [[ $EUID == 0 ]]; then umask 022; fi
if [[ ! -e "$root/venv" ]]; then
    python3.12 -m venv "$root/venv" || { echo 'Install python3.12-venv and retry.' >&2; exit 1; }
    touch "$root/venv/.brainlite"
fi
"$root/venv/bin/python" -m pip --disable-pip-version-check install --require-hashes --only-binary=:all: -r requirements.lock -r requirements-build.lock
"$root/venv/bin/python" -m pip --disable-pip-version-check install --no-deps --no-build-isolation .
exec "$root/venv/bin/python" -m brainlite.install "$@"
