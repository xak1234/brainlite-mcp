"""Refresh the README's source and tool counts. Run from the release checkout."""

import re
from pathlib import Path

from brainlite import tools


def main() -> None:
    package = Path(tools.__file__).resolve().parent
    root = Path(__file__).resolve().parents[1]
    if package.parent != root:
        raise SystemExit("Run python -m scripts.readme_size from the release checkout.")
    lines = sum(len(path.read_bytes().splitlines()) for path in package.rglob("*.py"))
    count = len(tools.READS | tools.WRITES | tools.OPS)
    size = (f"The shipped `brainlite` package contains {lines:,} physical lines of Python "
            f"and registers {count} MCP tools. The line count includes comments and blank lines.")
    readme = root / "README.md"
    body = readme.read_text(encoding="utf-8")
    body, sizes = re.subn(r"(?m)^<!-- release-size -->\n[^\n]+", "<!-- release-size -->\n" + size, body)
    body, openings = re.subn(r"(?<=It has )\d+(?= tools, no cloud AI, and no background magic\.)",
                             str(count), body)
    if sizes != 1 or openings != 1:
        raise SystemExit("Expected exactly one opening and one release size in README.md.")
    readme.write_text(body, encoding="utf-8")
    print(size)


if __name__ == "__main__":
    main()
