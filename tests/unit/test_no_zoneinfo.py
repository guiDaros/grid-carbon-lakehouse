"""Guard: no `ZoneInfo(` anywhere under `src/` (D-34, AC-23).

`ZoneInfo` with a zone name needs the `tzdata` package on Windows, which is not a
dependency (D-34). `src/` uses `datetime.UTC` and Arrow `timestamp[us, UTC]` instead.
The check is a plain text search, as AC-23 states: an aliased import
(`from zoneinfo import ZoneInfo as Z`) would not be caught.
"""

from pathlib import Path

NEEDLE = "ZoneInfo("
# tests/unit/<this file> -> repository root. Unit tests run with the cwd in `tmp_path`.
SRC = Path(__file__).resolve().parents[2] / "src"


def find_zoneinfo_calls(root: Path) -> list[str]:
    """Return `<path relative to root>:<line>` for every line under `root` holding `ZoneInfo(`."""
    hits: list[str] = []
    for path in sorted(root.rglob("*.py")):
        lines = path.read_text(encoding="utf-8").splitlines()
        for number, line in enumerate(lines, start=1):
            if NEEDLE in line:
                hits.append(f"{path.relative_to(root).as_posix()}:{number}")
    return hits


def test_src_has_no_zoneinfo_call() -> None:
    scanned = {path.relative_to(SRC).as_posix() for path in SRC.rglob("*.py")}
    # Proves the scan reaches the real package, including nested subpackages.
    assert "gridcarbon/config.py" in scanned
    assert "gridcarbon/sources/eia/config.py" in scanned

    assert find_zoneinfo_calls(SRC) == []


def test_guard_detects_zoneinfo_calls(tmp_path: Path) -> None:
    package = tmp_path / "pkg" / "sub"
    package.mkdir(parents=True)
    (tmp_path / "pkg" / "clean.py").write_text("from datetime import UTC\n", encoding="utf-8")
    (package / "direct.py").write_text(
        'from zoneinfo import ZoneInfo\n\nTZ = ZoneInfo("Europe/Paris")\n', encoding="utf-8"
    )
    (package / "qualified.py").write_text(
        'import zoneinfo\nTZ = zoneinfo.ZoneInfo("UTC")\n', encoding="utf-8"
    )
    (package / "notes.txt").write_text('ZoneInfo("UTC")\n', encoding="utf-8")

    assert find_zoneinfo_calls(tmp_path) == ["pkg/sub/direct.py:3", "pkg/sub/qualified.py:2"]
