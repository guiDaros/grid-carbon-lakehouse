"""Make the committed ENTSO-E fixtures from the raw recording (specs/003-entsoe-ingestion, D-27).

    uv run --no-env-file python tests/tools/sanitize_entsoe_fixtures.py

Reads only `tests/fixtures/entsoe-raw/` (git-ignored, written by the recorder) and writes
`tests/fixtures/entsoe/`, which is committed. No network. The raw responses are not committed,
because the free re-use status of A75, A65 and A44 is not confirmed (D-27).

A sanitized XML file is the raw file byte for byte, except the text of every `<quantity>` and
`<price.amount>` element: it is replaced by a synthetic value in the same format (sign, number of
integer digits, number of decimals). The value is derived from a hash of the case name, the
series index, the ordinal of the element in its series and a retry counter, so the same input
always gives the same bytes. Structure, element order, timestamps, resolutions, curve types,
positions, domains and header elements are not touched. Each `<case>.meta.json` is copied with
`"sanitized": true` added.

Everything is computed and checked before the first file is written. It fails, and writes nothing,
on: an output folder that is not empty, an unknown file in the raw folder, an XML file without its
metadata (or the reverse), a `DOCTYPE`, a value that is not a plain decimal number, an element
whose value is unchanged, a value of three or more digits that is still among the original values
of its file, any difference outside the replaced values, and, if `ENTSOE_API_TOKEN` is set, the
token in any output byte (raw, URL-encoded, base64). Without the variable the token check is
skipped, and the report says so.

Messages hold file names, counts and fixed text: never a value from a response.
"""

import hashlib
import json
import os
import re
import sys
from collections.abc import Mapping
from decimal import Decimal
from pathlib import Path
from typing import Final

from pydantic import SecretStr

from gridcarbon.echo import MIN_SECRET_LENGTH, contains_secret

FIXTURES_DIR: Final = Path(__file__).resolve().parents[1] / "fixtures"
RAW_DIR: Final = FIXTURES_DIR / "entsoe-raw"
OUT_DIR: Final = FIXTURES_DIR / "entsoe"

ENV_VARIABLE: Final = "ENTSOE_API_TOKEN"
# Elements whose text is a measured value: `quantity` (A75, A65) and `price.amount` (A44).
VALUE_ELEMENTS: Final = ("quantity", "price.amount")
# Below this many digits a synthetic value cannot be kept away from the originals of its file.
MIN_DIGITS_FOR_SET_CHECK: Final = 3
MAX_ATTEMPTS: Final = 1000

# (prefix)(name)(attributes)>(text)</prefix name>; the text is up to the next tag.
_VALUE: Final = re.compile(
    rb"<(?P<prefix>(?:[\w.\-]+:)?)(?P<name>quantity|price\.amount)(?P<attrs>(?:\s[^>]*)?)>"
    rb"(?P<text>[^<]*)</(?P=prefix)(?P=name)(?P<close>\s*)>"
)
_SERIES: Final = re.compile(rb"<(?:[\w.\-]+:)?TimeSeries[\s>]")
# Either a series start or a value element, in document order.
_TOKENS: Final = re.compile(_SERIES.pattern + b"|" + _VALUE.pattern)
_NUMBER: Final = re.compile(r"(?P<sign>[+-]?)(?P<int>\d+)(?:\.(?P<frac>\d+))?")


class SanitizeError(Exception):
    """Sanitizing failed; nothing was written. The message holds no value from a response."""


def sanitize_document(case: str, data: bytes) -> tuple[bytes, int]:
    """`data` with every measured value replaced, and how many were. Pure and deterministic."""
    if b"<!DOCTYPE" in data:
        raise SanitizeError(f"{case}: the document holds a DOCTYPE")
    originals = _originals(case, data)
    state = {"series": -1, "ordinal": 0, "count": 0}

    def replace(match: re.Match[bytes]) -> bytes:
        if match["name"] is None:  # a TimeSeries start tag: only counted
            state["series"] += 1
            state["ordinal"] = 0
            return match[0]
        text = match["text"].decode()
        stripped = text.strip()
        seed = f"{case}\0{state['series']}\0{state['ordinal']}"
        state["ordinal"] += 1
        state["count"] += 1
        # Whitespace around the number stays as received.
        new_text = text.replace(stripped, _synthetic(case, stripped, seed, originals), 1)
        return _with_text(match, new_text.encode())

    return _TOKENS.sub(replace, data), state["count"]


def _with_text(match: re.Match[bytes], text: bytes) -> bytes:
    """The value element of `match` with its text replaced; the tags are rebuilt as received."""
    tag = match["prefix"] + match["name"]
    return b"<" + tag + match["attrs"] + b">" + text + b"</" + tag + match["close"] + b">"


def _originals(case: str, data: bytes) -> frozenset[Decimal]:
    """The numeric values of a document (a non-number is an error, without its text)."""
    values: set[Decimal] = set()
    for match in _VALUE.finditer(data):
        text = match["text"].decode(errors="replace").strip()
        if _NUMBER.fullmatch(text) is None:
            raise SanitizeError(
                f"{case}: a <{match['name'].decode()}> value is not a plain decimal number"
            )
        values.add(Decimal(text))
    return frozenset(values)


def _synthetic(case: str, original: str, seed: str, originals: frozenset[Decimal]) -> str:
    """A value in the format of `original` that is not `original` (nor, if long, any original)."""
    parsed = _NUMBER.fullmatch(original)
    if parsed is None:  # unreachable after `_originals`; kept so that mypy sees the narrowing
        raise SanitizeError(f"{case}: a value is not a plain decimal number")
    sign, integer, fraction = parsed["sign"], parsed["int"], parsed["frac"] or ""
    long = len(integer) + len(fraction) >= MIN_DIGITS_FOR_SET_CHECK
    own = Decimal(original)
    for attempt in range(MAX_ATTEMPTS):
        digits = _digits(f"{seed}\0{attempt}", len(integer) + len(fraction))
        head = digits[: len(integer)]
        if len(integer) > 1 and head[0] == "0":
            head = str(1 + int(head[1]) % 9) + head[1:]  # no new leading zero
        tail = digits[len(integer) :]
        candidate = f"{sign}{head}" + (f".{tail}" if fraction else "")
        value = Decimal(candidate)
        if value != own and not (long and value in originals):
            return candidate
    raise SanitizeError(f"{case}: no synthetic value found in {MAX_ATTEMPTS} attempts")


def _digits(seed: str, count: int) -> str:
    digits = ""
    block = 0
    while len(digits) < count:
        digest = hashlib.sha256(f"{seed}\0{block}".encode()).digest()
        digits += "".join(str(byte % 10) for byte in digest)
        block += 1
    return digits[:count]


def verify_sanitized(case: str, source: bytes, output: bytes) -> None:
    """Fail unless `output` is `source` with only the measured values changed, all of them."""
    if _skeleton(source) != _skeleton(output):
        raise SanitizeError(f"{case}: the output differs from the source outside the values")
    before = [m["text"].decode().strip() for m in _VALUE.finditer(source)]
    after = [m["text"].decode().strip() for m in _VALUE.finditer(output)]
    if len(before) != len(after):
        raise SanitizeError(f"{case}: the number of values changed")
    originals = {Decimal(text) for text in before}
    unchanged = 0
    kept = 0
    for old, new in zip(before, after, strict=True):
        if _NUMBER.fullmatch(new) is None or Decimal(new) == Decimal(old):
            unchanged += 1
        elif _long(old) and Decimal(new) in originals:
            kept += 1
    if unchanged or kept:
        raise SanitizeError(
            f"{case}: {unchanged} values unchanged and {kept} long values still among the originals"
        )


def _long(text: str) -> bool:
    return sum(character.isdigit() for character in text) >= MIN_DIGITS_FOR_SET_CHECK


def _skeleton(data: bytes) -> bytes:
    """The document without the text of its measured values."""
    return _VALUE.sub(lambda match: _with_text(match, b""), data)


def sanitize_meta(raw: bytes) -> bytes:
    document = json.loads(raw)
    if not isinstance(document, dict):
        raise SanitizeError("a metadata file is not a JSON object")
    document["sanitized"] = True
    return (json.dumps(document, indent=2) + "\n").encode()


def sanitize_folder(
    raw_dir: Path, out_dir: Path, token: SecretStr | None
) -> tuple[Mapping[str, bytes], tuple[str, ...]]:
    """The files to write and the report lines. Raises before anything is written."""
    if out_dir.exists() and any(out_dir.iterdir()):
        raise SanitizeError(f"{out_dir} is not empty; delete its files and run again")
    if not raw_dir.is_dir():
        raise SanitizeError(f"{raw_dir} does not exist; run the recorder first")
    paths = sorted(raw_dir.iterdir())
    if not paths:
        raise SanitizeError(f"{raw_dir} is empty; run the recorder first")
    names = {path.name for path in paths}
    cases = {_case(path) for path in paths}
    for case in sorted(cases):
        if {f"{case}.xml", f"{case}.meta.json"} - names:
            raise SanitizeError(f"{case}: the .xml and .meta.json files must both exist")

    files: dict[str, bytes] = {}
    report: list[str] = []
    for case in sorted(cases):
        source = (raw_dir / f"{case}.xml").read_bytes()
        output, count = sanitize_document(case, source)
        verify_sanitized(case, source, output)
        files[f"{case}.xml"] = output
        files[f"{case}.meta.json"] = sanitize_meta((raw_dir / f"{case}.meta.json").read_bytes())
        report.append(f"{case}: {count} values replaced, {len(output)} bytes")

    if token is None:
        report.append(f"Token check SKIPPED: {ENV_VARIABLE} is not set")
    else:
        for name, content in files.items():
            if contains_secret(content, token):
                raise SanitizeError(f"{name}: the output holds the token")
        report.append(f"Token not found (raw, URL-encoded, base64) in any of {len(files)} files")
    return files, tuple(report)


def _case(path: Path) -> str:
    for suffix in (".meta.json", ".xml"):
        if path.name.endswith(suffix) and len(path.name) > len(suffix):
            return path.name[: -len(suffix)]
    raise SanitizeError(f"unexpected file in the raw folder: {path.name}")


def write_files(out_dir: Path, files: Mapping[str, bytes]) -> None:
    out_dir.mkdir(parents=True, exist_ok=True)
    for name, content in files.items():
        (out_dir / name).write_bytes(content)


def _token_from_environment() -> SecretStr | None:
    value = os.environ.get(ENV_VARIABLE, "")
    if not value:
        return None
    if len(value) < MIN_SECRET_LENGTH:
        raise SanitizeError(f"{ENV_VARIABLE} is set but too short to search for")
    return SecretStr(value)


def main(raw_dir: Path = RAW_DIR, out_dir: Path = OUT_DIR) -> int:
    try:
        files, report = sanitize_folder(raw_dir, out_dir, _token_from_environment())
        write_files(out_dir, files)
    except SanitizeError as error:
        print(f"FAIL - {error}; nothing written", file=sys.stderr)
        return 1
    except Exception as error:
        # A traceback could quote a response; the class name is enough to investigate.
        print(f"FAIL - unexpected error ({type(error).__name__})", file=sys.stderr)
        return 1
    for line in report:
        print(line)
    print(f"Written {len(files)} files to {out_dir}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
