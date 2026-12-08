"""Search bytes for an API key in the forms a source could echo it (specs/002, D-12, D-27).

Shared by the EIA client and the fixture recorder. Searched forms: the key as it is,
percent-encoded, and base64 (standard and URL-safe alphabets) at all three alignments, so a
key inside a longer encoded text is found too.

Not covered: base64 broken by line breaks, and any other encoding.
"""

import base64
import re
from collections.abc import Iterator
from typing import Final
from urllib.parse import quote

from pydantic import SecretStr

# A shorter secret gives needles of a few characters, which match unrelated content.
MIN_SECRET_LENGTH: Final = 8

_PERCENT_ESCAPE: Final = re.compile(r"%[0-9A-F]{2}")


def contains_secret(content: bytes, secret: SecretStr) -> bool:
    """Whether `content` holds the secret in any searched form.

    Raises `ValueError`, without the value, if the secret is shorter than `MIN_SECRET_LENGTH`.
    """
    return any(needle in content for needle in _needles(secret.get_secret_value()))


def _needles(value: str) -> frozenset[bytes]:
    if len(value) < MIN_SECRET_LENGTH:
        raise ValueError(f"secret is shorter than {MIN_SECRET_LENGTH} characters")
    raw = value.encode()
    percent = quote(value, safe="")
    # Percent escapes are case-insensitive.
    percent_lower = _PERCENT_ESCAPE.sub(lambda match: match[0].lower(), percent)
    return frozenset({raw, percent.encode(), percent_lower.encode(), *_base64_needles(raw)})


def _base64_needles(raw: bytes) -> Iterator[bytes]:
    """The base64 characters fully determined by `raw`, at each of the three alignments.

    With `prefix` bytes before it, `raw` occupies bits `8 * prefix` to `8 * (prefix + len)`;
    character `i` holds bits `6 * i` to `6 * i + 6`. Characters that share bits with the
    neighbouring bytes depend on them, so they are trimmed.
    """
    for encode in (base64.b64encode, base64.urlsafe_b64encode):
        for prefix in range(3):
            first = (8 * prefix + 5) // 6  # ceil(8 * prefix / 6)
            last = 8 * (prefix + len(raw)) // 6
            yield encode(bytes(prefix) + raw)[first:last]
