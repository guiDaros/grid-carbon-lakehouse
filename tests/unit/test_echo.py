"""Echo detection (specs/002, D-12): fake keys only."""

import base64
from collections.abc import Callable
from urllib.parse import quote

import pytest
from pydantic import SecretStr

from gridcarbon.echo import MIN_SECRET_LENGTH, contains_secret

# Characters that change under percent-encoding and differ between the base64 alphabets.
FAKE_KEY = "fake-key>>>???~~~/+= 0000"
SECRET = SecretStr(FAKE_KEY)
ENCODERS: tuple[Callable[[bytes], bytes], ...] = (base64.b64encode, base64.urlsafe_b64encode)


def holds(content: str | bytes) -> bool:
    return contains_secret(content.encode() if isinstance(content, str) else content, SECRET)


def test_raw_key_is_found() -> None:
    assert holds(f'{{"params": {{"api_key": "{FAKE_KEY}"}}}}')


def test_url_encoded_key_is_found() -> None:
    encoded = quote(FAKE_KEY, safe="")
    assert encoded != FAKE_KEY
    assert holds(f"https://example.test/?api_key={encoded}&length=1")


def test_url_encoded_key_with_lower_case_escapes_is_found() -> None:
    encoded = quote(FAKE_KEY, safe="")
    lowered = encoded.replace("%3E", "%3e").replace("%3F", "%3f").replace("%2F", "%2f")
    lowered = lowered.replace("%2B", "%2b").replace("%3D", "%3d")
    assert lowered != encoded
    assert holds(f"api_key={lowered}")


@pytest.mark.parametrize("encode", ENCODERS)
@pytest.mark.parametrize("before", ["", "x", "xy", "api_key=", '{"url": "?api_key='])
@pytest.mark.parametrize("after", ["", "&", "&o", "&offset=0"])
def test_base64_key_is_found_at_every_alignment(
    encode: Callable[[bytes], bytes], before: str, after: str
) -> None:
    encoded = encode(f"{before}{FAKE_KEY}{after}".encode())
    assert holds(b"token: " + encoded + b" end")


def test_the_two_base64_alphabets_differ_for_this_key() -> None:
    raw = FAKE_KEY.encode()
    assert base64.b64encode(raw) != base64.urlsafe_b64encode(raw)


@pytest.mark.parametrize(
    "content",
    [
        b"",
        b'{"response": {"total": "1", "data": []}}',
        FAKE_KEY[:-1].encode(),
        base64.b64encode(FAKE_KEY[:-2].encode()),
        base64.b64encode(b"another-fake-value-of-similar-length"),
    ],
)
def test_content_without_the_key_is_not_reported(content: bytes) -> None:
    assert not holds(content)


@pytest.mark.parametrize("value", ["", "a", "x" * (MIN_SECRET_LENGTH - 1)])
def test_too_short_secret_is_refused(value: str) -> None:
    with pytest.raises(ValueError, match="shorter than"):
        contains_secret(b"anything", SecretStr(value))
