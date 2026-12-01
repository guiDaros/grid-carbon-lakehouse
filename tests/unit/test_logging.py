import io
import json
import logging
import warnings
from collections.abc import Callable
from datetime import datetime, timedelta, timezone
from types import MappingProxyType
from typing import Any  # parsed JSON log lines have heterogeneous values
from urllib.parse import parse_qs

import pytest
import structlog

from gridcarbon.config import load_settings
from gridcarbon.logging import REDACTED, configure_logging, redact, run_context
from gridcarbon.storage import delta_storage_options

FAKE_KEY = "fake-key-000000"
FAKE_AZURE_KEY = "fakeKey0000=="
EIA_URL = f"https://api.eia.gov/v2/electricity?api_key={FAKE_KEY}&frequency=hourly"
ENTSOE_URL = f"https://web-api.tp.entsoe.eu/api?securityToken={FAKE_KEY}&documentType=A65"
SECRET_NAMES = [
    "api_key",
    "securityToken",
    "token",
    "key",
    "API_KEY",
    "EIA_API_KEY",
    "access_token",
]


@pytest.fixture
def stream() -> io.StringIO:
    """Configure logging into a buffer (global state is restored by `conftest.py`)."""
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


def lines(stream: io.StringIO) -> list[dict[str, Any]]:
    """Parse the output, failing if any line is not a JSON object."""
    return [json.loads(line) for line in stream.getvalue().splitlines()]


def single_line(stream: io.StringIO) -> dict[str, Any]:
    (line,) = lines(stream)
    return line


def assert_redacted(stream: io.StringIO) -> None:
    output = stream.getvalue()
    assert FAKE_KEY not in output
    assert REDACTED in output
    assert lines(stream)


# --- format and context -------------------------------------------------------


def test_line_is_json_with_standard_fields(stream: io.StringIO) -> None:
    structlog.stdlib.get_logger("gridcarbon.test").info("hello", rows=3)

    line = single_line(stream)
    assert line["event"] == "hello"
    assert line["rows"] == 3
    assert line["level"] == "info"
    assert line["logger"] == "gridcarbon.test"
    assert line["timestamp"].endswith("Z")


def test_run_context_adds_all_known_fields_in_utc(stream: io.StringIO) -> None:
    brasilia = timezone(timedelta(hours=-3))
    with run_context(
        run_id="run-1",
        source="eia",
        window_start=datetime(2026, 1, 1, 0, tzinfo=brasilia),
        window_end=datetime(2026, 1, 2, 0, tzinfo=brasilia),
    ):
        structlog.stdlib.get_logger().info("inside")

    line = single_line(stream)
    assert line["run_id"] == "run-1"
    assert line["source"] == "eia"
    assert line["window_start"] == "2026-01-01T03:00:00+00:00"
    assert line["window_end"] == "2026-01-02T03:00:00+00:00"


def test_unknown_context_fields_are_omitted_not_null(stream: io.StringIO) -> None:
    with run_context(run_id="run-1"):
        structlog.stdlib.get_logger().info("inside")

    line = single_line(stream)
    assert line["run_id"] == "run-1"
    assert not {"source", "window_start", "window_end"} & line.keys()


def test_explicit_none_context_fields_are_omitted(stream: io.StringIO) -> None:
    logger = structlog.stdlib.get_logger().bind(source=None)
    logger.info("structlog", window_start=None, window_end=None, other=None)

    line = single_line(stream)
    assert not {"source", "window_start", "window_end"} & line.keys()
    # Only the three context fields are dropped; other nulls are real data.
    assert line["other"] is None


def test_context_is_removed_after_the_block(stream: io.StringIO) -> None:
    with run_context(run_id="run-1", source="eia"):
        pass
    structlog.stdlib.get_logger().info("outside")

    assert not {"run_id", "source"} & single_line(stream).keys()


def test_nested_context_restores_the_outer_values(stream: io.StringIO) -> None:
    logger = structlog.stdlib.get_logger()
    with run_context(run_id="run-1"):
        with run_context(run_id="run-1", source="eia"):
            logger.info("inner")
        logger.info("outer")

    inner, outer = lines(stream)
    assert inner["source"] == "eia"
    assert outer["run_id"] == "run-1"
    assert "source" not in outer


@pytest.mark.parametrize("field", ["window_start", "window_end"])
def test_naive_window_bound_is_rejected(field: str) -> None:
    naive = datetime(2026, 1, 1)  # noqa: DTZ001 - the naive value is what is under test
    context = run_context(
        run_id="run-1",
        window_start=naive if field == "window_start" else None,
        window_end=naive if field == "window_end" else None,
    )

    with pytest.raises(ValueError, match=field), context:
        pass


def test_stdlib_records_are_json_and_carry_run_context(stream: io.StringIO) -> None:
    with run_context(run_id="run-1"):
        logging.getLogger("third.party").warning("retry %s of %s", 1, 3)

    line = single_line(stream)
    assert line["event"] == "retry 1 of 3"
    assert line["run_id"] == "run-1"
    assert line["logger"] == "third.party"


def test_level_filters_lower_severities(stream: io.StringIO) -> None:
    configure_logging(level="WARNING", stream=stream)

    structlog.stdlib.get_logger().info("dropped")
    logging.getLogger("third.party").info("dropped")
    structlog.stdlib.get_logger().warning("kept")

    assert single_line(stream)["event"] == "kept"


def test_reconfiguring_does_not_duplicate_lines(stream: io.StringIO) -> None:
    configure_logging(stream=stream)
    structlog.stdlib.get_logger().info("once")

    assert single_line(stream)["event"] == "once"


def test_default_stream_is_stderr(stream: io.StringIO, capsys: pytest.CaptureFixture[str]) -> None:
    configure_logging()
    structlog.stdlib.get_logger().info("hello")

    captured = capsys.readouterr()
    assert captured.out == ""
    assert json.loads(captured.err)["event"] == "hello"


@pytest.mark.parametrize("name", ["httpx", "httpcore", "httpcore.http11"])
def test_http_libraries_are_silenced_below_warning(stream: io.StringIO, name: str) -> None:
    logger = logging.getLogger(name)
    logger.debug("HTTP Request: GET %s", EIA_URL)
    logger.info("HTTP Request: GET %s", EIA_URL)

    assert stream.getvalue() == ""
    assert logger.getEffectiveLevel() == logging.WARNING


# --- redaction ----------------------------------------------------------------


@pytest.mark.parametrize("url", [EIA_URL, ENTSOE_URL])
def test_url_in_event_is_redacted(stream: io.StringIO, url: str) -> None:
    structlog.stdlib.get_logger().error(f"request failed: {url}")

    assert_redacted(stream)


@pytest.mark.parametrize("url", [EIA_URL, ENTSOE_URL])
def test_url_in_fields_and_nested_values_is_redacted(stream: io.StringIO, url: str) -> None:
    class Url:
        def __repr__(self) -> str:
            return f"Url('{url}')"

    structlog.stdlib.get_logger().info(
        "request", url=url, nested={"urls": [url, (url,)]}, obj=Url(), raw=url.encode()
    )
    structlog.stdlib.get_logger().bind(bound=url).info("bound")
    structlog.stdlib.get_logger().info("keys", by_url={url: 1})
    structlog.stdlib.get_logger().info("positional %s", url)

    assert_redacted(stream)


@pytest.mark.parametrize("url", [EIA_URL, ENTSOE_URL])
def test_url_from_a_stdlib_logger_is_redacted(stream: io.StringIO, url: str) -> None:
    logging.getLogger("third.party").warning("GET %s", url)
    logging.getLogger("httpx").warning("GET %s failed", url)

    assert_redacted(stream)


@pytest.mark.parametrize("url", [EIA_URL, ENTSOE_URL])
@pytest.mark.parametrize("use_stdlib", [False, True])
def test_url_in_exception_message_and_chain_is_redacted(
    stream: io.StringIO, url: str, use_stdlib: bool
) -> None:
    try:
        try:
            raise ConnectionError(f"cannot connect to {url}")
        except ConnectionError as error:
            raise RuntimeError(f"request failed for url '{url}'") from error
    except RuntimeError as error:
        if use_stdlib:
            logging.getLogger("third.party").exception("failed: %s", error)
        else:
            structlog.stdlib.get_logger().exception("failed", error=error, text=str(error))

    assert_redacted(stream)
    # The traceback is still there, only the secret is gone.
    exception = single_line(stream)["exception"]
    assert "ConnectionError" in exception
    assert "RuntimeError" in exception


def test_exception_traceback_does_not_include_local_variables(stream: io.StringIO) -> None:
    try:
        bare_key = FAKE_KEY
        raise RuntimeError(f"failed after {len(bare_key)} characters")
    except RuntimeError:
        structlog.stdlib.get_logger().exception("failed")

    assert FAKE_KEY not in stream.getvalue()


def test_url_in_stack_info_and_warnings_is_redacted(stream: io.StringIO) -> None:
    logging.getLogger("third.party").warning(EIA_URL, stack_info=True)
    structlog.stdlib.get_logger().warning(ENTSOE_URL, stack_info=True)
    warnings.warn(f"insecure request to {EIA_URL}", stacklevel=1)

    assert_redacted(stream)
    assert len(lines(stream)) == 3


@pytest.mark.parametrize(
    "args",
    [
        ("%d", EIA_URL),  # wrong format type
        ("no placeholder", ENTSOE_URL),  # too many arguments
    ],
)
def test_unformattable_record_does_not_leak_its_arguments(
    stream: io.StringIO,
    capsys: pytest.CaptureFixture[str],
    monkeypatch: pytest.MonkeyPatch,
    args: tuple[str, str],
) -> None:
    logger = logging.getLogger("third.party")
    # Keep pytest's own capture handler from raising on the broken record.
    monkeypatch.setattr(logger, "propagate", False)
    monkeypatch.setattr(logger, "handlers", logging.getLogger().handlers[:1])

    logger.warning(*args)

    captured = capsys.readouterr()
    assert FAKE_KEY not in stream.getvalue() + captured.out + captured.err
    assert single_line(stream)["event"] == "log record could not be formatted"


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("?api_key=abc123", f"?api_key={REDACTED}"),
        ("?securityToken=abc123&x=1", f"?securityToken={REDACTED}&x=1"),
        ("?a=1&token=abc123#frag", f"?a=1&token={REDACTED}#frag"),
        ("?key=abc123 next", f"?key={REDACTED} next"),
        ("?API_KEY=abc123", f"?API_KEY={REDACTED}"),
        ("?SECURITYTOKEN=abc123", f"?SECURITYTOKEN={REDACTED}"),
        ("access_token=abc123", f"access_token={REDACTED}"),
        ("ENTSOE_API_TOKEN=abc123", f"ENTSOE_API_TOKEN={REDACTED}"),
        ("api_key=abc%2Fdef%3D", f"api_key={REDACTED}"),
        ("?token=abc123&api_key=def456", f"?token={REDACTED}&api_key={REDACTED}"),
        # Left alone.
        ("partition_key=2026 monkey=banana", "partition_key=2026 monkey=banana"),
        ("api_key=&x=1", "api_key=&x=1"),
        ("the token expired", "the token expired"),
    ],
)
def test_redact_patterns(text: str, expected: str) -> None:
    assert redact(text) == expected


# --- escaped forms --------------------------------------------------------------
# Redaction runs on rendered JSON, so quotes and control characters arrive escaped.
# The raw strings below contain literal backslashes.

QUOTES = [r"'", r'"', r"\"", r"\'", r"\\\""]
QUOTE_IDS = ["single", "double", "escaped-double", "escaped-single", "twice-escaped-double"]


# No unescaped double quote after `=`: in rendered JSON that one closes the string.
@pytest.mark.parametrize(
    "quote",
    [quote for quote in QUOTES if quote != '"'],
    ids=[name for name in QUOTE_IDS if name != "double"],
)
def test_parameter_with_quoted_value_is_redacted(quote: str) -> None:
    text = f"api_key={quote}abc123{quote}"

    assert redact(text) == f"api_key={quote}{REDACTED}{quote}"


@pytest.mark.parametrize(
    "escape",
    [r"\b", r"\f", r"\n", r"\r", r"\t", r"\u2014", r"\u00E9"],
    ids=["backspace", "formfeed", "newline", "return", "tab", "unicode", "unicode-upper-hex"],
)
def test_bare_key_parameter_after_a_json_escape_is_redacted(escape: str) -> None:
    text = f"x{escape}key=abc123"

    assert redact(text) == f"x{escape}key={REDACTED}"


@pytest.mark.parametrize(
    "escape",
    [r"\n", r"\t", r"\"", r"\\", r"\u2014"],
    ids=["newline", "tab", "quote", "backslash", "unicode"],
)
def test_parameter_value_ends_at_a_json_escape(escape: str) -> None:
    text = f"token=abc123{escape}tail"

    assert redact(text) == f"token={REDACTED}{escape}tail"


@pytest.mark.parametrize("quote", QUOTES, ids=QUOTE_IDS)
def test_quoted_mapping_entry_is_redacted(quote: str) -> None:
    text = f"{{{quote}api_key{quote}: {quote}abc123{quote}}}"

    assert redact(text) == f"{{{quote}api_key{quote}: {quote}{REDACTED}{quote}}}"


@pytest.mark.parametrize(
    "template",
    [
        '{"token":"<secret>"}',
        "{'token': ['<secret>']}",
        "{'token': ('<secret>',)}",
        "{b'token': b'<secret>'}",
    ],
    ids=["compact-json", "list-value", "tuple-value", "bytes"],
)
def test_mapping_entry_value_shapes_are_redacted(template: str) -> None:
    text = template.replace("<secret>", "abc123")

    assert redact(text) == template.replace("<secret>", REDACTED)


@pytest.mark.parametrize(
    "template",
    [
        "x\bkey=<secret>",
        "x\fkey=<secret>",
        "x\nkey=<secret>",
        "x\rkey=<secret>",
        "x\tkey=<secret>",
        "x\u2014key=<secret>",
        "x\U0001f600key=<secret>",
        "token=<secret>\nnext line",
        'api_key="<secret>"',
        "api_key='<secret>'",
        json.dumps('api_key="<secret>"'),
        json.dumps({"api_key": "<secret>"}),
        json.dumps(json.dumps({"api_key": "<secret>"})),
    ],
)
def test_escaped_forms_are_redacted_in_real_log_output(stream: io.StringIO, template: str) -> None:
    structlog.stdlib.get_logger().info(template.replace("<secret>", FAKE_KEY))

    assert single_line(stream)["event"] == template.replace("<secret>", REDACTED)


@pytest.mark.parametrize(
    "message",
    ["'token': ", '"token": ', "{'key': ", "api_key=", "api_key='", 'api_key="', "token=\\"],
)
def test_redaction_does_not_consume_json_structure(stream: io.StringIO, message: str) -> None:
    structlog.stdlib.get_logger().info(message, rows=1)

    line = single_line(stream)
    assert line["event"] == message
    assert line["rows"] == 1


# --- secret mapping keys ------------------------------------------------------


@pytest.mark.parametrize("name", SECRET_NAMES)
def test_secret_mapping_key_is_redacted_without_modifying_the_input(
    stream: io.StringIO, name: str
) -> None:
    params = {name: FAKE_KEY, "frequency": "hourly"}

    structlog.stdlib.get_logger().info("request", params=params)

    assert single_line(stream)["params"] == {name: REDACTED, "frequency": "hourly"}
    assert params[name] == FAKE_KEY


@pytest.mark.parametrize(
    "value",
    [[FAKE_KEY, FAKE_KEY], (FAKE_KEY,), {"nested": FAKE_KEY}, FAKE_KEY.encode(), 123456],
    ids=["list", "tuple", "mapping", "bytes", "number"],
)
def test_secret_mapping_value_of_any_type_is_replaced(stream: io.StringIO, value: object) -> None:
    structlog.stdlib.get_logger().info("request", params={"api_key": value})

    assert single_line(stream)["params"] == {"api_key": REDACTED}


@pytest.mark.parametrize(
    "emit",
    [
        lambda log: log.info("x", api_key=FAKE_KEY),
        lambda log: log.bind(securityToken=FAKE_KEY).info("x"),
        lambda log: log.info("x", requests=[{"params": ({"api_key": FAKE_KEY},)}]),
        lambda log: log.info("x", params=MappingProxyType({"api_key": FAKE_KEY})),
    ],
    ids=["field", "bound-field", "deeply-nested", "non-dict-mapping"],
)
def test_secret_key_is_redacted_wherever_it_appears(
    stream: io.StringIO, emit: Callable[[structlog.stdlib.BoundLogger], None]
) -> None:
    emit(structlog.stdlib.get_logger())

    assert_redacted(stream)


def _log_exception_with_mapping(params: dict[str, str]) -> None:
    try:
        raise RuntimeError(f"bad request {params}")
    except RuntimeError:
        structlog.stdlib.get_logger().exception("failed")


@pytest.mark.parametrize(
    "emit",
    [
        lambda params: structlog.stdlib.get_logger().info("params %s", params),
        lambda params: structlog.stdlib.get_logger().info(f"params {params}"),
        lambda params: logging.getLogger("third.party").warning("params %s", params),
        lambda params: structlog.stdlib.get_logger().info("x", body=json.dumps(params)),
        lambda params: structlog.stdlib.get_logger().info("x", body=json.dumps(json.dumps(params))),
        lambda params: structlog.stdlib.get_logger().info(
            f"parsed {parse_qs('api_key=' + params['api_key'])}"
        ),
        _log_exception_with_mapping,
    ],
    ids=[
        "structlog-argument",
        "f-string",
        "stdlib-argument",
        "json-field",
        "twice-encoded-json",
        "parse-qs",
        "exception-message",
    ],
)
def test_mapping_written_as_text_is_redacted(
    stream: io.StringIO, emit: Callable[[dict[str, str]], None]
) -> None:
    emit({"api_key": FAKE_KEY})

    assert_redacted(stream)


def test_non_secret_mapping_keys_are_kept(stream: io.StringIO) -> None:
    params = {"partition_key": "2026", "monkey": "banana", "token_count": "3", "source": "eia"}

    structlog.stdlib.get_logger().info(f"{params}", params=params)

    line = single_line(stream)
    assert line["params"] == params
    assert line["event"] == str(params)


# --- Azure storage secrets ------------------------------------------------------

ACCOUNT = "AccountName=devstoreaccount1"
BLOB_ENDPOINT = "BlobEndpoint=http://127.0.0.1:10000/devstoreaccount1"
SAS = f"sv=2024-11-04&ss=b&sp=rl&sig={FAKE_AZURE_KEY}"
BLOB_URL = "https://account.blob.core.windows.net/lake/file"

AZURE_TEXT = {
    "account-key-inside-connection-string": (
        f"{ACCOUNT};AccountKey={FAKE_AZURE_KEY};{BLOB_ENDPOINT};",
        f"{ACCOUNT};AccountKey={REDACTED};{BLOB_ENDPOINT};",
    ),
    "account-key-at-end-of-string": (
        f"{ACCOUNT};AccountKey={FAKE_AZURE_KEY}",
        f"{ACCOUNT};AccountKey={REDACTED}",
    ),
    "account-key-runs-to-the-semicolon": (
        f"AccountKey=ab+/cd&ef gh,{FAKE_AZURE_KEY};{ACCOUNT}",
        f"AccountKey={REDACTED};{ACCOUNT}",
    ),
    "account-key-upper-case": (
        f"ACCOUNTKEY={FAKE_AZURE_KEY};",
        f"ACCOUNTKEY={REDACTED};",
    ),
    "duckdb-create-secret": (
        f"CREATE SECRET s (TYPE azure, CONNECTION_STRING 'AccountKey={FAKE_AZURE_KEY}');",
        f"CREATE SECRET s (TYPE azure, CONNECTION_STRING 'AccountKey={REDACTED}');",
    ),
    "account_key-parameter": (
        f"account_key={FAKE_AZURE_KEY}",
        f"account_key={REDACTED}",
    ),
    "accountKey-parameter": (
        f"accountKey={FAKE_AZURE_KEY}",
        f"accountKey={REDACTED}",
    ),
    "prefixed-account-key-parameter": (
        f"azure_storage_account_key={FAKE_AZURE_KEY}",
        f"azure_storage_account_key={REDACTED}",
    ),
    "quoted-account_key-parameter": (
        f"Options(account_key='{FAKE_AZURE_KEY}')",
        f"Options(account_key='{REDACTED}')",
    ),
    "sas-in-connection-string": (
        f"SharedAccessSignature={SAS};{BLOB_ENDPOINT}",
        f"SharedAccessSignature={REDACTED};{BLOB_ENDPOINT}",
    ),
    "sas-at-end-of-string": (
        f"{BLOB_ENDPOINT};SharedAccessSignature=?{SAS}",
        f"{BLOB_ENDPOINT};SharedAccessSignature={REDACTED}",
    ),
    "sas-signature-without-sig-parameter": (
        f"SharedAccessSignature={FAKE_AZURE_KEY};",
        f"SharedAccessSignature={REDACTED};",
    ),
    "sig-in-sas-url": (
        f"{BLOB_URL}?{SAS}&se=2026-01-01",
        f"{BLOB_URL}?sv=2024-11-04&ss=b&sp=rl&sig={REDACTED}&se=2026-01-01",
    ),
    "sig-first-in-query-string": (
        f"?sig={FAKE_AZURE_KEY}&sv=2024-11-04",
        f"?sig={REDACTED}&sv=2024-11-04",
    ),
    "sig-upper-case": (
        f"?SIG={FAKE_AZURE_KEY}",
        f"?SIG={REDACTED}",
    ),
    "account_key-dict-repr": (
        f"{{'account_key': '{FAKE_AZURE_KEY}', 'allow_http': 'true'}}",
        f"{{'account_key': '{REDACTED}', 'allow_http': 'true'}}",
    ),
    "accountKey-dict-repr": (
        f"{{'accountKey': '{FAKE_AZURE_KEY}'}}",
        f"{{'accountKey': '{REDACTED}'}}",
    ),
    "parsed-connection-string-dict-repr": (
        f"{{'accountkey': '{FAKE_AZURE_KEY}'}}",
        f"{{'accountkey': '{REDACTED}'}}",
    ),
    "sas-dict-repr": (
        f"{{'SharedAccessSignature': '{FAKE_AZURE_KEY}', 'sig': ['{FAKE_AZURE_KEY}']}}",
        f"{{'SharedAccessSignature': '{REDACTED}', 'sig': ['{REDACTED}']}}",
    ),
}

AZURE_NAMES = [
    "account_key",
    "accountKey",
    "AccountKey",
    "accountkey",
    "azure_storage_account_key",
    "AZURE_STORAGE_ACCOUNT_KEY",
    "SharedAccessSignature",
    "sig",
]


@pytest.mark.parametrize(("text", "expected"), AZURE_TEXT.values(), ids=AZURE_TEXT.keys())
def test_azure_secret_is_redacted_in_text(text: str, expected: str) -> None:
    assert redact(text) == expected


@pytest.mark.parametrize(("text", "expected"), AZURE_TEXT.values(), ids=AZURE_TEXT.keys())
@pytest.mark.parametrize("use_stdlib", [False, True], ids=["structlog", "stdlib"])
def test_azure_secret_is_redacted_in_a_log_line(
    stream: io.StringIO, text: str, expected: str, use_stdlib: bool
) -> None:
    if use_stdlib:
        logging.getLogger("third.party").warning("%s", text)
    else:
        structlog.stdlib.get_logger().info(text, detail=text)

    assert FAKE_AZURE_KEY not in stream.getvalue()
    line = single_line(stream)
    assert line["event"] == expected
    assert line.get("detail", expected) == expected


# Double quotes only reach redaction escaped, so these need the real rendering.
@pytest.mark.parametrize("name", ["AccountKey", "account_key", "SharedAccessSignature", "sig"])
@pytest.mark.parametrize(
    "template",
    [
        '<name>="<secret>"',
        json.dumps('<name>="<secret>"'),
        "x\n<name>=<secret>\nnext line",
        json.dumps({"<name>": "<secret>"}),
        json.dumps(json.dumps({"<name>": "<secret>"})),
    ],
    ids=["quoted", "encoded-quoted", "between-newlines", "json", "twice-encoded-json"],
)
def test_escaped_azure_forms_are_redacted_in_a_log_line(
    stream: io.StringIO, template: str, name: str
) -> None:
    text = template.replace("<name>", name)

    structlog.stdlib.get_logger().info(text.replace("<secret>", FAKE_AZURE_KEY))

    assert single_line(stream)["event"] == text.replace("<secret>", REDACTED)


@pytest.mark.parametrize("name", AZURE_NAMES)
def test_azure_secret_mapping_key_and_field_are_redacted(stream: io.StringIO, name: str) -> None:
    params = {name: FAKE_AZURE_KEY, "account_name": "devstoreaccount1"}

    structlog.stdlib.get_logger().info("request", params=params, **{name: FAKE_AZURE_KEY})

    line = single_line(stream)
    assert line["params"] == {name: REDACTED, "account_name": "devstoreaccount1"}
    assert line[name] == REDACTED
    assert params[name] == FAKE_AZURE_KEY


def test_azure_secret_in_an_exception_is_redacted(stream: io.StringIO) -> None:
    try:
        raise RuntimeError(f"cannot parse 'AccountKey={FAKE_AZURE_KEY}' at {BLOB_URL}?{SAS}")
    except RuntimeError:
        structlog.stdlib.get_logger().exception("failed")

    assert FAKE_AZURE_KEY not in stream.getvalue()
    assert "RuntimeError" in single_line(stream)["exception"]


@pytest.mark.parametrize(
    "text",
    [
        f"{ACCOUNT};{BLOB_ENDPOINT}",
        "AccountKey=;next",
        "?sig=&sv=2024-11-04",
        "design=flat signal=high sig_count=3",
        "{'account_name': 'devstoreaccount1', 'sig_count': '3', 'design': 'flat'}",
        "the account key and the shared access signature are missing",
    ],
)
def test_text_without_an_azure_secret_is_left_alone(stream: io.StringIO, text: str) -> None:
    structlog.stdlib.get_logger().info(text)

    assert redact(text) == text
    assert single_line(stream)["event"] == text


def test_logged_storage_options_never_contain_the_account_key(
    stream: io.StringIO, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv(
        "AZURITE_CONNECTION_STRING",
        f"{ACCOUNT};AccountKey={FAKE_AZURE_KEY};{BLOB_ENDPOINT};",
    )
    options = delta_storage_options("az://lake/dev", load_settings())
    logger = structlog.stdlib.get_logger()

    logger.info(f"options {options!r}")
    # The wrapper masks itself; once unwrapped, only the redaction processor protects.
    unwrapped = options.get_secret_value()
    logger.info(f"options {unwrapped!r}", options=unwrapped)

    assert FAKE_AZURE_KEY not in stream.getvalue()
    wrapped_line, unwrapped_line = lines(stream)
    assert "Secret(" in wrapped_line["event"]
    assert unwrapped_line["options"]["account_key"] == REDACTED
    assert unwrapped_line["options"]["account_name"] == "devstoreaccount1"
