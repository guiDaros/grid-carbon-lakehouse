"""Structured JSON logging with run context and secret redaction (FR-4, NFR-2).

structlog and standard-library records (third-party libraries, warnings) go through
one handler, so every line is JSON and every line is redacted. Secrets are recognised
by name, in two places:

- structured fields, where the value of a secret mapping key is replaced whatever its type;
- the rendered line, for `name=value` and quoted `'name': 'value'` text in messages,
  object reprs and tracebacks.

Covered names are API keys and tokens, and the Azure storage account key, shared
access signature and SAS `sig` parameter. The path of a webhook URL is also replaced.

A secret that appears without its name cannot be recognised: never log a bare key.
"""

import json
import logging
import re
import sys
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime
from typing import TextIO

import structlog
from structlog.typing import EventDict, Processor, WrappedLogger

_OPTIONAL_CONTEXT = ("source", "window_start", "window_end")
# These loggers report full request URLs, which carry API keys, below WARNING. `azure` logs
# every request and its headers at INFO (specs/006, NFR-3).
_URL_LOGGING_LIBRARIES = ("httpx", "httpcore", "azure")

REDACTED = "[REDACTED]"

# `name=value`, as in a query string. The pattern runs on rendered JSON, hence the escapes.
_SECRET_PARAMETER = re.compile(
    r"""
    (?P<prefix>
        (?: api_key
          | securityToken
          | token
            # `key` and `sig` (the signature of an Azure SAS query string) only as whole
            # names, so that e.g. `partition_key=` stays readable.
            # A JSON escape ending in a letter or digit (\n, \u2014) also separates them.
          | (?: (?<![A-Za-z0-9_]) | (?<=\\[bfnrt]) | (?<=\\u[0-9A-Fa-f]{4}) ) (?: key | sig )
        )
        =
            # Optional opening quote. A double quote counts only if escaped (odd number
            # of backslashes): otherwise it closes the JSON string and must be kept.
        (?: \\* ' | \\ (?:\\\\)* " )?
    )
    [^&\s"'\\#]+                # value: up to a delimiter or the next JSON escape
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Azure storage settings written as `Name=value`, as in a connection string:
# `AccountKey`, `account_key`, `SharedAccessSignature`. A SAS token holds `&` and `=`,
# so the value ends only at `;`, a quote or a JSON escape. Erring towards hiding too
# much: spaces and any text after them are part of the value.
_AZURE_SETTING = re.compile(
    r"""
    (?P<prefix>
        (?: account_?key | SharedAccessSignature )
        =
        (?: \\* ' | \\ (?:\\\\)* " )?   # optional opening quote, as above
    )
    [^;"'\\]+
    """,
    re.IGNORECASE | re.VERBOSE,
)

# Names of secret mapping keys, e.g. `api_key`, `EIA_API_KEY`, `securityToken`, `key`,
# `azure_storage_account_key`, `AccountKey`, `SharedAccessSignature`, `sig`.
_SECRET_NAME = r"(?: [\w-]* (?:api_key|token|account_?key|SharedAccessSignature) | key | sig )"  # noqa: S105 - regex, not a credential
_SECRET_KEY = re.compile(_SECRET_NAME, re.IGNORECASE | re.VERBOSE)

# A mapping entry written out as text: a dict repr, or JSON inside a message.
_SECRET_ENTRY = re.compile(
    rf"""
    (?P<prefix>
        (?P<quote> \\*["'] ) {_SECRET_NAME} (?P=quote)
        \s* : \s*
        (?: [\[(] \s* )?        # first item of a list or tuple
        b? (?P=quote)           # same quote as the name, so JSON structure is never consumed
    )
    [^"'\\]+
    """,
    re.IGNORECASE | re.VERBOSE,
)


# A Discord webhook URL: what follows is its id and token (specs/006, FR-9).
_WEBHOOK_PATH = re.compile(r"(?P<prefix>/api/webhooks/)[^\s\"'\\]+", re.IGNORECASE)


def redact(text: str) -> str:
    """Replace the values of secret parameters, settings and mapping entries in `text`."""
    # Azure settings first: `sig=` inside a SAS token does not end at `;`, so it would
    # swallow the rest of a connection string.
    for pattern in (_AZURE_SETTING, _SECRET_PARAMETER, _SECRET_ENTRY, _WEBHOOK_PATH):
        text = pattern.sub(rf"\g<prefix>{REDACTED}", text)
    return text


def _redact_value(name: object, value: object) -> object:
    """Return a redacted copy of the value stored under `name`; the input is not modified."""
    if isinstance(name, str) and _SECRET_KEY.fullmatch(name):
        return REDACTED
    if isinstance(value, Mapping):
        return {key: _redact_value(key, item) for key, item in value.items()}
    if isinstance(value, list | tuple):
        return [_redact_value(None, item) for item in value]
    return value


_render_json = structlog.processors.JSONRenderer()


def _render_redacted_json(logger: WrappedLogger, method: str, event: EventDict) -> str:
    """Final processor: redact fields, render, then redact the text about to be written."""
    fields = {name: _redact_value(name, value) for name, value in event.items()}
    # str(): the renderer is typed `str | bytes`; its default serializer returns str.
    return redact(str(_render_json(logger, method, fields)))


def _omit_unknown_context(_logger: WrappedLogger, _method: str, event: EventDict) -> EventDict:
    for key in _OPTIONAL_CONTEXT:
        if key in event and event[key] is None:
            del event[key]
    return event


class _RedactingStreamHandler(logging.StreamHandler[TextIO]):
    def handleError(self, record: logging.LogRecord) -> None:
        """Report a record that failed to format without printing its content.

        The default implementation writes the raw message and arguments to stderr.
        """
        error = sys.exc_info()[0]
        line = {
            "event": "log record could not be formatted",
            "level": "error",
            "logger": record.name,
            "error_type": error.__name__ if error else None,
            "location": f"{record.pathname}:{record.lineno}",
        }
        self.stream.write(json.dumps(line) + self.terminator)


def configure_logging(level: str = "INFO", stream: TextIO | None = None) -> None:
    """Send all logging to `stream` (default: stderr) as redacted JSON lines.

    Replaces any handler on the root logger, so nothing bypasses redaction. Safe to
    call more than once.
    """
    shared: list[Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso", utc=True),
    ]
    formatter = structlog.stdlib.ProcessorFormatter(
        foreign_pre_chain=shared,
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            _omit_unknown_context,
            structlog.processors.StackInfoRenderer(),
            # Plain-text tracebacks: structured ones would include local variables.
            structlog.processors.format_exc_info,
            _render_redacted_json,
        ],
    )

    handler = _RedactingStreamHandler(stream if stream is not None else sys.stderr)
    handler.setFormatter(formatter)
    root = logging.getLogger()
    root.handlers = [handler]
    root.setLevel(level)
    for name in _URL_LOGGING_LIBRARIES:
        logging.getLogger(name).setLevel(logging.WARNING)
    logging.captureWarnings(True)

    structlog.configure(
        processors=[
            structlog.stdlib.filter_by_level,
            *shared,
            structlog.stdlib.PositionalArgumentsFormatter(),
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        wrapper_class=structlog.stdlib.BoundLogger,
        logger_factory=structlog.stdlib.LoggerFactory(),
        cache_logger_on_first_use=False,
    )


@contextmanager
def run_context(
    *,
    run_id: str,
    source: str | None = None,
    window_start: datetime | None = None,
    window_end: datetime | None = None,
) -> Iterator[None]:
    """Bind run fields to every log line emitted inside the block.

    Unknown (`None`) fields are not bound. Window bounds must be timezone-aware and
    are logged in UTC.
    """
    fields = {"run_id": run_id}
    if source is not None:
        fields["source"] = source
    if window_start is not None:
        fields["window_start"] = _utc_isoformat("window_start", window_start)
    if window_end is not None:
        fields["window_end"] = _utc_isoformat("window_end", window_end)

    with structlog.contextvars.bound_contextvars(**fields):
        yield


def _utc_isoformat(name: str, value: datetime) -> str:
    if value.utcoffset() is None:
        raise ValueError(f"{name} must be timezone-aware")
    return value.astimezone(UTC).isoformat()
