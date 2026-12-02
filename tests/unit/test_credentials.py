"""`check-credentials` (FR-2): HTTP mocked with respx, fake keys only, no network."""

import json
from collections.abc import Callable, Iterator

import httpx
import pytest
import respx
from pydantic import SecretStr
from typer.testing import CliRunner

from gridcarbon.cli import app
from gridcarbon.config import Settings
from gridcarbon.logging import REDACTED
from gridcarbon.sources import credentials
from gridcarbon.sources.credentials import (
    EIA,
    ENTSOE,
    ENTSOE_ACKNOWLEDGEMENT,
    UNEXPECTED_RESPONSE,
    CheckResult,
    Status,
)
from gridcarbon.storage import Source

FAKE_EIA_KEY = "fake-eia-key-0000"
FAKE_ENTSOE_TOKEN = "fake-entsoe-token-0000"  # noqa: S105 - fake value for tests
FAKE_KEYS = (FAKE_EIA_KEY, FAKE_ENTSOE_TOKEN)

EIA_OK_BODY = {"response": {"total": "1", "data": []}, "request": {}, "apiVersion": "2"}
GL_NAMESPACE = "urn:iec62325.351:tc57wg16:451-6:generationloaddocument:3:0"
ENTSOE_OK_BODY = f'<?xml version="1.0"?><GL_MarketDocument xmlns="{GL_NAMESPACE}"/>'
ENTSOE_ACK_BODY = (
    '<?xml version="1.0"?>'
    '<Acknowledgement_MarketDocument xmlns="'
    'urn:iec62325.351:tc57wg16:451-1:acknowledgementdocument:7:0">'
    "<Reason><code>999</code><text>No matching data found</text></Reason>"
    "</Acknowledgement_MarketDocument>"
)

runner = CliRunner()


def raising(
    error: Callable[[httpx.Request], Exception],
) -> Callable[[httpx.Request], httpx.Response]:
    """A respx side effect that raises the error built from the request."""

    def side_effect(request: httpx.Request) -> httpx.Response:
        raise error(request)

    return side_effect


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    """Every request must match a route; nothing reaches the network."""
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as mock:
        yield mock


def eia_route(router: respx.MockRouter) -> respx.Route:
    return router.get(host="api.eia.gov", path="/v2/electricity/rto/region-data/data/")


def entsoe_route(router: respx.MockRouter) -> respx.Route:
    return router.get(host="web-api.tp.entsoe.eu", path="/api")


def mock_both_ok(router: respx.MockRouter) -> tuple[respx.Route, respx.Route]:
    eia = eia_route(router).respond(200, json=EIA_OK_BODY)
    entsoe = entsoe_route(router).respond(200, text=ENTSOE_OK_BODY)
    return eia, entsoe


@pytest.fixture
def both_keys(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("EIA_API_KEY", FAKE_EIA_KEY)
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_ENTSOE_TOKEN)


def settings_with_keys() -> Settings:
    return Settings(EIA_API_KEY=FAKE_EIA_KEY, ENTSOE_API_TOKEN=FAKE_ENTSOE_TOKEN)  # type: ignore[call-arg]


def check(source_check: credentials.SourceCheck, settings: Settings) -> CheckResult:
    with httpx.Client(timeout=credentials.TIMEOUT_SECONDS) as client:
        return credentials.check_source(source_check, settings, client)


def assert_no_key(*texts: str) -> None:
    for text in texts:
        for key in FAKE_KEYS:
            assert key not in text


# --- requests --------------------------------------------------------------


def test_eia_request_is_one_authenticated_row(router: respx.MockRouter) -> None:
    route = eia_route(router).respond(200, json=EIA_OK_BODY)

    check(EIA, settings_with_keys())

    assert route.call_count == 1
    params = route.calls.last.request.url.params
    assert params["api_key"] == FAKE_EIA_KEY
    assert params["length"] == "1"
    assert params["frequency"] == "hourly"
    assert params["facets[type][]"] == "D"
    assert (params["start"], params["end"]) == ("2025-01-01T00", "2025-01-01T01")


def test_entsoe_request_is_one_authenticated_hour(router: respx.MockRouter) -> None:
    route = entsoe_route(router).respond(200, text=ENTSOE_OK_BODY)

    check(ENTSOE, settings_with_keys())

    assert route.call_count == 1
    params = route.calls.last.request.url.params
    assert params["securityToken"] == FAKE_ENTSOE_TOKEN
    assert params["documentType"] == "A65"
    assert params["outBiddingZone_Domain"] == "10YNL----------L"
    assert (params["periodStart"], params["periodEnd"]) == ("202501010000", "202501010100")


def test_client_timeout_is_thirty_seconds() -> None:
    assert credentials.TIMEOUT_SECONDS == 30.0


# --- outcomes ---------------------------------------------------------------


def test_eia_200_with_response_object_is_ok(router: respx.MockRouter) -> None:
    eia_route(router).respond(200, json=EIA_OK_BODY)

    assert check(EIA, settings_with_keys()) == CheckResult(Source.EIA, Status.OK, "HTTP 200")


def test_entsoe_200_with_gl_market_document_is_ok(router: respx.MockRouter) -> None:
    entsoe_route(router).respond(200, text=ENTSOE_OK_BODY)

    assert check(ENTSOE, settings_with_keys()) == CheckResult(Source.ENTSOE, Status.OK, "HTTP 200")


def test_entsoe_acknowledgement_is_fail(router: respx.MockRouter) -> None:
    entsoe_route(router).respond(200, text=ENTSOE_ACK_BODY)

    result = check(ENTSOE, settings_with_keys())

    assert result == CheckResult(Source.ENTSOE, Status.FAIL, ENTSOE_ACKNOWLEDGEMENT)


@pytest.mark.parametrize(
    ("status_code", "reason"),
    [
        (401, "rejected (HTTP 401)"),
        (403, "rejected (HTTP 403)"),
        (429, "rate limited (HTTP 429)"),
        (500, "server error (HTTP 500)"),
        (503, "server error (HTTP 503)"),
        (301, "unexpected status (HTTP 301)"),
        (404, "unexpected status (HTTP 404)"),
    ],
)
@pytest.mark.parametrize("source_check", [EIA, ENTSOE], ids=lambda c: c.label)
def test_non_200_status_is_fail_with_status_reason(
    router: respx.MockRouter, source_check: credentials.SourceCheck, status_code: int, reason: str
) -> None:
    # The body echoes the key, as an error page might: it must never be used.
    body = f"error for key {FAKE_EIA_KEY} {FAKE_ENTSOE_TOKEN}"
    router.get(url__regex=r".*").respond(status_code, text=body)

    result = check(source_check, settings_with_keys())

    assert result == CheckResult(source_check.source, Status.FAIL, reason)


@pytest.mark.parametrize(
    "body",
    [
        "not json",
        "[]",
        json.dumps({"request": {}}),
        json.dumps({"response": "text"}),
        json.dumps({"response": {}, "error": "invalid api_key"}),
    ],
)
def test_eia_200_with_unexpected_body_is_fail(router: respx.MockRouter, body: str) -> None:
    eia_route(router).respond(200, text=body)

    result = check(EIA, settings_with_keys())

    assert result == CheckResult(Source.EIA, Status.FAIL, UNEXPECTED_RESPONSE)


@pytest.mark.parametrize(
    "body",
    [
        "",
        "not xml",
        "<html><body>Unauthorized</body></html>",
        f'<GL_MarketDocument xmlns="{GL_NAMESPACE}"><unclosed>',
    ],
)
def test_entsoe_200_with_unexpected_body_is_fail(router: respx.MockRouter, body: str) -> None:
    entsoe_route(router).respond(200, text=body)

    result = check(ENTSOE, settings_with_keys())

    assert result == CheckResult(Source.ENTSOE, Status.FAIL, UNEXPECTED_RESPONSE)


@pytest.mark.parametrize(
    "error_type", [httpx.ConnectTimeout, httpx.ReadTimeout, httpx.ConnectError]
)
@pytest.mark.parametrize("source_check", [EIA, ENTSOE], ids=lambda c: c.label)
def test_transport_error_is_fail_with_class_name_only(
    router: respx.MockRouter,
    source_check: credentials.SourceCheck,
    error_type: type[httpx.TransportError],
) -> None:
    router.get(url__regex=r".*").mock(
        side_effect=raising(lambda request: error_type(f"failed: {request.url}", request=request))
    )

    result = check(source_check, settings_with_keys())

    assert result == CheckResult(
        source_check.source, Status.FAIL, f"request failed ({error_type.__name__})"
    )


@pytest.mark.parametrize("source_check", [EIA, ENTSOE], ids=lambda c: c.label)
def test_any_other_error_is_fail_with_class_name_only(
    router: respx.MockRouter, source_check: credentials.SourceCheck
) -> None:
    router.get(url__regex=r".*").mock(
        side_effect=raising(lambda request: RuntimeError(f"boom: {request.url}"))
    )

    result = check(source_check, settings_with_keys())

    assert result == CheckResult(
        source_check.source, Status.FAIL, "unexpected error (RuntimeError)"
    )


@pytest.mark.parametrize("source_check", [EIA, ENTSOE], ids=lambda c: c.label)
def test_missing_key_is_missing_without_a_request(
    router: respx.MockRouter, source_check: credentials.SourceCheck
) -> None:
    route = router.get(url__regex=r".*").respond(200)

    result = check(source_check, Settings())

    assert result.status is Status.MISSING
    variable = "EIA_API_KEY" if source_check is EIA else "ENTSOE_API_TOKEN"
    assert variable in result.reason
    assert route.call_count == 0


def test_invalid_key_is_fail_without_a_request(router: respx.MockRouter) -> None:
    route = router.get(url__regex=r".*").respond(200)
    settings = Settings(EIA_API_KEY="fake key with spaces")  # type: ignore[call-arg]

    result = check(EIA, settings)

    assert result.status is Status.FAIL
    assert "EIA_API_KEY" in result.reason
    assert "fake key" not in result.reason
    assert route.call_count == 0


# --- masking ----------------------------------------------------------------


def test_mask_replaces_every_occurrence_of_each_secret() -> None:
    text = f"a {FAKE_EIA_KEY} b {FAKE_ENTSOE_TOKEN} c {FAKE_EIA_KEY}"

    masked = credentials.mask(text, [SecretStr(FAKE_EIA_KEY), SecretStr(FAKE_ENTSOE_TOKEN)])

    assert masked == f"a {REDACTED} b {REDACTED} c {REDACTED}"


def test_configured_secrets_lists_only_set_keys() -> None:
    settings = Settings(EIA_API_KEY=FAKE_EIA_KEY)  # type: ignore[call-arg]

    secrets = credentials.configured_secrets(settings)

    assert [secret.get_secret_value() for secret in secrets] == [FAKE_EIA_KEY]


# --- command ----------------------------------------------------------------


def invoke() -> tuple[int, list[str], list[dict[str, object]]]:
    """Run the command; return the exit code, stdout lines and parsed log lines."""
    result = runner.invoke(app, ["check-credentials"])
    logs = [json.loads(line) for line in result.stderr.splitlines()]
    return result.exit_code, result.stdout.splitlines(), logs


@pytest.mark.usefixtures("both_keys")
def test_command_prints_ok_for_both_and_exits_zero(router: respx.MockRouter) -> None:
    mock_both_ok(router)

    exit_code, lines, logs = invoke()

    assert exit_code == 0
    assert lines == ["EIA: OK", "ENTSO-E: OK"]
    assert [(log["source"], log["status"]) for log in logs] == [("eia", "OK"), ("entsoe", "OK")]
    assert all(log["run_id"] for log in logs)


@pytest.mark.usefixtures("both_keys")
def test_command_passes_the_timeout_to_the_http_client(
    router: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    mock_both_ok(router)
    recorded: list[float] = []
    real_client = httpx.Client

    def recording_client(*, timeout: float) -> httpx.Client:
        recorded.append(timeout)
        return real_client(timeout=timeout)

    monkeypatch.setattr(httpx, "Client", recording_client)

    exit_code, lines, _ = invoke()

    assert exit_code == 0
    assert lines == ["EIA: OK", "ENTSO-E: OK"]
    assert recorded == [credentials.TIMEOUT_SECONDS]


@pytest.mark.usefixtures("both_keys")
def test_one_failed_source_exits_one_and_the_other_is_still_checked(
    router: respx.MockRouter,
) -> None:
    eia_route(router).respond(403, text=f"invalid key {FAKE_EIA_KEY}")
    entsoe = entsoe_route(router).respond(200, text=ENTSOE_OK_BODY)

    exit_code, lines, _ = invoke()

    assert exit_code == 1
    assert lines == ["EIA: FAIL - rejected (HTTP 403)", "ENTSO-E: OK"]
    assert entsoe.call_count == 1


def test_missing_key_exits_one_and_the_other_source_is_still_checked(
    router: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("ENTSOE_API_TOKEN", FAKE_ENTSOE_TOKEN)
    eia, entsoe = mock_both_ok(router)

    exit_code, lines, logs = invoke()

    assert exit_code == 1
    assert lines[0].startswith("EIA: MISSING - ")
    assert "EIA_API_KEY" in lines[0]
    assert lines[1] == "ENTSO-E: OK"
    assert (eia.call_count, entsoe.call_count) == (0, 1)
    assert logs[0]["status"] == "MISSING"


def test_no_keys_at_all_exits_one(router: respx.MockRouter) -> None:
    mock_both_ok(router)

    exit_code, lines, _ = invoke()

    assert exit_code == 1
    assert [line.split(" - ")[0] for line in lines] == ["EIA: MISSING", "ENTSO-E: MISSING"]


# --- secrets never printed ---------------------------------------------------


@pytest.mark.usefixtures("both_keys")
@pytest.mark.parametrize(
    "mock_failure",
    [
        pytest.param(lambda route: route.respond(403, text=" ".join(FAKE_KEYS)), id="403-echo"),
        pytest.param(lambda route: route.respond(200, text=" ".join(FAKE_KEYS)), id="200-echo"),
        pytest.param(
            lambda route: route.mock(
                side_effect=raising(
                    lambda request: httpx.ConnectError(str(request.url), request=request)
                )
            ),
            id="connect-error",
        ),
        pytest.param(
            lambda route: route.mock(
                side_effect=raising(lambda request: RuntimeError(f"boom {request.url}"))
            ),
            id="unexpected-error",
        ),
    ],
)
def test_keys_never_appear_in_output_or_logs(
    router: respx.MockRouter, mock_failure: object
) -> None:
    assert callable(mock_failure)
    mock_failure(router.get(url__regex=r".*"))

    result = runner.invoke(app, ["check-credentials"])

    assert result.exit_code == 1
    assert result.exception is None or isinstance(result.exception, SystemExit)
    assert "Traceback" not in result.output
    assert_no_key(result.stdout, result.stderr)


@pytest.mark.usefixtures("both_keys")
def test_printed_lines_are_masked_even_if_a_reason_held_a_key(
    router: respx.MockRouter, monkeypatch: pytest.MonkeyPatch
) -> None:
    def leaky_check(
        check: credentials.SourceCheck, _settings: Settings, _client: httpx.Client
    ) -> CheckResult:
        return CheckResult(check.source, Status.FAIL, f"leaked {FAKE_EIA_KEY} {FAKE_ENTSOE_TOKEN}")

    monkeypatch.setattr(credentials, "check_source", leaky_check)

    result = runner.invoke(app, ["check-credentials"])

    assert result.exit_code == 1
    assert_no_key(result.stdout, result.stderr)
    assert f"EIA: FAIL - leaked {REDACTED} {REDACTED}" in result.stdout.splitlines()
