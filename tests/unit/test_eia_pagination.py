"""EIA pagination, total check and envelope (specs/002, T5b; FR-4, AC-4, AC-19).

Recorded fixtures prove the response shape; hand-built bodies, with a fake key, prove the edge
cases. No network, no real sleep.
"""

import io
import json
import traceback
from collections.abc import Callable, Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import httpx
import pytest
import respx
from pydantic import SecretStr

from gridcarbon.coverage import Stream
from gridcarbon.logging import configure_logging
from gridcarbon.sources.eia.client import Chunk, EiaClient, EiaError, KeyEchoError
from gridcarbon.sources.eia.config import MAX_PAGES, PAGE_LENGTH
from gridcarbon.sources.eia.models import EnvelopeError, parse_envelope
from gridcarbon.sources.eia.planner import FUEL_TYPE, INTERCHANGE, REGION_REALISED
from gridcarbon.windows import TimeWindow

FAKE_KEY = "fake/eia+key=000000"
FIXTURES = Path(__file__).resolve().parents[1] / "fixtures" / "eia"
# Labels 2025-01-15T19..T21 of the recorded fixtures (`docs/sources.md`).
RECORDED = TimeWindow(datetime(2025, 1, 15, 18, tzinfo=UTC), datetime(2025, 1, 15, 21, tzinfo=UTC))
RECORDED_LENGTH = 10
WARNING = (
    b'{"warnings":[{"warning":"incomplete return","description":"x"}],'
    b'"response":{"total":"1","data":[{"period":"2025-01-15T19"}]}}'
)

Handler = Callable[[httpx.Request], httpx.Response]


class FakeTime:
    """A clock that moves only when something sleeps."""

    def __init__(self) -> None:
        self.now = 1000.0
        self.sleeps: list[float] = []

    def clock(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class Eia:
    """A mocked EIA route that answers each request by its `offset`."""

    def __init__(self, router: respx.MockRouter, stream: Stream) -> None:
        self.route = router.get(
            host="api.eia.gov", path=f"/v2/electricity/rto/{stream.route}/data/"
        )
        self.requests: list[httpx.Request] = []

    def answer(self, handler: Handler) -> None:
        def side_effect(request: httpx.Request) -> httpx.Response:
            self.requests.append(request)
            return handler(request)

        self.route.mock(side_effect=side_effect)

    def answer_pages(self, *bodies: bytes | httpx.Response) -> None:
        """Answer successive requests with `bodies`; a request too many fails the test."""
        remaining = iter(bodies)

        def handler(request: httpx.Request) -> httpx.Response:
            body = next(remaining)
            return body if isinstance(body, httpx.Response) else httpx.Response(200, content=body)

        self.answer(handler)

    def offsets(self) -> list[str]:
        return [request.url.params["offset"] for request in self.requests]


def offset_of(request: httpx.Request) -> int:
    return int(request.url.params["offset"])


def page_body(total: object, rows: int, *, first: int = 0) -> bytes:
    data = [{"period": "2025-01-15T19", "n": first + index} for index in range(rows)]
    return json.dumps({"response": {"total": total, "data": data}}).encode()


@pytest.fixture
def time() -> FakeTime:
    return FakeTime()


@pytest.fixture
def router() -> Iterator[respx.MockRouter]:
    with respx.mock(assert_all_mocked=True, assert_all_called=False) as router:
        yield router


@pytest.fixture
def client(time: FakeTime) -> Iterator[EiaClient]:
    with httpx.Client() as http:
        yield EiaClient(http, SecretStr(FAKE_KEY), clock=time.clock, sleep=time.sleep)


@pytest.fixture
def logs() -> io.StringIO:
    buffer = io.StringIO()
    configure_logging(level="DEBUG", stream=buffer)
    return buffer


def failure_of(client: EiaClient, stream: Stream = FUEL_TYPE, **kwargs: int) -> EiaError:
    with pytest.raises(EiaError) as caught:
        client.fetch_chunk(stream, RECORDED, **kwargs)
    return caught.value


def assert_clean(error: EiaError, logs: io.StringIO) -> None:
    """No key, URL or body anywhere in the error, its chain or the logs."""
    texts = [
        logs.getvalue(),
        str(error),
        repr(vars(error)),
        "".join(traceback.format_exception(error)),
    ]
    for text in texts:
        assert FAKE_KEY not in text
        assert "api_key" not in text
        assert "api.eia.gov" not in text
        assert "2025-01-15" not in text
    assert error.__cause__ is None


# --- recorded multi-page responses (AC-4) --------------------------------------


def recorded_pages(name: str) -> dict[int, bytes]:
    """Recorded page bodies of `name` by the offset they were requested with."""
    pages: dict[int, bytes] = {}
    for params_file in sorted(FIXTURES.glob(f"{name}_paged_p*.params.json")):
        params = dict(json.loads(params_file.read_text(encoding="utf-8"))["params"])
        body_file = params_file.with_name(params_file.name.replace(".params.json", ".json"))
        pages[int(params["offset"])] = body_file.read_bytes()
    return pages


def recorded_params(name: str, page: int) -> list[tuple[str, str]]:
    document = json.loads((FIXTURES / f"{name}_paged_p{page}.params.json").read_text("utf-8"))
    return [(key, value) for key, value in document["params"]]


def rows_of(body: bytes) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = json.loads(body)["response"]["data"]
    return rows


@pytest.mark.parametrize(
    ("name", "stream", "pages", "total"),
    [("fuel_type_data", FUEL_TYPE, 6, 51), ("interchange_data", INTERCHANGE, 4, 39)],
)
def test_a_recorded_multi_page_read_equals_the_single_page_read(
    client: EiaClient,
    router: respx.MockRouter,
    time: FakeTime,
    name: str,
    stream: Stream,
    pages: int,
    total: int,
) -> None:
    by_offset = recorded_pages(name)
    assert len(by_offset) == pages
    # Every recorded page, the last one included, carries the "incomplete return" warning.
    assert all(
        json.loads(body)["warnings"][0]["warning"] == "incomplete return"
        for body in by_offset.values()
    )
    eia = Eia(router, stream)
    eia.answer(lambda request: httpx.Response(200, content=by_offset[offset_of(request)]))

    chunk = client.fetch_chunk(stream, RECORDED, length=RECORDED_LENGTH)

    assert chunk.total == total
    assert [page.offset for page in chunk.pages] == list(by_offset)
    assert [page.body for page in chunk.pages] == list(by_offset.values())
    single = rows_of((FIXTURES / f"{name}_p1.json").read_bytes())
    assert [row for page in chunk.pages for row in rows_of(page.body)] == single
    assert len(single) == total
    # The requests are the recorded ones, plus the key (AC-4, AC-15).
    assert len(eia.requests) == pages
    for number, request in enumerate(eia.requests, start=1):
        sent = [item for item in request.url.params.multi_items() if item[0] != "api_key"]
        assert sent == recorded_params(name, number)
    # Every page was throttled (NFR-1): one second between request starts.
    assert time.sleeps == [1.0] * (pages - 1)


def test_the_recorded_single_page_has_no_warning_and_is_one_request(
    client: EiaClient, router: respx.MockRouter
) -> None:
    body = (FIXTURES / "fuel_type_data_p1.json").read_bytes()
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(body)

    chunk = client.fetch_chunk(FUEL_TYPE, RECORDED)

    assert chunk == Chunk(total=51, pages=(chunk.pages[0],))
    assert chunk.pages[0].body == body
    assert eia.offsets() == ["0"]


def test_a_complete_page_with_the_warning_does_not_fail_or_retry(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(WARNING)

    assert client.fetch_chunk(FUEL_TYPE, RECORDED).total == 1
    assert len(eia.requests) == 1


# --- paging rules (FR-4) -------------------------------------------------------


def test_offset_advances_by_the_rows_received_not_by_the_length(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body("7", 3), page_body("7", 1), page_body("7", 3))

    chunk = client.fetch_chunk(FUEL_TYPE, RECORDED, length=5)

    assert eia.offsets() == ["0", "3", "4"]
    assert [page.offset for page in chunk.pages] == [0, 3, 4]
    assert {request.url.params["length"] for request in eia.requests} == {"5"}


def test_a_chunk_that_ends_on_a_page_boundary_asks_for_no_extra_page(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body("10", 5), page_body("10", 5, first=5))

    assert client.fetch_chunk(FUEL_TYPE, RECORDED, length=5).total == 10
    assert len(eia.requests) == 2


def test_total_zero_is_a_valid_empty_chunk(client: EiaClient, router: respx.MockRouter) -> None:
    eia = Eia(router, REGION_REALISED)
    eia.answer_pages(page_body("0", 0))

    chunk = client.fetch_chunk(REGION_REALISED, RECORDED)

    assert chunk.total == 0
    assert len(chunk.pages) == 1


def test_rows_with_total_zero_fail(client: EiaClient, router: respx.MockRouter) -> None:
    Eia(router, FUEL_TYPE).answer_pages(page_body("0", 1))

    assert "more rows than total" in str(failure_of(client))


@pytest.mark.parametrize(
    ("pages", "reason"),
    [
        ((page_body("10", 5), page_body("10", 0)), "empty before total"),  # empty last page
        ((page_body("10", 0),), "empty before total"),
        ((page_body("10", 5), page_body("10", 6)), "more rows than total"),
        ((page_body("10", 11),), "more rows than total"),
        ((page_body("10", 5), page_body("12", 5)), "total changed"),
    ],
)
def test_a_count_that_does_not_match_total_fails_the_chunk(
    client: EiaClient, router: respx.MockRouter, pages: tuple[bytes, ...], reason: str
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(*pages)

    error = failure_of(client, length=5)

    assert reason in str(error)
    assert len(eia.requests) == len(pages)  # it stopped at the page that failed


@pytest.mark.parametrize(
    "total", ['"abc"', '"1.5"', '"-1"', '" 5"', '""', '"٣"', "-1", "5.5", "true", "null", "[]"]
)
def test_a_total_that_is_not_a_count_fails_the_chunk(
    client: EiaClient, router: respx.MockRouter, logs: io.StringIO, total: str
) -> None:
    body = f'{{"response":{{"total":{total},"data":[]}}}}'.encode()
    Eia(router, FUEL_TYPE).answer_pages(body)

    error = failure_of(client)

    assert "invalid response envelope" in str(error)
    assert_clean(error, logs)


def test_total_as_an_integer_is_accepted(client: EiaClient, router: respx.MockRouter) -> None:
    Eia(router, FUEL_TYPE).answer_pages(page_body(2, 2))

    assert client.fetch_chunk(FUEL_TYPE, RECORDED).total == 2


# --- page cap (D-48) -----------------------------------------------------------


def test_a_total_that_needs_too_many_pages_fails_after_the_first_request(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body(str(10**12), PAGE_LENGTH))

    error = failure_of(client)

    assert "too many pages" in str(error)
    assert len(eia.requests) == 1


def test_the_largest_total_within_the_cap_is_accepted(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer(lambda request: httpx.Response(200, content=page_body(str(MAX_PAGES), 1)))

    assert len(client.fetch_chunk(FUEL_TYPE, RECORDED, length=1).pages) == MAX_PAGES


def test_total_one_page_over_the_cap_fails(client: EiaClient, router: respx.MockRouter) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body(str(MAX_PAGES + 1), 1))

    assert "too many pages" in str(failure_of(client, length=1))
    assert len(eia.requests) == 1


def test_short_pages_cannot_loop_past_the_cap(client: EiaClient, router: respx.MockRouter) -> None:
    # `total` fits the cap at length 10, but the server keeps sending one row.
    eia = Eia(router, FUEL_TYPE)
    eia.answer(
        lambda request: httpx.Response(200, content=page_body("400", 1, first=offset_of(request)))
    )

    error = failure_of(client, length=10)

    assert "too many pages" in str(error)
    assert len(eia.requests) == MAX_PAGES


# --- every page goes through `fetch` (NFR-1..3, AC-17, AC-19) -------------------


def test_a_retried_page_is_throttled_and_counted_once(
    client: EiaClient, router: respx.MockRouter, time: FakeTime
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body("2", 1), httpx.Response(503), page_body("2", 1, first=1))

    chunk = client.fetch_chunk(FUEL_TYPE, RECORDED, length=1)

    assert [page.offset for page in chunk.pages] == [0, 1]
    assert eia.offsets() == ["0", "1", "1"]
    assert len(time.sleeps) == 2  # one throttle wait or backoff per request after the first


def test_a_failed_second_page_fails_the_chunk_without_leaking(
    client: EiaClient, router: respx.MockRouter, logs: io.StringIO
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(page_body("2", 1), httpx.Response(400, content=b"2025-01-15 secret body"))

    error = failure_of(client, length=1)

    assert error.status_code == 400
    assert len(eia.requests) == 2
    assert_clean(error, logs)
    assert "secret body" not in str(error)


def test_the_key_echoed_on_a_later_page_aborts_the_chunk(
    client: EiaClient, router: respx.MockRouter
) -> None:
    eia = Eia(router, FUEL_TYPE)
    echo = page_body("2", 1, first=1).replace(b'"n"', f'"{FAKE_KEY}"'.encode())
    eia.answer_pages(page_body("2", 1), echo)

    with pytest.raises(KeyEchoError) as caught:
        client.fetch_chunk(FUEL_TYPE, RECORDED, length=1)

    assert FAKE_KEY not in str(caught.value)


# --- envelope (D-30, AC-19) ----------------------------------------------------


@pytest.mark.parametrize(
    "body",
    [
        b"",
        b"not json",
        b"[]",
        b"null",
        b"{}",
        b'{"response":[]}',
        b'{"response":{"data":[]}}',
        b'{"response":{"total":"0"}}',
        b'{"response":{"total":"0","data":{}}}',
        b'{"response":{"total":"1","data":[1]}}',
        b'{"response":{"total":"1","data":["a"]}}',
        b'{"error":"bad","response":{"total":"0","data":[]}}',
        b'{"response":{"total":"0","data":[]},"error":null}',
        b'{"response":{"total":"\xff","data":[]}}',  # not UTF-8
    ],
)
def test_an_invalid_envelope_fails_the_chunk(
    client: EiaClient, router: respx.MockRouter, logs: io.StringIO, body: bytes
) -> None:
    eia = Eia(router, FUEL_TYPE)
    eia.answer_pages(body)

    error = failure_of(client)

    assert "invalid response envelope" in str(error)
    assert error.error_type in {"ValidationError", "UnicodeDecodeError"}
    assert len(eia.requests) == 1
    assert_clean(error, logs)


def test_an_invalid_envelope_on_page_two_fails_the_chunk(
    client: EiaClient, router: respx.MockRouter
) -> None:
    Eia(router, FUEL_TYPE).answer_pages(page_body("2", 1), b'{"response":{"total":"2"}}')

    assert "invalid response envelope" in str(failure_of(client, length=1))


def test_unknown_fields_and_the_warning_are_ignored() -> None:
    envelope = parse_envelope(WARNING)

    assert envelope.response.total == 1
    assert envelope.response.data == [{"period": "2025-01-15T19"}]


def test_the_envelope_error_holds_no_input() -> None:
    with pytest.raises(EnvelopeError) as caught:
        parse_envelope(b'{"response":{"total":"secret-value","data":[]}}')

    assert "secret-value" not in str(caught.value)
    assert "secret-value" not in repr(vars(caught.value))
    assert caught.value.__context__ is None
