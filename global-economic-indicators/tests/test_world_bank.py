import httpx
import pytest

from global_indicators.config import INDICATOR_UNITS, YearRange
from global_indicators.world_bank import WorldBankClient, WorldBankError, retry_after


def envelope(rows, *, page=1, pages=1, size=2, total=None, observation=False):
    metadata = {
        "page": page,
        "pages": pages,
        "per_page": str(size),
        "total": len(rows) if total is None else total,
    }
    if observation:
        metadata.update({"lastupdated": "2025-04-01", "sourceid": "2"})
    return [metadata, rows]


def client(handler, **options):
    return httpx.Client(
        base_url="https://example.test/v2/",
        transport=httpx.MockTransport(handler),
        **options,
    )


def test_pagination_handles_string_per_page_and_checks_all_records():
    requested = []

    def handler(request):
        page = int(request.url.params["page"])
        requested.append(page)
        return httpx.Response(
            200,
            json=envelope(
                [{"id": "A"}, {"id": "B"}] if page == 1 else [{"id": "C"}],
                page=page,
                pages=2,
                total=3,
            ),
        )

    with client(handler) as http:
        api = WorldBankClient(http, page_size=2, min_interval=0)
        rows = [row["id"] for page in api.pages("country") for row in page.rows]

    assert requested == [1, 2]
    assert rows == ["A", "B", "C"]


@pytest.mark.parametrize(
    ("payload", "error"),
    [
        ([{"message": [{"key": "Invalid value"}]}], "Invalid value"),
        (envelope([{"id": "A"}], page=2), "Inconsistent pagination"),
        (envelope([{"id": "A"}], pages=2, total=4), "Unexpected number"),
        (envelope([], total=0), "empty dataset"),
    ],
)
def test_rejects_api_error_or_incomplete_page(payload, error):
    with client(lambda _: httpx.Response(200, json=payload)) as http:
        with pytest.raises(WorldBankError, match=error):
            list(WorldBankClient(http, min_interval=0).pages("country"))


def test_rejects_page_metadata_change():
    def handler(request):
        page = int(request.url.params["page"])
        payload = envelope([{"id": "X"}, {"id": "Y"}], page=page, pages=2, total=3 + (page == 2))
        return httpx.Response(200, json=payload)

    with client(handler) as http:
        with pytest.raises(WorldBankError, match="metadata changed"):
            list(WorldBankClient(http, min_interval=0).pages("country"))


def test_retries_transport_errors_and_respects_rate_limit(monkeypatch):
    delays = []
    attempts = 0
    monkeypatch.setattr("global_indicators.world_bank.time.sleep", delays.append)

    def handler(request):
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise httpx.ReadTimeout("timed out", request=request)
        if attempts == 2:
            return httpx.Response(429, headers={"Retry-After": "6"})
        return httpx.Response(200, json=envelope([{"id": "A"}]))

    with client(handler) as http:
        assert len(list(WorldBankClient(http, min_interval=0).pages("country"))) == 1
    assert attempts == 3
    backoff = [delay for delay in delays if delay > 0]
    assert len(backoff) == 2
    assert 1 <= backoff[0] <= 1.5
    assert backoff[1] == 6


@pytest.mark.parametrize(
    ("status", "header", "match", "attempts"),
    [
        (403, None, "HTTP 403", 1),
        (429, "900", "exceeds retry budget", 1),
        (503, None, "after 2 attempts", 2),
    ],
)
def test_retries_are_bounded(monkeypatch, status, header, match, attempts):
    monkeypatch.setattr("global_indicators.world_bank.time.sleep", lambda _: None)
    seen = []

    def handler(request):
        seen.append(request)
        return httpx.Response(status, headers={"Retry-After": header} if header else {})

    with client(handler) as http:
        with pytest.raises(WorldBankError, match=match):
            list(WorldBankClient(http, min_interval=0, attempts=2).pages("country"))
    assert len(seen) == attempts


def test_retry_after_accepts_http_date():
    assert retry_after("Wed, 01 Jan 2099 00:00:00 GMT") > 120
    assert retry_after("Sat, 01 Jan 2000 00:00:00 GMT") == 0
    assert retry_after("unparseable") == 0


@pytest.mark.parametrize("duplicate", [False, True])
def test_extraction_resolves_blank_code_preserves_null_and_rejects_duplicates(duplicate):
    def handler(request):
        path = request.url.path
        code = path.split("/")[-1]
        if path.endswith("/country"):
            payload = envelope(
                [
                    {
                        "id": "HIC",
                        "iso2Code": "XD",
                        "name": "High income",
                        "region": {"id": "NA", "value": "Aggregates"},
                        "incomeLevel": {"value": "Aggregates"},
                    }
                ]
            )
        elif "/country/all/" in path:
            row = {
                "countryiso3code": "",
                "country": {"id": "XD"},
                "date": "2023",
                "indicator": {"id": code},
                "value": None,
            }
            payload = envelope([row, row] if duplicate else [row], observation=True)
        else:
            payload = envelope([{"id": code, "name": code, "source": {"id": "2"}}])
        return httpx.Response(200, json=payload)

    with client(handler) as http:
        api = WorldBankClient(http, min_interval=0)
        if duplicate:
            with pytest.raises(WorldBankError, match="Duplicate observation"):
                api.extract(YearRange(2023, 2023))
        else:
            result = api.extract(YearRange(2023, 2023))
            assert len(result.observations) == 4
            for code in INDICATOR_UNITS:
                value, raw = result.observations[("HIC", code, 2023)]
                assert value is None
                assert raw["countryiso3code"] == ""
