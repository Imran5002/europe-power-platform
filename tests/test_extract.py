from datetime import date

import pytest
import requests

from power import extract


def body(endpoint="price", n=1):
    return {"schema_version": "2.0", "endpoint": endpoint, "interval_minutes": 60, "unit": "EUR / MWh",
            "generated_at": "2025-01-01T00:00:00+01:00", "series": [],
            "data": [{"timestamp": "2025-01-01T00:00:00+01:00", "values": {}}] * n}


class Response:
    def __init__(self, status, payload=None, headers=None):
        self.status_code, self._p, self.headers = status, payload, headers or {}

    def json(self):
        return self._p

    def raise_for_status(self):
        raise requests.HTTPError(str(self.status_code))


class Session:
    def __init__(self, *replies):
        self.replies, self.calls = list(replies), 0

    def get(self, *a, **k):
        self.calls += 1
        r = self.replies.pop(0)
        if isinstance(r, Exception):
            raise r
        return r


def test_year_chunks_cover_range_without_overlap():
    assert extract.year_chunks(date(2023, 6, 1), date(2025, 2, 1)) == [
        (date(2023, 6, 1), date(2023, 12, 31)), (date(2024, 1, 1), date(2024, 12, 31)),
        (date(2025, 1, 1), date(2025, 2, 1))]


def test_rate_limit_waits_as_long_as_the_api_asks():
    waits = []
    s = Session(Response(429, headers={"Retry-After": "17"}), Response(200, body()))
    assert extract.fetch(s, "price", {}, sleep=waits.append)["endpoint"] == "price"
    assert waits == [18]


def test_network_errors_are_retried_then_reported():
    s = Session(*[requests.ConnectionError()] * 3)
    with pytest.raises(RuntimeError, match="gave up after 3"):
        extract.fetch(s, "price", {}, attempts=3, sleep=lambda _: None)


def test_bad_request_is_not_retried():
    s = Session(Response(404))
    with pytest.raises(requests.HTTPError):
        extract.fetch(s, "price", {}, sleep=lambda _: None)
    assert s.calls == 1


@pytest.mark.parametrize("change", [{"schema_version": "3.0"}, {"data": []}, {"endpoint": "other"}])
def test_changed_api_shape_stops_the_run(change):
    with pytest.raises(extract.SchemaChanged):
        extract.validate({**body(), **change}, "price")


def test_backfill_resumes_by_skipping_existing_files(tmp_path, monkeypatch):
    monkeypatch.setattr(extract, "SECONDS_BETWEEN_CALLS", 0)
    calls = []
    monkeypatch.setattr(extract, "fetch", lambda s, e, p: calls.append(p) or body())
    chunks = [(date(2024, 1, 1), date(2024, 12, 31))]
    assert extract.run_endpoint("price", chunks, False, tmp_path) == len(extract.COUNTRIES)
    assert extract.run_endpoint("price", chunks, False, tmp_path) == 0
    assert not list(tmp_path.rglob("*.tmp"))
