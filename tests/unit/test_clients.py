import pytest
import requests

from ingestion.nifi_client import NifiClient, NifiDeliveryError
from ingestion.usgs_client import UsgsClient, UsgsFetchError


class FakeResponse:
    def __init__(self, status_code=200, payload=None, text="", headers=None):
        self.status_code = status_code
        self._payload = payload
        self.text = text
        self.headers = headers or {}

    def json(self):
        if isinstance(self._payload, Exception):
            raise self._payload
        return self._payload


class FakeSession:
    def __init__(self, responses):
        self.responses = list(responses)
        self.calls = []

    def get(self, url, timeout=None):
        self.calls.append(("GET", url, timeout))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    def post(self, url, json=None, headers=None, timeout=None):
        self.calls.append(("POST", url, timeout, json, headers))
        response = self.responses.pop(0)
        if isinstance(response, Exception):
            raise response
        return response

    @property
    def headers(self):
        return {}


FEATURE_COLLECTION = {
    "type": "FeatureCollection",
    "features": [{"id": "us1"}],
}


def make_client(session, retries=2):
    sleeps = []
    client = UsgsClient(
        "https://example.invalid/feed.geojson",
        timeout_seconds=5,
        max_retries=retries,
        backoff_seconds=1.0,
        session=session,
        sleep=sleeps.append,
    )
    return client, sleeps


def test_usgs_client_retries_then_succeeds():
    session = FakeSession([requests.ConnectionError("boom"), FakeResponse(200, FEATURE_COLLECTION)])
    client, sleeps = make_client(session)
    payload = client.fetch()
    assert payload == FEATURE_COLLECTION
    assert len(session.calls) == 2
    assert sleeps == [1.0]


def test_usgs_client_raises_after_exhausting_retries():
    session = FakeSession([FakeResponse(503), FakeResponse(503), FakeResponse(503)])
    client, sleeps = make_client(session, retries=2)
    with pytest.raises(UsgsFetchError, match="unavailable"):
        client.fetch()
    assert len(session.calls) == 3
    assert sleeps == [1.0, 2.0]


def test_usgs_client_rejects_non_featurecollection():
    session = FakeSession([FakeResponse(200, {"type": "Feature"})])
    client, _ = make_client(session, retries=0)
    with pytest.raises(UsgsFetchError, match="FeatureCollection"):
        client.fetch()


def test_usgs_client_rejects_invalid_json():
    session = FakeSession([FakeResponse(200, ValueError("bad json"))])
    client, _ = make_client(session, retries=0)
    with pytest.raises(UsgsFetchError, match="valid JSON"):
        client.fetch()


def test_nifi_client_retries_5xx_then_succeeds():
    sleeps = []
    session = FakeSession([FakeResponse(500, text="down"), FakeResponse(200)])
    client = NifiClient(
        "http://nifi:8082/contentListener",
        "http://nifi:8082/dlqListener",
        timeout_seconds=5,
        max_retries=2,
        backoff_seconds=1.0,
        session=session,
        sleep=sleeps.append,
    )
    client.post_event({"event_id": "us1"})
    assert len(session.calls) == 2
    assert sleeps == [1.0]


def test_nifi_client_does_not_retry_4xx():
    session = FakeSession([FakeResponse(400, text="bad request")])
    client = NifiClient(
        "http://nifi:8082/contentListener",
        "http://nifi:8082/dlqListener",
        timeout_seconds=5,
        max_retries=2,
        session=session,
        sleep=lambda _: None,
    )
    with pytest.raises(NifiDeliveryError, match="400"):
        client.post_event({"event_id": "us1"})
    assert len(session.calls) == 1
