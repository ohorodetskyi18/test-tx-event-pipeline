from decimal import Decimal

import pytest

from consumer.currency import (
    CurrencyConverter,
    RateUnavailableError,
    UnknownCurrencyError,
)


class FakeResponse:
    def __init__(self, payload: dict):
        self._payload = payload

    def raise_for_status(self):
        return None

    def json(self):
        return self._payload


def make_get(rates: dict):
    def _get(url, timeout=None):
        return FakeResponse({"rates": rates})

    return _get


def failing_get(url, timeout=None):
    raise ConnectionError("rate API down")


def test_converts_eur_to_usd_with_known_rate():
    converter = CurrencyConverter(
        api_url="http://fake", http_get=make_get({"USD": 1, "EUR": 0.9})
    )
    result = converter.to_usd(Decimal("90"), "EUR")
    assert result.amount_usd == Decimal("100.0000")
    assert result.fx_rate == Decimal("0.9")
    assert result.fx_rate_is_stale is False


def test_usd_is_identity_without_lookup():
    converter = CurrencyConverter(api_url="http://fake", http_get=failing_get)
    result = converter.to_usd(Decimal("42.5"), "USD")
    assert result.amount_usd == Decimal("42.5000")
    assert result.fx_rate == Decimal("1")
    assert result.fx_rate_is_stale is False


def test_falls_back_to_cached_rate_when_api_unavailable():
    calls = {"n": 0}

    def flaky_get(url, timeout=None):
        calls["n"] += 1
        if calls["n"] == 1:
            return FakeResponse({"rates": {"USD": 1, "EUR": 0.9}})
        raise ConnectionError("rate API down")

    converter = CurrencyConverter(
        api_url="http://fake", cache_ttl_seconds=0, http_get=flaky_get
    )

    first = converter.to_usd(Decimal("90"), "EUR")
    assert first.amount_usd == Decimal("100.0000")

    second = converter.to_usd(Decimal("45"), "EUR")
    assert second.amount_usd == Decimal("50.0000")
    assert second.fx_rate_is_stale is True
    assert calls["n"] == 2


def test_raises_when_no_rate_and_no_cache():
    converter = CurrencyConverter(api_url="http://fake", http_get=failing_get)
    with pytest.raises(RateUnavailableError):
        converter.to_usd(Decimal("10"), "EUR")


def test_unknown_currency_raises():
    converter = CurrencyConverter(
        api_url="http://fake", http_get=make_get({"USD": 1, "EUR": 0.9})
    )
    with pytest.raises(UnknownCurrencyError):
        converter.to_usd(Decimal("10"), "XYZ")
