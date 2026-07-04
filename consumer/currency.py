import logging
import time
from dataclasses import dataclass
from decimal import Decimal

import requests

logger = logging.getLogger(__name__)


class RateUnavailableError(Exception):
    """Raised when a rate cannot be resolved (no fresh rate and no cached fallback)."""


class UnknownCurrencyError(Exception):
    """Raised when the requested currency is not present in the rate table."""


@dataclass(frozen=True)
class ConversionResult:
    amount_usd: Decimal
    fx_rate: Decimal
    fx_rate_is_stale: bool


class CurrencyConverter:
    """Converts arbitrary currency amounts to USD.

    Fetches a table of rates (per 1 USD) from an external API and caches it.
    If the API is unavailable, it falls back to the last known (stale) rates so
    that event processing is never blocked by a flaky rate provider.
    """

    def __init__(
        self,
        api_url: str,
        cache_ttl_seconds: int = 3600,
        http_get=requests.get,
        clock=time.monotonic,
    ) -> None:
        self._api_url = api_url
        self._cache_ttl = cache_ttl_seconds
        self._http_get = http_get
        self._clock = clock
        self._rates: dict[str, Decimal] = {"USD": Decimal("1")}
        self._fetched_at: float | None = None

    def _cache_is_fresh(self) -> bool:
        return (
            self._fetched_at is not None
            and (self._clock() - self._fetched_at) < self._cache_ttl
        )

    def _refresh(self) -> None:
        """Fetch rates from the API and update the cache."""
        try:
            response = self._http_get(self._api_url, timeout=5)
            response.raise_for_status()
            payload = response.json()
            rates = payload.get("rates") or {}
            if not rates:
                raise ValueError("empty rates table")
            self._rates = {code: Decimal(str(value)) for code, value in rates.items()}
            self._rates.setdefault("USD", Decimal("1"))
            self._fetched_at = self._clock()
            logger.info("Refreshed currency rates (%d currencies)", len(self._rates))
        except Exception as exc:
            if self._fetched_at is None:
                logger.error("Rate lookup failed and no cached rates available: %s", exc)
                raise RateUnavailableError(str(exc)) from exc
            logger.warning("Rate lookup failed, using stale cached rates: %s", exc)

    def _get_rate(self, currency: str) -> tuple[Decimal, bool]:
        stale = not self._cache_is_fresh()
        if stale:
            self._refresh()
            stale = not self._cache_is_fresh()
        try:
            return self._rates[currency], stale
        except KeyError as exc:
            raise UnknownCurrencyError(currency) from exc

    def to_usd(self, amount: Decimal, currency: str) -> ConversionResult:
        """Convert `amount` in `currency` to USD.

        Rates are expressed as units of `currency` per 1 USD, so we divide.
        """
        currency = currency.upper()
        if currency == "USD":
            return ConversionResult(
                amount_usd=Decimal(amount).quantize(Decimal("0.0001")),
                fx_rate=Decimal("1"),
                fx_rate_is_stale=False,
            )

        rate, is_stale = self._get_rate(currency)
        if rate <= 0:
            raise RateUnavailableError(f"non-positive rate for {currency}")

        return ConversionResult(
            amount_usd=(Decimal(amount) / rate).quantize(Decimal("0.0001")),
            fx_rate=rate,
            fx_rate_is_stale=is_stale,
        )
