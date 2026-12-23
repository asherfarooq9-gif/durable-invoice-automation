"""Client for the payment provider. It makes one attempt per call; Temporal owns the retries."""

import asyncio
from typing import Literal

import httpx
from pydantic import BaseModel

from invoiceflow.domain import PaymentReceipt


class Charge(BaseModel):
    """One line of the provider's own records."""

    seq: int
    charge_id: str
    reference: str | None
    amount_minor: int
    currency: str
    state: Literal["captured", "refunded", "voided"]
    requests: int


class PaymentDeclined(Exception):
    """The provider said no, and nothing was charged."""


class PaymentRefused(Exception):
    """The provider will never accept this request. A person has to look at it."""


class PaymentUncertain(Exception):
    """No usable answer: the money may or may not have moved. Safe to repeat with the same key only."""


class PaymentClient:
    def __init__(self, http: httpx.AsyncClient, api_key: str, timeout_seconds: float) -> None:
        self._http = http
        self._headers = {"Authorization": f"Bearer {api_key}"}
        self._timeout = timeout_seconds

    async def _send(
        self,
        method: str,
        path: str,
        *,
        key: str | None = None,
        json: dict[str, object] | None = None,
        params: dict[str, int] | None = None,
    ) -> httpx.Response:
        headers = self._headers | ({"Idempotency-Key": key} if key else {})
        try:
            async with asyncio.timeout(self._timeout):
                response = await self._http.request(method, path, headers=headers, json=json, params=params)
        except (TimeoutError, httpx.TransportError) as error:
            raise PaymentUncertain(f"no answer from provider: {error!r}") from error
        if response.status_code == 402:
            raise PaymentDeclined("provider declined the payment")
        if response.status_code == 429 or response.status_code >= 500:
            raise PaymentUncertain(f"provider answered {response.status_code}")
        if response.status_code >= 400:
            raise PaymentRefused(f"provider answered {response.status_code}: {response.text[:200]}")
        return response

    async def charge(
        self, key: str, *, reference: str, amount_minor: int, currency: str, iban: str
    ) -> PaymentReceipt:
        body: dict[str, object] = {
            "reference": reference,
            "amount_minor": amount_minor,
            "currency": currency,
            "iban": iban,
        }
        response = await self._send("POST", "/v1/charges", key=key, json=body)
        return PaymentReceipt.model_validate(response.json())

    async def void(self, key: str) -> str:
        """Make sure this key holds no money: "refunded" if it was charged, "voided" if it never was."""
        response = await self._send("POST", "/v1/voids", key=key)
        return str(response.json()["state"])

    async def settlement(self, page_size: int = 1000) -> list[Charge]:
        charges: list[Charge] = []
        while True:
            after = charges[-1].seq if charges else 0
            response = await self._send("GET", "/v1/charges", params={"after": after, "limit": page_size})
            page = [Charge.model_validate(item) for item in response.json()]
            charges += page
            if len(page) < page_size:
                return charges
