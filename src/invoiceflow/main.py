"""Service entry points: `python -m invoiceflow.main api | worker | provider`."""

import asyncio
import logging
import signal
import sys
from datetime import timedelta

import httpx
import uvicorn
from fastapi import FastAPI
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter
from temporalio.worker import Worker

from invoiceflow.activities import Activities
from invoiceflow.api import create_api
from invoiceflow.config import ApiSettings, ProviderSettings, TemporalSettings, WorkerSettings
from invoiceflow.db import create_pool
from invoiceflow.errors import StopOnPermanentErrors
from invoiceflow.log import configure_logging
from invoiceflow.payments import PaymentClient
from invoiceflow.provider import create_provider, seeded_faults
from invoiceflow.store import Store
from invoiceflow.web import create_app
from invoiceflow.workflow import InvoiceWorkflow

PORT = 8000
SHUTDOWN_GRACE = timedelta(seconds=15)
logger = logging.getLogger(__name__)


async def connect(settings: TemporalSettings) -> Client:
    return await Client.connect(
        settings.temporal_address,
        namespace=settings.temporal_namespace,
        data_converter=pydantic_data_converter,
    )


def server(app: FastAPI) -> uvicorn.Server:
    config = uvicorn.Config(
        app,
        host="0.0.0.0",  # noqa: S104 - inside a container
        port=PORT,
        log_config=None,
        access_log=False,
        timeout_graceful_shutdown=int(SHUTDOWN_GRACE.total_seconds()),
    )
    return uvicorn.Server(config)


async def run_api() -> None:
    settings = ApiSettings()
    async with create_pool(settings.database_url.get_secret_value()) as pool:
        await server(create_api(settings, Store(pool), await connect(settings))).serve()


async def run_provider() -> None:
    settings = ProviderSettings()
    async with create_pool(settings.database_url.get_secret_value()) as pool:
        app = create_provider(
            pool,
            settings.provider_api_key.get_secret_value(),
            seeded_faults(settings.fault_seed, settings.fault_percent),
            settings.hang_seconds,
        )
        await server(app).serve()


def build_worker(client: Client, activities: Activities, task_queue: str, max_activities: int) -> Worker:
    return Worker(
        client,
        task_queue=task_queue,
        workflows=[InvoiceWorkflow],
        activities=[
            activities.receive_invoice,
            activities.extract_invoice,
            activities.validate_invoice,
            activities.match_invoice,
            activities.assess_risk,
            activities.request_approval,
            activities.record_decision,
            activities.apply_decision,
            activities.recheck_vendor,
            activities.pay_invoice,
            activities.void_payment,
            activities.post_to_ledger,
            activities.close_unpaid,
            activities.notify,
        ],
        interceptors=[StopOnPermanentErrors()],
        max_concurrent_activities=max_activities,
        graceful_shutdown_timeout=SHUTDOWN_GRACE,
    )


async def run_worker() -> None:
    settings = WorkerSettings()
    async with (
        create_pool(settings.database_url.get_secret_value()) as pool,
        httpx.AsyncClient(base_url=settings.provider_url, timeout=settings.provider_timeout_seconds) as http,
    ):
        store = Store(pool)
        payments = PaymentClient(
            http, settings.provider_api_key.get_secret_value(), settings.provider_timeout_seconds
        )
        activities = Activities(
            store, payments, settings.auto_approve_limit_minor, settings.auto_approve_daily_limit_minor
        )
        worker = build_worker(
            await connect(settings), activities, settings.task_queue, settings.max_concurrent_activities
        )
        # uvicorn handles SIGTERM. When it returns, the worker stops taking work and finishes what it has.
        async with worker:
            logger.info("worker started", extra={"task_queue": settings.task_queue})
            await server(create_app("invoice-worker", store.ping)).serve()


SERVICES = {"api": run_api, "worker": run_worker, "provider": run_provider}


def main() -> None:
    if len(sys.argv) != 2 or sys.argv[1] not in SERVICES:
        sys.exit(f"usage: python -m invoiceflow.main {'|'.join(SERVICES)}")
    configure_logging()
    signal.signal(signal.SIGTERM, signal.default_int_handler)  # until uvicorn installs its own handler
    asyncio.run(SERVICES[sys.argv[1]]())


if __name__ == "__main__":  # pragma: no cover
    main()
