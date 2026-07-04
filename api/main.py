import logging
from contextlib import asynccontextmanager
from datetime import datetime

from fastapi import Depends, FastAPI, HTTPException, Query, Response, status
from prometheus_client import CONTENT_TYPE_LATEST, Counter, generate_latest
from sqlalchemy import func, select, text
from sqlalchemy.orm import Session

from api.models import (
    EventIn,
    SummaryOut,
    TransactionOut,
    TransactionsPage,
)
from api.publisher import publisher
from shared.db import Event, get_session

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

EVENTS_RECEIVED = Counter(
    "events_received_total", "Events accepted by the API and published to the queue"
)
PUBLISH_FAILURES = Counter(
    "events_publish_failures_total", "Failed attempts to publish an event to the queue"
)


@asynccontextmanager
async def lifespan(app: FastAPI):
    yield
    publisher.close()


app = FastAPI(
    title="Async Event Processing Service",
    version="1.0.0",
    lifespan=lifespan,
)


@app.get("/health")
def health(session: Session = Depends(get_session)) -> dict:
    try:
        session.execute(text("SELECT 1"))
    except Exception as exc:
        logger.warning("Health check: database unavailable: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="database unavailable",
        ) from exc

    try:
        publisher.ping()
    except Exception as exc:
        logger.warning("Health check: RabbitMQ unavailable: %s", exc)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="rabbitmq unavailable",
        ) from exc

    return {"status": "ok"}


@app.post("/events", status_code=status.HTTP_202_ACCEPTED)
def create_event(event: EventIn) -> dict:
    try:
        publisher.publish(event.to_message())
    except Exception:
        PUBLISH_FAILURES.inc()
        logger.exception("Failed to publish event %s", event.id)
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Failed to enqueue event, please retry",
        )
    EVENTS_RECEIVED.inc()
    return {"status": "accepted", "id": str(event.id)}


@app.get("/users/{user_id}/summary", response_model=SummaryOut)
def user_summary(user_id: str, session: Session = Depends(get_session)) -> SummaryOut:
    total_usd, count = session.execute(
        select(
            func.coalesce(func.sum(Event.amount_usd), 0),
            func.count(Event.id),
        ).where(Event.user_id == user_id)
    ).one()
    return SummaryOut(user_id=user_id, total_usd=total_usd, transaction_count=count)


@app.get("/users/{user_id}/transactions", response_model=TransactionsPage)
def user_transactions(
    user_id: str,
    from_: datetime | None = Query(default=None, alias="from"),
    to: datetime | None = Query(default=None, alias="to"),
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=50, ge=1, le=500),
    session: Session = Depends(get_session),
) -> TransactionsPage:
    filters = [Event.user_id == user_id]
    if from_ is not None:
        filters.append(Event.timestamp >= from_)
    if to is not None:
        filters.append(Event.timestamp <= to)

    total = session.execute(
        select(func.count(Event.id)).where(*filters)
    ).scalar_one()

    rows = session.execute(
        select(Event)
        .where(*filters)
        .order_by(Event.timestamp.desc(), Event.id)
        .limit(page_size)
        .offset((page - 1) * page_size)
    ).scalars().all()

    return TransactionsPage(
        page=page,
        page_size=page_size,
        total=total,
        items=[TransactionOut.model_validate(row) for row in rows],
    )


@app.get("/metrics")
def metrics() -> Response:
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)
