from datetime import datetime, timezone
from decimal import Decimal

import pytest
from sqlalchemy import create_engine, func, select
from sqlalchemy.orm import sessionmaker
from sqlalchemy.pool import StaticPool

from consumer.worker import store_event
from shared.db import Base, Event


@pytest.fixture()
def session_factory():
    engine = create_engine(
        "sqlite://",
        connect_args={"check_same_thread": False},
        poolclass=StaticPool,
    )
    Base.metadata.create_all(engine)
    return sessionmaker(bind=engine, expire_on_commit=False)


def _make_event(event_id: str, amount: str = "10.00") -> Event:
    return Event(
        id=event_id,
        user_id="user-1",
        amount_original=Decimal(amount),
        currency="USD",
        amount_usd=Decimal(amount),
        fx_rate=Decimal("1"),
        fx_rate_is_stale=False,
        timestamp=datetime(2026, 1, 1, tzinfo=timezone.utc),
    )


def test_insert_new_event_returns_true(session_factory):
    session = session_factory()
    inserted = store_event(session, _make_event("11111111-1111-1111-1111-111111111111"))
    assert inserted is True


def test_duplicate_id_is_ignored(session_factory):
    event_id = "22222222-2222-2222-2222-222222222222"

    first = store_event(session_factory(), _make_event(event_id))
    second = store_event(session_factory(), _make_event(event_id))

    assert first is True
    assert second is False

    count = session_factory().execute(
        select(func.count(Event.id)).where(Event.id == event_id)
    ).scalar_one()
    assert count == 1


def test_multiple_distinct_events_all_stored(session_factory):
    factory = session_factory
    ids = [
        "33333333-3333-3333-3333-333333333333",
        "44444444-4444-4444-4444-444444444444",
    ]
    for event_id in ids:
        assert store_event(factory(), _make_event(event_id)) is True

    total = factory().execute(select(func.count(Event.id))).scalar_one()
    assert total == 2
