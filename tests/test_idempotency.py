import asyncio
import uuid

import httpx
import pytest
import pytest_asyncio


BASE_URL = "http://localhost:8080"


@pytest_asyncio.fixture
async def async_client():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        yield client


def make_event(topic="idempotency/topic", event_id=None, value=1):
    return {
        "topic": topic,
        "event_id": event_id or f"idemp-{uuid.uuid4().hex[:10]}",
        "timestamp": "2026-06-19T10:00:00Z",
        "source": "pytest-idempotency",
        "payload": {"value": value},
    }


async def wait_for_stats(async_client, predicate, timeout=4.0):
    deadline = asyncio.get_running_loop().time() + timeout
    last_stats = None
    while asyncio.get_running_loop().time() < deadline:
        last_stats = (await async_client.get("/stats")).json()
        if predicate(last_stats):
            return last_stats
        await asyncio.sleep(0.2)
    return last_stats


@pytest.mark.asyncio
async def test_duplicate_events_inside_one_batch_are_dropped(async_client):
    stats_before = (await async_client.get("/stats")).json()
    event_id = f"batch-dup-{uuid.uuid4().hex[:8]}"
    event = make_event(event_id=event_id)

    response = await async_client.post("/publish", json=[event, event, event])

    assert response.status_code == 200
    stats_after = await wait_for_stats(
        async_client,
        lambda stats: stats["received"] >= stats_before["received"] + 3
        and stats["unique_processed"] >= stats_before["unique_processed"] + 1
        and stats["duplicate_dropped"] >= stats_before["duplicate_dropped"] + 2,
    )
    assert stats_after["received"] == stats_before["received"] + 3
    assert stats_after["unique_processed"] == stats_before["unique_processed"] + 1
    assert stats_after["duplicate_dropped"] == stats_before["duplicate_dropped"] + 2


@pytest.mark.asyncio
async def test_same_event_id_on_different_topics_is_not_duplicate(async_client):
    stats_before = (await async_client.get("/stats")).json()
    shared_event_id = f"cross-topic-{uuid.uuid4().hex[:8]}"
    events = [
        make_event(topic=f"topic-a-{uuid.uuid4().hex[:4]}", event_id=shared_event_id),
        make_event(topic=f"topic-b-{uuid.uuid4().hex[:4]}", event_id=shared_event_id),
    ]

    response = await async_client.post("/publish", json=events)

    assert response.status_code == 200
    stats_after = await wait_for_stats(
        async_client,
        lambda stats: stats["received"] >= stats_before["received"] + 2
        and stats["unique_processed"] >= stats_before["unique_processed"] + 2,
    )
    assert stats_after["received"] == stats_before["received"] + 2
    assert stats_after["unique_processed"] == stats_before["unique_processed"] + 2
    assert stats_after["duplicate_dropped"] == stats_before["duplicate_dropped"]


@pytest.mark.asyncio
async def test_stats_balance_after_queue_drained(async_client):
    stats = await wait_for_stats(
        async_client,
        lambda current: current["received"]
        == current["unique_processed"] + current["duplicate_dropped"],
    )

    assert stats["received"] == stats["unique_processed"] + stats["duplicate_dropped"]


@pytest.mark.asyncio
async def test_topic_filter_returns_only_requested_topic(async_client):
    topic = f"filter-only-{uuid.uuid4().hex[:6]}"
    events = [make_event(topic=topic, value=i) for i in range(3)]

    response = await async_client.post("/publish", json=events)

    assert response.status_code == 200
    await wait_for_stats(async_client, lambda stats: stats["received"] >= 3)
    events_response = await async_client.get(f"/events?topic={topic}")
    data = events_response.json()

    assert events_response.status_code == 200
    assert len(data) >= 3
    assert all(item["topic"] == topic for item in data)
