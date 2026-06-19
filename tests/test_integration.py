import pytest
import pytest_asyncio
import httpx
import asyncio
import uuid
import time

BASE_URL = "http://localhost:8080"

# Fixture untuk HTTP client asinkron
@pytest_asyncio.fixture
async def async_client():
    async with httpx.AsyncClient(base_url=BASE_URL) as client:
        yield client

# Helper function untuk membuat event unik
def generate_event(topic="test/topic", event_id=None):
    return {
        "topic": topic,
        "event_id": event_id or f"test-evt-{uuid.uuid4().hex[:8]}",
        "timestamp": "2026-06-19T10:00:00Z",
        "source": "pytest",
        "payload": {"status": "ok"}
    }

@pytest.mark.asyncio
async def test_01_publish_valid_single_event(async_client):
    """Test 1: Validasi skema event benar dan diterima"""
    payload = generate_event()
    response = await async_client.post("/publish", json=payload)
    assert response.status_code == 200
    assert "queued" in response.json()["message"]

@pytest.mark.asyncio
async def test_02_publish_invalid_schema_missing_field(async_client):
    """Test 2: Validasi skema event (Gagal karena field kurang)"""
    payload = {"topic": "test"} # Missing event_id dll
    response = await async_client.post("/publish", json=payload)
    assert response.status_code == 422 # Unprocessable Entity

@pytest.mark.asyncio
async def test_03_publish_invalid_schema_wrong_type(async_client):
    """Test 3: Validasi skema event (Gagal karena tipe data salah)"""
    payload = generate_event()
    payload["payload"] = "ini string, padahal harusnya dict/JSON"
    response = await async_client.post("/publish", json=payload)
    assert response.status_code == 422

@pytest.mark.asyncio
async def test_04_get_stats_consistency(async_client):
    """Test 4: GET /stats harus mengembalikan format yang konsisten"""
    response = await async_client.get("/stats")
    assert response.status_code == 200
    data = response.json()
    assert "received" in data
    assert "unique_processed" in data
    assert "duplicate_dropped" in data

@pytest.mark.asyncio
async def test_05_get_events_list(async_client):
    """Test 5: GET /events harus bisa diakses dan mengembalikan array"""
    response = await async_client.get("/events")
    assert response.status_code == 200
    assert isinstance(response.json(), list)

@pytest.mark.asyncio
async def test_06_get_events_topic_filtering(async_client):
    """Test 6: GET /events bisa difilter berdasarkan query parameter topic"""
    # Kirim event dengan topic spesifik
    special_topic = f"filter-{uuid.uuid4().hex[:4]}"
    await async_client.post("/publish", json=generate_event(topic=special_topic))
    await asyncio.sleep(0.5) # Tunggu worker memproses queue
    
    response = await async_client.get(f"/events?topic={special_topic}")
    assert response.status_code == 200
    data = response.json()
    assert len(data) > 0
    assert data[0]["topic"] == special_topic

@pytest.mark.asyncio
async def test_07_batch_publish(async_client):
    """Test 7: Validasi endpoint bisa menerima list of events (Batch)"""
    batch = [generate_event(), generate_event()]
    response = await async_client.post("/publish", json=batch)
    assert response.status_code == 200
    assert "2 events accepted" in response.json()["message"]

@pytest.mark.asyncio
async def test_08_idempotency_and_dedup(async_client):
    """Test 8 & 9: Uji Idempotency, event sama persis dikirim 2 kali terpisah"""
    event_id = f"dedup-{uuid.uuid4().hex[:8]}"
    payload = generate_event(event_id=event_id)
    
    # Kirim Pertama
    await async_client.post("/publish", json=payload)
    await asyncio.sleep(0.5) # Tunggu worker
    
    # Ambil stats awal
    stats_before = (await async_client.get("/stats")).json()
    
    # Kirim Kedua (Duplikat)
    await async_client.post("/publish", json=payload)
    await asyncio.sleep(0.5) # Tunggu worker
    
    # Ambil stats akhir
    stats_after = (await async_client.get("/stats")).json()
    
    # Received bertambah 1, tapi unique processed harusnya tetap, duplicate dropped bertambah 1
    assert stats_after["received"] == stats_before["received"] + 1
    assert stats_after["duplicate_dropped"] == stats_before["duplicate_dropped"] + 1

@pytest.mark.asyncio
async def test_09_concurrency_race_condition(async_client):
    """Test 10 & 11: Uji Konkurensi - Menembak 10 request event yg sama secara bersamaan"""
    event_id = f"race-{uuid.uuid4().hex[:8]}"
    payload = generate_event(event_id=event_id)
    
    stats_before = (await async_client.get("/stats")).json()
    
    # Fire 10 concurrent requests!
    tasks = [async_client.post("/publish", json=payload) for _ in range(10)]
    responses = await asyncio.gather(*tasks)
    
    assert all(r.status_code == 200 for r in responses)
    await asyncio.sleep(1) # Tunggu 2 worker merebutkan 10 antrian ini
    
    stats_after = (await async_client.get("/stats")).json()
    
    # Dari 10 event identik, 1 tembus, 9 di-drop oleh constraint database
    assert stats_after["received"] == stats_before["received"] + 10
    assert stats_after["unique_processed"] == stats_before["unique_processed"] + 1
    assert stats_after["duplicate_dropped"] == stats_before["duplicate_dropped"] + 9

@pytest.mark.asyncio
async def test_10_stress_test_small_batch(async_client):
    """Test 12: Stress test kecil untuk mengukur waktu eksekusi < 2 detik"""
    batch = [generate_event() for _ in range(200)] # 200 event
    
    start_time = time.time()
    response = await async_client.post("/publish", json=batch)
    end_time = time.time()
    
    execution_time = end_time - start_time
    assert response.status_code == 200
    assert execution_time < 2.0 # Respons API harus < 2 detik