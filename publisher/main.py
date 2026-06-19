import os
import json
import time
import random
import asyncio
import httpx
from datetime import datetime, timezone

TARGET_URL = os.getenv("TARGET_URL", "http://localhost:8080/publish")

async def generate_and_publish():
    print("Publisher started. Waiting 10 seconds for aggregator & DB to be ready...")
    await asyncio.sleep(10)
    
    TOTAL_EVENTS = 20000
    DUPLICATE_COUNT = 6000 # 30% dari 20.000
    UNIQUE_COUNT = TOTAL_EVENTS - DUPLICATE_COUNT
    
    events_pool = []
    
    # 1. Buat 14.000 event unik
    for i in range(UNIQUE_COUNT):
        events_pool.append({
            "topic": random.choice(["sensor/suhu", "log/auth", "tx/payment"]),
            "event_id": f"evt-{i}",
            "timestamp": datetime.now(timezone.utc).isoformat(),
            "source": "publisher-simulator",
            "payload": {"value": random.randint(1, 100)}
        })
        
    # 2. Ambil 6.000 event dari pool dan tambahkan lagi ke pool sebagai duplikat
    duplicates = random.choices(events_pool, k=DUPLICATE_COUNT)
    events_pool.extend(duplicates)
    
    # Acak urutannya agar pengiriman lebih nyata
    random.shuffle(events_pool)
    
    print(f"Total events to send: {len(events_pool)} ({UNIQUE_COUNT} unique, {DUPLICATE_COUNT} duplicates)")
    
    # 3. Kirim via HTTP (dalam batch isi 500)
    BATCH_SIZE = 500
    start_time = time.time()
    
    async with httpx.AsyncClient() as client:
        for i in range(0, len(events_pool), BATCH_SIZE):
            batch = events_pool[i:i+BATCH_SIZE]
            try:
                response = await client.post(TARGET_URL, json=batch, timeout=30.0)
                print(f"Sent batch {i//BATCH_SIZE + 1}, Status: {response.status_code}")
            except Exception as e:
                print(f"Error sending batch: {e}")
                
    end_time = time.time()
    print(f"Finished sending 20.000 events in {end_time - start_time:.2f} seconds.")
    
    # Agar container tidak mati dan bisa diakses logs-nya
    while True:
        await asyncio.sleep(3600)

if __name__ == "__main__":
    asyncio.run(generate_and_publish())