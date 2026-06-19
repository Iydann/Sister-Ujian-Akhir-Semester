import os
import json
import asyncio
import redis.asyncio as redis
from sqlalchemy.ext.asyncio import create_async_engine, AsyncSession
from sqlalchemy.orm import sessionmaker
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy import update

from models import ProcessedEvent, Stats

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://user:password@localhost:5432/pubsub_db")
REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
WORKER_NAME = os.getenv("WORKER_NAME", "worker-default")

engine = create_async_engine(DATABASE_URL, echo=False)
AsyncSessionLocal = sessionmaker(engine, class_=AsyncSession, expire_on_commit=False)
redis_client = redis.from_url(REDIS_URL)

async def process_queue():
    print(f"[{WORKER_NAME}] Started processing queue...")
    while True:
        try:
            # Mengambil dari broker secara blocking (bpop)
            result = await redis_client.brpop("event_queue", timeout=5)
            if not result:
                continue
                
            _, event_data_bytes = result
            event_data = json.loads(event_data_bytes)
            
            async with AsyncSessionLocal() as session:
                async with session.begin(): # Memulai Transaksi (ACID)
                    
                    # UPSERT Logic (Idempotent Write Pattern)
                    stmt = insert(ProcessedEvent).values(
                        topic=event_data['topic'],
                        event_id=event_data['event_id'],
                        timestamp=event_data['timestamp'],
                        source=event_data['source'],
                        payload=event_data['payload']
                    )
                    
                    # Jika duplikat (melanggar unique constraint), abaikan tanpa error
                    stmt = stmt.on_conflict_do_nothing(
                        index_elements=['topic', 'event_id']
                    )
                    
                    cursor = await session.execute(stmt)
                    
                    # Cek apakah insert berhasil (baris baru) atau diabaikan (duplikat)
                    if cursor.rowcount > 0:
                        # Event Unik Baru
                        print(f"[{WORKER_NAME}] PROCESSED: {event_data['topic']} - {event_data['event_id']}")
                        await session.execute(
                            update(Stats).where(Stats.id == 1).values(unique_processed=Stats.unique_processed + 1)
                        )
                    else:
                        # Terdeteksi duplikat karena constraint database, ini aman dari race condition!
                        print(f"[{WORKER_NAME}] DUPLICATE DROPPED: {event_data['topic']} - {event_data['event_id']}")
                        await session.execute(
                            update(Stats).where(Stats.id == 1).values(duplicate_dropped=Stats.duplicate_dropped + 1)
                        )
                        
                # Commit transaksi terjadi secara otomatis saat keluar dari blok session.begin()
                
        except Exception as e:
            print(f"[{WORKER_NAME}] Error: {e}")
            await asyncio.sleep(1)

if __name__ == "__main__":
    asyncio.run(process_queue())