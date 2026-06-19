import os
import json
import time
from contextlib import asynccontextmanager
from typing import List, Union, Dict, Any
from fastapi import FastAPI, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.future import select
from sqlalchemy import func
import redis.asyncio as redis
from pydantic import BaseModel, Field

from database import engine, Base, get_db
from models import ProcessedEvent, Stats

# Pydantic Schema untuk Validasi
class EventSchema(BaseModel):
    topic: str
    event_id: str
    timestamp: str
    source: str
    payload: Dict[str, Any]

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
redis_client = redis.from_url(REDIS_URL)
START_TIME = time.time()

@asynccontextmanager
async def lifespan(app: FastAPI):
    # Buat tabel jika belum ada
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    
    # Inisialisasi baris stats jika kosong
    async with engine.begin() as conn:
        from sqlalchemy.orm import sessionmaker
        async_session = sessionmaker(engine, class_=AsyncSession)
        async with async_session() as session:
            result = await session.execute(select(Stats).where(Stats.id == 1))
            if not result.scalar_one_or_none():
                session.add(Stats(id=1, received=0, unique_processed=0, duplicate_dropped=0))
                await session.commit()
    yield
    await redis_client.aclose()

app = FastAPI(lifespan=lifespan)

@app.post("/publish")
async def publish_event(events: Union[EventSchema, List[EventSchema]]):
    if not isinstance(events, list):
        events = [events]
    
    # Push ke redis (broker)
    for event in events:
        await redis_client.lpush("event_queue", event.model_dump_json())
        await redis_client.incr("stats:received")
        
    return {"message": f"{len(events)} events accepted and queued."}

@app.get("/events")
async def get_events(topic: str = None, db: AsyncSession = Depends(get_db)):
    query = select(ProcessedEvent)
    if topic:
        query = query.where(ProcessedEvent.topic == topic)
    result = await db.execute(query.limit(100))
    events = result.scalars().all()
    return events

@app.get("/stats")
async def get_stats(db: AsyncSession = Depends(get_db)):
    # Ambil metrik real-time
    received = await redis_client.get("stats:received") or 0
    
    result = await db.execute(select(Stats).where(Stats.id == 1))
    db_stats = result.scalar_one_or_none()

    topics_result = await db.execute(
        select(ProcessedEvent.topic, func.count(ProcessedEvent.id)).group_by(ProcessedEvent.topic)
    )
    topics = {topic: count for topic, count in topics_result.all()}
    
    return {
        "received": int(received),
        "unique_processed": db_stats.unique_processed if db_stats else 0,
        "duplicate_dropped": db_stats.duplicate_dropped if db_stats else 0,
        "topics": topics,
        "uptime_seconds": round(time.time() - START_TIME, 2)
    }
