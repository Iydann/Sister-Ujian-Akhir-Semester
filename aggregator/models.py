from sqlalchemy import Column, Integer, String, JSON, UniqueConstraint
from database import Base

class ProcessedEvent(Base):
    __tablename__ = "processed_events"

    id = Column(Integer, primary_key=True, index=True)
    topic = Column(String, index=True, nullable=False)
    event_id = Column(String, nullable=False)
    timestamp = Column(String, nullable=False)
    source = Column(String, nullable=False)
    payload = Column(JSON, nullable=False)

    # Ini adalah kunci utama dari deduplikasi atomik (Bab 8-9)
    __table_args__ = (
        UniqueConstraint('topic', 'event_id', name='_topic_event_uc'),
    )

class Stats(Base):
    __tablename__ = "stats"
    id = Column(Integer, primary_key=True)
    received = Column(Integer, default=0)
    unique_processed = Column(Integer, default=0)
    duplicate_dropped = Column(Integer, default=0)