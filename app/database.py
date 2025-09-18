import os
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.orm import DeclarativeBase
from dotenv import load_dotenv
from typing import Optional

load_dotenv()

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql+asyncpg://user:password@localhost:5432/api_producer_db")

_api_engine: Optional[create_async_engine] = None
_api_session_factory: Optional[async_sessionmaker] = None

def create_engine_for_api():
    """Create engine optimized for API usage"""
    return create_async_engine(
        DATABASE_URL,
        echo=True,
        pool_size=10,
        max_overflow=20,
        pool_timeout=30,
        pool_recycle=3600
    )

def create_engine_for_worker():
    """Create engine optimized for worker usage"""
    return create_async_engine(
        DATABASE_URL,
        echo=True,
        pool_size=5,
        max_overflow=10,
        pool_timeout=30,
        pool_recycle=3600
    )

def get_api_session_factory():
    """Get or create session factory for API"""
    global _api_engine, _api_session_factory
    if _api_engine is None:
        _api_engine = create_engine_for_api()
        _api_session_factory = async_sessionmaker(
            _api_engine, 
            class_=AsyncSession, 
            expire_on_commit=False
        )
    return _api_session_factory

class Base(DeclarativeBase):
    pass

async def get_db():
    """Dependency for API database sessions"""
    session_factory = get_api_session_factory()
    async with session_factory() as session:
        try:
            yield session
        finally:
            await session.close()

async def init_db():
    """Initialize database tables using API engine"""
    engine = create_engine_for_api()
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    await engine.dispose()