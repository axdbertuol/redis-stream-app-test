import asyncio
import logging
from sqlalchemy.ext.asyncio import AsyncEngine
from sqlalchemy import text
import redis.asyncio as redis

logger = logging.getLogger(__name__)

async def check_database_health(engine: AsyncEngine, max_retries: int = 3) -> bool:
    """Check database connectivity with retry logic"""
    for attempt in range(max_retries):
        try:
            async with engine.begin() as conn:
                await conn.execute(text("SELECT 1"))
            logger.info("Database health check passed")
            return True
        except Exception as e:
            logger.warning(f"Database health check failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                logger.error("Database health check failed after all retries")
                return False

async def check_redis_health(redis_client: redis.Redis, max_retries: int = 3) -> bool:
    """Check Redis connectivity with retry logic"""
    for attempt in range(max_retries):
        try:
            await redis_client.ping()
            logger.info("Redis health check passed")
            return True
        except Exception as e:
            logger.warning(f"Redis health check failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(2 ** attempt)
            else:
                logger.error("Redis health check failed after all retries")
                return False

async def retry_operation(operation, max_retries: int = 3, backoff_factor: float = 2.0):
    """Generic retry wrapper for database operations"""
    for attempt in range(max_retries):
        try:
            return await operation()
        except Exception as e:
            logger.warning(f"Operation failed (attempt {attempt + 1}/{max_retries}): {e}")
            if attempt < max_retries - 1:
                await asyncio.sleep(backoff_factor ** attempt)
            else:
                logger.error("Operation failed after all retries")
                raise e