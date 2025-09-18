import json
import os
import redis.asyncio as redis
from dotenv import load_dotenv

load_dotenv()

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_NAME = "user_events"

class StreamProducer:
    def __init__(self):
        self.redis_client = redis.from_url(REDIS_URL, decode_responses=True)
    
    async def send_user_event(self, event_type: str, user_data: dict):
        message = {
            "event_type": event_type,
            "user_data": json.dumps(user_data)
        }
        
        message_id = await self.redis_client.xadd(STREAM_NAME, message)
        return message_id
    
    async def user_created(self, user_data: dict):
        return await self.send_user_event("user_created", user_data)
    
    async def user_updated(self, user_data: dict):
        return await self.send_user_event("user_updated", user_data)
    
    async def user_deleted(self, user_data: dict):
        return await self.send_user_event("user_deleted", user_data)

stream_producer = StreamProducer()