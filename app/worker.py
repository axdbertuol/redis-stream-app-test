import asyncio
import json
import logging
import os
import redis.asyncio as redis
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from dotenv import load_dotenv

from app.database import create_engine_for_worker, Base
from app.models.user_file_link import UserFileLink
from app.health_checks import check_database_health, check_redis_health, retry_operation
from sqlalchemy import select

load_dotenv()

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
STREAM_NAME = "user_events"
CONSUMER_GROUP = "user_processors"
CONSUMER_NAME = "worker_1"


class RedisStreamWorker:
    def __init__(self):
        self.redis_client = redis.from_url(REDIS_URL, decode_responses=True)
        self.running = False

        self.db_engine = create_engine_for_worker()
        self.session_factory = async_sessionmaker(
            self.db_engine, class_=AsyncSession, expire_on_commit=False
        )

    async def setup_consumer_group(self):
        try:
            await self.redis_client.xgroup_create(
                STREAM_NAME, CONSUMER_GROUP, id="0", mkstream=True
            )
            logger.info(f"Consumer group '{CONSUMER_GROUP}' created")
        except redis.exceptions.ResponseError as e:
            if "BUSYGROUP" in str(e):
                logger.info(f"Consumer group '{CONSUMER_GROUP}' already exists")
            else:
                raise e

    async def process_message(self, message_id: str, fields: dict):
        logger.info(f"Processing message {message_id}: {fields}")

        event_type = fields.get("event_type")
        user_data = json.loads(fields.get("user_data", "{}"))

        if event_type == "user_created":
            await self.handle_user_created(user_data)
        elif event_type == "user_updated":
            await self.handle_user_updated(user_data)
        elif event_type == "user_deleted":
            await self.handle_user_deleted(user_data)
        elif event_type == "filesystem_created":
            await self.handle_filesystem_created(user_data)
        elif event_type == "filesystem_updated":
            await self.handle_filesystem_updated(user_data)
        elif event_type == "filesystem_deleted":
            await self.handle_filesystem_deleted(user_data)
        else:
            logger.warning(f"Unknown event type: {event_type}")

        await self.redis_client.xack(STREAM_NAME, CONSUMER_GROUP, message_id)
        logger.info(f"Message {message_id} acknowledged")

    async def handle_user_created(self, user_data: dict):
        logger.info(f"User created: {user_data}")

    async def handle_user_updated(self, user_data: dict):
        logger.info(f"User updated: {user_data}")

    async def handle_user_deleted(self, user_data: dict):
        logger.info(f"User deleted: {user_data}")

    async def handle_filesystem_created(self, data: dict):
        logger.info(f"Creating user-file link: {data}")

        user_id = data.get("user_id")
        filesystem_id = data.get("filesystem_id")

        if not user_id or not filesystem_id:
            logger.error("Missing user_id or filesystem_id in filesystem_created event")
            return

        async with self.session_factory() as session:
            try:
                link = UserFileLink(user_id=user_id, filesystem_id=filesystem_id)
                session.add(link)
                await session.commit()
                logger.info(
                    f"User-file link created: user_id={user_id}, filesystem_id={filesystem_id}"
                )
            except Exception as e:
                logger.error(f"Error creating user-file link: {e}")
                await session.rollback()

    async def handle_filesystem_updated(self, data: dict):
        logger.info(f"Filesystem updated: {data}")

    async def handle_filesystem_deleted(self, data: dict):
        logger.info(f"Filesystem deleted: {data}")

        filesystem_id = data.get("filesystem_id")
        if not filesystem_id:
            logger.error("Missing filesystem_id in filesystem_deleted event")
            return

        async with self.session_factory() as session:
            try:
                result = await session.execute(
                    select(UserFileLink).where(
                        UserFileLink.filesystem_id == filesystem_id
                    )
                )
                links = result.scalars().all()

                for link in links:
                    await session.delete(link)

                await session.commit()
                logger.info(
                    f"Deleted {len(links)} user-file links for filesystem_id={filesystem_id}"
                )
            except Exception as e:
                logger.error(f"Error deleting user-file links: {e}")
                await session.rollback()

    async def start_consuming(self):
        self.running = True

        if not await check_database_health(self.db_engine):
            logger.error("Database health check failed, stopping worker")
            return

        if not await check_redis_health(self.redis_client):
            logger.error("Redis health check failed, stopping worker")
            return

        await self.setup_consumer_group()

        logger.info(
            f"Worker {CONSUMER_NAME} started consuming from stream {STREAM_NAME}"
        )

        while self.running:
            try:
                messages = await self.redis_client.xreadgroup(
                    CONSUMER_GROUP,
                    CONSUMER_NAME,
                    {STREAM_NAME: ">"},
                    count=1,
                    block=1000,
                )
                """
                O block=1000 define o timeout em milissegundos para o comando XREADGROUP.

                Como Funciona

                - block=1000 = aguarda até 1 segundo por novas mensagens
                - Se chegarem mensagens antes de 1s → processa imediatamente
                - Se não chegarem mensagens em 1s → retorna vazio e tenta novamente

                Por que 1000ms?

                ✅ Vantagens:

                - Responsividade: Worker responde em até 1s ao sinal de parada
                - Eficiência: Não fica fazendo polling constante
                - CPU baixo: Evita loops busy-wait

                ⚖️ Alternativas:

                # Mais responsivo (100ms)
                block=100   # Para apps que precisam parar rapidamente

                # Menos responsivo (5s)  
                block=5000  # Para sistemas com menos necessidade de responsividade

                # Sem blocking (não recomendado)
                block=0     # Retorna imediatamente, alta CPU

                Recomendação

                1000ms é um bom equilíbrio para a maioria dos casos:
                - Worker para gracefully em ~1s
                - CPU usage baixo
                - Latência aceitável para processamento

                Se precisar de parada mais rápida, pode diminuir para block=500 ou block=100.
                """

                for stream_name, stream_messages in messages:
                    for message_id, fields in stream_messages:
                        await self.process_message(message_id, fields)

            except asyncio.CancelledError:
                logger.info("Worker cancelled")
                break
            except Exception as e:
                logger.error(f"Error processing messages: {e}")
                await asyncio.sleep(1)

    async def stop(self):
        self.running = False
        await self.redis_client.close()
        await self.db_engine.dispose()
        logger.info("Worker stopped")


async def main():
    worker = RedisStreamWorker()
    try:
        await worker.start_consuming()
    except KeyboardInterrupt:
        logger.info("Received shutdown signal")
    finally:
        await worker.stop()


if __name__ == "__main__":
    asyncio.run(main())
