from fastapi import FastAPI, HTTPException
from redis import asyncio as aioredis
import asyncpg
import json
import logging
from contextlib import asynccontextmanager

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)


REDIS_URL = "redis://localhost:6379"
DATABASE_URL = "postgresql://postgres:18349276@localhost:5432/GETCashingTest"

redis_client = None
db_pool = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    global redis_client, db_pool

    redis_client = await aioredis.from_url(REDIS_URL, decode_responses=True)
    await redis_client.ping()
    logger.info(f"Connected to Redis server {REDIS_URL}")

    db_pool = await asyncpg.create_pool(DATABASE_URL)

    yield

    if redis_client:
        await redis_client.close()
    if db_pool:
        await db_pool.close()

    logger.info(f"Disconnected from Redis server {REDIS_URL}")


app = FastAPI(lifespan=lifespan)


async def fetch_task_from_db(task_id):
    logger.info(f"Fetching task {task_id}")

    async with db_pool as conn:
        row = await conn.fetchrow("SELECT * FROM tasks WHERE id = $1", task_id)
        if row:
            return {
                'id': row['id'],
                'title': row['title'],
                'description': row['description'],
                'status': row['status'],
            }
        else:
            return None


@app.get('/tasks/{task_id}')
async def get_task(task_id):
    task_id = int(task_id)
    cache_key = f'task: {task_id}'

    cached_task_db = await redis_client.get(cache_key)

    if cached_task_db:
        logger.info(f"Found cached task {task_id}")
        task_data = json.loads(cached_task_db)
        task_data['_from_cache'] = True
        return task_data

    task_data = await fetch_task_from_db(task_id)

    if task_data is None:
        raise HTTPException(status_code=404, detail=f'Task with id:{task_id} was not found')

    logger.info(f"Cashing task {task_id}")
    await redis_client.setex(cache_key, 300, json.dumps(task_data))
    task_data['_from_cache'] = False
    return task_data
