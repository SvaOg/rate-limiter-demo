from contextlib import asynccontextmanager
import random
from typing import Callable, Optional, Awaitable
from redis.asyncio import Redis, RedisError
from fastapi import FastAPI, Request, HTTPException, Depends, status
import time
import logging

logger = logging.getLogger("uvicorn.error")

# --- Configuration ---
REDIS_URL = "redis://localhost:6379"

# --- Redis Setup ---
# We use a global variable of a singleton pattern for the Redis client
redis_client: Optional[Redis] = None


async def get_redis() -> Redis:
    assert redis_client is not None
    return redis_client


@asynccontextmanager
async def lifespan(app: FastAPI):
    # Startup: Connect to Redis
    global redis_client

    connection: Redis = Redis.from_url(
        REDIS_URL,
        decode_responses=True,
        # CRITICAL: Fail fast if Redis is slow
        socket_timeout=0.5,  # 500ms max to wait for a read/write
        socket_connect_timeout=1.0,  # 1s max to wait for connection
    )
    result = connection.ping()
    assert isinstance(result, Awaitable)
    await result
    print("Redis connected.")

    redis_client = connection
    yield

    await connection.aclose()
    redis_client = None


app = FastAPI(lifespan=lifespan)


# --- The Rate Limiter Logic ---
class RateLimiter:
    def __init__(
        self,
        key_prefix: str,
        limit: int,
        window_seconds: int,
        fail_open: bool,
    ):
        self.key_prefix = key_prefix
        self.limit = limit
        self.window_seconds = window_seconds
        self.fail_open = fail_open

    async def __call__(self, request: Request, redis: Redis = Depends(get_redis)):
        try:
            # 1. Identify the user (IP based)
            assert request.client is not None
            ip = request.client.host
            # Unique Redis key: rate_limit:{prefix}:{ip}
            key = f"rate_limit:{self.key_prefix}:{ip}"

            # 2. Prepare timestamps (milliseconds)
            now = int(time.time() * 1000)
            window_start = now - (self.window_seconds * 1000)

            # 3. Redis Pipeline (Transaction)
            # We use pipeline to execute multiple commands atomically
            async with redis.pipeline(transaction=True) as pipe:
                # A. Remove requests older than the window
                # ZREMRANGEBYSCORE key min max
                pipe.zremrangebyscore(key, 0, window_start)

                # B. Count requests currently in the window
                # ZCARD key
                pipe.zcard(key)

                # C. Add current request (event if blocked, to penalize spam)
                # ZADD key score member
                # Member must be unique, so we add a random suffix
                member = f"{now}:{random.randint(0, 100000)}"
                pipe.zadd(key, {member: now})

                # D. Set expiry to avoid memory leaks (window size + buffer)
                pipe.expire(key, self.window_seconds + 1)

                # Execute pipeline
                results = await pipe.execute()

            # Extract results
            # results[0] = number of removed items (from ZREMRANGEBYSCORE)
            # results[1] = current count BEFORE adding this request (from ZCARD)
            current_count = results[1]

            # 4. Check limit
            if current_count >= self.limit:
                raise HTTPException(
                    status_code=status.HTTP_429_TOO_MANY_REQUESTS,
                    detail=f"Too many requests. Limit is {self.limit} per {self.window_seconds}",
                )

            return True

        except HTTPException:
            # Re-raise the 429 error (this is intentional behavior)
            raise

        except RedisError as e:
            # --- ERROR PROCESSING ---
            # 1. Log the error (don't crash)
            logger.error(f"Rate Limiter Redis Error: {e} - Key: {key}")

            # 2. Decide: Fail Open or Closed?
            if self.fail_open:
                # Allow request to proceed despite the error
                logger.warning("Failing OPEN: Allowing request despite Redis error")
                return True
            else:
                # Block the request (Fail Closed)
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Rate limitation service unavailable.",
                )

        except Exception as e:
            # Catch-all for unexpected code errors
            logger.exception(f"Unexpected Rate Limiter Error: {e}")
            if self.fail_open:
                return True
            raise HTTPException(status_code=500, detail="Internal Server Error")


# --- Dependency Factory ---
# This helper creates a RateLimiter instance with specific settings
def limit(key: str, max_requests: int, window: int) -> Callable:
    return RateLimiter(
        key_prefix=key,
        limit=max_requests,
        window_seconds=window,
        fail_open=True,
    )


@app.post("/heavy-task")
async def heavy_task(
    # Limit: 3 requests every 5 seconds
    _=Depends(limit(key="heavy", max_requests=3, window=5)),
):
    return {"status": "Heavy task processing..."}


@app.post("/fast-task")
async def fast_task(
    # Limit: 10 requests every 20 seconds
    _=Depends(limit(key="fast", max_requests=10, window=20)),
):
    return {"status": "Fast task done"}


if __name__ == "__main__":
    import uvicorn

    uvicorn.run("main:app", reload=True)
