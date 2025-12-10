import asyncio
from typing import Callable, Any


class RetryExecutor:
    def __init__(self, max_retries: int = 3, delay_seconds: int = 1):
        self.max_retries = max_retries
        self.delay_seconds = delay_seconds

    async def execute(self, func: Callable, *args, **kwargs) -> Any:
        last_exception = None

        for attempt in range(self.max_retries):
            try:
                return await func(*args, **kwargs)
            except Exception as e:
                last_exception = e
                await asyncio.sleep(self.delay_seconds)

        raise last_exception
