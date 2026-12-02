"""Bounded asynchronous batch runner for independent inference requests."""
import asyncio
import json
import argparse
from dataclasses import dataclass, asdict

@dataclass
class Result:
    index: int
    value: object = None
    error: str | None = None
    attempts: int = 0

async def run_batch(items, worker, *, concurrency=4, retries=2, timeout=10, backoff=.1):
    if type(concurrency) is not int or concurrency < 1 or type(retries) is not int or retries < 0 or not 0 < timeout < float('inf') or not 0 <= backoff < float('inf'):
        raise ValueError('Invalid batch settings')
    semaphore = asyncio.Semaphore(concurrency)
    async def execute(index, item):
        for attempt in range(1, retries + 2):
            try:
                async with semaphore:
                    value = await asyncio.wait_for(worker(item), timeout)
                return Result(index, value, attempts=attempt)
            except (TimeoutError, ConnectionError) as exc:
                if attempt > retries:
                    return Result(index, error=type(exc).__name__, attempts=attempt)
                await asyncio.sleep(backoff * 2 ** (attempt - 1))
            except Exception as exc:
                return Result(index, error=type(exc).__name__, attempts=attempt)
    return await asyncio.gather(*(execute(i, item) for i, item in enumerate(items)))

async def demo_worker(item):
    await asyncio.sleep(.01)
    if not isinstance(item, str):
        raise ValueError('Expected text')
    return {'words': len(item.split())}

def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('input')
    parser.add_argument('--concurrency', type=int, default=4)
    args = parser.parse_args()
    try:
        with open(args.input, encoding='utf-8') as f:
            items = json.load(f)
        if not isinstance(items, list):
            raise ValueError('Expected JSON array')
        results = asyncio.run(run_batch(items, demo_worker, concurrency=args.concurrency))
    except (ValueError, OSError) as exc:
        parser.error(str(exc))
    print(json.dumps([asdict(r) for r in results], indent=2))
    return int(any(r.error for r in results))

if __name__ == '__main__':
    raise SystemExit(main())
