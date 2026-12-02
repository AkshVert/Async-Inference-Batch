Async Inference Batch

A standard-library Python 3.11+ utility for running independent asynchronous inference jobs with bounded concurrency, per-attempt timeouts, exponential retry backoff, ordered results and isolated failures.

Quick start
python -m async_batch sample.json --concurrency 2
python -m unittest discover -s tests -v
python -m pip install .
The CLI uses an offline word-count worker, not a live LLM. It exits 1 if any item fails, 2 for invalid input, and 0 otherwise.
Library integration
import asyncio
from async_batch import run_batch

async def worker(prompt):
    # Replace with an asynchronous provider SDK call.
    return {"prompt": prompt}

results = asyncio.run(run_batch(["hello", "world"], worker,
                                concurrency=2, retries=2, timeout=10))
Only ConnectionError and TimeoutError are retried; other exceptions are isolated. Retry only idempotent operations or use provider idempotency keys: timeouts may still incur charges. The concurrency limit applies to active attempts, not requests per minute. Results preserve input order. Cancellation propagates. The runner schedules one task per input, so use smaller batches for large datasets. No persistent queue, provider-specific rate-limit handling or live inference is included. Error reports contain exception types rather than potentially sensitive exception messages.

CI is configured for Python 3.11–3.13. Local tests use simulated workers.
