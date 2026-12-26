# turso-mq

A lightweight message queue on [Turso](https://github.com/tursodatabase/turso).

## Quick Start

### Install

```shell
uv add turso-mq
```

### Script Example

```python
import asyncio
import os

from httpx2 import AsyncClient

from turso_mq import TursoMQ


async def main() -> None:
    db = os.getenv("TURSO_DB_NAME")
    org = os.getenv("TURSO_ORG_NAME")
    turso_db_token = os.getenv("TURSO_DB_TOKEN")

    async with AsyncClient(
        base_url=f"https://{db}-{org}.turso.io/",
        timeout=30,
        headers={
            "Authorization": f"Bearer {turso_db_token}",
            "Content-Type": "application/json",
        },
    ) as client:
        q = TursoMQ(client)

        # Init queue table
        await q.init_queue()

        # Send 2 messages
        await q.send(topic="t1", message={"url": "https://example.com"})
        await q.send(topic="t1", message={"url": "https://test.example.com"})

        # Read 5 messages but only get 2.
        # Use lease_seconds to lock the messages for 15 seconds.
        msgs = await q.read(topic="t1", worker="w1", lease_seconds=15, count=5)
        print(msgs)
        # [Message(id=14, payload={'url': 'https://example.com'}, attempt=1),
        #  Message(id=15, payload={'url': 'https://test.example.com'}, attempt=1)]

        # Remove messages
        if msgs:
            for m in msgs:
                await q.delete(id=m.id)


if __name__ == "__main__":
    asyncio.run(main())
```

## Reference

- https://docs.turso.tech/sdk/http/reference
- https://github.com/pgmq/pgmq
