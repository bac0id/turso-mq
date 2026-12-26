import json
from typing import Any, Literal

from httpx2 import AsyncClient
from pydantic import BaseModel, ConfigDict


class TursoError(RuntimeError):
    """Raised when Turso returns an error for a statement in a pipeline."""

    def __init__(self, message: str, code: str | None = None) -> None:
        self.code = code
        super().__init__(f"[{code}] {message}" if code else message)


class Message(BaseModel):
    model_config = ConfigDict(frozen=True)

    id: int
    payload: dict[str, Any]
    attempt: int


_DELETE_CHUNK_SIZE = 500

_INIT_TABLE_SQL = """
CREATE TABLE IF NOT EXISTS queue (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    payload TEXT NOT NULL,
    topic TEXT NOT NULL,
    worker TEXT,
    status INTEGER NOT NULL DEFAULT 0,
    attempt INTEGER NOT NULL DEFAULT 0,
    available_time INTEGER NOT NULL DEFAULT (unixepoch()),
    create_time INTEGER NOT NULL DEFAULT (unixepoch())
) STRICT
"""

_INIT_INDEX_SQL = """
CREATE INDEX IF NOT EXISTS idx_queue_claim
    ON queue(topic, available_time, create_time, id)
    WHERE status = 0
"""

_INSERT_SQL = """
INSERT INTO queue (payload, topic)
VALUES (:payload, :topic)
"""

_CLAIM_SQL = """
UPDATE queue
SET worker = :worker,
    available_time = unixepoch() + :lease_seconds,
    attempt = attempt + 1
WHERE id IN (
    SELECT id FROM queue
    WHERE topic = :topic
      AND status = 0
      AND attempt < :max_attempt
      AND available_time <= unixepoch()
    ORDER BY create_time, id
    LIMIT :count
)
RETURNING id, payload, attempt
"""

_DELETE_SQL = """
UPDATE queue
SET status = 1
WHERE id = :id
  AND status = 0
"""


def _arg(
    name: str,
    arg_type: Literal["null", "integer", "float", "text", "blob"],
    value: Any,
) -> dict[str, Any]:
    """Build a Turso HTTP v2 named_arg.

    Numbers are encoded as strings per the HTTP v2 spec to avoid float64 precision loss.
    """
    if arg_type == "null":
        encoded: dict[str, Any] = {"type": "null"}
    elif arg_type == "blob":
        encoded = {"type": "blob", "base64": value}
    else:
        encoded = {"type": arg_type, "value": str(value)}
    return {"name": name, "value": encoded}


def _stmt(sql: str, named_args: list[dict[str, Any]] | None = None) -> dict[str, Any]:
    stmt: dict[str, Any] = {"sql": sql}
    if named_args:
        stmt["named_args"] = named_args
    return {"type": "execute", "stmt": stmt}


class TursoMQ:
    def __init__(self, client: AsyncClient, path: str = "/v2/pipeline") -> None:
        self.client = client
        self.path = path

    async def _pipeline(self, *requests: dict[str, Any]) -> list[dict[str, Any]]:
        """Execute statements and always close the remote connection."""
        body = {"requests": [*requests, {"type": "close"}]}
        response = await self.client.post(self.path, json=body)
        response.raise_for_status()

        data = response.json()
        raw_results: list[dict[str, Any]] = data.get("results", [])

        execute_results: list[dict[str, Any]] = []
        for item in raw_results:
            if item.get("type") == "error":
                err = item.get("error", {})
                raise TursoError(
                    message=err.get("message", "Unknown Turso pipeline error"),
                    code=err.get("code"),
                )
            resp = item.get("response", {})
            if resp.get("type") == "execute":
                execute_results.append(resp["result"])

        return execute_results

    async def init_queue(self) -> None:
        await self._pipeline(
            _stmt(_INIT_TABLE_SQL),
            _stmt(_INIT_INDEX_SQL),
        )

    async def send(self, *, topic: str, message: dict[str, Any]) -> None:
        payload_json = json.dumps(message, separators=(",", ":"), ensure_ascii=False)
        await self._pipeline(
            _stmt(
                _INSERT_SQL,
                [
                    _arg("payload", "text", payload_json),
                    _arg("topic", "text", topic),
                ],
            )
        )

    async def read(
        self,
        *,
        topic: str,
        worker: str,
        lease_seconds: int = 60,
        count: int = 1,
        max_attempt: int = 5,
    ) -> list[Message]:
        if count < 1:
            raise ValueError("count must be >= 1")
        if lease_seconds < 1:
            raise ValueError("lease_seconds must be >= 1")
        if max_attempt < 1:
            raise ValueError("max_attempt must be >= 1")

        results = await self._pipeline(
            _stmt(
                _CLAIM_SQL,
                [
                    _arg("topic", "text", topic),
                    _arg("worker", "text", worker),
                    _arg("lease_seconds", "integer", lease_seconds),
                    _arg("max_attempt", "integer", max_attempt),
                    _arg("count", "integer", count),
                ],
            )
        )
        result = results[0]
        rows: list[list[dict[str, Any]]] = result.get("rows", [])

        messages: list[Message] = []
        for row in rows:
            # Matches: RETURNING id, payload, attempt
            msg_id = int(row[0]["value"])
            payload = json.loads(row[1]["value"])
            attempt = int(row[2]["value"])
            messages.append(Message(id=msg_id, payload=payload, attempt=attempt))

        return messages

    async def delete(self, *, id: int) -> None:
        await self._pipeline(
            _stmt(
                _DELETE_SQL,
                [_arg("id", "integer", id)],
            )
        )

    async def delete_batch(self, *, ids: list[int]) -> None:
        if not ids:
            return

        requests: list[dict[str, Any]] = []
        for i in range(0, len(ids), _DELETE_CHUNK_SIZE):
            chunk = ids[i : i + _DELETE_CHUNK_SIZE]
            placeholders = ", ".join("?" for _ in chunk)
            sql = (
                f"UPDATE queue SET status = 1 "
                f"WHERE id IN ({placeholders}) AND status = 0"
            )
            args = [{"type": "integer", "value": str(msg_id)} for msg_id in chunk]
            requests.append({"type": "execute", "stmt": {"sql": sql, "args": args}})

        await self._pipeline(*requests)
