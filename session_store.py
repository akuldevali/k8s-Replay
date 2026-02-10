"""In-memory session store mapping session IDs to Kubernetes resources."""

from __future__ import annotations

import asyncio
import subprocess
import time
from dataclasses import dataclass, field


@dataclass
class SessionRecord:
    session_id: str
    pod_name: str
    service_name: str
    local_port: int
    created_at: float = field(default_factory=time.time)
    port_forward_process: subprocess.Popen | None = None


class SessionStore:
    def __init__(self) -> None:
        self._sessions: dict[str, SessionRecord] = {}
        self._lock = asyncio.Lock()

    async def add(self, record: SessionRecord) -> None:
        async with self._lock:
            self._sessions[record.session_id] = record

    async def remove(self, session_id: str) -> SessionRecord | None:
        async with self._lock:
            return self._sessions.pop(session_id, None)

    async def get(self, session_id: str) -> SessionRecord | None:
        async with self._lock:
            return self._sessions.get(session_id)

    async def all_sessions(self) -> list[SessionRecord]:
        async with self._lock:
            return list(self._sessions.values())

    async def count(self) -> int:
        async with self._lock:
            return len(self._sessions)
