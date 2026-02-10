"""FastAPI application with per-user Kubernetes pod management."""

from __future__ import annotations

import asyncio
import time
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException

import config as cfg
from session_store import SessionStore
from k8s_manager import create_session, delete_session_resources, v1


store = SessionStore()


async def cleanup_expired_sessions() -> None:
    """Background task: delete sessions older than SESSION_TIMEOUT_SECONDS."""
    while True:
        await asyncio.sleep(cfg.CLEANUP_INTERVAL_SECONDS)
        now = time.time()
        sessions = await store.all_sessions()
        for record in sessions:
            age = now - record.created_at
            if age > cfg.SESSION_TIMEOUT_SECONDS:
                await store.remove(record.session_id)
                delete_session_resources(
                    record.pod_name,
                    record.service_name,
                    record.port_forward_process,
                )


def _cleanup_orphaned_pods() -> None:
    """Delete any replay pods left over from a previous server crash."""
    try:
        orphan_pods = v1.list_namespaced_pod(
            namespace=cfg.K8S_NAMESPACE,
            label_selector=f"app={cfg.POD_LABEL_PREFIX}",
        )
        for pod in orphan_pods.items:
            session_id = pod.metadata.labels.get("session", "")
            svc_name = f"replay-svc-{session_id}"
            delete_session_resources(pod.metadata.name, svc_name, None)
    except Exception:
        pass  # Non-critical on startup


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Start background cleanup on startup; clean all sessions on shutdown."""
    _cleanup_orphaned_pods()
    cleanup_task = asyncio.create_task(cleanup_expired_sessions())
    yield
    cleanup_task.cancel()
    sessions = await store.all_sessions()
    for record in sessions:
        await store.remove(record.session_id)
        delete_session_resources(
            record.pod_name,
            record.service_name,
            record.port_forward_process,
        )


app = FastAPI(
    title="K8s Replay Pod Manager",
    description="Creates per-user Kubernetes pods running a React app",
    lifespan=lifespan,
)


@app.post("/replay")
async def create_replay_session():
    """Create a new per-user pod and return the direct URL."""
    try:
        record = await create_session()
    except RuntimeError as e:
        raise HTTPException(status_code=503, detail=str(e))

    await store.add(record)

    return {
        "session_id": record.session_id,
        "url": f"http://localhost:{record.local_port}",
        "pod_name": record.pod_name,
        "message": "Your dedicated replay pod is ready.",
        "expires_in_seconds": cfg.SESSION_TIMEOUT_SECONDS,
    }


@app.delete("/cleanup/{session_id}")
async def cleanup_session(session_id: str):
    """Manually delete a specific user session and its pod."""
    record = await store.remove(session_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"Session '{session_id}' not found")

    delete_session_resources(
        record.pod_name,
        record.service_name,
        record.port_forward_process,
    )

    return {"message": f"Session '{session_id}' cleaned up successfully."}


@app.delete("/cleanup")
async def cleanup_all_sessions():
    """Delete all active sessions and their pods."""
    sessions = await store.all_sessions()
    count = 0
    for record in sessions:
        await store.remove(record.session_id)
        delete_session_resources(
            record.pod_name,
            record.service_name,
            record.port_forward_process,
        )
        count += 1

    return {"message": f"Cleaned up {count} session(s)."}


@app.get("/sessions")
async def list_sessions():
    """List all active sessions."""
    sessions = await store.all_sessions()
    return [
        {
            "session_id": r.session_id,
            "pod_name": r.pod_name,
            "url": f"http://localhost:{r.local_port}",
            "age_seconds": int(time.time() - r.created_at),
        }
        for r in sessions
    ]


@app.get("/health")
async def health_check():
    """Basic health check."""
    return {"status": "healthy", "active_sessions": await store.count()}
