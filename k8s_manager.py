"""Kubernetes resource management for per-user replay pods."""

from __future__ import annotations

import asyncio
import socket
import subprocess
import uuid

from kubernetes import client, config as k8s_config

from session_store import SessionRecord
import config as cfg

# Load kubeconfig once at module level
k8s_config.load_kube_config()
v1 = client.CoreV1Api()


def _generate_session_id() -> str:
    return uuid.uuid4().hex[:12]


def _find_free_port() -> int:
    """Find an available TCP port on localhost."""
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("", 0))
        return s.getsockname()[1]


def create_pod(session_id: str) -> str:
    """Create a Pod for the given session. Returns the pod name."""
    pod_name = f"replay-{session_id}"
    pod_manifest = client.V1Pod(
        api_version="v1",
        kind="Pod",
        metadata=client.V1ObjectMeta(
            name=pod_name,
            namespace=cfg.K8S_NAMESPACE,
            labels={
                "app": cfg.POD_LABEL_PREFIX,
                "session": session_id,
            },
        ),
        spec=client.V1PodSpec(
            containers=[
                client.V1Container(
                    name="react-app",
                    image=cfg.REACT_IMAGE,
                    image_pull_policy="Never",
                    ports=[
                        client.V1ContainerPort(container_port=cfg.CONTAINER_PORT)
                    ],
                    resources=client.V1ResourceRequirements(
                        requests={"cpu": "50m", "memory": "64Mi"},
                        limits={"cpu": "200m", "memory": "128Mi"},
                    ),
                )
            ],
            restart_policy="Always",
        ),
    )
    v1.create_namespaced_pod(namespace=cfg.K8S_NAMESPACE, body=pod_manifest)
    return pod_name


def create_service(session_id: str) -> str:
    """Create a NodePort Service selecting only this session's pod."""
    svc_name = f"replay-svc-{session_id}"
    svc_manifest = client.V1Service(
        api_version="v1",
        kind="Service",
        metadata=client.V1ObjectMeta(
            name=svc_name,
            namespace=cfg.K8S_NAMESPACE,
            labels={
                "app": cfg.POD_LABEL_PREFIX,
                "session": session_id,
            },
        ),
        spec=client.V1ServiceSpec(
            type="NodePort",
            selector={"session": session_id},
            ports=[
                client.V1ServicePort(
                    port=80,
                    target_port=cfg.CONTAINER_PORT,
                    protocol="TCP",
                )
            ],
        ),
    )
    v1.create_namespaced_service(namespace=cfg.K8S_NAMESPACE, body=svc_manifest)
    return svc_name


async def wait_for_pod_ready(pod_name: str, timeout: int = 60) -> bool:
    """Poll until the pod reaches Running phase with ready containers."""
    for _ in range(timeout):
        pod = v1.read_namespaced_pod(name=pod_name, namespace=cfg.K8S_NAMESPACE)
        if pod.status.phase == "Running":
            if pod.status.container_statuses:
                if all(cs.ready for cs in pod.status.container_statuses):
                    return True
        await asyncio.sleep(1)
    return False


def start_port_forward(pod_name: str, local_port: int) -> subprocess.Popen:
    """Start kubectl port-forward as a background subprocess."""
    proc = subprocess.Popen(
        [
            "kubectl",
            "port-forward",
            f"pod/{pod_name}",
            f"{local_port}:{cfg.CONTAINER_PORT}",
            "-n",
            cfg.K8S_NAMESPACE,
        ],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    return proc


async def create_session() -> SessionRecord:
    """Full lifecycle: create pod, service, port-forward, return SessionRecord."""
    session_id = _generate_session_id()
    pod_name = create_pod(session_id)
    svc_name = create_service(session_id)

    ready = await wait_for_pod_ready(pod_name)
    if not ready:
        delete_session_resources(pod_name, svc_name, None)
        raise RuntimeError(f"Pod {pod_name} did not become ready within timeout")

    local_port = _find_free_port()
    pf_proc = start_port_forward(pod_name, local_port)

    # Brief pause to let port-forward establish
    await asyncio.sleep(2)

    return SessionRecord(
        session_id=session_id,
        pod_name=pod_name,
        service_name=svc_name,
        local_port=local_port,
        port_forward_process=pf_proc,
    )


def delete_session_resources(
    pod_name: str,
    service_name: str,
    pf_proc: subprocess.Popen | None,
) -> None:
    """Delete the pod, service, and kill the port-forward subprocess."""
    if pf_proc and pf_proc.poll() is None:
        pf_proc.terminate()
        try:
            pf_proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            pf_proc.kill()

    try:
        v1.delete_namespaced_service(name=service_name, namespace=cfg.K8S_NAMESPACE)
    except client.exceptions.ApiException as e:
        if e.status != 404:
            raise
    try:
        v1.delete_namespaced_pod(name=pod_name, namespace=cfg.K8S_NAMESPACE)
    except client.exceptions.ApiException as e:
        if e.status != 404:
            raise
