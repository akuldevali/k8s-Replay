"""Application configuration constants."""

# Kubernetes
K8S_NAMESPACE = "default"
REACT_IMAGE = "replay-react-app:latest"
CONTAINER_PORT = 3000
POD_LABEL_PREFIX = "replay-session"

# Session management
SESSION_TIMEOUT_SECONDS = 600  # 10 minutes
CLEANUP_INTERVAL_SECONDS = 30  # How often the background janitor runs

# FastAPI
API_HOST = "0.0.0.0"
API_PORT = 8000
