from pydantic import BaseModel
import os


class Settings(BaseModel):
    gcp_project_id: str = os.getenv("GCP_PROJECT_ID", "")

    items_sub: str = os.getenv("ITEMS_SUB", "items-sub")
    dlq_topic: str = os.getenv("DLQ_TOPIC", "items-dlq-topic")
    control_sub: str = os.getenv("CONTROL_SUB", "control-sub")

    mysql_host: str = os.getenv("MYSQL_HOST", "127.0.0.1")
    mysql_port: int = int(os.getenv("MYSQL_PORT", "3306"))
    mysql_user: str = os.getenv("MYSQL_USER", "root")
    mysql_password: str = os.getenv("MYSQL_PASSWORD", "")
    mysql_db: str = os.getenv("MYSQL_DB", "pubsub_app")

    worker_count: int = int(os.getenv("WORKER_COUNT", "8"))
    local_queue_size: int = int(os.getenv("LOCAL_QUEUE_SIZE", "200"))

    enable_ordering: bool = os.getenv("ENABLE_ORDERING", "true").lower() == "true"

    # Manager-related settings
    expected_producers: int = int(os.getenv("EXPECTED_PRODUCERS", "0"))
    drain_idle_seconds: int = int(os.getenv("DRAIN_IDLE_SECONDS", "30"))


settings = Settings()

