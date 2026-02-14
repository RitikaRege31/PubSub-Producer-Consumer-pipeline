from pydantic import BaseModel
import os


class Settings(BaseModel):
    gcp_project_id: str = os.getenv("GCP_PROJECT_ID", "")
    items_topic: str = os.getenv("ITEMS_TOPIC", "items-topic")
    control_topic: str = os.getenv("CONTROL_TOPIC", "control-topic")

    enable_ordering: bool = os.getenv("ENABLE_ORDERING", "true").lower() == "true"


settings = Settings()

