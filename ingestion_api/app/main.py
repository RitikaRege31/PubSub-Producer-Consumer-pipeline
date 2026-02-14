from fastapi import FastAPI
from .core.logging import setup_logging
from .api.v1.routes_ingest import router as ingest_router
from .api.v1.health import router as health_router

setup_logging()

app = FastAPI(title="Ingestion API", version="1.0.0")

app.include_router(health_router, prefix="/v1")
app.include_router(ingest_router, prefix="/v1")

