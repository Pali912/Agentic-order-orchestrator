
from fastapi import APIRouter, HTTPException
from sqlalchemy import text
from sqlalchemy.exc import SQLAlchemyError

from app.core.config import settings
from app.db.session import SessionDep


router = APIRouter(tags=["Health"])


@router.get("/healthz")
async def health_check():
    return {
        "status": "ok",
        "service": settings.service_name,
    }


@router.get("/readyz")
async def readiness_check(db: SessionDep):
    try:
        await db.execute(text("SELECT 1"))
    except SQLAlchemyError as exc:
        raise HTTPException(
            status_code=503,
            detail="Database unavailable",
        ) from exc

    return {
        "status": "ready",
        "database": "connected",
    }
