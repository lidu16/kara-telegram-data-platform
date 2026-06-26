"""
api/main.py - Simplified version that uses raw.telegram_messages
"""

from fastapi import FastAPI, Depends, HTTPException, Query
from sqlalchemy.orm import Session
from sqlalchemy import text
from typing import Optional, List
from fastapi.middleware.cors import CORSMiddleware
import logging

from .database import get_db

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

app = FastAPI(
    title="Medical Telegram Data API",
    description="Analytical API (simplified – uses raw data)",
    version="1.0.0",
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=["*"],
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)

@app.get("/")
def root():
    return {
        "message": "Medical Telegram Data API (simplified)",
        "status": "running",
        "endpoints": [
            "/api/ping",
            "/api/reports/top-products",
            "/api/channels/{channel_name}/activity",
            "/api/search/messages",
            "/api/reports/visual-content"
        ]
    }

@app.get("/api/ping")
def ping():
    return {"status": "ok", "message": "API is alive!"}

@app.get("/api/reports/top-products")
def get_top_products(
    limit: int = Query(10, ge=1, le=50),
    channel: Optional[str] = None,
    db: Session = Depends(get_db)
):
    """Simple top products based on raw messages (just counts per channel for now)"""
    try:
        query = """
        SELECT 
            channel_name,
            COUNT(*) as message_count,
            AVG(views) as avg_views
        FROM raw.telegram_messages
        WHERE 1=1
        """
        params = {}
        if channel:
            query += " AND channel_name = :channel"
            params["channel"] = channel
        query += " GROUP BY channel_name ORDER BY message_count DESC LIMIT :limit"
        params["limit"] = limit

        result = db.execute(text(query), params)
        return [{"channel": row[0], "message_count": row[1], "avg_views": float(row[2]) if row[2] else 0} for row in result]
    except Exception as e:
        logger.error(f"Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/channels/{channel_name}/activity")
def get_channel_activity(
    channel_name: str,
    days: int = Query(30, ge=1, le=365),
    db: Session = Depends(get_db)
):
    try:
        query = """
        SELECT 
            DATE(message_date) as date,
            COUNT(*) as message_count,
            AVG(views) as avg_views,
            SUM(forwards) as total_forwards
        FROM raw.telegram_messages
        WHERE channel_name = :channel_name
            AND message_date >= NOW() - INTERVAL ':days days'
        GROUP BY DATE(message_date)
        ORDER BY date DESC
        """
        result = db.execute(text(query), {"channel_name": channel_name, "days": days})
        rows = result.fetchall()
        return [{
            "date": row[0].isoformat() if row[0] else None,
            "message_count": row[1],
            "avg_views": float(row[2]) if row[2] else 0,
            "total_forwards": row[3] or 0
        } for row in rows]
    except Exception as e:
        logger.error(f"Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/search/messages")
def search_messages(
    query_text: str = Query(..., min_length=2),
    limit: int = Query(20, ge=1, le=100),
    channel: Optional[str] = None,
    db: Session = Depends(get_db)
):
    try:
        search_query = """
        SELECT 
            message_id,
            channel_name,
            message_date,
            message_text,
            views,
            forwards
        FROM raw.telegram_messages
        WHERE message_text ILIKE :pattern
        """
        params = {"pattern": f"%{query_text}%"}
        if channel:
            search_query += " AND channel_name = :channel"
            params["channel"] = channel
        search_query += " ORDER BY message_date DESC LIMIT :limit"
        params["limit"] = limit

        result = db.execute(text(search_query), params)
        return [{
            "message_id": row[0],
            "channel_name": row[1],
            "message_date": row[2],
            "message_text": row[3] or "",
            "views": row[4] or 0,
            "forwards": row[5] or 0
        } for row in result]
    except Exception as e:
        logger.error(f"Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))

@app.get("/api/reports/visual-content")
def get_visual_content_stats(db: Session = Depends(get_db)):
    try:
        query = """
        SELECT 
            channel_name,
            COUNT(*) as total_messages,
            SUM(CASE WHEN has_media THEN 1 ELSE 0 END) as total_images,
            AVG(views) as avg_views
        FROM raw.telegram_messages
        GROUP BY channel_name
        ORDER BY total_images DESC
        """
        result = db.execute(text(query))
        return [{
            "channel_name": row[0],
            "total_messages": row[1],
            "total_images": row[2] or 0,
            "avg_views": float(row[3]) if row[3] else 0
        } for row in result]
    except Exception as e:
        logger.error(f"Error: {e}")
        raise HTTPException(status_code=500, detail=str(e))