"""
api/schemas.py

Pydantic schemas for API request/response validation
"""

from pydantic import BaseModel
from datetime import datetime
from typing import Optional, List

# --- Response Schemas ---

class TopProductResponse(BaseModel):
    """Response for top products endpoint"""
    product_term: str
    mention_count: int
    channel_name: Optional[str] = None

class ChannelActivityResponse(BaseModel):
    """Response for channel activity endpoint"""
    date: str
    message_count: int
    avg_views: float
    total_forwards: int

class MessageSearchResponse(BaseModel):
    """Response for message search endpoint"""
    message_id: int
    channel_name: str
    message_date: datetime
    message_text: str
    views: int
    forwards: int

class VisualContentResponse(BaseModel):
    """Response for visual content stats endpoint"""
    channel_name: str
    total_images: int
    category_counts: dict
    avg_views_with_image: float

# --- Request Schemas ---

class SearchQuery(BaseModel):
    """Request for search endpoint"""
    query: str
    limit: Optional[int] = 20

class ProductQuery(BaseModel):
    """Request for top products endpoint"""
    limit: Optional[int] = 10
    channel: Optional[str] = None

class ChannelQuery(BaseModel):
    """Request for channel activity endpoint"""
    channel_name: str
