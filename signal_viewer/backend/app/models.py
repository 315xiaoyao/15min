"""
数据模型
"""
from pydantic import BaseModel
from typing import Optional, List
from datetime import datetime


class Signal(BaseModel):
    """信号模型"""
    symbol: str
    cross_type: str
    resonance_type: str
    water_status: str
    price: float
    open_price: float
    status: str
    event_time: str
    event_timestamp: int
    ma5: float
    ma10: float
    ma60: float
    dif: float
    dea: float
    history_type: Optional[str] = None
    history_price: Optional[float] = None
    history_time: Optional[str] = None
    
    class Config:
        json_schema_extra = {
            "example": {
                "symbol": "BTCUSDT",
                "cross_type": "ma_golden",
                "resonance_type": "golden",
                "water_status": "水上",
                "price": 50000.0,
                "open_price": 49800.0,
                "status": "closed",
                "event_time": "2026-04-28 10:30:00",
                "event_timestamp": 1744511400000,
                "ma5": 49900.0,
                "ma10": 49850.0,
                "ma60": 49500.0,
                "dif": 100.0,
                "dea": 80.0,
                "history_type": "macd_golden",
                "history_price": 49950.0,
                "history_time": "2026-04-28 10:15:00"
            }
        }


class CrossSignal(BaseModel):
    """交叉信号模型"""
    type: str
    symbol: str
    price: float
    open_price: float
    status: str
    event_time: str
    event_timestamp: int
    ma: dict
    macd: dict


class SignalListResponse(BaseModel):
    """信号列表响应"""
    signals: List[Signal]
    total: int
    page: int
    page_size: int


class CrossSignalListResponse(BaseModel):
    """交叉信号列表响应"""
    signals: List[CrossSignal]
    total: int


class StatsResponse(BaseModel):
    """统计响应"""
    total_signals: int
    golden_signals: int
    dead_signals: int
    today_signals: int
    top_symbols: List[dict]
