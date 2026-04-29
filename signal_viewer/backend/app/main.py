"""
FastAPI应用入口 - 信号查看服务
"""
import logging
import json
from typing import Optional
from contextlib import asynccontextmanager
from datetime import datetime, timedelta

from fastapi import FastAPI, Query
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import redis

from app.config import settings
from app.models import (
    Signal, 
    CrossSignal, 
    SignalListResponse, 
    CrossSignalListResponse, 
    StatsResponse
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
)
logger = logging.getLogger(__name__)

# Redis连接
redis_client: Optional[redis.Redis] = None


@asynccontextmanager
async def lifespan(app: FastAPI):
    """应用生命周期管理"""
    global redis_client
    
    # 初始化Redis连接
    redis_client = redis.Redis(
        host=settings.redis_host,
        port=settings.redis_port,
        db=settings.redis_db,
        password=settings.redis_password,
        decode_responses=True
    )
    
    logger.info("%s v%s started", settings.app_name, settings.app_version)
    yield
    
    if redis_client:
        redis_client.close()
    logger.info("%s stopped", settings.app_name)


app = FastAPI(
    title=settings.app_name,
    version=settings.app_version,
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.get("/api/v1/health")
async def health_check():
    """健康检查接口"""
    return {"status": "ok", "version": settings.app_version}


@app.get("/api/v1/signals", response_model=SignalListResponse)
async def get_signals(
    symbol: Optional[str] = None,
    resonance_type: Optional[str] = None,
    page: int = Query(1, ge=1),
    page_size: int = Query(20, ge=1, le=100)
):
    """
    获取共振信号列表
    
    - symbol: 筛选交易对
    - resonance_type: 筛选信号类型 (golden/dead)
    - page: 页码
    - page_size: 每页数量
    """
    try:
        # 从Redis Sorted Set获取信号
        key = settings.signal_redis_signal_log_key
        
        # 获取所有数据
        all_data = redis_client.zrange(key, 0, -1, desc=True)
        
        signals = []
        for data_str in all_data:
            try:
                data = json.loads(data_str)
                signal = Signal(**data)
                
                # 筛选
                if symbol and signal.symbol != symbol:
                    continue
                if resonance_type and signal.resonance_type != resonance_type:
                    continue
                    
                signals.append(signal)
            except Exception as e:
                logger.warning(f"解析信号数据失败: {e}")
                continue
        
        # 分页
        total = len(signals)
        start = (page - 1) * page_size
        end = start + page_size
        paginated_signals = signals[start:end]
        
        return SignalListResponse(
            signals=paginated_signals,
            total=total,
            page=page,
            page_size=page_size
        )
        
    except Exception as e:
        logger.error(f"获取信号列表失败: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/api/v1/cross-signals", response_model=CrossSignalListResponse)
async def get_cross_signals(
    symbol: Optional[str] = None,
    cross_type: Optional[str] = None,
    limit: int = Query(100, ge=1, le=500)
):
    """
    获取交叉信号列表
    
    - symbol: 筛选交易对
    - cross_type: 筛选交叉类型
    - limit: 返回数量限制
    """
    try:
        signals = []
        
        if symbol:
            # 查询指定交易对的所有交叉类型
            cross_types = ["ma_golden", "ma_dead", "macd_golden", "macd_dead"]
            for ct in cross_types:
                key = f"{symbol}:{ct}"
                data_list = redis_client.zrange(key, 0, -1, desc=True)
                
                for data_str in data_list[:limit]:
                    try:
                        data = json.loads(data_str)
                        signals.append(CrossSignal(**data))
                    except Exception as e:
                        logger.warning(f"解析交叉信号失败: {e}")
                        continue
        else:
            # 如果没有指定symbol，使用默认的交易对列表
            default_symbols = [
                "ETHUSDT",
                "BTCUSDT",
                "SOLUSDT",
                "TAOUSDT",
                "RIVERUSDT"
            ]
            
            cross_types = ["ma_golden", "ma_dead", "macd_golden", "macd_dead"]
            for sym in default_symbols:
                for ct in cross_types:
                    key = f"{sym}:{ct}"
                    data_list = redis_client.zrange(key, 0, -1, desc=True)
                    
                    for data_str in data_list[:limit // len(default_symbols)]:
                        try:
                            data = json.loads(data_str)
                            signals.append(CrossSignal(**data))
                        except Exception as e:
                            logger.warning(f"解析交叉信号失败: {e}")
                            continue
        
        # 按时间戳排序
        signals.sort(key=lambda x: x.event_timestamp, reverse=True)
        
        # 筛选类型
        if cross_type:
            signals = [s for s in signals if s.type == cross_type]
        
        return CrossSignalListResponse(
            signals=signals[:limit],
            total=len(signals)
        )
        
    except Exception as e:
        logger.error(f"获取交叉信号列表失败: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/api/v1/stats", response_model=StatsResponse)
async def get_stats():
    """获取统计数据"""
    try:
        key = settings.signal_redis_signal_log_key
        all_data = redis_client.zrange(key, 0, -1, desc=True)
        
        total_signals = len(all_data)
        golden_signals = 0
        dead_signals = 0
        today_signals = 0
        
        symbol_count = {}
        today_start = datetime.now().replace(hour=0, minute=0, second=0, microsecond=0)
        today_timestamp = int(today_start.timestamp() * 1000)
        
        for data_str in all_data:
            try:
                data = json.loads(data_str)
                
                # 统计金叉死叉
                if data.get("resonance_type") == "golden":
                    golden_signals += 1
                elif data.get("resonance_type") == "dead":
                    dead_signals += 1
                
                # 统计今日信号
                if data.get("event_timestamp", 0) >= today_timestamp:
                    today_signals += 1
                
                # 统计交易对
                symbol = data.get("symbol", "")
                if symbol:
                    symbol_count[symbol] = symbol_count.get(symbol, 0) + 1
                    
            except Exception as e:
                continue
        
        # 排序交易对
        top_symbols = [
            {"symbol": sym, "count": cnt}
            for sym, cnt in sorted(symbol_count.items(), key=lambda x: x[1], reverse=True)[:10]
        ]
        
        return StatsResponse(
            total_signals=total_signals,
            golden_signals=golden_signals,
            dead_signals=dead_signals,
            today_signals=today_signals,
            top_symbols=top_symbols
        )
        
    except Exception as e:
        logger.error(f"获取统计数据失败: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})


@app.get("/api/v1/symbols")
async def get_symbols():
    """获取所有交易对列表"""
    try:
        # 默认交易对列表
        default_symbols = [
            "ETHUSDT",
            "BTCUSDT",
            "SOLUSDT",
            "TAOUSDT",
            "RIVERUSDT"
        ]
        return {"symbols": default_symbols}
    except Exception as e:
        logger.error(f"获取交易对列表失败: {e}")
        return JSONResponse(status_code=500, content={"error": str(e)})
