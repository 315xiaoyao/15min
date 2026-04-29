import json
import time
import requests
import logging
from beijing_time import ts_ms_to_beijing
from config import INTERVAL,DEFAULT_SYMBOLS,HISTORY_KLINE_LIMIT

# Gate.io 合约 REST API URL
GATEIO_FUTURES_KLINE_URL = "https://api.gateio.ws/api/v4/futures/usdt/candlesticks"

def get_down_klines_data(symbol):
    try:
        params = {
            "contract": symbol,
            "interval": INTERVAL,
            "limit": HISTORY_KLINE_LIMIT,
        }
        resp = requests.get(GATEIO_FUTURES_KLINE_URL, params=params, timeout=10)
        resp.raise_for_status()
        raw_klines = resp.json()
        # print('raw_klines=',raw_klines)
        
        formatted_klines = []
        for kline in raw_klines[:-1]:  # 排除最后一根未闭合K线
                kline_data = {
                    "symbol": symbol,
                    "interval": INTERVAL,
                    "open_time": int(kline[0]) * 1000,  # 转换为毫秒
                    "open": float(kline[1]),
                    "high": float(kline[2]),
                    "low": float(kline[3]),
                    "close": float(kline[4]),
                    "volume": float(kline[5]),
                    "close_time": (int(kline[0]) + get_interval_seconds(INTERVAL)) * 1000,
                    "closed": True
                }
                kline_data['start_time'] = ts_ms_to_beijing(kline_data['open_time'])
                kline_data['end_time'] = ts_ms_to_beijing(kline_data['close_time'])
                formatted_klines.append(kline_data)
        logging.info(f"[OK] {symbol} 永续15m K线写入成功，数量={len(formatted_klines)}")
        # print("formatted_klines=",formatted_klines[-5:])
        return formatted_klines
        
    except Exception as e:
        logging.error(f"[ERROR] {symbol} 失败: {e}") 

def get_interval_seconds(interval):
    """
    获取时间间隔对应的秒数
    """
    interval_map = {
        "1m": 60,
        "5m": 5 * 60,
        "15m": 15 * 60,
        "30m": 30 * 60,
        "1h": 60 * 60,
        "4h": 4 * 60 * 60,
        "1d": 24 * 60 * 60
    }
    return interval_map.get(interval, 15 * 60)

if __name__ == "__main__":
    logging.info("开始下载-->15分钟K线历史数据")
    for symbol in DEFAULT_SYMBOLS:
        get_down_klines_data(symbol)
    logging.info("15分钟K线历史数据下载完成")