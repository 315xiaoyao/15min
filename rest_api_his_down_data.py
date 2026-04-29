import json
import time
import requests
import logging
from beijing_time import ts_ms_to_beijing
from config import INTERVAL,DEFAULT_SYMBOLS,HISTORY_KLINE_LIMIT

def get_down_klines_data(symbol):
    try:
        # 内联 fetch_fapi_klines 逻辑
        FAPI_KLINE_URL = "https://fapi.binance.com/fapi/v1/klines"
        params = {
                "symbol": symbol,
                "interval": INTERVAL,
                "limit": HISTORY_KLINE_LIMIT,
        }
        resp = requests.get(FAPI_KLINE_URL, params=params, timeout=10)
        resp.raise_for_status()
        raw_klines = resp.json()
        # print('raw_klines=',raw_klines)
        
        formatted_klines = []
        for kline in raw_klines[:-1]:  # 排除最后一根未闭合K线
                kline_data = {
                    "symbol": symbol,
                    "interval": INTERVAL,
                    "open_time": int(kline[0]),
                    "open": float(kline[1]),
                    "high": float(kline[2]),
                    "low": float(kline[3]),
                    "close": float(kline[4]),
                    "volume": float(kline[5]),
                    "close_time": int(kline[6]),
                    "closed": True
                }
                # 添加北京时间字段,只是时间转换好查看，不参与计算逻辑
                kline_data['start_time'] = ts_ms_to_beijing(kline_data['open_time'])
                kline_data['end_time'] = ts_ms_to_beijing(kline_data['close_time'])
                formatted_klines.append(kline_data)
        logging.info(f"[OK] {symbol} 永续15m K线写入成功，数量={len(formatted_klines)}")
        # print("formatted_klines=",formatted_klines[-5:])
        return formatted_klines
        
    except Exception as e:
        logging.error(f"[ERROR] {symbol} 失败: {e}") 

if __name__ == "__main__":
    logging.info("开始下载-->15分钟K线历史数据")
    for symbol in DEFAULT_SYMBOLS:
        get_down_klines_data(symbol)
    logging.info("15分钟K线历史数据下载完成")