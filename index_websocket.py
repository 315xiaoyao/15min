from asyncio import streams
import websocket
import json
import time
import logging
from config import INTERVAL,DEFAULT_SYMBOLS,RECONNECT_DELAY,HISTORY_KLINE_LIMIT
from beijing_time import ts_ms_to_beijing

# 只干一件事，通过websocket获取实时数据，扔给后端MA和MACD计算模块
# =========================
# 基础配置
# k线间隔和定义都在config.py文件里面获取
# 第1步:配置日志
# =========================
# 配置日志
from config import LOG_FILES, LOG_FORMAT, LOG_LEVEL
import logging
from logging.handlers import RotatingFileHandler

# 配置日志 - 使用轮转日志
logging.basicConfig(
    level=LOG_LEVEL,
    format=LOG_FORMAT,
    handlers=[
        logging.StreamHandler(),
        RotatingFileHandler(
            LOG_FILES['index_websocket'],
            maxBytes=100*1024*1024,
            backupCount=5,
            mode='a',
            encoding='utf-8'
        )
    ]
)

# Gate.io 合约 WebSocket URL
WS_URL = "wss://fx-ws.gateio.ws/v4/ws/usdt"

# Gate.io 时间间隔映射
INTERVAL_MAP = {
    "1m": "1m",
    "5m": "5m",
    "15m": "15m",
    "30m": "30m",
    "1h": "1h",
    "4h": "4h",
    "1d": "1d"
}

# 存储每个交易对的最后K线时间戳，用于判断K线闭合
last_kline_timestamps = {}
# 存储每个交易对的最后K线数据
last_kline_data = {}

def build_subscribe_message(symbols, interval):
    """
    构建Gate.io WebSocket订阅消息
    """
    channel = f"futures.candlesticks.{interval}"
    subscribe_msg = {
        "time": int(time.time()),
        "channel": channel,
        "event": "subscribe",
        "payload": symbols
    }
    return json.dumps(subscribe_msg)
from ma_macd_calculate import macd_update

def convert_gateio_to_binance_format(gateio_data, is_closed=False):
    """
    将Gate.io WebSocket数据格式转换为币安格式
    """
    result = gateio_data.get('result', {})
    symbol = result.get('n', '').replace('_', '')
    interval = result.get('interval', INTERVAL)
    start_time = result.get('t', 0) * 1000  # 转换为毫秒
    end_time = start_time + get_interval_ms(interval)
    
    return {
        'e': 'kline',
        'E': int(time.time() * 1000),  # 当前时间戳(毫秒)
        's': symbol,
        'k': {
            't': start_time,
            'T': end_time,
            's': symbol,
            'i': interval,
            'o': result.get('o', '0'),
            'c': result.get('c', '0'),
            'h': result.get('h', '0'),
            'l': result.get('l', '0'),
            'v': result.get('v', '0'),
            'q': '0',  # quote_volume
            'n': '0',  # trades_num
            'x': is_closed,  # 使用传入的闭合状态
            'V': '0',  # taker_buy_base_asset_volume
            'Q': '0'   # taker_buy_quote_asset_volume
        }
    }

def get_interval_ms(interval):
    """
    获取时间间隔对应的毫秒数
    """
    interval_map = {
        "1m": 60 * 1000,
        "5m": 5 * 60 * 1000,
        "15m": 15 * 60 * 1000,
        "30m": 30 * 60 * 1000,
        "1h": 60 * 60 * 1000,
        "4h": 4 * 60 * 60 * 1000,
        "1d": 24 * 60 * 60 * 1000
    }
    return interval_map.get(interval, 15 * 60 * 1000)

def on_message(ws, message):
    """
    处理从WebSocket接收到的消息
    :param ws: WebSocket连接对象
    :param message: 接收到的原始消息
    """
    try:
        logging.debug(f"收到原始消息: {message}")
        data = json.loads(message)
        
        event = data.get('event', '')
        if event == 'update':
            result = data.get('result', {})
            symbol = result.get('n', '').replace('_', '')
            current_timestamp = result.get('t', 0)
            
            # 获取上一次记录的时间戳
            last_timestamp = last_kline_timestamps.get(symbol)
            
            if last_timestamp is not None:
                # 如果时间戳变大，说明上一个K线已闭合
                if current_timestamp > last_timestamp:
                    # 处理上一个K线（闭合状态）
                    if symbol in last_kline_data:
                        logging.info(f"检测到K线闭合 | 交易对: {symbol} | 时间戳: {last_timestamp}")
                        closed_data = convert_gateio_to_binance_format(last_kline_data[symbol], is_closed=True)
                        macd_update(closed_data)
            
            # 更新记录
            last_kline_timestamps[symbol] = current_timestamp
            last_kline_data[symbol] = data.copy()
            
            # 处理当前K线（未闭合状态）
            live_data = convert_gateio_to_binance_format(data, is_closed=False)
            logging.info(f"收到WebSocket数据 | 交易对: {symbol} | 事件类型: {event}")
            macd_update(live_data)
        
        elif event == 'subscribe':
            logging.info(f"订阅成功: {data}")
        elif event == 'error':
            logging.error(f"WebSocket错误: {data}")
        
    except Exception as e:
        logging.exception(f"处理WebSocket消息异常: {e}")

def on_error(ws, error):
    """
    处理WebSocket连接错误
    :param ws: WebSocket连接对象
    :param error: 错误信息
    """
    logging.error(f"WebSocket错误: {error}")

def on_close(ws, close_status_code, close_msg):
    logging.warning(
        f"WebSocket关闭 | code={close_status_code}, msg={close_msg}"
    )

def on_open(ws):
    """
    WebSocket连接建立时的回调函数
    :param ws: WebSocket连接对象
    """
    logging.info("WebSocket连接已建立")
    subscribe_msg = build_subscribe_message(DEFAULT_SYMBOLS, INTERVAL)
    ws.send(subscribe_msg)
    logging.info(f"已发送订阅消息: {subscribe_msg}")

def create_ws():
    """
    创建WebSocket连接对象
    :return: WebSocketApp对象
    """
    return websocket.WebSocketApp(
        WS_URL,  # Gate.io WebSocket URL
        on_open=on_open,      # 连接建立时的回调
        on_message=on_message, # 接收到消息时的回调
        on_error=on_error,    # 发生错误时的回调
        on_close=on_close     # 连接关闭时的回调
    )

def run():
    """
    主运行函数，负责建立和维护WebSocket连接
    包含自动重连机制
    """
    # 无限循环，确保连接持续可用
    while True:
        try:
            logging.info("开始建立WebSocket连接...")
            # 创建WebSocket连接对象
            ws = create_ws()
            # 启动WebSocket长连接，保持持续监听
            ws.run_forever(
                ping_interval=20,   # 每20秒发送一次 ping
                ping_timeout=10     # 10秒没 pong 认为超时
            )
        except Exception as e:
            logging.exception(f"WebSocket运行异常: {e}")
        # 记录重连日志，等待指定时间后重试
        logging.info(f"{RECONNECT_DELAY} 秒后重连...")
        time.sleep(RECONNECT_DELAY)

if __name__ == "__main__":
    # 程序入口点，启动WebSocket监听
    run()