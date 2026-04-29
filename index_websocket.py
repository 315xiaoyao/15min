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
# =========================
# 第2步:获取需要监听的URL
# 合约WS_URL = "wss://fstream.binance.com/ws/btcusdt@kline_15m"
def duo_heyue_url(DEFAULT_SYMBOLS, INTERVAL):
        # 定义拼接 WebSocket URL
        # 构建订阅流列表，将每个交易对转换为小写并添加K线订阅格式
    streams = [
        f"{s.lower()}@kline_{INTERVAL}"
        # f"btcusdt@markPrice@1s", 支持定义时间,每秒传1份数据，但是没有闭合k线数据
        for s in DEFAULT_SYMBOLS
        ]
    if not streams:
        print("⚠️ 获取监听合约URL失败")
        return
    WS_URL = "wss://fstream.binance.com/market/ws/" + "/".join(streams)
    print(f"✅合约URL: {WS_URL}")
    return WS_URL
from ma_macd_calculate import macd_update

def on_message(ws, message):
    """
    处理从WebSocket接收到的消息
    :param ws: WebSocket连接对象
    :param message: 接收到的原始消息
    """
    try:
        logging.debug(f"收到原始消息: {message}")
        data = json.loads(message)
        logging.info(f"收到WebSocket数据 | 交易对: {data.get('s', 'UNKNOWN')} | 事件类型: {data.get('e', 'UNKNOWN')}")
        macd_update(data)

        if 'k' in data:
            event_type = data['e']
            event_time = data['E']
            kline = data['k']
            symbol = kline['s']
            interval = kline['i']
            start_time = kline['t']
            end_time = kline['T']
            open_price = kline['o']
            close_price = kline['c']
            high_price = kline['h']
            low_price = kline['l']
            volume = kline['v']
            quote_volume = kline['q']
            trades_num = kline['n']
            is_closed = kline['x']
            taker_buy_base_asset_volume = kline['V']
            taker_buy_quote_asset_volume = kline['Q']
            event_time_Beijing = ts_ms_to_beijing(event_time)
            end_time_Beijing = ts_ms_to_beijing(end_time)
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

def create_ws():
    """
    创建WebSocket连接对象
    :return: WebSocketApp对象
    """
    ws_url = duo_heyue_url(DEFAULT_SYMBOLS, INTERVAL)
    return websocket.WebSocketApp(
        ws_url,  # WebSocket订阅URL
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