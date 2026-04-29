# -*- coding: utf-8 -*-
"""
MA/MACD共振检测模块

功能：
1. 消费Kafka交叉事件
2. 检测45分钟窗口内的共振信号
3. 发送企业微信通知（冷却期+价格阈值去重）
4. 延迟确认机制：10秒内出现相反信号则覆盖，避免频繁发送矛盾信号
"""

from config import (
    KAFKA_CONSUMER_CONFIG, KAFKA_TOPIC_JC_event, REDIS_CONFIG,
    WECHAT_SZ_WEBHOOK_URL, WECHAT_BTC_WEBHOOK_URL, RESONANCE_TIME_WINDOW, RESONANCE_COOLDOWN_MINUTES
)
from confluent_kafka import Consumer
import json
import redis
import logging
import os
import requests
import time

# ========================
# 日志配置
# ========================
from config import LOG_FILES, LOG_FORMAT, LOG_LEVEL
from logging.handlers import RotatingFileHandler

logger = logging.getLogger('ma_macd_gongzhen')
logger.setLevel(LOG_LEVEL)
formatter = logging.Formatter(LOG_FORMAT)

file_handler = RotatingFileHandler(
    LOG_FILES['ma_macd_gongzhen'],
    maxBytes=100*1024*1024,
    backupCount=5,
    mode='a',
    encoding='utf-8'
)
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

logger.propagate = False

# ========================
# 配置
# ========================
rds = redis.Redis(**REDIS_CONFIG)

# 价格阈值（价格变化超过此值时仍发送）
PRICE_THRESHOLDS = {"ETHUSDT": 5, "BTCUSDT": 200}

# 延迟确认时间（秒）
CONFIRM_DELAY_SECONDS = 10

CROSS_TYPE_MAP = {
    "ma_golden":   ("macd_golden", "MA->MACD金叉", "看多信号"),
    "ma_dead":     ("macd_dead",   "MA->MACD死叉", "看空信号"),
    "macd_golden": ("ma_golden",   "MACD->MA金叉", "看多信号"),
    "macd_dead":   ("ma_dead",     "MACD->MA死叉", "看空信号"),
}

SYMBOL_WEBHOOK_MAP = {
    "BTCUSDT": WECHAT_BTC_WEBHOOK_URL,
    "ETHUSDT": WECHAT_BTC_WEBHOOK_URL,
}
DEFAULT_WEBHOOK = WECHAT_SZ_WEBHOOK_URL
RESONANCE_LOG_KEY = "resonance:sent:log"


def get_resonance_type(cross_type: str) -> str:
    """获取共振类型：golden 或 dead"""
    return "golden" if "golden" in cross_type else "dead"


def get_opposite_type(resonance_type: str) -> str:
    """获取相反类型"""
    return "dead" if resonance_type == "golden" else "golden"


def record_pending_signal(symbol: str, cross_type: str, current: dict, history: dict, expire_time: int):
    """
    记录待确认信号到 Redis ZSet
    
    统一使用 ZSet 存储待确认信号，避免 String + ZSet 双重存储导致的时序问题
    
    Key: resonance:pending:queue (Sorted Set)
    Member: JSON {cross_type, current, history, symbol}
    Score: 到期时间戳（毫秒）
    
    Args:
        symbol: 交易对
        cross_type: 交叉类型
        current: 当前交叉数据
        history: 历史交叉数据
        expire_time: 到期时间戳（毫秒）
    """
    pending_zset_key = "resonance:pending:queue"
    pending_data = {
        "cross_type": cross_type,
        "current": current,
        "history": history,
        "symbol": symbol,
        "expire_time": expire_time
    }
    
    # 先删除该 symbol 之前的待确认记录（如果有）
    remove_pending_by_symbol(symbol)
    
    # 添加到 ZSet
    rds.zadd(pending_zset_key, {json.dumps(pending_data): expire_time})
    
    logger.info(f"📝 待确认信号已记录：{symbol} {cross_type} | 到期时间:{int(expire_time/1000)} | 等待{CONFIRM_DELAY_SECONDS}秒确认")


def remove_pending_by_symbol(symbol: str):
    """
    删除指定 symbol 的所有待确认信号
    
    遍历 ZSet 找到该 symbol 的所有记录并删除
    
    Args:
        symbol: 交易对
    """
    pending_zset_key = "resonance:pending:queue"
    try:
        all_items = rds.zrange(pending_zset_key, 0, -1)
        for item in all_items:
            try:
                data = json.loads(item.decode('utf-8'))
                if data.get("symbol") == symbol:
                    rds.zrem(pending_zset_key, item)
                    logger.info(f"🗑️ 已删除待确认信号：{symbol} {data.get('cross_type')}")
            except Exception as e:
                logger.error(f"❌ 解析待确认信号失败：{e}")
                rds.zrem(pending_zset_key, item)
    except Exception as e:
        logger.error(f"❌ 删除待确认信号失败：{e}")


def check_and_cancel_opposite_signal(symbol: str, cross_type: str) -> bool:
    """
    检查并取消相反类型的待确认信号
    
    统一从 ZSet 中查询和删除待确认信号
    
    Returns:
        True: 取消了相反信号
        False: 没有相反信号
    """
    pending_zset_key = "resonance:pending:queue"
    
    try:
        # 从 ZSet 获取所有待确认信号
        all_items = rds.zrange(pending_zset_key, 0, -1)
        
        for item in all_items:
            try:
                data = json.loads(item.decode('utf-8'))
                
                # 检查是否是同一个 symbol
                if data.get("symbol") != symbol:
                    continue
                
                pending_type = get_resonance_type(data["cross_type"])
                current_type = get_resonance_type(cross_type)
                
                # 如果是相反类型的信号，删除它
                if pending_type != current_type:
                    rds.zrem(pending_zset_key, item)
                    logger.info(f" 取消相反信号：{symbol} {data['cross_type']} → {cross_type}")
                    return True
                    
            except Exception as e:
                logger.error(f"❌ 解析待确认信号失败：{e}")
                rds.zrem(pending_zset_key, item)
                
    except Exception as e:
        logger.error(f"❌ 检查待确认信号失败：{e}")
    
    return False


def check_pending_signals():
    """
    检查所有待确认信号是否到期
    
    统一从 ZSet 获取待确认信号，根据 score（到期时间）判断是否到期
    
    流程：
    1. 查询 ZSet 中 score <= now 的到期记录
    2. 直接从记录中获取数据进行发送
    3. 发送成功后从 ZSet 删除
    """
    pending_zset_key = "resonance:pending:queue"
    now = int(time.time() * 1000)
    
    try:
        # 查询到期的信号
        expired_items = rds.zrangebyscore(pending_zset_key, 0, now)
        
        if not expired_items:
            return
        
        logger.info(f"⏰ 发现 {len(expired_items)} 个到期待确认信号")
        
        for item in expired_items:
            try:
                # 直接从 ZSet member 中获取完整数据
                data = json.loads(item.decode('utf-8'))
                symbol = data["symbol"]
                cross_type = data["cross_type"]
                current = data["current"]
                history = data["history"]
                
                logger.info(f"⏰ 待确认信号到期：{symbol} {cross_type}")
                
                # 构建确认数据结构
                confirm_data = {
                    "cross_type": cross_type,
                    "current": current,
                    "history": history
                }
                
                # 发送确认信号
                send_confirmed_signal(confirm_data)
                
                # 从 ZSet 删除已处理的记录
                rds.zrem(pending_zset_key, item)
                logger.info(f"✅ 已处理到期信号：{symbol} {cross_type}")
                
            except Exception as e:
                logger.error(f"❌ 处理到期信号失败：{e}")
                # 即使失败也删除问题记录，避免阻塞
                try:
                    rds.zrem(pending_zset_key, item)
                except:
                    pass
                
    except Exception as e:
        logger.error(f"❌ 检查待确认信号失败：{e}")


def send_confirmed_signal(pending_data: dict):
    """发送已确认的信号"""
    cross_type = pending_data["cross_type"]
    current = pending_data["current"]
    history = pending_data["history"]
    symbol = current["symbol"]
    
    resonance_type = get_resonance_type(cross_type)
    lock_key = f"resonance:{symbol}:{resonance_type}"
    cooldown_seconds = RESONANCE_COOLDOWN_MINUTES * 60
    
    if rds.exists(lock_key):
        logger.info(f"⏳ 冷却期内，跳过发送: {symbol} {resonance_type}")
        return
    
    msg = build_message(current, history, cross_type)
    logger.info(f"✅ 信号确认发送: {symbol} - {cross_type}")
    logger.info(f"� [DEBUG] 消息内容:\n{msg}")
    
    if send_wechat_message(msg, symbol):
        save_resonance_log(current, history, cross_type)
        rds.setex(lock_key, cooldown_seconds, "1")
        
        price_key = f"resonance_price:{symbol}:{resonance_type}"
        rds.setex(price_key, cooldown_seconds, str(current["price"]))


def should_send_resonance(symbol, cross_type, target_cross_type, current_price):
    """
    检查是否发送共振通知（已废弃，逻辑移至 detect_resonance）
    保留此函数以兼容现有代码
    """
    return True


def send_wechat_message(message, symbol):
    """发送企业微信消息"""
    webhook_url = SYMBOL_WEBHOOK_MAP.get(symbol, DEFAULT_WEBHOOK)
    if not webhook_url:
        logger.error("❌ webhook未配置")
        return False
    
    try:
        resp = requests.post(
            webhook_url,
            headers={'Content-Type': 'application/json'},
            json={"msgtype": "text", "text": {"content": message}},
            timeout=5
        )
        if resp.status_code == 200:
            logger.info(f"✅ 消息发送成功")
            return True
        logger.error(f"❌ 发送失败: {resp.text}")
    except Exception as e:
        logger.error(f"❌ 发送异常: {e}")
    return False


def get_water_status(price, ma60):
    """判断水上/水下状态"""
    return "水上" if price > ma60 else "水下"


def save_resonance_log(current, history, cross_type):
    """保存共振发送记录到Redis"""
    try:
        log_data = {
            "symbol": current["symbol"],
            "cross_type": cross_type,
            "resonance_type": get_resonance_type(cross_type),
            "water_status": get_water_status(current['price'], current['ma60']),
            "price": current["price"],
            "open_price": current["open_price"],
            "status": current["status"],
            "event_time": current["event_time"],
            "event_timestamp": current["event_timestamp"],
            "ma5": current["ma5"],
            "ma10": current["ma10"],
            "ma60": current["ma60"],
            "dif": current["dif"],
            "dea": current["dea"],
            "history_type": history["type"],
            "history_price": history.get("price"),
            "history_time": history.get("event_time"),
        }
        rds.zadd(RESONANCE_LOG_KEY, {json.dumps(log_data): current["event_timestamp"]})
        logger.info(f"📝 共振记录已保存: {current['symbol']} {cross_type}")
    except Exception as e:
        logger.error(f"❌ 保存共振记录失败: {e}")


def build_message(current, history, cross_type):
    """构建共振消息"""
    _, desc, tip = CROSS_TYPE_MAP.get(cross_type, ("", "未知共振", "谨慎操作"))
    emoji = "🔥" if "golden" in cross_type else "🚨"
    water_status = get_water_status(current['price'], current['ma60'])
    cross_name = "金叉" if "golden" in cross_type else "死叉"
    
    return (
        f"{current['symbol']}({water_status}{cross_name})zb-15{emoji}\n"
        f"收盘价:${current['price']:.2f}\n"
        f"开盘价:${current['open_price']:.2f}\n"
        f"时间:{current['event_time']}\n"
        f"📈 均线系统\n"
        f"  MA5:{current['ma5']:.2f}\n"
        f"  MA10:{current['ma10']:.2f}\n"
        f"  MA60:{current['ma60']:.2f}\n"
        f"📊 MACD动能\n"
        f"  DIF:{current['dif']:.2f}\n"
        f"  DEA:{current['dea']:.2f}\n"
        f"🎯{desc} \n"
        f"💡 提示:{tip}"
    )


def query_history(symbol, cross_type, start_time, end_time):
    """查询 Redis 历史交叉数据"""
    redis_key = f"{symbol}:{cross_type}"
    try:
        results = rds.zrevrangebyscore(redis_key, end_time, start_time, start=0, num=1)
        if results:
            return json.loads(results[0].decode('utf-8'))
        return None
    except Exception as e:
        logger.error(f"❌ 查询历史数据失败：{e}")
        return None


def parse_message(msg):
    """解析Kafka消息"""
    try:
        data = json.loads(msg.value().decode('utf-8'))
        return {
            "symbol": data["symbol"],
            "type": data["type"],
            "event_timestamp": int(data["event_timestamp"]),
            "event_time": data["event_time"],
            "price": data["price"],
            "open_price": data["open_price"],
            "status": data["status"],
            "ma5": data["ma"]["MA5"],
            "ma10": data["ma"]["MA10"],
            "ma60": data["ma"]["MA60"],
            "dif": data["macd"]["DIF"],
            "dea": data["macd"]["DEA"],
        }
    except Exception as e:
        logger.error(f"❌ 解析失败: {e}")
        return None


def detect_resonance(current):
    """
    检测共振信号
    
    新增延迟确认机制：
    1. 检测到共振后，检查是否有相反类型的待确认信号
    2. 如果有相反信号，取消它并记录新信号
    3. 如果没有相反信号，记录待确认信号
    4. 每次消费消息时检查是否有信号到期
    """
    cross_type = current["type"]
    if cross_type not in CROSS_TYPE_MAP:
        return
    
    target_type, _, _ = CROSS_TYPE_MAP[cross_type]
    end_time = current["event_timestamp"]
    start_time = end_time - RESONANCE_TIME_WINDOW
    
    history = query_history(current['symbol'], target_type, start_time, end_time)
    
    logger.info(f"🔍 [DEBUG] 检测共振: {current['symbol']} {cross_type} | 历史匹配:{history is not None}")
    
    if history and history["type"] == target_type:
        symbol = current['symbol']
        resonance_type = get_resonance_type(cross_type)
        lock_key = f"resonance:{symbol}:{resonance_type}"
        
        if rds.exists(lock_key):
            logger.info(f"⏳ 冷却期内，跳过：{symbol} {resonance_type}")
            return
        
        cancelled = check_and_cancel_opposite_signal(symbol, cross_type)
        
        if cancelled:
            logger.info(f" 相反信号已取消，记录新信号：{symbol} {cross_type}")
        
        # 计算到期时间并记录待确认信号
        expire_time = int(time.time() * 1000) + CONFIRM_DELAY_SECONDS * 1000
        record_pending_signal(symbol, cross_type, current, history, expire_time)


def main():
    """
    主函数
    
    功能：
    1. 初始化 Kafka 消费者
    2. 订阅交叉事件主题
    3. 循环消费消息并检测共振
    4. 检查待确认信号是否到期
    5. 添加心跳日志监控运行状态
    """
    consumer = Consumer(KAFKA_CONSUMER_CONFIG)
    consumer.subscribe([KAFKA_TOPIC_JC_event])
    logger.info(f"🚀 共振检测服务启动，订阅主题：{KAFKA_TOPIC_JC_event}")
    logger.info(f"📋 消费者组：{KAFKA_CONSUMER_CONFIG['group.id']}")
    logger.info(f"⏱️ 延迟确认时间：{CONFIRM_DELAY_SECONDS}秒")
    
    heartbeat_count = 0
    heartbeat_interval = 300
    
    try:
        while True:
            msg = consumer.poll(1.0)
            
            if msg is None:
                check_pending_signals()
                continue
            
            if msg.error():
                logger.error(f"❌ Kafka 错误：{msg.error()}")
                continue
            
            data = parse_message(msg)
            if data:
                detect_resonance(data)
            
            check_pending_signals()
            
            heartbeat_count += 1
            if heartbeat_count % heartbeat_interval == 0:
                logger.info(f"💓 心跳 | 已处理消息数：{heartbeat_count}")
    
    except KeyboardInterrupt:
        logger.info("⚠️ 收到中断信号，正在关闭...")
    except Exception as e:
        logger.error(f"❌ 主循环异常：{e}")
    finally:
        logger.info("🛑 正在关闭 Kafka 消费者...")
        consumer.close()
        logger.info("✅ Kafka 消费者已关闭")


if __name__ == '__main__':
    main()
