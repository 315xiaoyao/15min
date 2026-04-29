# -*- coding: utf-8 -*-
"""
MA和MACD交叉检测模块

功能说明：
1. 从Kafka消费MA和MACD指标数据
2. 检测MA5/MA10的金叉死叉
3. 检测DIF/DEA的金叉死叉
4. 将交叉事件发送到Redis和Kafka

业务判断逻辑：
    1. MA金叉：MA5从下往上穿越MA10
    2. MA死叉：MA5从上往下穿越MA10
    3. MACD金叉：DIF从下往上穿越DEA
    4. MACD死叉：DIF从上往下穿越DEA

数据流走向：
    Kafka(ma_macd指标) -> 解析数据 -> 交叉判断 -> Redis DB6 + Kafka(交叉事件)

注意：
    - 未闭合K线（live状态）也会参与交叉计算
    - 交叉判断需要上一时刻的数据作为参考
"""

from config import KAFKA_CONSUMER_CONFIG, KAFKA_TOPIC_JS_event, KAFKA_PRODUCER_CONFIG, KAFKA_TOPIC_JC_event, REDIS_CONFIG
from confluent_kafka import Consumer, Producer
import json
import redis
import logging
import os

# ========================
# 正常运行版本 20250312V1.0.0
# 日志配置 - 使用命名Logger
# 只会记录产生金叉和死叉的事件，消费的详细数据不会记录
# 问题说明：
# Python的logging.basicConfig()只有第一次调用才会生效
# 当本模块被其他模块导入时，logging.basicConfig()会被忽略
# 
# 解决方案：
# 使用命名Logger，每个模块独立管理自己的日志配置
# ========================
from config import LOG_FILES, LOG_FORMAT, LOG_LEVEL

from logging.handlers import RotatingFileHandler

logger = logging.getLogger('ma_macd_jiaocha')
logger.setLevel(LOG_LEVEL)

formatter = logging.Formatter(LOG_FORMAT)

console_handler = logging.StreamHandler()
console_handler.setFormatter(formatter)
logger.addHandler(console_handler)

# 文件输出 Handler - 使用轮转日志
file_handler = RotatingFileHandler(
    LOG_FILES['ma_macd_jiaocha'],
    maxBytes=100*1024*1024,
    backupCount=5,
    mode='a',
    encoding='utf-8'
)
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)

logger.propagate = False

# ========================
# 全局变量初始化
# ========================

# Kafka生产者实例
kafka_producer = Producer(KAFKA_PRODUCER_CONFIG)

# Redis连接实例（使用db6存储交叉数据）
res = redis.Redis(**REDIS_CONFIG)

# Redis数据过期时间（秒）- 24小时后自动清理
REDIS_EXPIRE_TIME = 24 * 60 * 60

# 存储每个交易对的上一时刻数据
# 数据结构：{symbol: {'ma5': float, 'ma10': float, 'dif': float, 'dea': float}}
# 用于交叉判断：当前值与上一时刻值比较
prev_data = {}


def build_cross_event(cross_type, symbol, parsed):
    """
    构建交叉事件数据结构
    
    统一构建交叉事件的数据格式，避免代码重复，
    便于后续扩展新字段。
    
    Args:
        cross_type: 交叉类型，可选值：
            - 'ma_golden': MA金叉
            - 'ma_dead': MA死叉
            - 'macd_golden': MACD金叉
            - 'macd_dead': MACD死叉
        symbol: 交易对名称，如 "BTCUSDT"
        parsed: 解析后的指标数据字典
    
    Returns:
        交叉事件数据字典，格式如下：
        {
            "type": "ma_golden",
            "symbol": "BTCUSDT",
            "open_price": 50000.0,
            "price": 50000.0,
            "status": "closed",
            "event_time": "2024-01-01 12:00:00",
            "event_timestamp": 1704096000000,
            "ma": {"MA5": xxx, "MA10": xxx, "MA60": xxx},
            "macd": {"DIF": xxx, "DEA": xxx, "MACD": xxx}
        }
    """
    return {
        "type": cross_type,
        'symbol': symbol,
        'price': parsed['price'],
        'open_price': parsed['open_price'],
        'status': parsed['status'],
        'event_time': parsed['event_time'],
        'event_timestamp': parsed['event_timestamp'],
        'ma': parsed['ma'],
        'macd': parsed['macd']
    }


def send_redis_message(cross_type, symbol, jiaocha_data):
    """
    发送交叉事件到Redis存储
    
    使用Redis Sorted Set存储交叉事件，以时间戳为score，
    确保数据按时间顺序排列，便于后续查询和分析。
    
    存储结构：
        Key: "{symbol}:{cross_type}"
        例如: "BTCUSDT:ma_golden"
        
        Sorted Set:
            Member: 事件数据的JSON字符串
            Score: 事件时间戳（毫秒）
    
    Args:
        cross_type: 交叉类型，如 "ma_golden"
        symbol: 交易对名称
        jiaocha_data: 交叉事件数据字典
    """
    try:
        # 构建Redis Key
        key = f"{symbol}:{cross_type}"
        
        # 时间戳作为score（确保时序性）
        # 处理科学计数法和字符串格式的时间戳
        score = jiaocha_data['event_timestamp']
        if isinstance(score, float):
            score = int(score)
        elif isinstance(score, str):
            score = int(score)
        
        # 事件数据作为member
        member = json.dumps(jiaocha_data, ensure_ascii=False)
        
        # 添加到Sorted Set（按score自动排序）
        res.zadd(key, {member: score})
        
        # 设置过期时间（24小时后自动清理）
        res.expire(key, REDIS_EXPIRE_TIME)
        
        logger.info(f"✅ 已发送到Redis DB6 {key} --> {jiaocha_data['event_time']} --> {symbol} --> 类型:{cross_type} --> 价格:{jiaocha_data['price']}")
        
    except Exception as e:
        logger.error(f"❌ 发送消息到Redis DB6 {key} 失败: {e}")


def send_kafka_message(jiaocha_data):
    """
    发送交叉事件到Kafka
    
    将交叉事件发送到Kafka主题，供下游共振检测模块消费。
    实现业务解耦，交叉检测和共振检测分离。
    
    Args:
        jiaocha_data: 交叉事件数据字典
    """
    try:
        kafka_producer.produce(KAFKA_TOPIC_JC_event, value=json.dumps(jiaocha_data).encode('utf-8'))
        kafka_producer.poll(0)  # 处理发送回调
    except Exception as e:
        logger.error(f"❌ 发送消息到 {KAFKA_TOPIC_JC_event} 失败: {e}")


def detect_ma_cross(prev, current_ma5, current_ma10):
    """
    检测MA交叉
    交叉判断逻辑：
        - 金叉：上一时刻 MA5 <= MA10，当前时刻 MA5 > MA10
        - 死叉：上一时刻 MA5 >= MA10，当前时刻 MA5 < MA10
    使用 <= 和 >= 而不是 < 和 >，确保不漏掉边界情况的交叉信号。
    Args:
        prev: 上一时刻数据字典，包含 'ma5' 和 'ma10'
        current_ma5: 当前MA5值
        current_ma10: 当前MA10值
    Returns:
        tuple: (交叉类型, 是否发生交叉)
            - ('ma_golden', True): MA金叉
            - ('ma_dead', True): MA死叉
            - (None, False): 无交叉
    """
    # MA金叉：MA5从下往上穿越MA10
    if prev['ma5'] < prev['ma10'] and current_ma5 > current_ma10:
        return 'ma_golden', True
    
    # MA死叉：MA5从上往下穿越MA10
    if prev['ma5'] > prev['ma10'] and current_ma5 < current_ma10:
        return 'ma_dead', True
    
    return None, False


def detect_macd_cross(prev, current_dif, current_dea):
    """
    检测MACD交叉
    
    交叉判断逻辑：
        - 金叉：上一时刻 DIF <= DEA，当前时刻 DIF > DEA
        - 死叉：上一时刻 DIF >= DEA，当前时刻 DIF < DEA
    
    使用 <= 和 >= 而不是 < 和 >，确保不漏掉边界情况的交叉信号。
    
    Args:
        prev: 上一时刻数据字典，包含 'dif' 和 'dea'
        current_dif: 当前DIF值
        current_dea: 当前DEA值
    
    Returns:
        tuple: (交叉类型, 是否发生交叉)
            - ('macd_golden', True): MACD金叉
            - ('macd_dead', True): MACD死叉
            - (None, False): 无交叉
    """
    # MACD金叉：DIF从下往上穿越DEA
    if prev['dif'] < prev['dea'] and current_dif > current_dea:
        return 'macd_golden', True
    
    # MACD死叉：DIF从上往下穿越DEA
    if prev['dif'] > prev['dea'] and current_dif < current_dea:
        return 'macd_dead', True
    
    return None, False


def kafka_message_xiaofei(msg):
    """
    解析Kafka消息并检测交叉
    
    处理流程：
        1. 解析Kafka消息中的指标数据
        2. 提取MA5、MA10、DIF、DEA值
        3. 与上一时刻数据比较，检测交叉
        4. 发生交叉时，发送到Redis和Kafka
        5. 更新prev_data缓存
    
    Kafka消息格式（来自ma_macd_calculate.py）：
        {
            "symbol": "BTCUSDT",
            "event_time": "2024-01-01 12:00:00",
            "event_timestamp": 1704096000000,
            "status": "closed",
            "open_price": 50000.0,
            "close_price": 51000.0,
            "ma": {"MA5": xxx, "MA10": xxx, "MA60": xxx},
            "macd": {"DIF": xxx, "DEA": xxx, "MACD": xxx}
        }
    
    Args:
        msg: Kafka消息对象
    """
    try:
        # ========================
        # 第一步：解析Kafka消息
        # ========================
        data = json.loads(msg.value().decode('utf-8'))
        
        # 构建解析后的数据结构
        parsed = {
            'symbol': data['symbol'],
            "open_price": data['open_price'],
            'price': data['close_price'],
            'status': data['status'],
            'event_time': data['event_time'],
            'event_timestamp': data['event_timestamp'],
            'ma': data['ma'],
            'macd': data['macd']
        }
        
        # ========================
        # 第二步：提取当前指标值
        # 注意：Key为大写（MA5, MA10, DIF, DEA）
        # ========================
        symbol = parsed['symbol']
        current_ma5 = parsed['ma']['MA5']
        current_ma10 = parsed['ma']['MA10']
        current_dif = parsed['macd']['DIF']
        current_dea = parsed['macd']['DEA']
        
        # ========================
        # 第三步：检测交叉
        # 只有存在上一时刻数据时才能检测交叉
        # ========================
        if symbol in prev_data:
            prev = prev_data[symbol]
            
            # ------------------------
            # 检测MA交叉
            # ------------------------
            cross_type, is_cross = detect_ma_cross(prev, current_ma5, current_ma10)
            if is_cross:
                jiaocha_data = build_cross_event(cross_type, symbol, parsed)
                send_redis_message(cross_type, symbol, jiaocha_data)
                send_kafka_message(jiaocha_data)
                
                cross_emoji = "🚀" if "golden" in cross_type else "🔻"
                logger.info(f"{cross_emoji} {parsed['event_time']} | {symbol} --> {cross_type.upper()} --> 价格:{parsed['price']} --> MA5:{current_ma5:.3f} --> MA10:{current_ma10:.3f}")
            
            # ------------------------
            # 检测MACD交叉
            # ------------------------
            cross_type, is_cross = detect_macd_cross(prev, current_dif, current_dea)
            if is_cross:
                jiaocha_data = build_cross_event(cross_type, symbol, parsed)
                send_redis_message(cross_type, symbol, jiaocha_data)
                send_kafka_message(jiaocha_data)
                
                cross_emoji = "🚀" if "golden" in cross_type else "🔻"
                logger.info(f"{cross_emoji} {parsed['event_time']} | {symbol} --> {cross_type.upper()} --> 价格:{parsed['price']} --> DIF:{current_dif:.3f} --> DEA:{current_dea:.3f}")
        
        # ========================
        # 第四步：更新prev_data缓存
        # 将当前值保存，供下一次交叉检测使用
        # ========================
        prev_data[symbol] = {
            'ma5': current_ma5,
            'ma10': current_ma10,
            'dif': current_dif,
            'dea': current_dea
        }

    except KeyError as e:
        logger.error(f"❌ 数据Key错误: {e}，请检查数据格式")
    except Exception as e:
        logger.error(f"❌ 解析消息失败: {e}")


def main():
    """
    主函数 - Kafka消费循环
    
    启动Kafka消费者，持续消费MA/MACD指标数据，
    检测交叉事件并发送到Redis和Kafka。
    
    运行方式：
        python ma_macd_jiaocha_kafka.py
    
    停止方式：
        Ctrl + C 发送KeyboardInterrupt信号
    """
    # ========================
    # 初始化Kafka消费者
    # ========================
    kafka = Consumer(KAFKA_CONSUMER_CONFIG)
    kafka.subscribe([KAFKA_TOPIC_JS_event])
    
    logger.info(f"🚀 开始消费topic: {KAFKA_TOPIC_JS_event}")
    logger.info(f"📋 详细日志请查看: {LOG_FILES['ma_macd_jiaocha']}")
    
    # ========================
    # 消费循环
    # ========================
    while True:
        try:
            # 从Kafka拉取消息，超时时间1秒
            msg = kafka.poll(1.0)
            
            # 超时或无新消息，继续下一次循环
            if not msg:
                continue
            
            # 处理Kafka错误
            if msg.error():
                logger.error(f"Kafka错误: {msg.error()}")
                continue
            
            # 解析消息并检测交叉
            kafka_message_xiaofei(msg)
            
        except KeyboardInterrupt:
            # 用户按Ctrl+C停止
            logger.info("\n👋 程序停止")
            break
        except Exception as e:
            logger.error(f"❌ 处理消息异常: {e}")
            continue
    
    # ========================
    # 清理资源
    # ========================
    kafka.close()
    logger.info("Kafka连接已关闭")


if __name__ == '__main__':
    main()
