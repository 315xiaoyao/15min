import json
import logging


# 1.自定义默认监听合约名称
DEFAULT_SYMBOLS = [
    "ETHUSDT",
    "BTCUSDT",
    # "XAUUSDT", # 黄金
    "SOLUSDT",
    "TAOUSDT",
    "RIVERUSDT",

]

# ======================
# 从币安平台下载上面自定义合约的k线数据
# ======================
HISTORY_KLINE_LIMIT = 201   # 从币安平台下载的k线数据条数
# ======================
# K线与指标参数
# ======================
INTERVAL = "15m"
RECONNECT_DELAY = 5  # websocket断开重连间隔（秒）

MA_PERIODS = [5, 10, 60]  # 移动平均线的时间周期

# ======================
# Redis 配置 共用 
#DB5 存储15分钟历史k线数据；
#DB6 存储交叉事件，供后期共振数据查询； 172.31.46.7
# ======================
REDIS_CONFIG = {
    "host": "10.84.16.234",
    "port": 6379,
    "db": 6,  # DB6 存储交叉事件，供后期共振数据查询
    "password": "admin@123",
}
# 共振时间窗口
RESONANCE_TIME_WINDOW = 45 * 60 * 1000  # 45分钟（毫秒）
# 共振冷却时间--10分钟内不发送重复通知
RESONANCE_COOLDOWN_MINUTES = 10  # 冷却时间（分钟）

# ======================
# MACD 指标参数
# ======================
MACD_FAST = 12
MACD_SLOW = 26
MACD_SIGNAL = 9
# 下面是 移动平均线的平滑系数 计算MACD值需要进行递归推算--固定公式如下
# alpha_12 = 2 / (12 + 1)  # ≈ 0.1538
# alpha_26 = 2 / (26 + 1)  # ≈ 0.0741
# alpha_9  = 2 / (9 + 1)   # = 0.2

ALPHA_FAST = 2 / (MACD_FAST + 1)
ALPHA_SLOW = 2 / (MACD_SLOW + 1)
ALPHA_SIGNAL = 2 / (MACD_SIGNAL + 1)

EMA_PERIOD = [MACD_FAST, MACD_SLOW, MACD_SIGNAL]

# macd的柱状长短币安需要 *2
UPDATE_INTERVAL = 1.0

# ======================
# 历史数据与计算参数
# ======================

# 可用的已闭合K线数量 200闭合
HISTORY_CLOSED_COUNT = 200
# MACD 初始化所需的历史数据长度
INIT_MACD_LEN = min(HISTORY_CLOSED_COUNT, 200)

# ======================
# Kafka 主题
# ======================
KAFKA_TOPIC_JS_event = "15min_jisuan_ma_macd"  # 用来存储k线数据，为后期交叉计算使用
KAFKA_TOPIC_JC_event = "15min_jiaocha_ma_macd"  # 用来存储发生交叉后的结果，为后期共振判断使用

# ======================
# Kafka 统一配置
# ======================
KAFKA_BOOTSTRAP_SERVERS = "10.84.16.245:9092"

# ======================
# Kafka Producer 配置（confluent-kafka）--生产者配置
# ======================
KAFKA_PRODUCER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "acks": "0",
    "retries": 3,
    "linger.ms": 3,
}

# ======================
# Kafka Consumer 配置（confluent-kafka）--消费者配置
# ======================
KAFKA_CONSUMER_CONFIG = {
    "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
    "group.id": "15min-gongzhen-consumer-v1",  # 独立消费者组，避免与其他消费者冲突
    "auto.offset.reset": "latest",
    "enable.auto.commit": True,  # 自动提交 offset
}

# --- 企业微信机器人配置 ---
# 请将下面的 URL 替换为你自己的企业微信群机器人的 Webhook URL
# 主流交易对
WECHAT_BTC_WEBHOOK_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=061606a5-5e67-478d-851d-af7f2cff3175"    
# WECHAT_BTC_WEBHOOK_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=00e8d329-ef0c-4ac5-a2db-dbd09a5b0ae0"  

# 山寨交易对
WECHAT_SZ_WEBHOOK_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=00e8d329-ef0c-4ac5-a2db-dbd09a5b0ae0"  

# ======================
# 日志配置
# ======================
# 日志目录（可动态调整）
LOG_DIR = "/data/dev/prd/15min/logs"

# 日志格式  时间-模块名-日志级别-日志消息
LOG_FORMAT = '%(asctime)s - %(name)s - %(levelname)s - %(message)s'

# 模块日志文件映射
LOG_FILES = {
    'index_websocket': f"{LOG_DIR}/index_websocket.log",
    'ma_macd_calculate': f"{LOG_DIR}/ma_macd_calculate.log",
    'ma_macd_jiaocha': f"{LOG_DIR}/ma_macd_jiaocha.log",
    'ma_macd_gongzhen': f"{LOG_DIR}/ma_macd_gongzhen.log",
}
# 日志级别
LOG_LEVEL = logging.INFO
