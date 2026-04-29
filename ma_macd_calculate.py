"""
这是一个可以正常运行的程序,20260312 V1.0.0
MA和MACD指标计算模块

功能说明：
1. 从币安API获取历史K线数据
2. 计算MA（简单移动平均线）：MA5、MA10、MA60
3. 计算MACD指标：DIF、DEA、MACD柱状图
4. 实时处理WebSocket推送的K线数据

MA计算公式：
    MA = (收盘价1 + 收盘价2 + ... + 收盘价N) / N

MACD计算公式：
    DIF = EMA12 - EMA26
    DEA = EMA(DIF, 9)
    MACD = DIF - DEA

EMA计算公式：
    EMA_today = Price * α + EMA_yesterday * (1 - α)
    其中 α = 2 / (N + 1)
    - EMA12: α = 2 / 13 ≈ 0.1538
    - EMA26: α = 2 / 27 ≈ 0.0741
    - EMA9(DEA): α = 2 / 10 = 0.2

EMA初始化说明：
    EMA初始值使用SMA（简单移动平均），这是业界标准做法
    - EMA12初始值 = 前12根K线收盘价的SMA
    - EMA26初始值 = 前26根K线收盘价的SMA
    - DEA初始值 = 前9个DIF值的SMA
"""

from config import ALPHA_FAST, ALPHA_SLOW, DEFAULT_SYMBOLS, ALPHA_SIGNAL, KAFKA_PRODUCER_CONFIG, KAFKA_TOPIC_JS_event, MACD_SIGNAL, MA_PERIODS
from beijing_time import ts_ms_to_beijing
from confluent_kafka import Producer
import json
import logging
import os
from rest_api_his_down_data import get_down_klines_data
from collections import deque
from config import LOG_FILES, LOG_FORMAT, LOG_LEVEL


# ========================
# 日志配置 - 使用命名Logger
# 
# 问题说明：
# Python的logging.basicConfig()只有第一次调用才会生效
# 当ma_macd_calculate.py被index_websocket.py导入时，
# logging.basicConfig()会被忽略，导致日志无法写入文件
# 
# 解决方案：
# 使用命名Logger，每个模块独立管理自己的日志配置
# ========================

from logging.handlers import RotatingFileHandler

# 日志格式
# 创建模块专用 Logger
logger = logging.getLogger('ma_macd')
logger.setLevel(LOG_LEVEL)

formatter = logging.Formatter(LOG_FORMAT)

# 文件输出 Handler - 使用轮转日志
# maxBytes=100MB: 单个文件最大 100MB
# backupCount=5: 保留 5 个备份文件，总共 600MB
file_handler = RotatingFileHandler(
    LOG_FILES['ma_macd_calculate'],
    maxBytes=100*1024*1024,
    backupCount=5,
    mode='a',
    encoding='utf-8'
)
file_handler.setFormatter(formatter)
logger.addHandler(file_handler)
logger.propagate = False

# ========================
# 全局变量
# ========================
kafka = Producer(**KAFKA_PRODUCER_CONFIG)  # Kafka生产者实例
chushi_data_cache = {}  # 缓存每个交易对的指标状态数据，key为symbol，value为指标数据字典


def calculate_ema(price, prev_ema, alpha):
    """
    计算EMA（指数移动平均线）
    
    EMA是加权移动平均线的一种，对近期价格赋予更高权重，反应更灵敏。
    
    公式：EMA_today = Price * α + EMA_yesterday * (1 - α)
    
    其中 α（平滑系数）= 2 / (N + 1)，N为EMA周期
    
    平滑系数示例：
        - EMA12: α = 2 / 13 ≈ 0.1538，表示新价格占15.38%权重
        - EMA26: α = 2 / 27 ≈ 0.0741，表示新价格占7.41%权重
        - EMA9(DEA): α = 2 / 10 = 0.2，表示新DIF值占20%权重
    
    Args:
        price: 当前周期的收盘价（或DIF值，计算DEA时）
        prev_ema: 上一个周期的EMA值，首次计算时为None
        alpha: 平滑系数，由周期计算得出
    
    Returns:
        当前周期的EMA值
    
    示例：
        >>> calculate_ema(100, 95, 0.1538)  # EMA12计算
        95.769  # 100 * 0.1538 + 95 * 0.8462
    """
    if prev_ema is None:
        return price
    return price * alpha + prev_ema * (1 - alpha)


def calculate_ma(prices):
    """
    计算MA（简单移动平均线）
    
    MA是最基础的移动平均线，对所有价格赋予相同权重。
    
    公式：MA = (收盘价1 + 收盘价2 + ... + 收盘价N) / N
    
    特点：
        - 计算简单，易于理解
        - 对所有数据点一视同仁，滞后性较强
        - 适合识别趋势方向
    
    Args:
        prices: 收盘价列表，列表长度即为MA周期
                例如计算MA5，传入最近5个收盘价
    
    Returns:
        MA值，空列表返回0.0
    
    示例：
        >>> calculate_ma([100, 101, 102, 103, 104])
        102.0  # (100+101+102+103+104) / 5
    """
    if not prices:
        return 0.0
    return sum(prices) / len(prices)


def initialize_symbol_data(symbol):
    """
    初始化交易对的MA和MACD指标值
    
    初始化流程（共7步）：
    
    第一步：从币安API获取历史K线数据
        - 获取200根15分钟K线数据
        - 提取所有收盘价用于后续计算
    
    第二步：初始化MA滑动窗口
        - MA5窗口：存储最近5个已闭合K线收盘价
        - MA10窗口：存储最近10个已闭合K线收盘价
        - MA60窗口：存储最近60个已闭合K线收盘价
        - 使用deque实现，自动维护固定长度
    
    第三步：计算EMA12和EMA26
        - EMA12初始值 = 前12根K线收盘价的SMA
        - EMA26初始值 = 前26根K线收盘价的SMA
        - 从第13根K线开始迭代EMA12
        - 从第27根K线开始迭代EMA26
    
    第四步：计算DIF历史序列
        - DIF = EMA12 - EMA26
        - 从第27根K线开始计算（确保EMA12和EMA26都有完整数据）
        - 用于后续计算DEA
    
    第五步：计算DEA（DIF的9周期EMA）
        - DEA初始值 = 前9个DIF值的SMA
        - 从第10个DIF开始迭代计算
    
    第六步：计算当前MACD柱状图
        - MACD = DIF - DEA
    
    第七步：保存所有计算结果到缓存
    
    Args:
        symbol: 交易对名称，如 "BTCUSDT"、"ETHUSDT"
    
    Returns:
        初始化完成的数据结构字典，包含以下内容：
        {
            'hd_windows': {5: deque, 10: deque, 60: deque},  # MA滑动窗口
            'ema': {'ema12': float, 'ema26': float},         # EMA当前值
            'macd': {'dif': float, 'dea': float, 'macd': float},  # MACD指标
            'ma': {'5': None, '10': None, '60': None},       # MA当前值（实时计算）
            'inited': True                                    # 初始化完成标志
        }
        失败返回None
    """
    symbol_data = {
        'hd_windows': {},  # MA滑动窗口，key为周期(5,10,60)，value为deque
        'ema': {
            'ema12': None,  # EMA12当前值
            'ema26': None,  # EMA26当前值
        },
        'macd': {
            'dif': None,    # DIF当前值 = EMA12 - EMA26
            'dea': None,    # DEA当前值 = DIF的9周期EMA
            'macd': None,   # MACD柱状图 = DIF - DEA
        },
        'ma': {
            '5': None,      # MA5当前值（实时计算，不缓存）
            '10': None,     # MA10当前值（实时计算，不缓存）
            '60': None,     # MA60当前值（实时计算，不缓存）
        },
        'inited': False,    # 初始化完成标志
    }
    
    try:
        # ========================
        # 第一步：从币安API获取历史K线数据
        # ========================
        history_k15 = get_down_klines_data(symbol)
        
        if history_k15 is None:
            logger.error(f"获取历史K线数据失败，symbol={symbol}")
            return None
        
        if history_k15 and len(history_k15) >= 200:
            closes = [float(k['close']) for k in history_k15]
        else:
            logger.error(f"历史K线数据不足200根，symbol={symbol}，实际获取={len(history_k15)}")
            return None
        
        logger.info(f"历史数据最后5位: {closes[-5:]}")
        
        # ========================
        # 第二步：初始化MA滑动窗口
        # 
        # 滑动窗口存储最近N个已闭合K线的收盘价
        # 例如MA5窗口：[K196, K197, K198, K199, K200]
        # 
        # 使用deque的maxlen参数自动维护窗口大小：
        # - 当append新元素时，如果超过maxlen，自动移除最旧的元素
        # ========================
        for p in MA_PERIODS:
            symbol_data['hd_windows'][p] = deque(closes[-p:], maxlen=p)
        
        # ========================
        # 第三步：计算EMA12和EMA26
        # 
        # EMA初始化说明：
        # - EMA初始值不能简单使用第一个价格，否则会产生系统性偏差
        # - 业界标准做法：使用SMA作为EMA的初始种子值
        # 
        # EMA12：
        # - 初始值 = 前12根K线收盘价的SMA（索引0-11）
        # - 从第13根K线开始迭代（索引12）
        # 
        # EMA26：
        # - 初始值 = 前26根K线收盘价的SMA（索引0-25）
        # - 从第27根K线开始迭代（索引26）
        # ========================
        ema12 = sum(closes[:12]) / 12  # 前12根K线的SMA作为EMA12初始值
        ema26 = sum(closes[:26]) / 26  # 前26根K线的SMA作为EMA26初始值
        
        # EMA12迭代：从第13根K线开始（索引12）
        for close_price in closes[12:]:
            ema12 = calculate_ema(close_price, ema12, ALPHA_FAST)

        # EMA26迭代：从第27根K线开始（索引26）
        for close_price in closes[26:]:
            ema26 = calculate_ema(close_price, ema26, ALPHA_SLOW)
        
        # ========================
        # 第四步：计算完整的DIF历史序列
        # 
        # DIF = EMA12 - EMA26
        # 
        # 为什么从第27根K线开始计算DIF？
        # - EMA12从第13根K线开始有效
        # - EMA26从第27根K线开始有效
        # - 只有当EMA12和EMA26都有效时，DIF才有意义
        # 
        # DIF历史序列用途：
        # - 用于计算DEA（DIF的9周期EMA）
        # - DEA需要完整的DIF序列才能正确初始化
        # ========================
        temp_ema12 = sum(closes[:12]) / 12
        temp_ema26 = sum(closes[:26]) / 26
        dif_history = []  # 存储DIF历史序列
        
        # 从第13根K线开始迭代（索引12）
        for i in range(12, len(closes)):
            temp_ema12 = calculate_ema(closes[i], temp_ema12, ALPHA_FAST)
            
            # 从第27根K线开始（索引26），EMA26才有效，此时可以计算DIF
            if i >= 26:
                temp_ema26 = calculate_ema(closes[i], temp_ema26, ALPHA_SLOW)
                dif_history.append(temp_ema12 - temp_ema26)
        
        # ========================
        # 第五步：计算DEA（DIF的9周期EMA）
        # 
        # DEA = EMA(DIF, 9)
        # 
        # DEA初始化说明：
        # - 与EMA12/EMA26初始化方式保持一致
        # - DEA初始值 = 前9个DIF值的SMA
        # - 从第10个DIF开始迭代计算
        # ========================
        if len(dif_history) >= 9:
            dea = sum(dif_history[:9]) / 9  # 前9个DIF的SMA作为DEA初始值
            # 从第10个DIF开始迭代
            for dif_val in dif_history[9:]:
                dea = calculate_ema(dif_val, dea, ALPHA_SIGNAL)
        else:
            # 如果DIF历史数据不足9个，使用最后一个DIF值
            dea = dif_history[-1] if dif_history else 0
        
        # ========================
        # 第六步：计算当前MACD柱状图
        # 
        # 币安官方公式：MACD = DIF - DEA
        # 
        # 注意：部分平台使用 (DIF - DEA) * 2
        # 币安使用的是不乘以2的版本
        # ========================
        current_dif = ema12 - ema26
        current_macd = current_dif - dea
        
        # ========================
        # 第七步：保存计算结果
        # ========================
        symbol_data['ema']['ema12'] = ema12
        symbol_data['ema']['ema26'] = ema26
        symbol_data['macd']['dif'] = current_dif
        symbol_data['macd']['dea'] = dea
        symbol_data['macd']['macd'] = current_macd
        symbol_data['inited'] = True
        
        # 保存到全局缓存
        chushi_data_cache[symbol] = symbol_data
        
        logger.info(f"初始化{symbol}成功！EMA12={ema12:.6f}, EMA26={ema26:.6f}, DIF={current_dif:.6f}, DEA={dea:.6f}, MACD={current_macd:.6f}")
        return symbol_data
        
    except Exception as e:
        logger.error(f"初始化{symbol}失败: {e}")
        return None


def macd_update(data):
    """
    实时计算更新MA和MACD指标值
    
    处理WebSocket推送的实时K线数据，分两种情况：
    
    情况1：闭合K线 (is_closed=True)
        - K线已完成，价格已确定
        - 更新所有指标状态（滑动窗口、EMA、MACD）
        - 新价格加入滑动窗口，自动移除最旧价格
    
    情况2：未闭合K线 (is_closed=False)
        - K线正在形成，价格实时变化
        - 只做临时计算，不更新缓存状态
        - MA计算：移除窗口最旧元素，添加当前实时价格
        - MACD计算：基于当前缓存的EMA值临时计算
    
    WebSocket数据格式：
        {
            'e': 'kline',           # 事件类型
            'E': 1234567890123,     # 事件时间戳(毫秒)
            's': 'BTCUSDT',         # 交易对
            'k': {
                't': 1234567890000, # K线开始时间
                'T': 1234567899999, # K线结束时间
                's': 'BTCUSDT',     # 交易对
                'i': '15m',         # K线间隔
                'o': '50000.00',    # 开盘价
                'c': '51000.00',    # 收盘价(实时变化)
                'h': '52000.00',    # 最高价
                'l': '49000.00',    # 最低价
                'v': '1000.5',      # 成交量
                'x': True,          # K线是否已闭合
                ...
            }
        }
    
    Args:
        data: WebSocket推送的K线数据（字典格式）
    
    Returns:
        计算结果JSON字符串，格式如下：
        "价格:51000.00, 时间：2024-01-01 12:00:00, 合约：BTCUSDT, 
         MA5:50500.000, MA10:50200.000, MA60:49800.000, 
         DIF:100.000, DEA:80.000, MACD:20.000, 状态：closed"
    """
    try:
        # ========================
        # 解析WebSocket数据
        # ========================
        k = data['k']                    # K线数据对象
        symbol = k['s']                  # 交易对名称，如 "BTCUSDT"
        close_price = float(k['c'])      # 收盘价（未闭合时实时变化）
        is_closed = k['x']               # K线是否已闭合，True=已闭合，False=未闭合
        event_time = data['E']           # 事件时间戳（毫秒）
        open_price = float(k['o'])       # 开盘价
        
        # ========================
        # 检查是否已初始化
        # 如果该交易对首次出现，需要先初始化
        # ========================
        if symbol not in chushi_data_cache or not chushi_data_cache[symbol].get('inited', False):
            logger.info(f"合约 {symbol} 首次处理历史15分钟K线数据，正在初始化...")
            if not initialize_symbol_data(symbol):
                return None
        
        # 获取该交易对的状态数据
        state = chushi_data_cache[symbol]
        
        # 初始化结果容器
        ma_macd_results = {
            'MA': {},
            'MACD': {},
        }
        
        # ========================
        # 处理闭合K线
        # 
        # 当K线闭合时（is_closed=True）：
        # 1. 更新MA滑动窗口：append新价格，自动移除最旧价格
        # 2. 更新EMA12和EMA26：基于新价格迭代计算
        # 3. 更新DIF、DEA、MACD
        # ========================
        if is_closed:
            logger.info(f"\n========== 闭合K线处理：价格={close_price}, 时间={ts_ms_to_beijing(event_time)} ==========")
            
            # ========================
            # 计算MA指标
            # 
            # 滑动窗口更新逻辑：
            # - 假设窗口当前为 [K1, K2, K3, K4, K5]
            # - append新价格后变为 [K2, K3, K4, K5, 新价格]
            # - deque的maxlen参数自动移除最旧的K1
            # ========================
            for p in MA_PERIODS:
                state['hd_windows'][p].append(close_price)
                hd_wind_data = state['hd_windows'][p]
                ma = calculate_ma(hd_wind_data)
                logger.info(f'MA{p}: {ma:.6f} (窗口长度={len(hd_wind_data)})')
                ma_macd_results['MA'][f"MA{p}"] = ma
            
            # ========================
            # 计算MACD指标
            # 
            # 更新顺序：
            # 1. 更新EMA12 = 新价格 * α12 + 旧EMA12 * (1-α12)
            # 2. 更新EMA26 = 新价格 * α26 + 旧EMA26 * (1-α26)
            # 3. 计算DIF = EMA12 - EMA26
            # 4. 更新DEA = DIF * α9 + 旧DEA * (1-α9)
            # 5. 计算MACD = DIF - DEA
            # ========================
            macd = state['macd']
            ema = state['ema']
            
            if ema['ema12'] is not None and ema['ema26'] is not None:
                # 更新EMA12和EMA26
                ema['ema12'] = calculate_ema(close_price, ema['ema12'], ALPHA_FAST)
                ema['ema26'] = calculate_ema(close_price, ema['ema26'], ALPHA_SLOW)
                
                # 计算DIF
                macd['dif'] = ema['ema12'] - ema['ema26']
                
                # 计算DEA（DIF的9周期EMA）
                macd['dea'] = calculate_ema(macd['dif'], macd['dea'], ALPHA_SIGNAL)
                
                # 计算MACD柱状图
                macd['macd'] = macd['dif'] - macd['dea']
                
                ma_macd_results['MACD'] = {
                    'DIF': macd['dif'],
                    'DEA': macd['dea'],
                    'MACD': macd['macd'],
                }
                
                logger.info(f"DIF: {macd['dif']:.6f}, DEA: {macd['dea']:.6f}, MACD: {macd['macd']:.6f}")
        
        # ========================
        # 处理未闭合K线
        # 
        # 当K线未闭合时（is_closed=False）：
        # - 只做临时计算，不更新缓存状态
        # - 下一次WebSocket推送时，会重新计算
        # 
        # MA计算逻辑：
        # - 未闭合K线是新的一根K线，应该参与MA计算
        # - 窗口存储的是已闭合K线：[K1, K2, K3, K4, K5]
        # - 计算MA5应该用：[K2, K3, K4, K5, 当前实时价格]
        # - 即：移除最旧的K1，添加当前实时价格
        # ========================
        else:
            # ========================
            # 计算临时MA值
            # 
            # 示例：MA5计算
            # - 窗口存储：[K1, K2, K3, K4, K5]（已闭合K线）
            # - 临时窗口：[K2, K3, K4, K5, 当前实时价格]
            # - list(hd_wind_data)[1:] 获取 [K2, K3, K4, K5]
            # - + [close_price] 添加当前实时价格
            # ========================
            for p in MA_PERIODS:
                hd_wind_data = state['hd_windows'][p]
                temp_window = list(hd_wind_data)[1:] + [close_price]
                ma = calculate_ma(temp_window)
                ma_macd_results['MA'][f"MA{p}"] = ma
            
            # ========================
            # 计算临时MACD值
            # 
            # 临时计算逻辑：
            # - 基于当前缓存的EMA值，计算临时EMA
            # - 不更新缓存，保持原有状态
            # - 下一次WebSocket推送时重新计算
            # ========================
            macd = state['macd']
            ema = state['ema']
            
            if ema['ema12'] is not None and ema['ema26'] is not None:
                # 临时EMA（不更新缓存）
                temp_ema12 = calculate_ema(close_price, ema['ema12'], ALPHA_FAST)
                temp_ema26 = calculate_ema(close_price, ema['ema26'], ALPHA_SLOW)
                
                # 临时DIF
                temp_dif = temp_ema12 - temp_ema26
                
                # 临时DEA
                temp_dea = calculate_ema(temp_dif, macd['dea'], ALPHA_SIGNAL)
                
                # 临时MACD
                temp_macd = temp_dif - temp_dea
                
                ma_macd_results['MACD'] = {
                    'DIF': temp_dif,
                    'DEA': temp_dea,
                    'MACD': temp_macd
                }
        
        # ========================
        # 组装输出结果
        # ========================
        ma = ma_macd_results['MA']
        macd = ma_macd_results['MACD']
        ma_macd_result_json = {
            "symbol": symbol,
            "event_time": ts_ms_to_beijing(event_time),
            "event_timestamp": event_time,
            "status": "closed" if is_closed else "live",
            "open_price": open_price,
            "close_price": close_price,
            "ma": ma,
            "macd": macd,
        }
        
        # 发送MA——MACD的最终结果值到 Kafka topic=KAFKA_TOPIC_JS_event
        kafka.produce(KAFKA_TOPIC_JS_event, key=symbol.encode(), value=json.dumps(ma_macd_result_json).encode()); kafka.poll(0)
        logger.info(f"最终结果Kafka: {ma_macd_result_json}")
        return ma_macd_result_json

    except KeyError as e:
        logger.error(f"数据格式错误: {e}")
        return {'error': '错误日志：数据格式错误', 'detail': str(e)}
    except ValueError as e:
        logger.error(f"数值转换错误: {e}")
        return {'error': '错误日志：数值转换错误', 'detail': str(e)}
    except Exception as e:
        logger.error(f"处理数据时发生错误: {e}")
        return {'error': '错误日志：处理数据时发生错误', 'detail': str(e)}


if __name__ == "__main__":
    macd_update(data)
