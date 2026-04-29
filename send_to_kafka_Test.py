# -*- coding: utf-8 -*-
"""
测试程序 - 模拟MA/MACD金叉死叉数据

测试场景：
1. MA金叉 -> MACD金叉（共振-看多信号）
2. MA死叉 -> MACD死叉（共振-看空信号）
3. MACD金叉 -> MA金叉（共振-看多信号）
4. MACD死叉 -> MA死叉（共振-看空信号）

验证流程：
Kafka(ma_macd指标) -> 交叉检测 -> Redis DB6 + Kafka(交叉事件) -> 共振检测 -> 企业微信
"""

import json
import time
import sys
from datetime import datetime
from config import KAFKA_PRODUCER_CONFIG, KAFKA_TOPIC_JS_event
from confluent_kafka import Producer

sys.path.insert(0, '/data/dev/prd/15min')
from beijing_time import ts_ms_to_beijing


def delivery_report(err, msg):
    """回调函数，报告消息发送结果"""
    if err:
        print(f"❌ 消息发送失败: {err}")
    else:
        print(f"✅ 消息成功发送至 {msg.topic()} [{msg.partition()}] @ {msg.offset()}")


def generate_timestamp(base_ts: int, offset_seconds: int) -> int:
    """生成时间戳（毫秒）"""
    return base_ts + offset_seconds * 1000


def build_data(
    symbol: str,
    close_price: float,
    open_price: float,
    status: str,
    event_timestamp: int,
    event_time: str,
    ma5: float,
    ma10: float,
    ma60: float,
    dif: float,
    dea: float,
    macd: float
) -> dict:
    """构建单条测试数据"""
    return {
        "symbol": symbol,
        "close_price": close_price,
        "open_price": open_price,
        "status": status,
        "event_time": event_time,
        "event_timestamp": event_timestamp,
        "ma": {
            "MA5": ma5,
            "MA10": ma10,
            "MA60": ma60
        },
        "macd": {
            "DIF": dif,
            "DEA": dea,
            "MACD": macd
        }
    }


def test_scenario_1_ma_golden_then_macd_golden(base_ts: int, symbol: str = "TESTUSDT"):
    """
    测试场景1: MA金叉 -> MACD金叉（共振-看多信号）
    
    时间线：
    T+0s:  MA5 < MA10, DIF < DEA（基准状态）
    T+10s: MA5 > MA10（MA金叉触发）
    T+20s: DIF > DEA（MACD金叉触发，与MA金叉形成共振）
    """
    print("\n" + "="*60)
    print("📊 测试场景1: MA金叉 -> MACD金叉（共振-看多信号）")
    print("="*60)
    
    return [
        build_data(
            symbol=symbol,
            close_price=3000.0,
            open_price=2998.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 0),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 0)),
            ma5=2998.0, ma10=3000.0, ma60=3050.0,
            dif=-5.0, dea=-4.5, macd=-0.5
        ),
        build_data(
            symbol=symbol,
            close_price=3005.0,
            open_price=3000.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 10),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 10)),
            ma5=3002.0, ma10=3000.5, ma60=3050.0,
            dif=-4.8, dea=-4.5, macd=-0.3
        ),
        build_data(
            symbol=symbol,
            close_price=3010.0,
            open_price=3005.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 20),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 20)),
            ma5=3005.0, ma10=3001.0, ma60=3050.0,
            dif=-4.2, dea=-4.4, macd=0.2
        ),
    ]


def test_scenario_2_ma_dead_then_macd_dead(base_ts: int, symbol: str = "TESTUSDT"):
    """
    测试场景2: MA死叉 -> MACD死叉（共振-看空信号）
    """
    print("\n" + "="*60)
    print("📊 测试场景2: MA死叉 -> MACD死叉（共振-看空信号）")
    print("="*60)
    
    return [
        build_data(
            symbol=symbol,
            close_price=3100.0,
            open_price=3102.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 0),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 0)),
            ma5=3105.0, ma10=3100.0, ma60=3050.0,
            dif=5.0, dea=4.5, macd=0.5
        ),
        build_data(
            symbol=symbol,
            close_price=3095.0,
            open_price=3100.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 10),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 10)),
            ma5=3098.0, ma10=3100.5, ma60=3050.0,
            dif=4.8, dea=4.5, macd=0.3
        ),
        build_data(
            symbol=symbol,
            close_price=3090.0,
            open_price=3095.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 20),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 20)),
            ma5=3095.0, ma10=3101.0, ma60=3050.0,
            dif=4.2, dea=4.4, macd=-0.2
        ),
    ]


def test_scenario_3_macd_golden_then_ma_golden(base_ts: int, symbol: str = "TESTUSDT"):
    """
    测试场景3: MACD金叉 -> MA金叉（共振-看多信号）
    """
    print("\n" + "="*60)
    print("📊 测试场景3: MACD金叉 -> MA金叉（共振-看多信号）")
    print("="*60)
    
    return [
        build_data(
            symbol=symbol,
            close_price=3200.0,
            open_price=3198.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 0),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 0)),
            ma5=3198.0, ma10=3200.0, ma60=3150.0,
            dif=-5.0, dea=-4.5, macd=-0.5
        ),
        build_data(
            symbol=symbol,
            close_price=3205.0,
            open_price=3200.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 10),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 10)),
            ma5=3199.0, ma10=3200.5, ma60=3150.0,
            dif=-4.2, dea=-4.4, macd=0.2
        ),
        build_data(
            symbol=symbol,
            close_price=3210.0,
            open_price=3205.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 20),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 20)),
            ma5=3202.0, ma10=3200.5, ma60=3150.0,
            dif=-4.0, dea=-4.2, macd=0.2
        ),
    ]


def test_scenario_4_macd_dead_then_ma_dead(base_ts: int, symbol: str = "TESTUSDT"):
    """
    测试场景4: MACD死叉 -> MA死叉（共振-看空信号）
    """
    print("\n" + "="*60)
    print("📊 测试场景4: MACD死叉 -> MA死叉（共振-看空信号）")
    print("="*60)
    
    return [
        build_data(
            symbol=symbol,
            close_price=3300.0,
            open_price=3302.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 0),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 0)),
            ma5=3305.0, ma10=3300.0, ma60=3350.0,
            dif=5.0, dea=4.5, macd=0.5
        ),
        build_data(
            symbol=symbol,
            close_price=3295.0,
            open_price=3300.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 10),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 10)),
            ma5=3302.0, ma10=3300.5, ma60=3350.0,
            dif=4.2, dea=4.4, macd=-0.2
        ),
        build_data(
            symbol=symbol,
            close_price=3290.0,
            open_price=3295.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 20),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 20)),
            ma5=3298.0, ma10=3300.5, ma60=3350.0,
            dif=4.0, dea=4.2, macd=-0.2
        ),
    ]


def test_scenario_5_no_resonance_out_of_window(base_ts: int, symbol: str = "TESTUSDT"):
    """
    测试场景5: 超过时间窗口，不触发共振
    """
    print("\n" + "="*60)
    print("📊 测试场景5: 超过时间窗口，不触发共振（>45分钟）")
    print("="*60)
    
    return [
        build_data(
            symbol=symbol,
            close_price=3400.0,
            open_price=3398.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 0),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 0)),
            ma5=3398.0, ma10=3400.0, ma60=3350.0,
            dif=-5.0, dea=-4.5, macd=-0.5
        ),
        build_data(
            symbol=symbol,
            close_price=3405.0,
            open_price=3400.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 10),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 10)),
            ma5=3402.0, ma10=3400.5, ma60=3350.0,
            dif=-4.8, dea=-4.5, macd=-0.3
        ),
        build_data(
            symbol=symbol,
            close_price=3450.0,
            open_price=3445.0,
            status="live",
            event_timestamp=generate_timestamp(base_ts, 50*60),
            event_time=ts_ms_to_beijing(generate_timestamp(base_ts, 50*60)),
            ma5=3440.0, ma10=3430.0, ma60=3350.0,
            dif=-4.0, dea=-4.2, macd=0.2
        ),
    ]


def send_test_data(producer: Producer, data_list: list, delay: float = 0.5):
    """发送测试数据到Kafka"""
    for i, data in enumerate(data_list):
        json_data = json.dumps(data, ensure_ascii=False)
        producer.produce(
            KAFKA_TOPIC_JS_event, 
            value=json_data.encode('utf-8'), 
            callback=delivery_report
        )
        print(f"  [{i+1}/{len(data_list)}] {data['symbol']} | {data['event_time']} | "
              f"MA5:{data['ma']['MA5']:.2f} MA10:{data['ma']['MA10']:.2f} | "
              f"DIF:{data['macd']['DIF']:.2f} DEA:{data['macd']['DEA']:.2f}")
        time.sleep(delay)
    
    producer.flush()
    print(f"✅ 已发送 {len(data_list)} 条数据")


def main():
    """主测试函数"""
    print("="*60)
    print("🚀 MA/MACD 交叉检测 & 共振检测 测试程序")
    print("="*60)
    
    producer = Producer(KAFKA_PRODUCER_CONFIG)
    
    base_ts = int(datetime.now().timestamp() * 1000)
    
    print("\n请选择测试场景：")
    print("1. MA金叉 -> MACD金叉（共振-看多）")
    print("2. MA死叉 -> MACD死叉（共振-看空）")
    print("3. MACD金叉 -> MA金叉（共振-看多）")
    print("4. MACD死叉 -> MA死叉（共振-看空）")
    print("5. 超过时间窗口（不触发共振）")
    print("6. 运行所有场景")
    print("7. 清除共振锁（测试用）")
    print("0. 退出")
    
    choice = input("\n请输入选项 (0-7): ").strip()
    
    if choice == "0":
        print("👋 退出测试程序")
        return
    
    if choice == "7":
        from config import REDIS_CONFIG
        import redis
        r = redis.Redis(**REDIS_CONFIG)
        keys = r.keys("resonance:*")
        if keys:
            r.delete(*keys)
            print(f"✅ 已清除 {len(keys)} 个共振锁")
        else:
            print("⚠️ 没有共振锁需要清除")
        return
    
    symbol = input("请输入交易对名称 (默认: TESTUSDT): ").strip() or "TESTUSDT"
    
    scenarios = {
        "1": ("场景1", test_scenario_1_ma_golden_then_macd_golden, "应触发共振通知"),
        "2": ("场景2", test_scenario_2_ma_dead_then_macd_dead, "应触发共振通知"),
        "3": ("场景3", test_scenario_3_macd_golden_then_ma_golden, "应触发共振通知"),
        "4": ("场景4", test_scenario_4_macd_dead_then_ma_dead, "应触发共振通知"),
        "5": ("场景5", test_scenario_5_no_resonance_out_of_window, "不应触发共振通知"),
    }
    
    if choice == "6":
        for key, (name, func, expected) in scenarios.items():
            print(f"\n{'='*60}")
            print(f"🧪 {name}: {expected}")
            print(f"{'='*60}")
            data_list = func(base_ts + int(key) * 1000000, symbol)
            send_test_data(producer, data_list, delay=0.3)
            time.sleep(2)
    elif choice in scenarios:
        name, func, expected = scenarios[choice]
        print(f"\n🧪 {name}: {expected}")
        data_list = func(base_ts, symbol)
        send_test_data(producer, data_list)
    else:
        print("❌ 无效选项")
        return
    
    print("\n" + "="*60)
    print("✅ 测试数据发送完成")
    print("="*60)
    print("\n📋 验证步骤：")
    print("1. 检查交叉检测日志:")
    print("   tail -f /data/dev/prd/15min/logs/ma_macd_jiaocha.log")
    print("2. 检查共振检测日志:")
    print("   tail -f /data/dev/prd/15min/logs/ma_macd_gongzhen.log")
    print("3. 检查Redis数据:")
    print(f"   source /data/env/bin/activate && python check_redis.py")
    print("4. 检查企业微信是否收到通知")


if __name__ == "__main__":
    main()
