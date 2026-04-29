# -*- coding: utf-8 -*-
"""
共振信号统计分析模块

功能：
- 方案1：金叉死叉统计（支持多时间周期合并展示）
- 发送统计图表到企业微信

输出：图表形式（中文）
"""

import json
import redis
import pandas as pd
import numpy as np
from datetime import datetime
from typing import List, Dict
from dataclasses import dataclass
import warnings
import os
import base64
import hashlib
import requests
warnings.filterwarnings('ignore')

import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from matplotlib.font_manager import FontProperties

FONT_PATH = '/usr/share/fonts/truetype/wqy/wqy-microhei.ttc'

def get_chinese_font():
    """获取中文字体属性"""
    if os.path.exists(FONT_PATH):
        return FontProperties(fname=FONT_PATH)
    return None

FONT = get_chinese_font()

REDIS_CONFIGS = {
    "15m": {
        "host": "10.84.16.234",
        "port": 6379,
        "db": 6,
        "password": "admin@123",
    },
    "1h": {
        "host": "10.84.16.234",
        "port": 6379,
        "db": 13,
        "password": "admin@123",
    },
}

WECHAT_WEBHOOK_URL = "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=00e8d329-ef0c-4ac5-a2db-dbd09a5b0ae0"


@dataclass
class ResonanceSignal:
    """共振信号数据结构"""
    symbol: str
    cross_type: str
    resonance_type: str
    water_status: str
    price: float
    event_time: str
    event_timestamp: int
    ma5: float
    ma10: float
    ma60: float
    dif: float
    dea: float


class ResonanceAnalyzer:
    """共振信号分析器"""
    
    def __init__(self, interval: str = "15m"):
        self.interval = interval
        self.rds = redis.Redis(**REDIS_CONFIGS[interval])
        self.signals: List[ResonanceSignal] = []
        self.time_range: Dict = {}
        
    def load_signals(self) -> int:
        """从Redis加载共振信号"""
        log_key = "resonance:sent:log"
        all_data = self.rds.zrange(log_key, 0, -1, withscores=True)
        
        self.signals = []
        timestamps = []
        for item, score in all_data:
            data = json.loads(item.decode('utf-8'))
            signal = ResonanceSignal(
                symbol=data.get('symbol', ''),
                cross_type=data.get('cross_type', ''),
                resonance_type=data.get('resonance_type', ''),
                water_status=data.get('water_status', ''),
                price=data.get('price', 0),
                event_time=data.get('event_time', ''),
                event_timestamp=int(data.get('event_timestamp', 0)),
                ma5=data.get('ma5', 0),
                ma10=data.get('ma10', 0),
                ma60=data.get('ma60', 0),
                dif=data.get('dif', 0),
                dea=data.get('dea', 0),
            )
            self.signals.append(signal)
            timestamps.append(signal.event_timestamp)
        
        self.signals.sort(key=lambda x: x.event_timestamp)
        
        if timestamps:
            self.time_range = {
                'start': datetime.fromtimestamp(min(timestamps) / 1000).strftime('%Y-%m-%d %H:%M'),
                'end': datetime.fromtimestamp(max(timestamps) / 1000).strftime('%Y-%m-%d %H:%M'),
            }
        
        print(f"✅ 加载 {len(self.signals)} 条共振信号 [{self.interval}]")
        return len(self.signals)
    
    def get_statistics(self) -> pd.DataFrame:
        """获取统计数据"""
        data = []
        for signal in self.signals:
            data.append({
                'symbol': signal.symbol,
                'resonance_type': signal.resonance_type,
            })
        
        df = pd.DataFrame(data)
        stats = df.groupby(['symbol', 'resonance_type']).size().unstack(fill_value=0)
        stats['total'] = stats.sum(axis=1)
        stats = stats.reset_index()
        
        if 'golden' not in stats.columns:
            stats['golden'] = 0
        if 'dead' not in stats.columns:
            stats['dead'] = 0
        
        stats.columns = ['交易对', '死叉次数', '金叉次数', '总次数']
        stats = stats[['交易对', '金叉次数', '死叉次数', '总次数']]
        
        return stats


def _set_title(ax, title):
    """设置标题（支持中文）"""
    if FONT:
        ax.set_title(title, fontproperties=FONT, fontsize=14, fontweight='bold')
    else:
        ax.set_title(title, fontsize=14, fontweight='bold')

def _set_xlabel(ax, label):
    """设置X轴标签（支持中文）"""
    if FONT:
        ax.set_xlabel(label, fontproperties=FONT, fontsize=12)
    else:
        ax.set_xlabel(label, fontsize=12)

def _set_ylabel(ax, label):
    """设置Y轴标签（支持中文）"""
    if FONT:
        ax.set_ylabel(label, fontproperties=FONT, fontsize=12)
    else:
        ax.set_ylabel(label, fontsize=12)

def _set_xticklabels(ax, labels, rotation=0):
    """设置X轴刻度标签（支持中文）"""
    ax.set_xticklabels(labels, rotation=rotation, fontproperties=FONT if FONT else None)

def _legend(ax, loc='best'):
    """设置图例（支持中文）"""
    if FONT:
        ax.legend(prop=FONT, loc=loc)
    else:
        ax.legend(loc=loc)

def plot_interval_row(fig, axes, stats: pd.DataFrame, time_range: Dict, interval: str, row: int):
    """绘制单行图表（柱状图+饼图）"""
    interval_name = "15分钟" if interval == "15m" else "1小时"
    time_range_str = f"统计时间: {time_range.get('start', '-')} ~ {time_range.get('end', '-')}"
    
    # 柱状图
    ax1 = axes[0]
    x = np.arange(len(stats))
    width = 0.35
    bars1 = ax1.bar(x - width/2, stats['金叉次数'], width, label='金叉', color='#2ecc71', alpha=0.7)
    bars2 = ax1.bar(x + width/2, stats['死叉次数'], width, label='死叉', color='#e74c3c', alpha=0.7)
    ax1.set_xticks(x)
    _set_xticklabels(ax1, stats['交易对'], rotation=45)
    _set_xlabel(ax1, '交易对')
    _set_ylabel(ax1, '次数')
    _set_title(ax1, f'[{interval_name}] 各交易对金叉死叉次数\n{time_range_str}')
    _legend(ax1)
    ax1.grid(True, alpha=0.3, axis='y')
    
    for bar in bars1:
        ax1.annotate(f'{int(bar.get_height())}', xy=(bar.get_x() + bar.get_width()/2, bar.get_height()),
                    xytext=(0, 3), textcoords="offset points", ha='center', fontsize=9)
    for bar in bars2:
        ax1.annotate(f'{int(bar.get_height())}', xy=(bar.get_x() + bar.get_width()/2, bar.get_height()),
                    xytext=(0, 3), textcoords="offset points", ha='center', fontsize=9)
    
    # 饼图
    ax2 = axes[1]
    total_golden = stats['金叉次数'].sum()
    total_dead = stats['死叉次数'].sum()
    sizes = [total_golden, total_dead]
    labels = [f'金叉\n{total_golden}次', f'死叉\n{total_dead}次']
    colors = ['#2ecc71', '#e74c3c']
    wedges, texts, autotexts = ax2.pie(sizes, labels=labels, colors=colors,
                                       autopct='%1.1f%%', shadow=True, startangle=90, explode=(0.05, 0))
    for text in texts:
        if FONT:
            text.set_fontproperties(FONT)
    _set_title(ax2, f'[{interval_name}] 金叉死叉总体占比')


def send_image_to_wechat(image_path: str) -> bool:
    """发送图片到企业微信"""
    if not os.path.exists(image_path):
        print(f"❌ 图片文件不存在: {image_path}")
        return False
    
    with open(image_path, 'rb') as f:
        image_data = f.read()
    
    base64_data = base64.b64encode(image_data).decode('utf-8')
    md5_hash = hashlib.md5(image_data).hexdigest()
    
    payload = {
        "msgtype": "image",
        "image": {
            "base64": base64_data,
            "md5": md5_hash
        }
    }
    
    try:
        resp = requests.post(
            WECHAT_WEBHOOK_URL,
            headers={'Content-Type': 'application/json'},
            json=payload,
            timeout=10
        )
        result = resp.json()
        if result.get('errcode') == 0:
            print(f"✅ 图片发送成功")
            return True
        else:
            print(f"❌ 图片发送失败: {result}")
            return False
    except Exception as e:
        print(f"❌ 发送异常: {e}")
        return False


def main():
    """主函数"""
    print("="*60)
    print("📊 共振信号统计分析系统")
    print("="*60)
    
    if FONT:
        print(f"✅ 使用中文字体: {FONT.get_name()}")
    else:
        print("⚠️ 未找到中文字体，使用默认字体")
    
    # 加载15分钟数据
    analyzer_15m = ResonanceAnalyzer(interval="15m")
    analyzer_15m.load_signals()
    stats_15m = analyzer_15m.get_statistics() if len(analyzer_15m.signals) > 0 else None
    
    # 加载1小时数据
    analyzer_1h = ResonanceAnalyzer(interval="1h")
    analyzer_1h.load_signals()
    stats_1h = analyzer_1h.get_statistics() if len(analyzer_1h.signals) > 0 else None
    
    if stats_15m is None and stats_1h is None:
        print("❌ 无数据")
        return
    
    # 创建合并图表
    fig, all_axes = plt.subplots(2, 2, figsize=(14, 12))
    
    if FONT:
        fig.suptitle('金叉死叉统计', fontproperties=FONT, fontsize=16, fontweight='bold')
    
    # 绘制15分钟数据（第一行）
    if stats_15m is not None:
        plot_interval_row(fig, all_axes[0], stats_15m, analyzer_15m.time_range, "15m", 0)
    
    # 绘制1小时数据（第二行）
    if stats_1h is not None:
        plot_interval_row(fig, all_axes[1], stats_1h, analyzer_1h.time_range, "1h", 1)
    
    plt.tight_layout()
    
    output_dir = "/data/dev/prd/15min/analysis"
    os.makedirs(output_dir, exist_ok=True)
    
    # 使用时间戳作为文件名的一部分，避免覆盖
    timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
    output_path = f'{output_dir}/cross_statistics_{timestamp}.png'
    
    plt.savefig(output_path, dpi=150, bbox_inches='tight')
    plt.close()
    
    print(f"\n✅ 分析报告已生成: {output_path}")
    
    # 发送到企业微信
    print("\n📤 发送图片到企业微信...")
    send_image_to_wechat(output_path)
    
    print("\n" + "="*60)
    print("✅ 分析完成")
    print("="*60)


if __name__ == "__main__":
    main()
