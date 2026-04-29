from datetime import datetime, timezone, timedelta

def ts_ms_to_beijing(ts_ms: int) -> str:
    """
    毫秒时间戳 → 北京时间字符串
    """
    try:
        return (
            datetime.fromtimestamp(ts_ms / 1000, tz=timezone.utc)
            .astimezone(timezone(timedelta(hours=8)))
            .strftime("%Y-%m-%d %H:%M:%S")
        )
    except Exception:
        return str(ts_ms)


if __name__ == "__main__":
    # 这里必须要把时间戳转换为毫秒级别的时间戳
   ts = ts_ms_to_beijing(1694505600000)
   print(ts)
