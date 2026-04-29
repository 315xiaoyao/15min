"""
配置管理
"""
from pydantic_settings import BaseSettings
from typing import List


class Settings(BaseSettings):
    """应用配置"""
    
    app_name: str = "15min Signal Viewer"
    app_version: str = "1.0.0"
    debug: bool = True
    
    cors_origins: List[str] = ["http://localhost:3000", "http://localhost:5173"]
    
    # Redis配置
    redis_host: str = "10.84.16.234"
    redis_port: int = 6379
    redis_db: int = 6
    redis_password: str = "admin@123"
    
    # 信号相关配置
    signal_redis_signal_log_key: str = "resonance:sent:log"
    
    class Config:
        env_file = ".env"


settings = Settings()
