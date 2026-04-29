# 15min 信号查看器

一个用于查看币安 15min K线 MA/MACD 交叉共振信号的可视化界面。

## 项目结构

```
signal_viewer/
├── backend/              # FastAPI 后端
│   ├── app/
│   │   ├── __init__.py
│   │   ├── config.py     # 配置管理
│   │   ├── main.py       # 主应用入口
│   │   └── models.py     # 数据模型
│   └── requirements.txt  # Python 依赖
└── frontend/             # React 前端
    ├── src/
    │   ├── components/   # 组件
    │   ├── store/        # Zustand 状态管理
    │   ├── services/     # API 服务
    │   ├── types/        # TypeScript 类型
    │   ├── App.tsx       # 主应用
    │   └── main.tsx      # 入口文件
    ├── package.json
    ├── tsconfig.json
    ├── vite.config.ts
    └── tailwind.config.js
```

## 功能特性

- 📊 信号统计面板（总信号、金叉、死叉、今日信号）
- 🔍 信号筛选（按交易对、信号类型）
- 📱 响应式设计，支持移动端
- 🔄 自动刷新（每30秒）
- 📄 分页浏览历史信号
- 🎨 美观的卡片式信号展示

## 快速开始

### 前置条件

- Python 3.10+
- Node.js 18+
- Redis（用于读取信号数据）

### 后端启动

```bash
cd signal_viewer/backend

# 安装依赖
pip install -r requirements.txt

# 启动服务
uvicorn app.main:app --reload --host 0.0.0.0 --port 8000
```

后端将在 http://localhost:8000 启动

### 前端启动

```bash
cd signal_viewer/frontend

# 安装依赖
npm install

# 开发模式
npm run dev

# 构建生产版本
npm run build
```

前端将在 http://localhost:5173 启动

## 配置说明

### 后端配置

编辑 `backend/app/config.py` 修改 Redis 连接信息：

```python
class Settings(BaseSettings):
    redis_host: str = "10.84.16.234"
    redis_port: int = 6379
    redis_db: int = 6
    redis_password: str = "admin@123"
```

## API 接口

### 健康检查

```
GET /api/v1/health
```

### 获取信号列表

```
GET /api/v1/signals?symbol=BTCUSDT&resonance_type=golden&page=1&page_size=20
```

### 获取交叉信号

```
GET /api/v1/cross-signals?symbol=BTCUSDT&cross_type=ma_golden&limit=50
```

### 获取统计数据

```
GET /api/v1/stats
```

### 获取交易对列表

```
GET /api/v1/symbols
```

## 数据格式

### 信号数据 (Signal)

```typescript
{
  symbol: string;              // 交易对
  cross_type: string;          // 交叉类型
  resonance_type: string;      // 共振类型 (golden/dead)
  water_status: string;        // 水上/水下
  price: number;              // 价格
  open_price: number;         // 开盘价
  status: string;             // 状态 (closed/live)
  event_time: string;         // 事件时间 (北京时间)
  event_timestamp: number;    // 时间戳
  ma5: number;               // MA5
  ma10: number;              // MA10
  ma60: number;              // MA60
  dif: number;               // DIF
  dea: number;               // DEA
  history_type?: string;     // 历史交叉类型
  history_price?: number;    // 历史价格
  history_time?: string;     // 历史时间
}
```

## 技术栈

### 后端

- FastAPI - Web 框架
- Redis - 数据存储
- Pydantic - 数据验证

### 前端

- React 18 - UI 框架
- TypeScript - 类型安全
- Vite - 构建工具
- Tailwind CSS - 样式框架
- Zustand - 状态管理
- Axios - HTTP 客户端

## 开发指南

### 添加新功能

1. 后端：在 `backend/app/main.py` 添加新接口
2. 前端：在 `frontend/src/services/api.ts` 添加 API 调用
3. 前端：在 `frontend/src/components/` 添加新组件

### 样式定制

编辑 `frontend/tailwind.config.js` 自定义 Tailwind 配置

## 部署

### 后端部署

```bash
# 使用 Gunicorn 部署
pip install gunicorn
gunicorn -w 4 -k uvicorn.workers.UvicornWorker app.main:app --bind 0.0.0.0:8000
```

### 前端部署

```bash
# 构建生产版本
npm run build

# 使用 Nginx 或其他 Web 服务器托管 dist 目录
```

## 许可证

MIT License
