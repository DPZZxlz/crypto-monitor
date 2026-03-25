# Crypto Monitor

Binance 合约全市场监控看板，支持溢价指数、资金费率、OI、风险金、多交易所资产统计和 Bark 推送告警。

## 架构

```
Server A (监控看板)                    Server B (OI/风险金采集)
┌─────────────────────┐               ┌────────────────────┐
│  app.py (Flask:5000)│◄── HTTP POST ─│  get_value.py      │
│  ├─ REST 轮询       │               │  ├─ OI 逐币种拉取  │
│  │  (premiumIndex)  │               │  └─ Insurance 批量  │
│  ├─ WS 实时推送     │               └────────────────────┘
│  │  (markPrice/tick)│               每 5 分钟推送一次
│  ├─ 多交易所资产汇总│
│  ├─ SQLite 持久化   │
│  └─ Bark 告警推送   │
└─────────────────────┘
```

### 数据来源

| 数据 | 来源 | 更新频率 |
|------|------|---------|
| 溢价指数 / 资金费率 | Binance FAPI `/fapi/v1/premiumIndex` | 每秒 |
| 合约价格 / 指数价格 | Binance WS `!markPrice@arr` + `!miniTicker@arr` | 实时 |
| ADL 风险等级 | Binance FAPI `/fapi/v1/symbolAdlRisk` | 5 分钟 |
| OI（合约价值） | Binance `/futures/data/openInterestHist` (Server B) | 5 分钟 |
| 风险金 | Binance `/fapi/v1/insuranceBalance` (Server B) | 5 分钟 |
| 账户持仓 / 资产 | Binance PAPI (签名) | 30 秒 |
| 资金费率收益 | Binance PAPI `/papi/v1/um/income` → SQLite | 4 小时 |
| 其他交易所余额 | Bitget / MEXC / Gate / Aster API | 30 秒 |

### 告警规则

| 类型 | 触发条件 | 频率限制 | 推送方式 |
|------|---------|---------|---------|
| 资金费率 | < -0.15% | 48h 内 ≤3 次/币种 | Bark |
| 质押溢价 | < -2% | 48h 内 ≤3 次/币种 | Bark |
| 负溢价指数 | < -3% / -5% | 1 周 1 次/币种 | Bark |
| 正溢价指数 | > 3% / 5% | 6h 冷却 + 24h ≤3 次 | Bark |

## 部署

### Server A

```bash
cd server-a
pip install flask flask-compress aiohttp websocket-client pyyaml requests
cp config.example.yaml config.yaml
# 编辑 config.yaml 填入 API 密钥
python app.py
```

### Server B

```bash
cd server-b
pip install requests pyyaml
cp config.example.yaml config.yaml
# 编辑 config.yaml 填入 Server A 地址和 token
python get_value.py
```

## 配置说明

所有密钥集中在 `config.yaml` 中管理（已加入 `.gitignore`）。
参考 `config.example.yaml` 了解所需配置项。

### 需要的 API 权限

| 交易所 | 权限 |
|--------|------|
| Binance Portfolio Margin | 读取账户余额、持仓、收益历史 |
| Binance Futures | 无需密钥（公开行情接口） |
| Bitget / MEXC / Gate / Aster | 读取现货账户余额 |

### Bark 推送

使用 [Bark](https://github.com/Finb/Bark) iOS 推送服务。
在 `config.yaml` 的 `bark_keys` 中填入各接收人的 device key。

## 项目结构

```
crypto-monitor/
├── server-a/                   # 监控看板主服务
│   ├── app.py                  # Flask 主程序
│   ├── alert_manager.py        # 告警管理器
│   ├── exchange_utils.py       # 多交易所 API 工具
│   ├── symbol_denylist.py      # 币种黑名单（热加载）
│   ├── staking_symbols.json    # 质押币种配置
│   ├── config.example.yaml     # 配置模板
│   └── templates/
│       └── dashboard.html      # 前端看板
├── server-b/                   # OI/风险金数据采集
│   ├── get_value.py            # 采集并推送到 Server A
│   └── config.example.yaml     # 配置模板
└── .gitignore
```
