import os
import time
import requests
import hmac
import hashlib
from flask import Flask, render_template, jsonify
from flask_compress import Compress  # 🔥 Gzip 压缩
from datetime import datetime, timedelta
import json
import base64
from urllib.parse import urlencode
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
import asyncio
import aiohttp
from websocket import WebSocketApp
from flask import request
import exchange_utils as eu
from alert_manager import AlertManager
from symbol_denylist import SymbolDenylist
import sqlite3
import logging
log = logging.getLogger('werkzeug')
log.setLevel(logging.ERROR)
import gc  # 🔥 新增：用于强制回收内存
import yaml

# --- 从 config.yaml 加载配置 ---
def load_config(path="config.yaml"):
    """加载 YAML 配置文件，集中管理所有敏感信息"""
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)

CONFIG = load_config()


DELISTING_SYMBOLS_FILE = os.environ.get("DELISTING_SYMBOLS_FILE", "data/delisting_symbols.json")
SYMBOL_DENYLIST = SymbolDenylist(path=DELISTING_SYMBOLS_FILE, reload_interval_seconds=5)
alert_manager = AlertManager(
    symbol_denylist=SYMBOL_DENYLIST,
    bark_keys=CONFIG.get("bark_keys", {})
)




# --- 全局配置 ---
BORROW_BOT_STATUS = {
    "status": "offline",
    "last_update": 0,
    "details": {}
}



BORROW_STATUS_LOCK = threading.Lock()


SECRET_REPORT_TOKEN = CONFIG["tokens"]["report_token"]
REMOTE_ACCESS_TOKEN = CONFIG["tokens"]["remote_access_token"]
REMOTE_DATA_TOKEN = CONFIG["tokens"]["remote_data_token"]

BORROW_API_KEY = CONFIG["borrow"]["api_key"]
BORROW_API_SECRET = CONFIG["borrow"]["api_secret"]
PAPI_BASE_URL = CONFIG["binance"].get("papi_base_url", "https://papi.binance.com")






FUNDING_DATA_FILE = "data/funding_history.json"
FUNDING_CACHE = {"history": [], "daily_agg": {}, "last_update_ts": 0}
FUNDING_LOCK = threading.Lock()

# ==========================================
# --- 🔥【新增】全局行情缓存与持久化配置 ---
# ==========================================
MARKET_CACHE_FILE = "data/market_data_cache.json"
DIFF_MONITOR_DATA = {}  # 全局行情字典 (Symbol -> {Funding Rate, Premium Index, etc.})
DIFF_MONITOR_DATA_LOCK = threading.Lock()

# 标记位
DIFF_MONITOR_RUNNING = threading.Event()
DIFF_MONITOR_RUNNING.set()
DIFF_MONITOR_WS_READY = threading.Event()
DIFF_MONITOR_REST_READY = threading.Event()

# ==========================================
# --- 🔥【新增】全局资产缓存 (解决请求堆积导致的 OOM) ---
# ==========================================
PORTFOLIO_CACHE = {
    "data": None,           # 缓存的完整响应数据
    "last_update": 0,       # 上次更新时间戳
    "updating": False,      # 是否正在更新中
}
PORTFOLIO_CACHE_LOCK = threading.Lock()
PORTFOLIO_REFRESH_INTERVAL = 30  # 后台刷新间隔 (秒)

# --- 基础配置 ---
DIFF_MONITOR_BASE_URL = "https://fapi.binance.com"
DIFF_MONITOR_WS_URL = "wss://fstream.binance.com"









class DatabaseManager:
    def __init__(self, db_name="data/bot_history.db"):
        self.db_name = db_name
        # 🔥 确保数据库目录存在，防止 sqlite3 初始化失败
        os.makedirs(os.path.dirname(db_name), exist_ok=True)
        self._init_tables()

    def _get_conn(self):
        # check_same_thread=False 允许在多线程中使用同一个连接对象（需注意锁）
        # 更好的方式是每次操作创建新连接，sqlite3 极其轻量
        return sqlite3.connect(self.db_name, check_same_thread=False)

    def _init_tables(self):
        conn = self._get_conn()
        cursor = conn.cursor()
        
        # 1. 行情快照表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS market_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp INTEGER,
                symbol TEXT,
                funding_rate REAL,
                premium_index REAL,
                index_price REAL,
                contract_price REAL,
                adl_risk INTEGER
            )
        ''')
        
        # 2. 资产快照表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS assets_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp INTEGER,
                total_balance REAL,
                unrealized_pnl REAL,
                details_json TEXT
            )
        ''')

        # 3. 持仓快照表
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS position_snapshots (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp INTEGER,
                symbol TEXT,
                side TEXT,
                size REAL,
                entry_price REAL,
                mark_price REAL,
                unrealized_pnl REAL,
                leverage INTEGER,
                strategy_tag TEXT
            )
        ''')

        # 4. 🔥【新增】资金费率/收益历史表 (替代 funding_history.json)
        # tranId 是唯一标识，防止重复
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS funding_income (
                tranId INTEGER PRIMARY KEY,
                symbol TEXT,
                incomeType TEXT,
                income REAL,
                asset TEXT,
                time INTEGER,
                info TEXT,
                tradeId TEXT
            )
        ''')
        # 创建索引加速查询
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_funding_time ON funding_income (time)')
        
        conn.commit()
        conn.close()


    def save_market_batch(self, market_data_dict):
        if not market_data_dict: return
        conn = self._get_conn()
        cursor = conn.cursor()
        now_ts = int(time.time() * 1000)
        data_list = []
        for symbol, data in market_data_dict.items():
            if 'Premium Index' not in data: continue
            data_list.append((
                now_ts, symbol, data.get('Funding Rate', 0), data.get('Premium Index', 0),
                data.get('Index Price', 0), data.get('Contract Price', 0), data.get('ADL Risk Rating', 0)
            ))
        if data_list:
            cursor.executemany('''
                INSERT INTO market_snapshots (timestamp, symbol, funding_rate, premium_index, index_price, contract_price, adl_risk)
                VALUES (?, ?, ?, ?, ?, ?, ?)
            ''', data_list)
            conn.commit()
        conn.close()

    # --- 🔥【新增】资金费率数据库操作 ---

    def get_last_funding_time(self):
        """获取数据库中最新一条资金费率的时间戳"""
        conn = self._get_conn()
        cursor = conn.cursor()
        cursor.execute("SELECT MAX(time) FROM funding_income")
        result = cursor.fetchone()
        conn.close()
        return result[0] if result and result[0] else 0

    def save_funding_income(self, income_list):
        """批量保存资金费率收益"""
        if not income_list: return
        conn = self._get_conn()
        cursor = conn.cursor()
        
        # 准备数据，注意处理字段缺失
        data_to_insert = []
        for item in income_list:
            data_to_insert.append((
                item.get('tranId'),
                item.get('symbol'),
                item.get('incomeType'),
                safe_float(item.get('income')),
                item.get('asset'),
                item.get('time'),
                item.get('info'),
                item.get('tradeId')
            ))
        
        # 使用 INSERT OR IGNORE 忽略重复 tranId
        cursor.executemany('''
            INSERT OR IGNORE INTO funding_income (tranId, symbol, incomeType, income, asset, time, info, tradeId)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
        ''', data_to_insert)
        
        conn.commit()
        conn.close()

    def get_funding_daily_agg(self):
        """
        利用 SQL 聚合每日资金费率
        Return: { "2023-10-01": {"BTCUSDT": 1.2, "ETHUSDT": 0.5}, ... }
        """
        conn = self._get_conn()
        cursor = conn.cursor()
        
        # SQLite 的 strftime 使用 unixepoch 需要秒级时间戳，所以 time/1000
        # 'localtime' 转换时区
        sql = '''
            SELECT 
                strftime('%Y-%m-%d', time / 1000, 'unixepoch', 'localtime') as day,
                symbol,
                SUM(income)
            FROM funding_income
            GROUP BY day, symbol
        '''
        cursor.execute(sql)
        rows = cursor.fetchall()
        conn.close()
        
        daily_agg = {}
        for day, symbol, total_income in rows:
            if day not in daily_agg:
                daily_agg[day] = {}
            daily_agg[day][symbol] = total_income
            
        return daily_agg

    def save_portfolio_snapshot(self, total_balance, unrealized, asset_details, positions, staking_symbols):
        conn = self._get_conn()
        cursor = conn.cursor()
        now_ts = int(time.time() * 1000)
        cursor.execute('''
            INSERT INTO assets_snapshots (timestamp, total_balance, unrealized_pnl, details_json)
            VALUES (?, ?, ?, ?)
        ''', (now_ts, total_balance, unrealized, json.dumps(asset_details, ensure_ascii=False)))
        pos_list = []
        for p in positions:
            tag = "Staking" if p['合约'] in staking_symbols else "Arbitrage"
            pos_list.append((
                now_ts, p['合约'], p['方向'], p['持仓数量'], p['开仓价'], p['标记价格'],
                p['未实现盈亏'], p['杠杆'], tag
            ))
        if pos_list:
            cursor.executemany('''
                INSERT INTO position_snapshots (timestamp, symbol, side, size, entry_price, mark_price, unrealized_pnl, leverage, strategy_tag)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            ''', pos_list)
        conn.commit()
        conn.close()


db_manager = DatabaseManager()


# ==========================================
# --- 🔥【新增】缓存持久化函数 ---
# ==========================================

def load_market_cache():
    """启动时从本地文件加载缓存，防止重启后数据真空"""
    global DIFF_MONITOR_DATA
    if os.path.exists(MARKET_CACHE_FILE):
        try:
            with open(MARKET_CACHE_FILE, "r", encoding="utf-8") as f:
                data = json.load(f)

            deny_set = SYMBOL_DENYLIST.get_symbols()
            with DIFF_MONITOR_DATA_LOCK:
                DIFF_MONITOR_DATA.update(data)

                # Purge denylisted symbols from cache to keep them unused everywhere (except positions).
                if deny_set:
                    for sym in list(DIFF_MONITOR_DATA.keys()):
                        if sym in deny_set:
                            DIFF_MONITOR_DATA.pop(sym, None)
            print(f"✅ [Cache] 成功加载本地行情缓存: {len(DIFF_MONITOR_DATA)} 个交易对")
        except Exception as e:
            print(f"⚠️ [Cache] 加载缓存失败: {e}")

def save_market_cache():
    """定期将内存中的行情数据保存到本地"""
    try:
        with DIFF_MONITOR_DATA_LOCK:
            # 深拷贝一份数据进行保存，避免阻塞锁太久
            data_to_save = DIFF_MONITOR_DATA.copy()
        
        # 确保目录存在
        os.makedirs(os.path.dirname(MARKET_CACHE_FILE), exist_ok=True)
        
        with open(MARKET_CACHE_FILE, "w", encoding="utf-8") as f:
            json.dump(data_to_save, f, ensure_ascii=False)
        # print(f"💾 [Cache] 行情数据已保存 ({len(data_to_save)} symbols)")
    except Exception as e:
        print(f"❌ [Cache] 保存缓存失败: {e}")

def market_cache_persistence_task():
    """后台线程：每 1 小时保存一次缓存 (降低磁盘压力)"""
    while True:
        # 🔥 修改：60s -> 3600s，避免高频写入导致的磁盘风暴
        time.sleep(3600)
        
        try:
            # 1. 保存 JSON (如果不需要可以进一步移除，暂时保留但降频)
            save_market_cache()
            
            # 2. 保存 DB
            with DIFF_MONITOR_DATA_LOCK:
                # 拷贝一份数据
                data_snapshot = DIFF_MONITOR_DATA.copy()
            
            db_manager.save_market_batch(data_snapshot)
            print(f"💾 [DB] 行情历史已入库 ({len(data_snapshot)} 条记录)")
            
            # 🔥 显式清理
            del data_snapshot
            
        except Exception as e:
            print(f"❌ [DB] 保存行情失败: {e}")
        
        # 🔥 移除频繁 GC，利用 Python 自动回收
        # gc.collect()

# ==========================================
# --- 现有的 Fetch 函数 (保持原样，不修改) ---
# ==========================================

async def diff_fetch_json(session: aiohttp.ClientSession, url: str, params=None):
    try:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=5)) as response:
            response.raise_for_status()
            return await response.json()
    except Exception:
        return None

async def diff_fetch_usdt_symbols(session: aiohttp.ClientSession):
    endpoint = "/fapi/v1/exchangeInfo"
    data = await diff_fetch_json(session, f"{DIFF_MONITOR_BASE_URL}{endpoint}")
    if not data: return []
    usdt_symbols = [
        s['symbol'] for s in data.get('symbols', []) 
        if s.get('contractType') == 'PERPETUAL' and s.get('quoteAsset') == 'USDT'
    ]
    return usdt_symbols

async def diff_fetch_adl_risk(session: aiohttp.ClientSession):
    endpoint = "/fapi/v1/symbolAdlRisk"
    data = await diff_fetch_json(session, f"{DIFF_MONITOR_BASE_URL}{endpoint}")
    if data and isinstance(data, list):
        return {item['symbol']: item.get('adlRisk', 'N/A') for item in data}
    return {}

async def diff_fetch_all_mark_price(session: aiohttp.ClientSession):
    """
    🔥【优化】一次批量获取全市场 Mark Price (含 Premium Index)
    API: GET /fapi/v1/premiumIndex (不传 symbol = 返回全量)
    Weight: 10 (相比逐个请求 200+ 次，从 12000/min 降到 10/次)
    
    返回格式: { 'BTCUSDT': { 'markPrice': ..., 'indexPrice': ..., 'lastFundingRate': ..., ... }, ... }
    """
    endpoint = "/fapi/v1/premiumIndex"
    data = await diff_fetch_json(session, f"{DIFF_MONITOR_BASE_URL}{endpoint}")
    if data and isinstance(data, list):
        result = {}
        for item in data:
            symbol = item.get('symbol')
            if symbol:
                # 计算 Premium Index = (markPrice - indexPrice) / indexPrice
                mark_price = safe_float(item.get('markPrice', 0))
                index_price = safe_float(item.get('indexPrice', 0))
                premium_index = 0.0
                if index_price > 0:
                    premium_index = (mark_price - index_price) / index_price
                
                result[symbol] = {
                    'markPrice': mark_price,
                    'indexPrice': index_price,
                    'premiumIndex': premium_index,
                    'lastFundingRate': safe_float(item.get('lastFundingRate', 0)),
                    'nextFundingTime': item.get('nextFundingTime', 0),
                }
        return result
    return {}

# ==========================================
# --- 🔥【核心修改】更新循环 ---
# ==========================================

async def diff_rest_data_updater_task():
    """
    🔥【重构】分频更新策略：
    - Premium Index: 每秒更新 (高频需求，实时监控溢价)
    - ADL 风险 / 资金费率 / 交易对列表: 每 5 分钟更新 (变化慢)
    
    优化:
    - HTTP Session 全程复用 (不再每秒创建连接)
    - TCP 连接池限制 (避免连接风暴)
    - DNS 缓存 5 分钟
    """
    first_success = False
    
    # 1. 启动时加载本地缓存
    load_market_cache()

    # 🔥【优化】低频数据缓存 (每 5 分钟刷新一次)
    LOW_FREQ_INTERVAL = 300  # 5 minutes
    last_low_freq_update = 0
    cached_all_symbols = []
    cached_adl_ratings = {}

    # 🔥【优化】Session 复用 + 连接池限制 + DNS 缓存
    connector = aiohttp.TCPConnector(
        limit=20,           # 最大并发连接数
        limit_per_host=10,  # 单个 host 最大连接数
        ttl_dns_cache=300,  # DNS 缓存 5 分钟
        keepalive_timeout=30
    )
    
    async with aiohttp.ClientSession(connector=connector) as session:
        while DIFF_MONITOR_RUNNING.is_set():
            try:
                now = time.time()
                
                # ==========================================
                # 低频数据更新 (每 5 分钟)
                # ==========================================
                if now - last_low_freq_update >= LOW_FREQ_INTERVAL or not cached_all_symbols:
                    # 1. 交易对列表
                    new_symbols = await diff_fetch_usdt_symbols(session)
                    if new_symbols:
                        cached_all_symbols = new_symbols
                    
                    # 2. ADL 风险
                    cached_adl_ratings = await diff_fetch_adl_risk(session)
                    
                    # 🔥 资金费率已通过 diff_fetch_all_mark_price() 批量获取，无需单独请求
                    
                    last_low_freq_update = now
                    # print(f"🔄 [低频更新] 交易对: {len(cached_all_symbols)}, ADL: {len(cached_adl_ratings)}, 资金费率: {len(cached_funding_map)}")
                
                # 跳过：无有效交易对列表
                if not cached_all_symbols:
                    await asyncio.sleep(5)
                    continue

                # ==========================================
                # 🔥【优化】高频数据更新 (每秒): 一次批量获取
                # 之前: 200+ 请求/秒 (逐个 symbol)
                # 现在: 1 请求/秒 (批量获取), Weight 10
                # ==========================================
                mark_price_data = await diff_fetch_all_mark_price(session)
                deny_set = SYMBOL_DENYLIST.get_symbols()

                # ==========================================
                # 统一写入全局缓存 (合并高频 + 低频数据)
                # ==========================================
                updated_count = 0
                with DIFF_MONITOR_DATA_LOCK:
                    # Ensure denylisted symbols never appear in diff monitor cache / alerts / API outputs.
                    if deny_set:
                        for sym in deny_set:
                            DIFF_MONITOR_DATA.pop(sym, None)

                    for symbol in cached_all_symbols:
                        if deny_set and symbol in deny_set:
                            continue

                        # --- A. 使用缓存的 ADL ---
                        adl_val = cached_adl_ratings.get(symbol, 'N/A')

                        # --- B. 使用本次批量获取的 Mark Price 数据 ---
                        mp_data = mark_price_data.get(symbol)
                        if not mp_data:
                            continue
                        
                        premium_val = mp_data.get('premiumIndex')

                        # --- C. 过滤逻辑 ---
                        if adl_val == 'N/A' or premium_val is None:
                            continue

                        # --- D. 数据有效，执行写入/更新 ---
                        if symbol not in DIFF_MONITOR_DATA:
                            DIFF_MONITOR_DATA[symbol] = {'Symbol': symbol}
                        
                        DIFF_MONITOR_DATA[symbol]['ADL Risk Rating'] = adl_val
                        DIFF_MONITOR_DATA[symbol]['Premium Index'] = premium_val
                        DIFF_MONITOR_DATA[symbol]['Index Price'] = mp_data.get('indexPrice', 0)
                        DIFF_MONITOR_DATA[symbol]['Contract Price'] = mp_data.get('markPrice', 0)  # Mark Price 作为合约价格
                        
                        # 使用批量获取的资金费率 (更实时)
                        DIFF_MONITOR_DATA[symbol]['Funding Rate'] = mp_data.get('lastFundingRate', 0)
                        DIFF_MONITOR_DATA[symbol]['Next Funding Time'] = mp_data.get('nextFundingTime', 0)
                        updated_count += 1
                
                if not first_success:
                    first_success = True
                    DIFF_MONITOR_REST_READY.set()

                # 后台溢价报警检查
                with DIFF_MONITOR_DATA_LOCK:
                    monitor_data_copy = {}
                    for symbol, data in DIFF_MONITOR_DATA.items():
                        if deny_set and symbol in deny_set:
                            continue
                        if (
                            'Premium Index' not in data
                            or 'ADL Risk Rating' not in data
                            or 'Index Price' not in data
                            or 'Contract Price' not in data
                        ):
                            continue
                        monitor_data_copy[symbol] = {
                            'Premium Index': data.get('Premium Index'),
                            'ADL Risk Rating': data.get('ADL Risk Rating'),
                            'Index Price': data.get('Index Price'),
                            'Contract Price': data.get('Contract Price'),
                        }
                alert_manager.check_premium_alert(monitor_data_copy)

            except Exception as e:
                print(f"❌ 监控数据循环错误: {e}")
                import traceback
                traceback.print_exc()

            await asyncio.sleep(1)  # Premium Index 每秒更新


def diff_ws_on_message(ws, message):
    """处理WebSocket接收到的消息，更新价格数据"""
    try:
        try:
            data = json.loads(message)
        except json.JSONDecodeError:
            return
        
        stream_name = data.get("stream")
        payload = data.get("data", [])
        if not isinstance(payload, list):
            return

        deny_set = SYMBOL_DENYLIST.get_symbols()
        with DIFF_MONITOR_DATA_LOCK:
            for item in payload:
                symbol = item.get("s", "").upper()
                if not symbol: continue

                if deny_set and symbol in deny_set:
                    DIFF_MONITOR_DATA.pop(symbol, None)
                    continue
                 
                if symbol not in DIFF_MONITOR_DATA:
                    DIFF_MONITOR_DATA[symbol] = {'Symbol': symbol}
                
                if stream_name == "!markPrice@arr":
                    index_price = item.get("i") 
                    if index_price:
                        DIFF_MONITOR_DATA[symbol]["Index Price"] = float(index_price)
                
                elif stream_name == "!miniTicker@arr":
                    contract_price = item.get("c") 
                    if contract_price:
                        DIFF_MONITOR_DATA[symbol]["Contract Price"] = float(contract_price)
    except Exception:
        pass

def diff_ws_on_error(ws, error):
    print(f"❌ 价差监控 WS 错误: {error}")
    DIFF_MONITOR_WS_READY.clear()

def diff_ws_on_close(ws, close_status_code, close_msg):
    # print(f"🛑 价差监控 WS 已关闭")
    DIFF_MONITOR_WS_READY.clear()

def diff_ws_on_open(ws):
    print(f"🟢 价差监控 WebSocket 连接已建立")
    DIFF_MONITOR_WS_READY.set()

def diff_run_websocket_monitor():
    reconnect_delay = 5
    while DIFF_MONITOR_RUNNING.is_set():
        try:
            ws_url = f"{DIFF_MONITOR_WS_URL}/stream?streams=!miniTicker@arr/!markPrice@arr"
            ws = WebSocketApp(
                ws_url,
                on_open=diff_ws_on_open,
                on_message=diff_ws_on_message,
                on_error=diff_ws_on_error,
                on_close=diff_ws_on_close
            )
            ws.run_forever(ping_interval=20, ping_timeout=10)
        except Exception as e:
            print(f"❌ WS 线程异常: {e}")
        time.sleep(5)

def diff_run_async_loop():
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    try:
        loop.run_until_complete(diff_rest_data_updater_task())
    finally:
        loop.close()

def diff_monitor_background_task():
    rest_thread = threading.Thread(target=diff_run_async_loop, daemon=True)
    rest_thread.start()
    
    time.sleep(1)
    
    ws_thread = threading.Thread(target=diff_run_websocket_monitor, daemon=True)
    ws_thread.start()

    # 🔥【新增】启动持久化线程
    persist_thread = threading.Thread(target=market_cache_persistence_task, daemon=True)
    persist_thread.start()
    
    print("[价差监控] REST/WS 及持久化线程已启动")


# ==========================================
# --- 其他辅助函数与API配置 ---
# ==========================================

def send_bark_alert(symbol, rate_val, is_urgent=True):
    rate_str = f"{rate_val * 100:.4f}%"
    url = "https://api.day.app/push"
    headers = {"Content-Type": "application/json; charset=utf-8"}
    payload = {
        "device_key": CONFIG.get("bark_keys", {}).get("funding_admin", ""),
        "group": "RateAlert",
        "icon": "https://cdn-icons-png.flaticon.com/512/564/564619.png"
    }
    if is_urgent:
        payload.update({
            "title": "🔥【紧急】资金费率暴跌",
            "body": f"【{symbol}】费率: {rate_str}\n剩不到30分钟，请立即处理！",
            "level": "critical",   
            "volume": 10, "call": 1, "sound": "alarm"
        })
    else:
        payload.update({
            "title": "⚠️ 资金费率预警",
            "body": f"【{symbol}】费率: {rate_str}\n距离结算尚早，请保持关注。",
            "level": "timeSensitive", "volume": 3, "sound": "glass"
        })
    try:
        requests.post(url, headers=headers, data=json.dumps(payload), timeout=0.5)
    except Exception:
        pass

# --- 主账户 API 配置（从 config.yaml 读取）---
API_KEY = CONFIG["binance"]["api_key"]
API_SECRET = CONFIG["binance"]["api_secret"]
BASE_URL = CONFIG["binance"].get("papi_base_url", "https://papi.binance.com")
INCOME_ENDPOINT = "/papi/v1/um/income"

app = Flask(__name__, template_folder='templates', static_folder='static')
Compress(app)  # 🔥 启用 Gzip 压缩，显著减少出流量

@app.route("/api/report_borrow_status", methods=["POST"])
def report_borrow_status():
    try:
        data = request.json
        token = data.get("token")
        if token != SECRET_REPORT_TOKEN:
            return jsonify({"status": "error", "msg": "Invalid Token"}), 403
        with BORROW_STATUS_LOCK:
            BORROW_BOT_STATUS["status"] = "online"
            BORROW_BOT_STATUS["last_update"] = time.time()
            BORROW_BOT_STATUS["details"] = data.get("payload", {})
        print(f"📡 [监控] 收到心跳: {data.get('payload', {}).get('asset', 'Unknown')}")
        return jsonify({"status": "success"})
    except Exception as e:
        return jsonify({"status": "error", "msg": str(e)}), 500

@app.route("/api/get_borrow_status")
def get_borrow_status():
    """
    🔥【核心修改】从全局缓存 DIFF_MONITOR_DATA 读取行情数据
    """
    with BORROW_STATUS_LOCK:
        last_update = BORROW_BOT_STATUS.get("last_update", 0)
        is_timeout = (time.time() - last_update) > 60
        details = BORROW_BOT_STATUS.get("details", {})
        
        # 提取资产名称，拼凑 symbol
        asset = details.get("asset", "")
        
        # 默认空行情
        market_data = {"funding_rate": 0, "premium_index": 0}
        
        if asset:
            symbol = f"{asset}USDT"
            # 🔥 直接查缓存，不发请求
            with DIFF_MONITOR_DATA_LOCK:
                if symbol in DIFF_MONITOR_DATA:
                    cached_item = DIFF_MONITOR_DATA[symbol]
                    market_data = {
                        "funding_rate": cached_item.get("Funding Rate", 0),
                        "premium_index": cached_item.get("Premium Index", 0)
                    }
        
        response_data = {
            "is_online": not is_timeout and BORROW_BOT_STATUS["status"] == "online",
            "last_seen_seconds_ago": int(time.time() - last_update),
            "data": {**details, **market_data} # 合并
        }
    return jsonify(response_data)

# ---------------- 自动资产快照 ----------------
def take_snapshot():
    API_URL = "http://127.0.0.1:5000/api/data"
    DATA_FILE = CONFIG["paths"]["daily_assets"]
    try:
        r = requests.get(API_URL, timeout=30)
        data = r.json()
        date_str = datetime.now().strftime("%Y-%m-%d")  # 只按日期保存

        total = data.get("总资产", 0)
        unrealized = data.get("总浮动盈亏", 0)
        assets_list = data.get("资产明细", [])


        # 合并两类持仓
        all_positions = data.get("质押", {}).get("持仓", []) + data.get("套利", {}).get("持仓", [])
        
        # 🔥【新增】存入数据库
        db_manager.save_portfolio_snapshot(
            total_balance=total,
            unrealized=unrealized,
            asset_details=assets_list,
            positions=all_positions,
            staking_symbols=STAKING_SYMBOLS
        )


        # 读取已有数据
        if os.path.exists(DATA_FILE):
            with open(DATA_FILE, "r", encoding="utf-8") as f:
                history = json.load(f)
        else:
            history = {}

        # 同一天不重复保存
        if date_str in history:
            print(f"[快照已存在] {date_str} 的总资产已保存，跳过。")
            return

        history[date_str] = round(total, 2)
        with open(DATA_FILE, "w", encoding="utf-8") as f:
            json.dump(history, f, ensure_ascii=False, indent=2)

        print(f"[快照成功] {date_str}: {total:.2f} USDT")

    except Exception as e:
        print("自动快照失败:", e)


# ---------------- 工具函数 ----------------
def safe_float(val):
    try:
        return float(val)
    except (TypeError, ValueError):
        return 0.0

# 读取质押标的配置
def load_staking_symbols():
    try:
        with open("staking_symbols.json", "r", encoding="utf-8") as f:
            data = json.load(f)
        return set(data.get("symbols", []))
    except Exception as e:
        print("读取质押标的配置失败:", e)
        return set()

STAKING_SYMBOLS = load_staking_symbols()

def sign(params):
    query_string = "&".join([f"{k}={v}" for k, v in params.items()])
    signature = hmac.new(API_SECRET.encode(), query_string.encode(), hashlib.sha256).hexdigest()
    return f"{query_string}&signature={signature}"

def get(endpoint, params=None):
    if params is None:
        params = {}
    params["timestamp"] = int(time.time() * 1000)
    query = sign(params)
    headers = {"X-MBX-APIKEY": API_KEY}
    url = f"{BASE_URL}{endpoint}?{query}"
    r = requests.get(url, headers=headers, timeout=10)
    if r.status_code != 200:
        try:
            msg = r.json().get("msg", r.text)
        except:
            msg = r.text
        return {"error": True, "status": r.status_code, "msg": msg}
    return r.json()





def get_account_overview(): return get("/papi/v1/balance")
def get_positions(): return get("/papi/v1/um/positionRisk")
def fetch_and_update_funding_fee():
    """
    🔥【修复】不再全量加载 JSON，改为使用 SQLite 数据库增量更新
    解决 Swap 风暴和高 Disk I/O 问题
    """
    
    # --- 1. 数据迁移 (仅执行一次) ---
    # 如果 funding_history.json 存在 且 数据库为空 (或需要检查)
    # 为了简化，我们检查文件是否存在且没有 .migrated 后缀
    if os.path.exists(FUNDING_DATA_FILE):
        print("Wait for migration: 检测到旧的资金费率文件，准备迁移至数据库...")
        try:
            # 尝试读取 (注意：如果文件太大这里可能还是会爆，但只爆一次)
            # 如果真的太大无法读取，建议手动处理。此处假设能读入内存一次。
            with open(FUNDING_DATA_FILE, "r", encoding="utf-8") as f:
                old_data = json.load(f)
            
            if old_data:
                print(f"Migrating {len(old_data)} records to DB...")
                # 分批插入防止 SQL 语句过长
                batch_size = 1000
                for i in range(0, len(old_data), batch_size):
                    db_manager.save_funding_income(old_data[i : i+batch_size])
            
            # 迁移成功后重命名文件
            os.rename(FUNDING_DATA_FILE, FUNDING_DATA_FILE + ".migrated")
            print("✅ Migration done. File renamed to .migrated")
            
            # 释放内存
            del old_data
            
        except Exception as e:
            print(f"❌ Migration failed: {e}")
            # 如果迁移失败，可能需要手动介入，但我们继续执行后续增量逻辑
    
    # --- 2. 增量更新逻辑 ---
    
    # A. 获取上次更新时间
    last_ts = db_manager.get_last_funding_time()
    
    # 如果数据库完全没数据，默认回溯 90 天
    if last_ts == 0:
        start_ts = int((datetime.now() - timedelta(days=90)).timestamp() * 1000)
    else:
        start_ts = last_ts + 1
        
    end_ts = int(time.time() * 1000)

    # 如果距离上次更新不到 1 分钟，且缓存中有数据，则跳过请求
    # 但由于我们现在依赖 DB 聚合，建议至少刷新一下缓存
    # 为了避免 API 滥用，保持 1 分钟间隔
    if end_ts - start_ts < 60000 and FUNDING_CACHE.get("daily_agg"): 
        return

    # B. 请求 API (分页获取)
    new_items = []
    params = {"startTime": start_ts, "endTime": end_ts, "incomeType": "FUNDING_FEE", "limit": 1000}
    
    try:
        while True:
            result = get(INCOME_ENDPOINT, params)
            if isinstance(result, dict) and result.get("error"): break
            if not isinstance(result, list) or len(result) == 0: break
            new_items.extend(result)
            if len(result) < 1000: break
            params["startTime"] = result[-1]["time"] + 1
            if params["startTime"] > params["endTime"]: break
    except Exception as e:
        print(f"Fetch funding error: {e}")

    # C. 保存新数据到 DB
    if new_items:
        db_manager.save_funding_income(new_items)
        print(f"✅ [Funding] 新增 {len(new_items)} 条资金费率记录")

    # D. 从 DB 重新聚合数据 (Generate Daily Agg)
    # SQL 聚合比 Python 快且省内存
    daily_agg = db_manager.get_funding_daily_agg()
    
    with FUNDING_LOCK:
        FUNDING_CACHE["daily_agg"] = daily_agg
    
    # 清理
    del new_items

def funding_monitor_background_task():
    fetch_and_update_funding_fee()
    while True:
        time.sleep(14400)
        try: fetch_and_update_funding_fee()
        except: pass


# ==========================================
# --- 🔥【新增】后台资产刷新任务 (解决请求堆积 OOM) ---
# ==========================================

def _fetch_portfolio_data_internal():
    """
    内部函数：获取完整的资产数据
    从原 /api/data 逻辑提取，供后台任务调用
    """
    need_temp_funding = False
    with DIFF_MONITOR_DATA_LOCK:
        if not DIFF_MONITOR_DATA:
            need_temp_funding = True

    # 🔥 复用单个 ThreadPoolExecutor，避免每次创建新线程池
    with ThreadPoolExecutor(max_workers=8) as executor:
        future_binance_spot = executor.submit(eu.binance_calculate_total_assets, API_KEY, API_SECRET)
        future_account = executor.submit(get_account_overview)
        future_positions = executor.submit(get_positions)
        future_spot_symbols = executor.submit(eu.get_binance_spot_usdt_symbols)

        future_funding_map = None
        if need_temp_funding:
            future_funding_map = executor.submit(get_all_funding_rates_batch)

        binance_spot_total = future_binance_spot.result()
        account = future_account.result()
        positions_data = future_positions.result()
        spot_usdt_set = future_spot_symbols.result()
        funding_map_temp = future_funding_map.result() if future_funding_map else {}

    # --- 处理账户资产逻辑 ---
    assets = []
    total_balance = 0
    total_unrealized = 0
    if isinstance(account, list):
        for a in account:
            balance = safe_float(a.get("totalWalletBalance"))
            unrealized = safe_float(a.get("umUnrealizedPNL")) + safe_float(a.get("cmUnrealizedPNL"))
            total_balance += (balance + unrealized)
            total_unrealized += unrealized
            assets.append({"币种": a.get("asset"), "余额": balance, "未实现盈亏": unrealized})

    # --- 处理持仓逻辑 ---
    all_positions = []
    if isinstance(positions_data, list):
        for p in positions_data:
            amt = safe_float(p.get("positionAmt"))
            if amt != 0:
                symbol = p.get("symbol", "")
                entry_price = safe_float(p.get("entryPrice"))
                mark_price = safe_float(p.get("markPrice"))
                leverage = safe_float(p.get("leverage", 1))
                open_amount = abs(amt * entry_price)
                hold_amount = abs(amt * mark_price)

                funding_rate = 0
                next_funding_ts = 0
                adl_risk = 'N/A'

                with DIFF_MONITOR_DATA_LOCK:
                    if symbol in DIFF_MONITOR_DATA:
                        cached = DIFF_MONITOR_DATA[symbol]
                        funding_rate = cached.get("Funding Rate", None)
                        next_funding_ts = cached.get("Next Funding Time", 0)
                        adl_risk = cached.get("ADL Risk Rating", 'N/A')

                if funding_rate is None and symbol in funding_map_temp:
                    funding_rate, next_funding_ts = funding_map_temp[symbol]

                if funding_rate is None:
                    funding_rate = 0

                estimated_fee = -1 * (amt * mark_price) * funding_rate
                next_funding_str = datetime.fromtimestamp(next_funding_ts / 1000).strftime('%Y-%m-%d %H:%M:%S') if next_funding_ts > 0 else "--"

                all_positions.append({
                    "合约": symbol,
                    "方向": "多" if amt > 0 else "空",
                    "持仓数量": abs(amt),
                    "开仓金额": open_amount,
                    "持仓价值": hold_amount,
                    "资金费率": funding_rate,
                    "预估资金费用": estimated_fee,
                    "下次结算时间": next_funding_str,
                    "资金比例": round(open_amount / total_balance, 6) if total_balance > 0 else 0,
                    "开仓价": round(entry_price, 7),
                    "标记价格": round(mark_price, 7),
                    "初始保证金": open_amount / leverage,
                    "维持保证金": open_amount / leverage * 0.05,
                    "未实现盈亏": safe_float(p.get("unRealizedProfit")),
                    "ADL": adl_risk,
                    "raw_next_funding_ts": next_funding_ts,
                    "has_spot": symbol in spot_usdt_set,
                    "杠杆": leverage
                })
        all_positions.sort(key=lambda x: x["未实现盈亏"], reverse=True)

    with FUNDING_LOCK:
        daily_agg = FUNDING_CACHE.get("daily_agg", {})

    # 即将下架币：不参与任何监控/展示（但持仓仍展示）
    deny_set = SYMBOL_DENYLIST.get_symbols()
    if deny_set and daily_agg:
        # Build a filtered view for UI payload without mutating the cache.
        filtered = {}
        for day, day_data in daily_agg.items():
            if not isinstance(day_data, dict):
                continue
            kept = {s: v for s, v in day_data.items() if s not in deny_set}
            if kept:
                filtered[day] = kept
        daily_agg = filtered

    # 折线图数据
    chart_data = {}
    cum_by_symbol = {}
    for day in sorted(daily_agg.keys()):
        for symbol, amount in daily_agg[day].items():
            if symbol not in cum_by_symbol:
                cum_by_symbol[symbol] = 0
                chart_data[symbol] = {"labels": [], "values": []}
            cum_by_symbol[symbol] += amount
            chart_data[symbol]["labels"].append(day)
            chart_data[symbol]["values"].append(round(cum_by_symbol[symbol], 8))

    # --- 分类与打标签 ---
    staking_positions = []
    arbitrage_positions = []

    for p in all_positions:
        symbol = p["合约"]
        if symbol in STAKING_SYMBOLS:
            p["has_spot"] = symbol in spot_usdt_set
            staking_positions.append(p)
        else:
            arbitrage_positions.append(p)

    staking_daily = {day: {s: v for s, v in dayData.items() if s in STAKING_SYMBOLS}
                     for day, dayData in daily_agg.items()}
    arbitrage_daily = {day: {s: v for s, v in dayData.items() if s not in STAKING_SYMBOLS}
                       for day, dayData in daily_agg.items()}

    # === 计算质押持仓的现货价值并计入总资产 ===
    spot_value = sum(
        safe_float(p["持仓数量"]) * safe_float(p["标记价格"])
        for p in all_positions
    )

    total_balance_with_staking = total_balance + spot_value

    # 🔥 获取其他交易所资产 (这些调用可能较慢，但在后台执行不会阻塞请求)
    bitget_total = eu.bg_calculate_total_assets(
        CONFIG["bitget"]["api_key"], CONFIG["bitget"]["api_secret"], CONFIG["bitget"]["passphrase"])
    mexc_total = eu.mexc_calculate_total_assets(
        CONFIG["mexc"]["api_key"], CONFIG["mexc"]["api_secret"])
    gate_total = eu.gate_calculate_total_assets(
        CONFIG["gate"]["api_key"], CONFIG["gate"]["api_secret"])
    aster_total = eu.aster_calculate_total_assets(
        CONFIG["aster"]["api_key"], CONFIG["aster"]["api_secret"])
    value_GPS = eu.get_value("GPS", CONFIG["portfolio"]["gps_quantity"])

    total_balance_with_all = binance_spot_total + total_balance_with_staking + bitget_total + mexc_total + gate_total + aster_total + value_GPS

    # 报警检查
    alert_manager.check_and_alert(staking_positions)

    return {
        "质押": {
            "持仓": staking_positions,
            "每日资金费率明细": staking_daily,
            "资金费率折线图": {s: chart_data[s] for s in STAKING_SYMBOLS if s in chart_data}
        },
        "套利": {
            "持仓": arbitrage_positions,
            "每日资金费率明细": arbitrage_daily,
            "资金费率折线图": {s: chart_data[s] for s in chart_data if s not in STAKING_SYMBOLS}
        },
        "总资产": round(total_balance_with_all, 2),
        "总浮动盈亏": total_unrealized,
        "资产明细": assets
    }


def portfolio_refresh_background_task():
    """
    后台任务：定期刷新资产数据到缓存
    解决 /api/data 请求堆积导致的 OOM 问题
    """
    global PORTFOLIO_CACHE

    # 等待 Flask 和其他服务就绪
    time.sleep(10)

    while True:
        try:
            with PORTFOLIO_CACHE_LOCK:
                if PORTFOLIO_CACHE["updating"]:
                    time.sleep(5)
                    continue
                PORTFOLIO_CACHE["updating"] = True

            # 执行数据获取
            data = _fetch_portfolio_data_internal()

            with PORTFOLIO_CACHE_LOCK:
                PORTFOLIO_CACHE["data"] = data
                PORTFOLIO_CACHE["last_update"] = time.time()
                PORTFOLIO_CACHE["updating"] = False

        except Exception as e:
            print(f"❌ [Portfolio] 后台刷新失败: {e}")
            with PORTFOLIO_CACHE_LOCK:
                PORTFOLIO_CACHE["updating"] = False

        time.sleep(PORTFOLIO_REFRESH_INTERVAL)



def get_all_funding_rates_batch():
    """
    一次性获取全市场所有币种的资金费率和下次结算时间
    优化：将 N 次请求降为 1 次请求
    Returns:
        dict: { "BTCUSDT": (rate, next_time_ms), ... }
    """
    url = "https://fapi.binance.com/fapi/v1/premiumIndex"
    try:
        # 不传 symbol 参数，获取全量列表
        r = requests.get(url, timeout=10)
        r.raise_for_status()
        data = r.json()
        
        # 构建哈希表 (字典) 用于 O(1) 快速查找
        # 格式: {'ETHUSDT': (0.0001, 167...), 'BTCUSDT': ...}
        funding_map = {}
        for item in data:
            symbol = item.get("symbol")
            rate = safe_float(item.get("lastFundingRate", 0))
            next_time = item.get("nextFundingTime", 0)
            funding_map[symbol] = (rate, next_time)
            
        return funding_map
        
    except Exception as e:
        print(f"⚠️ 批量获取资金费率失败: {e}")
        return {}



# ==========================================
# --- API 接口 ---
# ==========================================

@app.route("/api/data")
def api_data():
    """
    🔥【重构】只读缓存，不再在请求中触发外部 API 调用
    解决高频轮询导致的请求堆积和 OOM 问题
    """
    with PORTFOLIO_CACHE_LOCK:
        cached_data = PORTFOLIO_CACHE["data"]
        last_update = PORTFOLIO_CACHE["last_update"]

    # 如果缓存为空，返回空数据结构（后台任务会很快填充）
    if cached_data is None:
        return jsonify({
            "质押": {"持仓": [], "每日资金费率明细": {}, "资金费率折线图": {}},
            "套利": {"持仓": [], "每日资金费率明细": {}, "资金费率折线图": {}},
            "总资产": 0,
            "总浮动盈亏": 0,
            "资产明细": [],
            "_cache_status": "initializing"
        })

    # 返回缓存数据，附带缓存时间信息
    response_data = dict(cached_data)
    response_data["_cache_age_seconds"] = int(time.time() - last_update)
    return jsonify(response_data)




@app.route("/")
def index():
    return render_template("dashboard.html")

@app.route("/api/asset_history")
def asset_history():
    DATA_FILE = CONFIG["paths"]["daily_assets"]
    try:
        with open(DATA_FILE, "r", encoding="utf-8") as f:
            data = json.load(f)
        sorted_data = dict(sorted(data.items()))
        labels = list(sorted_data.keys())
        values = list(sorted_data.values())
        return jsonify({"labels": labels, "values": values})
    except Exception as e:
        print("读取历史资产失败:", e)
        return jsonify({"labels": [], "values": []})


@app.route("/api/diff_monitor")
def api_diff_monitor():
    """
    🔥【修改】API 统一从缓存返回数据
    """
    result_list = []
    deny_set = SYMBOL_DENYLIST.get_symbols()
    with DIFF_MONITOR_DATA_LOCK:
        for symbol, data in DIFF_MONITOR_DATA.items():
            if deny_set and symbol in deny_set:
                continue
            # 必须有 ADL 和 价格
            if 'ADL Risk Rating' not in data:
                continue
            if 'Index Price' not in data or 'Contract Price' not in data:
                continue

            premium_index = data.get('Premium Index')
            premium_percent = premium_index * 100 if premium_index is not None else None

            result_list.append({
                "合约": symbol,
                "价格指数": data.get('Index Price'),
                "合约价格": data.get('Contract Price'),
                "溢价指数": premium_percent,
                "资金费率": data.get('Funding Rate', 0), # 🔥 新增返回费率
                "合约价值": data.get('Open Interest', 0),
                "风险金": data.get('Insurance Fund', 0),
                "ADL": data.get('ADL Risk Rating'),
                "is_staking": symbol in STAKING_SYMBOLS
            })
    
    result_list.sort(key=lambda x: x['溢价指数'] if x['溢价指数'] is not None else 999)
    return jsonify({"data": result_list})

def wait_for_flask_ready():
    while True:
        try:
            if requests.get("http://127.0.0.1:5000/api/data", timeout=10).status_code == 200: return
        except: pass
        time.sleep(3)

def auto_snapshot_task():
    wait_for_flask_ready()
    while True:
        now = datetime.now()
        if now.hour == 0 and now.minute == 0:
            take_snapshot()
            time.sleep(61)
        time.sleep(30)






# ==========================================
# --- 🔥 借贷监控 API ---
# ==========================================

# 1. 🔥 供 Server B 远程调用的执行接口
@app.route("/api/remote/execute_borrow", methods=["POST"])
def api_remote_execute_borrow():
    """
    Server B 调用此接口执行借贷
    Header: { "X-Access-Token": "REMOTE_ACCESS_TOKEN" }
    Body: { "asset": "USDT", "amount": 100 }
    """
    token = request.headers.get("X-Access-Token")
    if token != REMOTE_ACCESS_TOKEN:
        return jsonify({"status": "error", "msg": "Unauthorized"}), 401
    
    try:
        data = request.json
        asset = data.get("asset")
        amount = safe_float(data.get("amount"))
        
        if not asset or amount <= 0:
            return jsonify({"status": "error", "msg": "Invalid params"})
            
        print(f"📡 [Remote] 收到远程借贷指令: {asset} {amount}")
        # 调用本地的借贷函数 (使用 BORROW_API_KEY)
        result = papi_margin_loan(asset, amount)
        return jsonify(result)
        
    except Exception as e:
        return jsonify({"status": "error", "msg": str(e)}), 500

# 2. 前端看板手动操作接口
@app.route("/api/borrow/action", methods=["POST"])
def api_borrow_action():
    try:
        data = request.json
        asset = data.get("asset")
        amount = safe_float(data.get("amount"))
        action_type = data.get("type", "borrow") 
        
        if not asset or amount <= 0:
            return jsonify({"status": "error", "msg": "参数无效"})
            
        if action_type == "borrow":
            res = papi_margin_loan(asset, amount)
            return jsonify(res)
        elif action_type == "set_target":
            db_manager.update_borrow_target(asset, amount)
            return jsonify({"status": "success", "msg": f"目标已更新为 {amount}"})
    except Exception as e:
        return jsonify({"status": "error", "msg": str(e)})

# 3. 借贷监控数据接口
@app.route("/api/borrow/overview")
def api_borrow_overview():
    """
    前端看板数据源
    """
    
    config = db_manager.get_strategy_config()
    targets_map = config['targets'] # { "USDT": {"target": 1000, "filled": 500} }
    
    # 1. 获取借贷目标配置
    targets = db_manager.get_borrow_targets()
    
    # 2. 获取数据库中所有有过借贷记录的币种 (为了不遗漏已还清的)
    conn = db_manager._get_conn()
    cursor = conn.cursor()
    cursor.execute("SELECT DISTINCT asset FROM borrow_history")
    history_assets = {row[0] for row in cursor.fetchall()}
    conn.close()

    # 3. 合并展示列表
    all_assets = set(targets.keys()) | history_assets
    
    result_rows = []
    
    # 4. 获取需要的行情快照（避免复制整份 DIFF_MONITOR_DATA）
    symbols = {f"{asset}USDT" for asset in all_assets if asset}
    with DIFF_MONITOR_DATA_LOCK:
        market_snapshot = {}
        for symbol in symbols:
            data = DIFF_MONITOR_DATA.get(symbol)
            if not data:
                continue
            market_snapshot[symbol] = (
                data.get('Funding Rate', 0),
                data.get('Premium Index', 0),
            )
    
    for asset in all_assets:
        
        target_info = targets_map.get(asset, {"target": 0, "filled": 0})
        target_amount = target_info['target']
        filled_amount = target_info['filled'] # 这是双重记账的“已执行”
        
        
        # --- 获取统计数据 ---
        total_interest, daily_rate, start_ts, total_borrowed, total_repaid = db_manager.get_asset_stats(asset)
        
        
        # --- 计算小时利率 ---
        hourly_rate = float(daily_rate) / 24.0
        
        # --- 市场数据 ---
        symbol = f"{asset}USDT"
        funding_rate, premium_index = market_snapshot.get(symbol, (0, 0))
        

        current_liability = total_borrowed - total_repaid


        # --- 状态判断 ---
        # 只要链上还有负债，就是监控中
        if current_liability > 0.000001:
            status = "监控中"
        elif total_borrowed > 0:
            status = "已完成"
        else:
            status = "未开始"


        # --- 格式化时间 ---
        start_time_str = "--"
        if start_ts > 0:
            start_time_str = datetime.fromtimestamp(start_ts / 1000).strftime('%Y-%m-%d %H:%M')

        result_rows.append({
            "asset": asset,
            "status": status,
            "target_amount": target_amount,
            "filled_amount": filled_amount, # 新增字段供前端显示进度条
            "gap": max(0, target_amount - filled_amount),
            
            "current_liability": current_liability, # 🔥 [新增字段] 实时待还
            "borrowed_amount": total_borrowed,      # 历史累计借
            "repaid_amount": total_repaid,          # 历史累计还
            "total_interest": round(total_interest, 6),
            "hourly_rate": f"{hourly_rate:.8f}",
            "funding_rate": funding_rate,
            "premium_index": premium_index,
            "start_time": start_time_str
        })
    
    result_rows.sort(key=lambda x: x['asset'])
    return jsonify({"rows": result_rows})


def get_account_overview(): return get("/papi/v1/balance")
def get_positions(): return get("/papi/v1/um/positionRisk")













# ==========================================
# --- 🔥【新增】Server B 数据接收接口 ---
# ==========================================
@app.route("/api/remote/update_market_data", methods=["POST"])
def api_remote_update_market_data():
    """
    接收 Server B 推送的 合约价值(OI) 和 风险金(Insurance) 数据
    Header: { "X-Access-Token": "REMOTE_DATA_TOKEN" }
    Body: { "data": { "BTCUSDT": {"oi": 10000, "risk": 5000}, ... } }
    """
    token = request.headers.get("X-Access-Token")
    if token != REMOTE_DATA_TOKEN:
        return jsonify({"status": "error", "msg": "Unauthorized"}), 401

    try:
        payload = request.json
        updates = payload.get("data", {})
         
        if not updates:
            return jsonify({"status": "ignored", "msg": "Empty data"})

        deny_set = SYMBOL_DENYLIST.get_symbols()
        count = 0
        with DIFF_MONITOR_DATA_LOCK:
            for symbol, metrics in updates.items():
                symbol = str(symbol).upper()
                if deny_set and symbol in deny_set:
                    DIFF_MONITOR_DATA.pop(symbol, None)
                    continue

                # 如果缓存中没有该币种，先创建占位符（通常都有）
                if symbol not in DIFF_MONITOR_DATA:
                    DIFF_MONITOR_DATA[symbol] = {'Symbol': symbol}
                 
                # 🔥【核心】只更新这两个字段，不覆盖其他行情数据
                # oi = Open Interest Value (合约价值)
                # risk = Insurance Fund (风险金)
                if 'oi' in metrics:
                    DIFF_MONITOR_DATA[symbol]['Open Interest'] = metrics['oi']
                if 'risk' in metrics:
                    DIFF_MONITOR_DATA[symbol]['Insurance Fund'] = metrics['risk']
                
                count += 1
        
        print(f"📡 [Remote] 已更新 {count} 个币种的合约价值/风险金数据")
        return jsonify({"status": "success", "updated_count": count})
        
    except Exception as e:
        print(f"❌ [Remote] 数据更新失败: {e}")
        return jsonify({"status": "error", "msg": str(e)}), 500




if __name__ == "__main__":
    threading.Thread(target=auto_snapshot_task, daemon=True).start()
    threading.Thread(target=diff_monitor_background_task, daemon=True).start()
    threading.Thread(target=funding_monitor_background_task, daemon=True).start()
    # 🔥【新增】启动后台资产刷新任务，解决 /api/data 请求堆积导致的 OOM
    threading.Thread(target=portfolio_refresh_background_task, daemon=True).start()

    app.run(host="0.0.0.0", port=5000, threaded=True)
