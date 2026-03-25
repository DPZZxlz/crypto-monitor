# --- START OF FILE exchange_utils.py ---

import time
import requests
import hmac
import hashlib
import json
import base64
from urllib.parse import urlencode

# ==========================================
# --- 公共 URL 常量（无敏感信息） ---
# ==========================================

BG_BASE_URL = 'https://api.bitget.com'
MEXC_BASE_URL = 'https://api.mexc.com/api/v3/account'
MEXC_PRICE_URL = 'https://api.mexc.com/api/v3/ticker/price'
GATE_HOST = "https://api.gateio.ws"
GATE_PREFIX = "/api/v4"
ASTER_BASE_URL = "https://sapi.asterdex.com"
BINANCE_SPOT_BASE_URL = "https://api.binance.com"


# ==========================================
# --- 价格查询辅助函数 (无鉴权) ---
# ==========================================

def binance_get_price(symbol: str):
    """获取币安现货最新USDT价格 (无需签名)"""
    try:
        url = f"{BINANCE_SPOT_BASE_URL}/api/v3/ticker/price"
        r = requests.get(url, params={"symbol": symbol}, timeout=3)
        if r.status_code == 200:
            return float(r.json()["price"])
    except Exception:
        pass
    return None

def mexc_get_latest_price(symbol: str):
    """获取MEXC现货最新USDT价格 (无需签名，用于备选)"""
    try:
        r = requests.get(MEXC_PRICE_URL, params={'symbol': symbol}, timeout=3)
        if r.status_code == 200:
            data = r.json()
            if 'price' in data:
                return float(data['price'])
    except Exception:
        pass
    return None


# ==========================================
# --- Bitget Logic ---
# ==========================================

def bg_get_timestamp():
    return str(int(time.time() * 1000))

def bg_generate_signature(api_secret, timestamp, method, request_path, query_string='', body=''):
    """生成 Bitget 请求签名，api_secret 由调用方传入"""
    message = f"{timestamp}{method.upper()}{request_path}"
    if query_string:
        message += f"?{query_string}"
    message += body
    signature = hmac.new(api_secret.encode(), message.encode(), hashlib.sha256).digest()
    return base64.b64encode(signature).decode()

def bg_get_spot_assets(api_key, api_secret, passphrase):
    """获取 Bitget 现货资产列表"""
    endpoint = '/api/v2/spot/account/assets'
    timestamp = bg_get_timestamp()
    method = 'GET'
    query_string = ''
    body = ''
    signature = bg_generate_signature(api_secret, timestamp, method, endpoint, query_string, body)

    headers = {
        'ACCESS-KEY': api_key,
        'ACCESS-SIGN': signature,
        'ACCESS-TIMESTAMP': timestamp,
        'ACCESS-PASSPHRASE': passphrase,
        'Content-Type': 'application/json'
    }

    try:
        r = requests.get(BG_BASE_URL + endpoint, headers=headers)
        r.raise_for_status()
        data = r.json()
        if data.get('code') == '00000':
            return data['data']
        else:
            print("Bitget API Error:", data.get('msg'))
            return []
    except Exception as e:
        print("Bitget Request Error:", e)
        return []

def bg_calculate_total_assets(api_key, api_secret, passphrase):
    """计算 Bitget USDT 总资产"""
    assets = bg_get_spot_assets(api_key, api_secret, passphrase)
    total = 0

    for asset in assets:
        coin = asset['coin'].upper()
        # 只统计 USDT，忽略其他币种
        if coin != "USDT":
            continue

        amount = (
            float(asset.get('available', 0)) +
            float(asset.get('frozen', 0)) +
            float(asset.get('locked', 0)) +
            float(asset.get('limitAvailable', 0))
        )
        total += amount

    return total


# ==========================================
# --- MEXC Logic ---
# ==========================================

def mexc_generate_signature(params, secret_key):
    query_string = urlencode(params)
    return hmac.new(secret_key.encode(), query_string.encode(), hashlib.sha256).hexdigest()

def mexc_get_account_info(api_key, api_secret):
    """获取 MEXC 账户信息"""
    timestamp = str(int(time.time() * 1000))
    params = {
        'apiKey': api_key,
        'timestamp': timestamp,
    }
    params['signature'] = mexc_generate_signature(params, api_secret)
    headers = {'X-MEXC-APIKEY': api_key, 'Content-Type': 'application/json'}

    try:
        r = requests.get(MEXC_BASE_URL, params=params, headers=headers)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print("MEXC 获取账户失败:", e)
        return None

def mexc_calculate_total_assets(api_key, api_secret):
    """计算 MEXC USDT 总资产"""
    account_info = mexc_get_account_info(api_key, api_secret)
    if not account_info:
        return 0

    total = 0
    for balance in account_info.get('balances', []):
        asset = balance['asset']
        free = float(balance['free'])

        if free <= 0:
            continue

        # 只统计 USDT
        if asset == "USDT":
            total += free

    return total


# ==========================================
# --- Gate.io Logic ---
# ==========================================

def gate_gen_sign(api_key, api_secret, method, url, query_string="", payload_string=""):
    """生成 Gate.io 请求签名，密钥由调用方传入"""
    t = str(int(time.time()))
    payload_hash = hashlib.sha512((payload_string or "").encode('utf-8')).hexdigest()
    sign_str = f"{method.upper()}\n{url}\n{query_string}\n{payload_hash}\n{t}"
    sign = hmac.new(api_secret.encode('utf-8'), sign_str.encode('utf-8'), hashlib.sha512).hexdigest()
    return {"KEY": api_key, "Timestamp": t, "SIGN": sign}

def gate_get_spot_assets(api_key, api_secret):
    """获取 Gate.io 现货资产列表"""
    url = "/spot/accounts"
    headers = {"Accept": "application/json", "Content-Type": "application/json"}
    headers.update(gate_gen_sign(api_key, api_secret, "GET", GATE_PREFIX + url))
    try:
        r = requests.get(GATE_HOST + GATE_PREFIX + url, headers=headers)
        r.raise_for_status()
        return r.json()
    except Exception as e:
        print("Gate 获取现货账户失败:", e)
        return []

def gate_calculate_total_assets(api_key, api_secret):
    """计算 Gate.io USDT 总资产"""
    assets = gate_get_spot_assets(api_key, api_secret)
    total = 0

    for asset in assets:
        currency = asset['currency'].upper()
        available = float(asset.get('available', 0))
        locked = float(asset.get('locked', 0))
        amount = available + locked

        # 只统计 USDT
        if currency == "USDT":
            total += amount

    return total


# ==========================================
# --- Aster Logic ---
# ==========================================

def aster_get_timestamp():
    return int(time.time() * 1000)

def aster_sign(api_secret, params: dict):
    """生成 Aster 请求签名，api_secret 由调用方传入"""
    query_string = urlencode(params)
    signature = hmac.new(
        api_secret.encode("utf-8"),
        query_string.encode("utf-8"),
        hashlib.sha256
    ).hexdigest()
    return signature, query_string

def aster_get_spot_assets(api_key, api_secret):
    """获取 Aster 现货资产列表"""
    endpoint = "/api/v1/account"
    url = ASTER_BASE_URL + endpoint
    params = {
        "timestamp": aster_get_timestamp(),
        "recvWindow": 5000
    }
    signature, query_string = aster_sign(api_secret, params)
    full_url = f"{url}?{query_string}&signature={signature}"
    headers = {"X-MBX-APIKEY": api_key}

    try:
        r = requests.get(full_url, headers=headers)
        r.raise_for_status()
        data = r.json()
        return data.get("balances", [])
    except Exception as e:
        print("ASTER 获取账户失败:", e)
        return []

def aster_calculate_total_assets(api_key, api_secret):
    """计算 Aster USDT 总资产"""
    assets = aster_get_spot_assets(api_key, api_secret)
    total = 0

    for asset in assets:
        coin = asset['asset'].upper()
        free = float(asset.get('free', 0))
        locked = float(asset.get('locked', 0))
        amount = free + locked

        if amount <= 0:
            continue

        # 只统计 USDT
        if coin == "USDT":
            total += amount

    return total


# ==========================================
# --- Binance Spot Logic ---
# ==========================================

def binance_get_spot_account_info(api_key, api_secret):
    """获取币安现货账户信息并返回 balances 列表"""
    timestamp = int(time.time() * 1000)
    params = {"timestamp": timestamp, "recvWindow": 5000, "omitZeroBalances": "true"}
    query_string = urlencode(params)
    signature = hmac.new(api_secret.encode(), query_string.encode(), hashlib.sha256).hexdigest()
    url = f"{BINANCE_SPOT_BASE_URL}/api/v3/account?{query_string}&signature={signature}"
    headers = {"X-MBX-APIKEY": api_key}
    try:
        r = requests.get(url, headers=headers, timeout=10)
        r.raise_for_status()
        return r.json().get("balances", [])
    except Exception as e:
        print("币安现货账户获取失败:", e)
        return []

def binance_calculate_total_assets(api_key, api_secret):
    """计算币安现货稳定币总资产"""
    balances = binance_get_spot_account_info(api_key, api_secret)
    total = 0
    for b in balances:
        asset = b['asset'].upper()
        free = float(b.get("free", 0))
        locked = float(b.get("locked", 0))
        amount = free + locked
        if amount <= 0:
            continue
        if asset in ["USDT", "USDC", "BUSD"]:
            total += amount
    return total

def get_binance_spot_usdt_symbols():
    """
    获取币安所有状态为 TRADING 且为 USDT 本位的现货交易对。
    返回一个 Set 集合，方便 O(1) 快速查找。
    """
    url = 'https://api.binance.com/api/v3/exchangeInfo'
    try:
        r = requests.get(url, timeout=5)
        r.raise_for_status()
        data = r.json()

        symbols = set()
        for s in data.get('symbols', []):
            if s['quoteAsset'] == 'USDT' and s['status'] == 'TRADING':
                symbols.add(s['symbol'])
        return symbols
    except Exception as e:
        print(f"获取现货交易对列表失败: {e}")
        return set()


# ==========================================
# --- 通用价值计算函数 ---
# ==========================================

def get_value(asset_name, amount):
    """
    输入币种名称和数量，返回 USDT 价值。
    逻辑：
    1. 自动拼接 USDT 后缀 (如 GPS -> GPSUSDT)。
    2. 优先尝试币安现货价格 (Binance Spot)。
    3. 如果失败，尝试 MEXC 现货价格 (MEXC 对小币种支持较好)。
    4. 计算 价格 * 数量。
    """
    try:
        amount_val = float(amount)
        if amount_val <= 0:
            return 0.0

        # 构造 Symbol
        symbol = str(asset_name).upper().strip()
        if not symbol.endswith("USDT") and not symbol.endswith("USDC"):
            symbol += "USDT"

        # 尝试获取价格
        price = binance_get_price(symbol)

        # 如果币安没有，尝试 MEXC
        if price is None:
            price = mexc_get_latest_price(symbol)

        # 计算价值
        if price is not None:
            return price * amount_val

        return 0.0

    except Exception as e:
        print(f"计算价值失败 {asset_name}: {e}")
        return 0.0
