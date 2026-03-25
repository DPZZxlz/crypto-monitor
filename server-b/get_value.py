import time
import requests
import json
import random
import yaml
from concurrent.futures import ThreadPoolExecutor, as_completed


def load_config(path="config.yaml"):
    with open(path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


# --- 配置区域 ---
CONFIG = load_config()
SERVER_A_URL = CONFIG["server_a"]["url"]
REMOTE_TOKEN = CONFIG["server_a"]["token"]

BINANCE_FAPI_URL = "https://fapi.binance.com"
INTERVAL = 300 
MAX_WORKERS = 5  # 🔥 降低并发数，防止被 Ban

def get_usdt_symbols():
    """获取所有正在交易的 USDT 本位合约"""
    try:
        url = f"{BINANCE_FAPI_URL}/fapi/v1/exchangeInfo"
        res = requests.get(url, timeout=10)
        if res.status_code != 200:
            return []
        
        data = res.json()
        symbols = []
        for s in data.get("symbols", []):
            if s.get("contractType") == "PERPETUAL" and \
               s.get("quoteAsset") == "USDT" and \
               s.get("status") == "TRADING":
                symbols.append(s["symbol"])
        return symbols
    except Exception as e:
        print(f"Error getting symbols: {e}")
        return []

def get_insurance_fund_map():
    """
    获取保险基金映射表
    """
    mapping = {}
    try:
        url = f"{BINANCE_FAPI_URL}/fapi/v1/insuranceBalance"
        res = requests.get(url, timeout=10)
        
        if res.status_code == 200:
            data = res.json()
            if not isinstance(data, list):
                data = [data]
            
            for pool in data:
                usdt_balance = 0
                assets = pool.get("assets", [])
                for asset in assets:
                    if asset.get("asset") == "USDT":
                        usdt_balance = float(asset.get("marginBalance", 0))
                        break
                
                if usdt_balance > 0:
                    symbols_in_pool = pool.get("symbols", [])
                    for sym in symbols_in_pool:
                        mapping[sym] = usdt_balance
                        
    except Exception as e:
        print(f"Error getting insurance fund map: {e}")
    
    return mapping

def fetch_single_oi(symbol):
    try:
        # 🔥 加入微小随机延时，降低并发被 Ban 的风险
        time.sleep(random.uniform(0.1, 0.3))
        
        url = f"{BINANCE_FAPI_URL}/futures/data/openInterestHist"
        params = {"symbol": symbol, "period": "5m", "limit": 1}
        
        # 增加超时时间到 10s
        res = requests.get(url, params=params, timeout=10)
        
        if res.status_code == 200:
            data = res.json()
            if data and len(data) > 0:
                latest = data[-1]
                val = float(latest.get("sumOpenInterestValue", 0))
                return symbol, val
        else:
            # 打印错误状态码，方便排查是否被 Ban (429)
            if res.status_code == 429:
                print(f"⚠️ Rate Limit Exceeded (429) for {symbol}")
            elif res.status_code >= 500:
                print(f"⚠️ Server Error ({res.status_code}) for {symbol}")
                
    except Exception:
        pass
    return symbol, 0

def push_to_server_a(data_map):
    if not data_map:
        print("⚠️ No valid data to push, skipping.")
        return

    headers = {
        "Content-Type": "application/json",
        "X-Access-Token": REMOTE_TOKEN
    }
    payload = {"data": data_map}
    
    try:
        print(f"Pushing {len(data_map)} records to Server A...")
        res = requests.post(SERVER_A_URL, json=payload, headers=headers, timeout=10)
        if res.status_code == 200:
            print("✅ Success: Data pushed.")
        else:
            print(f"❌ Failed: {res.status_code} {res.text}")
    except Exception as e:
        print(f"❌ Push Error: {e}")

def task_run():
    print(f"\n[{time.strftime('%H:%M:%S')}] Starting task...")
    
    symbols = get_usdt_symbols()
    if not symbols:
        print("❌ No symbols found (API Error?). Skipping task.")
        return

    risk_map = get_insurance_fund_map()
    print(f"Insurance Fund Map built: covered {len(risk_map)} symbols")
    
    oi_results = {}
    print("Fetching OI data...")
    
    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        future_to_symbol = {executor.submit(fetch_single_oi, s): s for s in symbols}
        
        count = 0
        for future in as_completed(future_to_symbol):
            symbol, val = future.result()
            # 只有获取到的值大于0才存入，失败返回0不存入
            if val > 0:
                oi_results[symbol] = val
            count += 1
            if count % 50 == 0:
                print(f"Progress: {count}/{len(symbols)}")
                
    # --- 🔥 关键修改：过滤无效数据 ---
    final_payload = {}
    for s in symbols:
        item_updates = {}
        
        # 1. 处理风险金：只有值大于 0 才发送
        risk_val = risk_map.get(s, 0)
        if risk_val > 0:
            item_updates["risk"] = risk_val
            
        # 2. 处理合约价值：只有值存在且大于 0 才发送
        if s in oi_results and oi_results[s] > 0:
            item_updates["oi"] = oi_results[s]
            
        # 只有当该币种至少有一个有效数据时，才加入 payload
        if item_updates:
            final_payload[s] = item_updates
            
    push_to_server_a(final_payload)

if __name__ == "__main__":
    print("Service Started.")
    task_run()
    while True:
        time.sleep(INTERVAL)
        try:
            task_run()
        except Exception as e:
            print(f"Loop Error: {e}")