import time
import requests
import json
import datetime
import os

class AlertManager:
    def __init__(self, symbol_denylist=None, bark_keys=None):
        self.symbol_denylist = symbol_denylist

        # Bark 推送密钥从外部配置传入，不硬编码
        self.BARK_KEYS = bark_keys or {}
        
        # --- 阈值配置 ---
        self.FUNDING_THRESHOLD = -0.0015        # 资金费率阈值
        self.STAKING_PREMIUM_THRESHOLD = -0.02 # 质押溢价指数阈值 (-1.5%)
        
        # 溢价阈值 (用于触发逻辑起点)
        self.PREMIUM_THRESHOLD_LEVEL_1 = 0.03 # 3%
        self.PREMIUM_THRESHOLD_LEVEL_2 = 0.05 # 5%
        
        # --- 正溢价新规则 ---
        self.POS_COOLDOWN_SECONDS = 6 * 60 * 60       # 正溢价回落冷却期: 6小时
        self.POS_FIRST_TRIGGER_WINDOW = 24 * 60 * 60  # 首次触发统计窗口: 24小时
        self.POS_MAX_FIRST_TRIGGERS = 3               # 24小时内最多首次触发次数
        
        # --- 文件路径配置 ---
        self.LOG_FILE = "alert_log.txt"
        self.STATE_FILE = "alert_state.json"        # 持久化状态文件
        self.RETRY_QUEUE_FILE = "alert_retry.json"  # 重试队列文件

        # --- 状态存储 (初始化时从文件加载) ---
        self.funding_history = {}
        self.staking_premium_history = {}  # 质押溢价报警历史 (独立计数)
        self.premium_state = {}
        self.retry_queue = []
        
        # 用于记录溢价开始时间的临时字典 (不需要持久化)
        self.pending_confirmations = {} 

        self._load_state()       # 加载报警状态
        self._load_retry_queue() # 加载未发送成功的报警

        # 配置：确认窗口期
        # 🔥【新逻辑】5s 内连续 3 次采样均超标才报警
        self.CONFIRM_DURATION = 5      # 窗口期 5 秒
        self.CONFIRM_MIN_CHECKS = 3    # 至少 3 次连续采样

    # ==========================
    # 持久化与文件操作
    # ==========================
    def _load_state(self):
        """从 JSON 加载运行状态"""
        if os.path.exists(self.STATE_FILE):
            try:
                with open(self.STATE_FILE, 'r', encoding='utf-8') as f:
                    data = json.load(f)
                    self.funding_history = data.get('funding_history', {})
                    self.staking_premium_history = data.get('staking_premium_history', {})
                    self.premium_state = data.get('premium_state', {})
                print("✅ 状态已恢复")
            except Exception as e:
                print(f"⚠️ 状态文件加载失败，使用空状态: {e}")

    def _save_state(self):
        """保存运行状态到 JSON"""
        data = {
            'funding_history': self.funding_history,
            'staking_premium_history': self.staking_premium_history,
            'premium_state': self.premium_state
        }
        try:
            with open(self.STATE_FILE, 'w', encoding='utf-8') as f:
                json.dump(data, f, indent=2)
        except Exception as e:
            print(f"⚠️ 状态保存失败: {e}")

    def _load_retry_queue(self):
        """加载重试队列"""
        if os.path.exists(self.RETRY_QUEUE_FILE):
            try:
                with open(self.RETRY_QUEUE_FILE, 'r', encoding='utf-8') as f:
                    self.retry_queue = json.load(f)
                if self.retry_queue:
                    print(f"🔄 加载了 {len(self.retry_queue)} 条待重试的报警")
            except Exception as e:
                print(f"⚠️ 重试队列加载失败: {e}")
                self.retry_queue = []

    def _save_retry_queue(self):
        """保存重试队列"""
        try:
            with open(self.RETRY_QUEUE_FILE, 'w', encoding='utf-8') as f:
                json.dump(self.retry_queue, f, indent=2)
        except Exception as e:
            print(f"⚠️ 重试队列保存失败: {e}")

    def _save_log(self, symbol, alert_type, message):
        """保存报警日志到文件"""
        now_str = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        log_line = f"[{now_str}] [{symbol}] [{alert_type}] {message}\n"
        
        try:
            with open(self.LOG_FILE, "a", encoding="utf-8") as f:
                f.write(log_line)
            print(f"📝 日志已保存: {log_line.strip()}")
        except Exception as e:
            print(f"⚠️ 日志保存失败: {e}")

    # ==========================
    # 发送与重试逻辑
    # ==========================
    def _send_bark_payload(self, target_key_name, payload, is_retry=False):
        """
        发送 HTTP 请求，包含重试逻辑
        """
        key = self.BARK_KEYS.get(target_key_name)
        if not key:
            print(f"⚠️ [Alert] 未找到接收人 Key: {target_key_name}")
            return False

        url = "https://api.day.app/push"
        headers = {"Content-Type": "application/json; charset=utf-8"}
        payload["device_key"] = key
        
        # 立即重试逻辑 (内存中快速重试)
        max_retries = 3
        for i in range(max_retries):
            try:
                resp = requests.post(url, headers=headers, data=json.dumps(payload), timeout=5.0)
                if resp.status_code == 200:
                    return True # 发送成功
                else:
                    print(f"⚠️ Bark 返回错误代码: {resp.status_code} (尝试 {i+1}/{max_retries})")
            except Exception as e:
                print(f"⚠️ 网络请求失败: {e} (尝试 {i+1}/{max_retries})")
            
            time.sleep(2) # 失败等待2秒

        # 如果3次都失败，且不是已经在重试队列里的任务，则加入持久化队列
        if not is_retry:
            print(f"❌ 发送给 {target_key_name} 彻底失败，加入重试队列。")
            self.retry_queue.append({
                "target": target_key_name,
                "payload": payload,
                "timestamp": time.time()
            })
            self._save_retry_queue()
        
        return False

    def process_retry_queue(self):
        """处理积压的失败报警"""
        if not self.retry_queue:
            return

        print(f"🔄 开始处理重试队列，共 {len(self.retry_queue)} 条...")
        
        remaining_queue = []
        for item in self.retry_queue:
            # 尝试重新发送
            success = self._send_bark_payload(item["target"], item["payload"], is_retry=True)
            if not success:
                # 依然失败，保留在队列中
                # 检查时间戳，如果超过24小时就丢弃
                if time.time() - item.get("timestamp", 0) < 86400: 
                    remaining_queue.append(item)
            else:
                print("✅ 积压报警重发成功")
        
        # 如果队列有变化，更新文件
        if len(remaining_queue) != len(self.retry_queue):
            self.retry_queue = remaining_queue
            self._save_retry_queue()

    # ==========================
    # 场景 A: 资金费率报警
    # 要求: 同一个标的，两天(48h)最多报警3次
    # ==========================
    def check_funding_alert(self, positions):
        current_ts = time.time()
        WINDOW_SIZE = 172800 
        MAX_ALERTS = 3
        state_changed = False # 标记状态是否改变

        for p in positions:
            symbol = p.get("合约")
            if not symbol: continue
            
            rate = p.get("资金费率", 0)
            
            if rate > self.FUNDING_THRESHOLD:
                continue

            history = self.funding_history.get(symbol, [])
            valid_history = [t for t in history if (current_ts - t) < WINDOW_SIZE]
            
            # 如果清理了过期数据，标记状态改变
            if len(valid_history) != len(history):
                state_changed = True

            if len(valid_history) >= MAX_ALERTS:
                self.funding_history[symbol] = valid_history # 更新清理后的列表
                continue
            
            # --- 执行报警 ---
            rate_str = f"{rate * 100:.4f}%"
            print(f"🔔 [Funding] 触发: {symbol} (Rate: {rate_str}) - 48h内第 {len(valid_history)+1} 次")
            
            self._save_log(symbol, "Funding", f"费率异常 {rate_str}，触发报警")

            valid_history.append(current_ts)
            self.funding_history[symbol] = valid_history
            state_changed = True

            payload = {
                "group": "RateAlert",
                "icon": "https://cdn-icons-png.flaticon.com/512/564/564619.png",
                "title": "⚠️ 费率预警",
                "body": f"【{symbol}】费率: {rate_str} (48h内第{len(valid_history)}次提醒)",
                "level": "critical",
                "volume": 10,
                "call": 1,
                "sound": "calypso"
            }
            self._send_bark_payload("funding_admin", payload)

        # 批量保存状态
        if state_changed:
            self._save_state()

    # ==========================
    # 场景 A2: 质押代币溢价指数报警
    # 条件: 溢价指数 < -1.5%
    # 频率: 同一标的 48h 内最多 3 次 (独立于资金费率计数)
    # ==========================
    def check_staking_premium_alert(self, positions):
        current_ts = time.time()
        WINDOW_SIZE = 172800  # 48h
        MAX_ALERTS = 3
        state_changed = False

        for p in positions:
            symbol = p.get("合约")
            if not symbol:
                continue

            premium = p.get("溢价指数")
            if premium is None:
                continue

            if premium > self.STAKING_PREMIUM_THRESHOLD:
                continue

            # 48h 窗口内频率限制
            history = self.staking_premium_history.get(symbol, [])
            valid_history = [t for t in history if (current_ts - t) < WINDOW_SIZE]

            if len(valid_history) != len(history):
                state_changed = True

            if len(valid_history) >= MAX_ALERTS:
                self.staking_premium_history[symbol] = valid_history
                continue

            # --- 执行报警 ---
            premium_str = f"{premium * 100:.4f}%"
            print(f"🔔 [StakingPremium] 触发: {symbol} (溢价: {premium_str}) - 48h内第 {len(valid_history)+1} 次")

            self._save_log(symbol, "StakingPremium", f"质押溢价 {premium_str}，触发报警")

            valid_history.append(current_ts)
            self.staking_premium_history[symbol] = valid_history
            state_changed = True

            payload = {
                "group": "StakingPremiumAlert",
                "icon": "https://cdn-icons-png.flaticon.com/512/564/564619.png",
                "title": "📉 质押溢价预警",
                "body": f"【{symbol}】溢价指数: {premium_str} (48h内第{len(valid_history)}次提醒)",
                "level": "critical",
                "volume": 10,
                "call": 1,
                "sound": "calypso"
            }
            self._send_bark_payload("funding_admin", payload)
            self._send_bark_payload("premium_trader", payload)
            self._send_bark_payload("premium_trader_X", payload)

        if state_changed:
            self._save_state()

    # ==========================
    # 场景 B: 溢价指数报警 (修改版)
    # 针对负溢价：1周内只触发1次，防止反复横跳
    # 针对正溢价：6小时冷却期 + 24小时内最多3次首次触发
    # ==========================
    def check_premium_alert(self, diff_monitor_data):
        current_ts = time.time()
        state_changed = False
        
        # 定义常量：一周的秒数
        ONE_WEEK_SECONDS = 7 * 24 * 60 * 60  # 604800秒

        for symbol, data in diff_monitor_data.items():
            if 'Premium Index' not in data or 'ADL Risk Rating' not in data:
                continue
            if 'Index Price' not in data or 'Contract Price' not in data:
                continue

            premium_idx = data['Premium Index']
            abs_idx = abs(premium_idx)
            
            # 获取当前保存的状态（深拷贝避免意外修改）
            state = self.premium_state.get(symbol)
            if state:
                state = dict(state)  # 浅拷贝
                if 'first_trigger_times' in state:
                    state['first_trigger_times'] = list(state['first_trigger_times'])
            
            # --- 【逻辑块 1】: 正常范围处理 (Abs <= 3%) ---
            if abs_idx <= self.PREMIUM_THRESHOLD_LEVEL_1:
                # 清除"确认中"的计时器
                if symbol in self.pending_confirmations:
                    del self.pending_confirmations[symbol]

                # --- 核心修改：区分正负溢价的重置逻辑 ---
                if state:
                    # 如果之前是【负溢价】报警 (direction == 'neg')
                    if state.get('direction') == 'neg':
                        # 只有超过 1 周才清除状态，否则保持锁定（防止反复横跳触发）
                        if current_ts - state.get('last_ts', 0) > ONE_WEEK_SECONDS:
                            del self.premium_state[symbol]
                            state_changed = True
                            print(f"♻️ [Premium] {symbol} 负溢价锁定已过1周，状态重置")
                        # 否则：什么都不做，保留状态以阻止新报警
                    
                    # 如果之前是【正溢价】报警 (direction == 'pos' 或无 direction)
                    else:
                        # --- 【新逻辑】: 正溢价6小时冷却期 ---
                        # 记录回落开始时间（如果还没记录）
                        if 'cooldown_start' not in state:
                            state['cooldown_start'] = current_ts
                            self.premium_state[symbol] = state
                            state_changed = True
                        else:
                            # 检查是否已过冷却期
                            if current_ts - state['cooldown_start'] >= self.POS_COOLDOWN_SECONDS:
                                # 冷却期结束，可以重置计数器（但保留first_trigger_times）
                                old_first_triggers = state.get('first_trigger_times', [])
                                # 清理过期的首次触发记录
                                valid_first_triggers = [
                                    t for t in old_first_triggers 
                                    if current_ts - t < self.POS_FIRST_TRIGGER_WINDOW
                                ]
                                del self.premium_state[symbol]
                                state_changed = True
                                print(f"♻️ [Premium] {symbol} 正溢价冷却期结束(6h)，状态重置")
                                # 如果还有有效的首次触发记录，需要保留用于24h限制
                                if valid_first_triggers:
                                    self.premium_state[symbol] = {
                                        'count': 0,
                                        'last_ts': 0,
                                        'first_trigger_times': valid_first_triggers,
                                        'direction': 'pos'
                                    }
                            # 否则：冷却期内，保持状态不变
                
                continue

            # --- 【逻辑块 2】: 异常范围处理 (Abs > 3%) ---
            
            # 🔥【新逻辑】连续确认计数
            if symbol not in self.pending_confirmations:
                # 首次检测到超标，初始化
                self.pending_confirmations[symbol] = {
                    'start_ts': current_ts,
                    'consecutive': 1
                }
                continue  # 等待下次采样
            else:
                pending = self.pending_confirmations[symbol]
                pending['consecutive'] += 1
                
                # 检查是否满足触发条件：连续 >= 3 次 且 时间 >= 5s
                elapsed = current_ts - pending['start_ts']
                if pending['consecutive'] < self.CONFIRM_MIN_CHECKS or elapsed < self.CONFIRM_DURATION:
                    # 还未达到触发条件，继续等待
                    continue 

            # --- 确定当前方向 ---
            is_negative = premium_idx < 0
            current_direction = 'neg' if is_negative else 'pos'

            # --- 【核心修改】: 报警触发前的拦截逻辑 ---
            if state:
                last_direction = state.get('direction', 'pos') # 兼容旧数据，默认pos
                
                # 情况 A: 之前是负溢价，现在还是负溢价
                if current_direction == 'neg' and last_direction == 'neg':
                    # 强校验：如果距离上次报警不足 1 周，直接跳过（不管价格跌到多少）
                    if current_ts - state.get('last_ts', 0) < ONE_WEEK_SECONDS:
                        continue
                
                # 情况 B: 方向发生反转 (例如从负变正，或从正变负)
                if current_direction != last_direction:
                    # 如果方向变了，重置计数器和状态，视为新的一轮
                    # 但保留正溢价的first_trigger_times
                    old_first_triggers = state.get('first_trigger_times', [])
                    state = {'count': 0, 'last_ts': 0, 'first_trigger_times': old_first_triggers, 'direction': current_direction}
                
                # --- 【新逻辑】: 正溢价回到>3%时，清除cooldown_start ---
                if current_direction == 'pos' and 'cooldown_start' in state:
                    del state['cooldown_start']

            # --- 阈值等级判断 ---
            if abs_idx > self.PREMIUM_THRESHOLD_LEVEL_2: # > 5%
                interval = 60
                level_tag = f"CRITICAL {('< -5%' if is_negative else '> 5%')}"
            else: # > 3%
                interval = 180
                level_tag = f"HIGH {('< -3%' if is_negative else '> 3%')}"
            
            # 初始化状态 (如果是第一次)
            if not state:
                state = {'count': 0, 'last_ts': 0, 'direction': current_direction, 'first_trigger_times': []}

            count = state.get('count', 0)
            last_ts = state.get('last_ts', 0)

            # --- 【核心修改】: 针对负溢价的次数限制 ---
            if is_negative:
                # 负溢价：只要报过 1 次 (count >= 1)，且还在1周内（上面逻辑已拦截），就不再报
                # 这里为了保险再次检查 count
                if count >= 1:
                    continue
            else:
                # --- 【新逻辑】: 正溢价的限制检查 ---
                MAX_COUNTS = 3
                
                # 检查当前轮次是否已达上限
                if count >= MAX_COUNTS:
                    continue
                
                # 检查时间间隔（2/3, 3/3 需要间隔）
                if count > 0 and current_ts - last_ts < interval:
                    continue
                
                # --- 【新逻辑】: 24小时内首次触发(1/3)限制 ---
                if count == 0:  # 这是一次首次触发 (1/3)
                    first_trigger_times = state.get('first_trigger_times', [])
                    # 清理过期的记录
                    valid_first_triggers = [
                        t for t in first_trigger_times 
                        if current_ts - t < self.POS_FIRST_TRIGGER_WINDOW
                    ]
                    
                    # 检查是否已达24小时内首次触发上限
                    if len(valid_first_triggers) >= self.POS_MAX_FIRST_TRIGGERS:
                        print(f"⏳ [Premium] {symbol} 24小时内已触发{len(valid_first_triggers)}次首次报警，跳过")
                        continue
                    
                    # 更新首次触发时间列表
                    state['first_trigger_times'] = valid_first_triggers

            # --- 3. 执行报警 ---
            premium_str = f"{premium_idx * 100:.2f}%"
            
            # 显示当前是第几次 (负溢价永远显示 1/1)
            display_count = f"{count + 1}/{'1(Week)' if is_negative else '3'}"
            
            print(f"🔔 [Premium] 触发: {symbol} ({level_tag}) - 溢价: {premium_str} - 第 {display_count} 次")
            self._save_log(symbol, "Premium", f"溢价 {premium_str} ({level_tag})，第 {display_count} 次")

            # 更新状态
            state['count'] = count + 1
            state['last_ts'] = current_ts
            state['direction'] = current_direction # 重要：记录方向
            
            # --- 【新逻辑】: 记录首次触发时间 ---
            if not is_negative and count == 0:  # 正溢价的首次触发
                if 'first_trigger_times' not in state:
                    state['first_trigger_times'] = []
                state['first_trigger_times'].append(current_ts)
            
            # 清除cooldown_start（因为现在>3%了）
            if 'cooldown_start' in state:
                del state['cooldown_start']
            
            self.premium_state[symbol] = state
            state_changed = True

            # --- 构造报警内容 ---
            title_prefix = "📉 负溢价" if is_negative else "📈 正溢价"
            payload = {
                "title": f"{title_prefix}报警 ({display_count})",
                "body": f"【{symbol}】溢价: {premium_str} [{level_tag}]",
                "group": "PremiumAlert",
                "level": "critical",
                "volume": 10,
                "call": 1,
                "sound": "glass"
            }
            
            # 发送逻辑
            if is_negative:
                # === 负溢价 (< -3%) 接收人列表 ===
                self._send_bark_payload("premium_trader", payload) 
                self._send_bark_payload("premium_trader_X", payload)

                print(1)
            else:
                # === 正溢价 (> 3%) 接收人列表 ===
                self._send_bark_payload("premium_trader", payload)
                self._send_bark_payload("premium_trader_X", payload)
                self._send_bark_payload("premium_trader_D", payload)


        if state_changed:
            self._save_state()

    # 兼容旧接口
    def check_and_alert(self, positions):
        # 每次运行主循环前，先尝试处理积压的重试队列
        self.process_retry_queue()

        self.check_funding_alert(positions)
        self.check_staking_premium_alert(positions)