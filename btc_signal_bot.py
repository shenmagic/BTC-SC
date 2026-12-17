#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""
BTC 短线信号推送服务（独立部署版）

与 WorkBuddy 工作台「BTC 短线交易机器人 · 信号+模拟盘完整版」策略完全一致：
  15m RSI(14) <=25 做多 / >=75 做空；止损 2.5×ATR，止盈1 1.5×ATR，止盈2 2.5×ATR；
  平仓后冷却 30 分钟；反向信号(置信度>=62)平仓；开仓 confidence>=55；补仓每笔最多 1 次。

不依赖 numpy/pandas，只用 Python 标准库。数据源 Binance 官方公开行情（只读）。

用法：
  # 1) 首次：复制配置模板并填入你的机器人 webhook 地址
  cp config.example.json config.json

  # 2) 单次扫描（配合服务器 cron 每 15 分钟跑一次）
  python3 btc_signal_bot.py --once

  # 3) 常驻模式（每 30 秒轮询，发现新的一根已收盘 15m K 线才推进，及时推送）
  python3 btc_signal_bot.py --loop

  # 4) 离线回放历史数据，验证逻辑（不推送、不写实盘状态）
  python3 btc_signal_bot.py --replay ../backtest/btc_15m.csv

  # 5) 只看当前信号，不推进持仓
  python3 btc_signal_bot.py --status

推送渠道：企业微信 / 飞书 / 钉钉 群机器人，按 webhook URL 域名自动识别。
webhook 留空则只打印日志，不发送——方便先空跑验证。
"""
import os
import sys
import json
import time
import math
import urllib.request
import urllib.error
from datetime import datetime, timezone

BASE = os.path.dirname(os.path.abspath(__file__))
CONFIG_PATH = os.path.join(BASE, "config.json")
STATE_PATH = os.path.join(BASE, "state.json")
DEFAULT_API = "https://data-api.binance.vision/api/v3"
API = DEFAULT_API  # 可在 config.json 用 api_base 覆盖（国内服务器走中转时填这里）


def set_api_base(base):
    global API
    API = str(base).rstrip("/") if base else DEFAULT_API


# ---- 策略参数（与线上后端 v5 一致）----
RSI_LOW, RSI_HIGH = 25, 75
SL_ATR, TP_ATR, TP2_ATR = 2.5, 1.5, 2.5
COOLDOWN_MS = 30 * 60 * 1000
MAX_ADDON = 1
ENTRY_CONF = 55
REVERSE_CONF = 62
BAR_MS = 15 * 60 * 1000


# ---------------- 指标 ----------------
def rsi_wilder(closes, period=14):
    out = [None] * len(closes)
    if len(closes) <= period:
        return out
    gain = loss = 0.0
    for i in range(1, period + 1):
        d = closes[i] - closes[i - 1]
        if d > 0:
            gain += d
        else:
            loss -= d
    ag, al = gain / period, loss / period
    out[period] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    for i in range(period + 1, len(closes)):
        d = closes[i] - closes[i - 1]
        g = d if d > 0 else 0.0
        l = -d if d < 0 else 0.0
        ag = (ag * (period - 1) + g) / period
        al = (al * (period - 1) + l) / period
        out[i] = 100.0 if al == 0 else 100 - 100 / (1 + ag / al)
    return out


def atr_wilder(highs, lows, closes, period=14):
    if len(closes) < period + 1:
        return None
    tr = []
    for i in range(1, len(closes)):
        tr.append(max(highs[i] - lows[i],
                      abs(highs[i] - closes[i - 1]),
                      abs(lows[i] - closes[i - 1])))
    a = sum(tr[:period]) / period
    for i in range(period, len(tr)):
        a = (a * (period - 1) + tr[i]) / period
    return a


# ---------------- 行情 ----------------
def http_get(url, retries=3, timeout=15):
    last = None
    for n in range(retries):
        try:
            req = urllib.request.Request(url, headers={
                "accept": "application/json",
                "user-agent": "btc-signal-bot/1.0",
            })
            with urllib.request.urlopen(req, timeout=timeout) as r:
                return json.loads(r.read().decode("utf-8"))
        except Exception as e:  # noqa
            last = e
            time.sleep(1.5 * (n + 1))
    raise RuntimeError("请求失败 %s: %s" % (url, last))


def fetch_klines(interval="15m", limit=200):
    url = "%s/klines?symbol=BTCUSDT&interval=%s&limit=%d" % (API, interval, limit)
    rows = http_get(url)
    if not isinstance(rows, list) or len(rows) < 30:
        raise RuntimeError("行情数据不足")
    return [{
        "t": int(r[0]), "o": float(r[1]), "h": float(r[2]),
        "l": float(r[3]), "c": float(r[4]), "v": float(r[5]),
    } for r in rows]


# ---------------- 信号 ----------------
def build_signal(m15, now_ms):
    """复现后端 buildSignal 的交易相关部分。价格用最新已收盘 K 线收盘价。"""
    if not m15:
        return None
    data = m15
    if len(data) > 1 and data[-1]["t"] + BAR_MS > now_ms:
        data = data[:-1]  # 去掉未收盘的 K 线
    if len(data) < 20:
        return None
    closes = [k["c"] for k in data]
    highs = [k["h"] for k in data]
    lows = [k["l"] for k in data]
    rs = rsi_wilder(closes, 14)
    a = atr_wilder(highs, lows, closes, 14)
    i = len(closes) - 1
    r15, rprev = rs[i], rs[i - 1]
    price = closes[i]
    if not a or a <= 0:
        a = price * 0.004

    s = {
        "bar_t": data[-1]["t"], "price": round(price, 2), "atr": round(a, 2),
        "rsi": round(r15, 2) if r15 is not None else None,
        "prev_rsi": round(rprev, 2) if rprev is not None else None,
        "direction": "WAIT", "confidence": 0,
        "sl": None, "tp1": None, "tp2": None, "reasons": [],
    }
    if r15 is not None and r15 <= RSI_LOW:
        extreme, turning = r15 <= 20, (rprev is not None and r15 > rprev)
        s.update(direction="LONG",
                 confidence=62 + (8 if extreme else 0) + (6 if turning else 0),
                 sl=round(price - SL_ATR * a, 2),
                 tp1=round(price + TP_ATR * a, 2),
                 tp2=round(price + TP2_ATR * a, 2))
        s["reasons"] = ["15m RSI(14)=%.1f 超卖(<=%d)" % (r15, RSI_LOW)]
        if extreme:
            s["reasons"].append("深度超卖(<=20) 加分")
        if turning:
            s["reasons"].append("RSI 拐头回升 %.1f→%.1f" % (rprev, r15))
    elif r15 is not None and r15 >= RSI_HIGH:
        extreme, turning = r15 >= 80, (rprev is not None and r15 < rprev)
        s.update(direction="SHORT",
                 confidence=62 + (8 if extreme else 0) + (6 if turning else 0),
                 sl=round(price + SL_ATR * a, 2),
                 tp1=round(price - TP_ATR * a, 2),
                 tp2=round(price - TP2_ATR * a, 2))
        s["reasons"] = ["15m RSI(14)=%.1f 超买(>=%d)" % (r15, RSI_HIGH)]
        if extreme:
            s["reasons"].append("深度超买(>=80) 加分")
        if turning:
            s["reasons"].append("RSI 拐头回落 %.1f→%.1f" % (rprev, r15))
    else:
        rv = r15 if r15 is not None else 50
        dist = min(abs(rv - RSI_LOW), abs(RSI_HIGH - rv))
        s["confidence"] = int(max(12, min(50, 50 - dist * 0.9)))
        s["reasons"] = ["RSI(14)=%s 中性观望" % ("n/a" if r15 is None else "%.1f" % r15)]
    return s


# ---------------- 状态 ----------------
def empty_state():
    return {
        "balance": 100.0, "position": "空仓", "qty": 0.0, "entry": 0.0,
        "sl": 0.0, "tp1": 0.0, "tp2": 0.0, "open_time": "", "open_signal": "",
        "last_close_ts": 0, "addon_used": False, "realized_pnl": 0.0,
        "trade_count": 0, "last_scan_bar_t": 0, "equity_peak": 100.0,
    }


def load_state():
    if not os.path.exists(STATE_PATH):
        return empty_state()
    try:
        with open(STATE_PATH, encoding="utf-8") as f:
            st = json.load(f)
        base = empty_state()
        base.update(st)
        return base
    except Exception:
        return empty_state()


def save_state(st):
    tmp = STATE_PATH + ".tmp"
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(st, f, ensure_ascii=False, indent=2)
    os.replace(tmp, STATE_PATH)


def load_config():
    if not os.path.exists(CONFIG_PATH):
        cfg = {}
    else:
        try:
            with open(CONFIG_PATH, encoding="utf-8") as f:
                cfg = json.load(f)
        except Exception:
            cfg = {}
    # 环境变量优先（GitHub Actions 等云端环境用 Secrets 注入，避免把 webhook 写进仓库）
    env_webhook = os.environ.get("FEISHU_WEBHOOK", "").strip()
    if env_webhook:
        cfg["webhook"] = env_webhook
    return cfg


# ---------------- 状态机：复现 stepSimulation ----------------
def step(st, sig, now_ms, addon_cfg):
    """推进一次持仓状态，返回 (新状态, 动作列表)。动作列表非空即需推送。"""
    st = dict(st)
    price = sig["price"]
    actions = []
    events = []
    long = st["position"] == "做多"

    # 1) 持仓管理：止损 > 止盈2 > 止盈1 > 反向信号
    exit_price = None
    reason = ""
    if st["position"] in ("做多", "做空"):
        if long and st["sl"] > 0 and price <= st["sl"]:
            exit_price, reason = price, "触发止损"
        elif (not long) and st["sl"] > 0 and price >= st["sl"]:
            exit_price, reason = price, "触发止损"
        if exit_price is None and st["tp2"] > 0 and ((long and price >= st["tp2"]) or ((not long) and price <= st["tp2"])):
            exit_price, reason = st["tp2"], "触发止盈2"
        if exit_price is None and st["tp1"] > 0 and ((long and price >= st["tp1"]) or ((not long) and price <= st["tp1"])):
            exit_price, reason = st["tp1"], "触发止盈1"
        if exit_price is None and sig["confidence"] >= REVERSE_CONF:
            if long and sig["direction"] == "SHORT":
                exit_price, reason = price, "反向信号平多"
            if (not long) and sig["direction"] == "LONG":
                exit_price, reason = price, "反向信号平空"
        if exit_price is not None:
            pnl = (exit_price - st["entry"]) * st["qty"] if long else (st["entry"] - exit_price) * st["qty"]
            st["balance"] = round(st["balance"] + pnl, 4)
            st["realized_pnl"] = round(st["realized_pnl"] + pnl, 4)
            st["trade_count"] += 1
            actions.append({"type": "CLOSE", "side": "平多" if long else "平空", "reason": reason,
                            "entry": st["entry"], "exit": round(exit_price, 2), "price": price,
                            "qty": round(st["qty"], 6), "pnl": round(pnl, 2), "balance": st["balance"]})
            st.update(position="空仓", qty=0.0, entry=0.0, sl=0.0, tp1=0.0, tp2=0.0,
                      open_time="", open_signal="", addon_used=False, last_close_ts=now_ms)

    # 1.5) 补仓：每笔最多 1 次，按加权平均价并入
    if addon_cfg.get("enabled") and st["position"] in ("做多", "做空") and exit_price is None:
        is_long = st["position"] == "做多"
        atr_mult = float(addon_cfg.get("atr_multiplier", 1))
        ratio = float(addon_cfg.get("size_ratio", 0.5))
        fixed = float(addon_cfg.get("trigger_price", 0))
        trigger = fixed if fixed > 0 else round(st["entry"] + (-atr_mult if is_long else atr_mult) * sig["atr"], 2)
        hit = trigger > 0 and ((is_long and price <= trigger) or ((not is_long) and price >= trigger))
        if hit and not st["addon_used"]:
            add_qty = st["qty"] * ratio
            old_qty = st["qty"]
            st["entry"] = round((st["entry"] * old_qty + price * add_qty) / (old_qty + add_qty), 2)
            st["qty"] = round(old_qty + add_qty, 6)
            st["addon_used"] = True
            actions.append({"type": "ADDON", "side": "补多" if is_long else "补空",
                            "trigger": trigger, "price": price, "add_qty": round(add_qty, 6),
                            "entry": st["entry"], "qty": st["qty"], "position": st["position"]})

    # 2) 开仓：空仓 + 信号 + 置信度 + 冷却
    if st["position"] == "空仓":
        cooling = now_ms - st["last_close_ts"] < COOLDOWN_MS
        if (not cooling and sig["direction"] in ("LONG", "SHORT")
                and sig["confidence"] >= ENTRY_CONF and sig["sl"] is not None):
            st["position"] = "做多" if sig["direction"] == "LONG" else "做空"
            st["qty"] = round(st["balance"] / price, 6)
            st["entry"] = price
            st["sl"], st["tp1"], st["tp2"] = sig["sl"], sig["tp1"], sig["tp2"]
            st["open_time"] = datetime.fromtimestamp(now_ms / 1000, tz=timezone.utc).isoformat()
            st["open_signal"] = "；".join(sig["reasons"])
            st["addon_used"] = False
            actions.append({"type": "OPEN", "side": "开多" if sig["direction"] == "LONG" else "开空",
                            "price": price, "qty": st["qty"], "sl": st["sl"], "tp1": st["tp1"],
                            "tp2": st["tp2"], "rsi": sig["rsi"], "atr": sig["atr"],
                            "confidence": sig["confidence"], "reasons": sig["reasons"]})

    # 浮动权益峰值（仅展示）
    float_pnl = 0.0
    if st["position"] == "做多":
        float_pnl = (price - st["entry"]) * st["qty"]
    elif st["position"] == "做空":
        float_pnl = (st["entry"] - price) * st["qty"]
    equity = st["balance"] + float_pnl
    st["equity_peak"] = round(max(st.get("equity_peak", 100.0), equity), 4)
    st["last_scan_bar_t"] = sig["bar_t"]
    return st, actions


# ---------------- 推送 ----------------
def detect_channel(url):
    u = (url or "").lower()
    if "qyapi.weixin.qq.com" in u:
        return "wecom"
    if "open.feishu.cn" in u or "open.larksuite.com" in u:
        return "feishu"
    if "oapi.dingtalk.com" in u:
        return "dingtalk"
    return "unknown"


def fmt_time(ts):
    return datetime.fromtimestamp(ts / 1000, tz=timezone.utc).astimezone().strftime("%Y-%m-%d %H:%M:%S")


def render_message(actions, sig):
    lines = []
    for a in actions:
        if a["type"] == "OPEN":
            lines += [
                "## BTC/USDT · %s" % a["side"],
                "> 时间：%s" % fmt_time(int(time.time() * 1000)),
                "> 价格：**%s**　数量：%s BTC" % (a["price"], a["qty"]),
                "> 止损：%s（2.5×ATR）" % a["sl"],
                "> 止盈1：%s　止盈2：%s" % (a["tp1"], a["tp2"]),
                "> RSI(14)：%s　ATR：%s　置信度：%s" % (a["rsi"], a["atr"], a["confidence"]),
                "> 理由：%s" % "；".join(a["reasons"]),
            ]
        elif a["type"] == "CLOSE":
            sign = "+" if a["pnl"] >= 0 else ""
            pct = (a["pnl"] / (a["entry"] * a["qty"] or 1) * 100) if a["entry"] and a["qty"] else 0
            lines += [
                "## BTC/USDT · %s（%s）" % (a["side"], a["reason"]),
                "> 时间：%s" % fmt_time(int(time.time() * 1000)),
                "> 开仓 %s → 平仓 %s" % (a["entry"], a["exit"]),
                "> 盈亏：**%s%s USDT（%s%.2f%%）**" % (sign, a["pnl"], sign, pct),
                "> 账户余额：%s USDT" % a["balance"],
            ]
        elif a["type"] == "ADDON":
            lines += [
                "## BTC/USDT · %s（1/%d）" % (a["side"], MAX_ADDON),
                "> 时间：%s" % fmt_time(int(time.time() * 1000)),
                "> 触发价 %s → 补仓价 **%s**" % (a["trigger"], a["price"]),
                "> 补仓量：%s BTC　新总量：%s BTC" % (a["add_qty"], a["qty"]),
                "> 加权成本：**%s**（%s）" % (a["entry"], a["position"]),
            ]
        lines.append("")
    lines.append("当前 RSI(14)=%s · 价格 %s" % (sig["rsi"], sig["price"]))
    return "\n".join(lines)


def build_payload(channel, text, title="BTC 信号"):
    if channel == "wecom":
        return {"msgtype": "markdown", "markdown": {"content": text}}
    if channel == "feishu":
        return {"msg_type": "text", "content": {"text": text}}
    if channel == "dingtalk":
        return {"msgtype": "markdown", "markdown": {"title": title, "text": text}}
    return None


def push(cfg, actions, sig):
    webhook = (cfg.get("webhook") or "").strip()
    manual = (cfg.get("channel") or "").strip()
    channel = manual if manual else (detect_channel(webhook) if webhook else "none")
    text = render_message(actions, sig)
    print("\n=== 推送内容 (%s) ===\n%s" % (channel, text))
    if not webhook:
        print("[提示] 未配置 webhook，仅打印不发送。")
        return False
    payload = build_payload(channel, text)
    if payload is None:
        print("[警告] 无法识别的 webhook 渠道：%s，请检查 config.json 的 channel。" % webhook)
        return False
    try:
        req = urllib.request.Request(
            webhook,
            data=json.dumps(payload).encode("utf-8"),
            headers={"content-type": "application/json"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as r:
            body = r.read().decode("utf-8", "ignore")
        print("[推送成功] %s: %s" % (channel, body[:200]))
        return True
    except Exception as e:  # noqa
        print("[推送失败] %s: %s" % (channel, e))
        return False


# ---------------- 流程 ----------------
def scan_once(cfg, do_push=True):
    st = load_state()
    addon_cfg = cfg.get("addon", {"enabled": False})
    klines = fetch_klines("15m", 200)
    now_ms = int(time.time() * 1000)
    sig = build_signal(klines, now_ms)
    if not sig:
        print("[%s] 指标数据不足，跳过。" % fmt_time(now_ms))
        return None
    newest_bar = sig["bar_t"]
    if newest_bar <= st["last_scan_bar_t"]:
        print("[%s] 信号 %s · RSI=%s · 无新K线，跳过。持仓=%s" %
              (fmt_time(now_ms), sig["direction"], sig["rsi"], st["position"]))
        return None
    st2, actions = step(st, sig, now_ms, addon_cfg)
    save_state(st2)
    print("[%s] 信号=%s conf=%s RSI=%s ATR=%s | 持仓=%s | 动作=%s" %
          (fmt_time(now_ms), sig["direction"], sig["confidence"], sig["rsi"], sig["atr"],
           st2["position"], "/".join(a["side"] for a in actions) or "无"))
    if actions and do_push:
        push(cfg, actions, sig)
    return st2


def loop(cfg):
    interval = int(cfg.get("poll_seconds", 30))
    print("常驻模式：每 %ss 轮询，发现新 15m 收盘K线才推进并推送。Ctrl+C 退出。" % interval)
    while True:
        try:
            scan_once(cfg, do_push=True)
        except Exception as e:  # noqa
            print("[错误] %s: %s" % (fmt_time(int(time.time() * 1000)), e))
        time.sleep(interval)


def status(cfg):
    klines = fetch_klines("15m", 200)
    sig = build_signal(klines, int(time.time() * 1000))
    st = load_state()
    print("=== 当前信号 ===")
    print(json.dumps(sig, ensure_ascii=False, indent=2))
    print("=== 本地持仓状态 ===")
    print(json.dumps(st, ensure_ascii=False, indent=2))


def replay(csv_path):
    """离线回放历史K线，逐根推进状态机并统计动作（不推送、不写 state.json）。"""
    import csv as _csv
    st = empty_state()
    counts = {}
    samples = []
    rows = []
    with open(csv_path, encoding="utf-8") as f:
        for row in _csv.DictReader(f):
            rows.append({
                "t": int(row["t"]), "o": float(row["open"]), "h": float(row["high"]),
                "l": float(row["low"]), "c": float(row["close"]), "v": float(row["volume"]),
            })
    print("回放 %d 根K线：%s ~ %s" % (
        len(rows), fmt_time(rows[0]["t"]), fmt_time(rows[-1]["t"])))
    for idx in range(30, len(rows)):
        win = rows[:idx + 1]
        # 用当前K线的 t 作为 now，使最后一根视为已收盘
        sig = build_signal(win, rows[idx]["t"] + BAR_MS - 1)
        if not sig:
            continue
        st, actions = step(st, sig, rows[idx]["t"], {"enabled": False})
        for a in actions:
            counts[a["side"]] = counts.get(a["side"], 0) + 1
            if len(samples) < 8:
                samples.append((fmt_time(rows[idx]["t"]), a["side"], a.get("reason", ""),
                                a.get("pnl", "")))
    print("\n=== 动作统计 ===")
    for k in sorted(counts):
        print("  %s: %d 次" % (k, counts[k]))
    print("\n=== 前 8 笔示例 ===")
    for s in samples:
        print("  ", s)
    print("\n最终：余额 %.2f USDT，已实现盈亏 %.2f，交易 %d 笔" %
          (st["balance"], st["realized_pnl"], st["trade_count"]))


def main():
    argv = sys.argv[1:]
    cfg = load_config()
    set_api_base(cfg.get("api_base", ""))
    if "--loop" in argv:
        loop(cfg)
    elif "--once" in argv:
        scan_once(cfg, do_push=True)
    elif "--status" in argv:
        status(cfg)
    elif "--replay" in argv:
        idx = argv.index("--replay")
        path = argv[idx + 1] if idx + 1 < len(argv) else os.path.join(BASE, "..", "backtest", "btc_15m.csv")
        replay(path)
    else:
        print(__doc__)
        print("提示：请先 cp config.example.json config.json 并填写 webhook，再用 --once / --loop 运行。")


if __name__ == "__main__":
    main()
