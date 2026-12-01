# -*- coding: utf-8 -*-
"""国家队护盘信号监控 (以中央汇金为代表的宽基 ETF 间接入市)。

背景: "国家队"通常通过申购核心宽基 ETF 间接入市。本模块盘中实时监控流动性
最好的头部宽基 ETF, 捕捉以下"异常信号"(高信噪比资金流入窗口):

  1) 量比 / 成交额异常放大   —— 当日成交量 vs 过去 20 日均量 (量比≥2 视为显著放量)
  2) 护盘脉冲式买入          —— 单分钟成交量 ≥ 当日分钟均量 × 4 (托底典型盘口特征)
  3) 溢价率 (IOPV)           —— 正溢价=资金顶价买入; 大幅折价=抛压
  4) 机会共振               —— 低位(近60日分位≤40%) + 净流入(放量+正溢价) → 吸筹概率高
  5) 风险共振               —— 高位 + 放量 + 负溢价 → 出货风险

数据源 (项目统一稳定源):
  - 腾讯实时行情 qt.gtimg.cn : 现价[3] 量比[38] 溢价率[77] IOPV[78] 成交量[36] 成交额[37]
  - 腾讯日 K  web.ifzq.gtimg.cn : 20 日均量 / 60 日价格分位
  - 腾讯分时 web.ifzq.gtimg.cn/appstock/app/minute : 单分钟成交量(护盘脉冲)

份额变化(一级市场信号): 交易所每日盘后公布 ETF 份额, 盘中无稳定实时源;
天天基金仅季报(滞后 1~3 月), 集思录需登录。故本期不做盘中份额监控,
以"日成交放量"(二级市场)作为申赎的同步代理指标。

监控清单(流动性最好的头部宽基 ETF):
  沪深300: 510300 华泰柏瑞 / 510310 易方达 / 510330 华夏 / 159919 嘉实
  上证50 : 510050 华夏
  中证500: 510500 南方 ; 中证1000: 512100 南方
  创业板 : 159915 易方达 ; 科创50: 588000 华夏
"""
from __future__ import annotations

import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("national_team")

try:
    import requests
except Exception:  # pragma: no cover
    requests = None

_PROJ = Path(__file__).resolve().parent.parent

# 核心宽基 ETF 清单: 代码 -> (简称, 品种)
ETF_WATCH = {
    "510300": "沪深300·华泰柏瑞",
    "510310": "沪深300·易方达",
    "510330": "沪深300·华夏",
    "159919": "沪深300·嘉实",
    "510050": "上证50·华夏",
    "510500": "中证500·南方",
    "512100": "中证1000·南方",
    "159915": "创业板·易方达",
    "588000": "科创50·华夏",
}

# 阈值
VOL_RATIO_HI = 2.0        # 量比 ≥ 2 视为显著放量(腾讯标准量比, 已时间归一化)
VOL20_RATIO_HI = 1.5      # 20日均量比 ≥ 1.5 视为显著放量(时间归一化后, 略放宽)
PULSE_MULT = 6.0          # 单分钟量 ≥ 当日分钟均量 × 6 视为脉冲(严格, 滤噪)
PULSE_SKIP_MIN = 15       # 剔除开盘前 N 分钟(集合竞价+首分钟自然放量, 非护盘)
PREMIUM_HI = 0.30         # 溢价率 > +0.3% 视为正溢价(资金顶价买)
PREMIUM_LO = -0.30        # 溢价率 < -0.3% 视为大幅折价
LOW_POS_PCT = 0.40        # 近60日价格分位 ≤ 40% 视为低位
TRADING_MINUTES = 240     # A股全天交易分钟数(4小时)

_TX_HEADERS = {"User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"}


def _disable_proxy():
    try:
        from momentum.data.proxy_guard import disable_proxy
        disable_proxy()
    except Exception:
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
                  "all_proxy", "ALL_PROXY"):
            os.environ.pop(k, None)


def _tx_symbol(code: str) -> str:
    """腾讯代码前缀: 沪市 5/6 开头 -> sh, 深市 1/0 开头 -> sz。"""
    return f"sh{code}" if code.startswith(("5", "6")) else f"sz{code}"


def _f(v: str, default: float = 0.0) -> float:
    try:
        return float(v)
    except (TypeError, ValueError):
        return default


# --------------------------------------------------------------------------- #
# 1) 实时行情 (量比 / 溢价率 / IOPV / 成交量 / 成交额)
# --------------------------------------------------------------------------- #
def fetch_realtime(codes: List[str]) -> Dict[str, dict]:
    """批量拉取腾讯实时行情。返回 {code: {...}}。"""
    out: Dict[str, dict] = {}
    if requests is None:
        return out
    syms = [_tx_symbol(c) for c in codes]
    try:
        r = requests.get("https://qt.gtimg.cn/q=" + ",".join(syms),
                         headers=_TX_HEADERS, timeout=15)
        text = r.content.decode("gbk", "replace")
    except Exception as e:
        logger.warning("[national_team] realtime fetch error: %s", e)
        return out
    for line in text.split("\n"):
        if '="' not in line:
            continue
        body = line.split('="', 1)[1].rstrip('";\n ')
        p = body.split("~")
        if len(p) < 79:
            continue
        code = p[2].strip()
        if code not in codes:
            continue
        out[code] = {
            "name": p[1].strip(),
            "price": _f(p[3]),
            "prev_close": _f(p[4]),
            "vol": _f(p[36]),            # 成交量(手)
            "amount": _f(p[37]),          # 成交额(万元)
            "vol_ratio": _f(p[38]),       # 量比(腾讯口径)
            "premium": _f(p[77]),         # 溢价率(%)
            "iopv": _f(p[78]),            # IOPV 参考净值
        }
    return out


# --------------------------------------------------------------------------- #
# 2) 日 K 历史 (20日均量比 / 60日价格分位)
# --------------------------------------------------------------------------- #
def fetch_daily_kline(code: str, days: int = 70) -> List[list]:
    """拉取 ETF 日 K(含成交量), 返回 [[date,open,close,high,low,vol], ...]。"""
    if requests is None:
        return []
    sym = _tx_symbol(code)
    try:
        r = requests.get(
            f"https://web.ifzq.gtimg.cn/appstock/app/fqkline/get"
            f"?param={sym},day,,,{days},qfq", headers=_TX_HEADERS, timeout=15)
        d = r.json()
        data = d.get("data", {}).get(sym, {})
        kl = data.get("day") or data.get("qfqday") or []
        return kl
    except Exception as e:
        logger.warning("[national_team] kline fetch error %s: %s", code, e)
        return []


def calc_daily_metrics(kl: List[list], today_vol: float):
    """由日 K 计算 20日均量比(时间归一化) + 60日价格分位。

    时间归一化: 当日成交量是"已交易时段累计", 历史均量是"全天",
    直接对比会因盘中时间早而低估。按已交易分钟数外推全天量再对比。
    返回 (vol20_ratio, price_pos_pct); 数据不足返回 (None, None)。
    """
    if not kl or len(kl) < 21:
        return None, None
    today = datetime.now().strftime("%Y-%m-%d")
    hist = [row for row in kl if str(row[0])[:10] != today]
    if len(hist) < 20:
        return None, None
    # 20 日均量(手)
    vols = [_f(row[5]) for row in hist[-20:]]
    avg_vol = sum(vols) / len(vols) if vols else 0.0
    # 时间归一化: 按已交易分钟外推全天量
    now = datetime.now()
    if now.hour < 9 or (now.hour == 9 and now.minute < 30):
        traded_min = 0
    elif now.hour >= 15:
        traded_min = TRADING_MINUTES
    else:
        # 09:30~11:30 (120) + 13:00~15:00 (120)
        cur = now.hour * 60 + now.minute
        am_start, am_end = 9 * 60 + 30, 11 * 60 + 30
        pm_start, pm_end = 13 * 60, 15 * 60
        traded_min = 0
        if cur >= am_start:
            traded_min += min(cur, am_end) - am_start
        if cur >= pm_start:
            traded_min += min(cur, pm_end) - pm_start
    if traded_min <= 0:
        vol20_ratio = None
    else:
        ext_vol = today_vol * (TRADING_MINUTES / traded_min)
        vol20_ratio = (ext_vol / avg_vol) if avg_vol > 0 else None
    # 60 日价格分位(收盘价)
    closes = [_f(row[2]) for row in hist[-60:]]
    if not closes:
        price_pos = None
    else:
        lo, hi = min(closes), max(closes)
        cur = closes[-1]
        price_pos = ((cur - lo) / (hi - lo)) if hi > lo else 0.5
    return vol20_ratio, price_pos


# --------------------------------------------------------------------------- #
# 3) 分时 (护盘脉冲)
# --------------------------------------------------------------------------- #
def fetch_minute(code: str) -> List[Tuple[int, float, float]]:
    """拉取当日分时, 返回 [(分钟序号, 累计成交量手, 累计成交额元), ...]。"""
    if requests is None:
        return []
    sym = _tx_symbol(code)
    try:
        r = requests.get(
            f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={sym}",
            headers=_TX_HEADERS, timeout=15)
        d = r.json()
        data = d.get("data", {}).get(sym, {})
        inner = data.get("data", {}) if isinstance(data.get("data"), dict) else {}
        arr = inner.get("data", []) or []
        out = []
        for s in arr:
            parts = str(s).split()
            if len(parts) >= 4:
                # '0930 4.154 66958 27814353.00'
                out.append((parts[0], _f(parts[2]), _f(parts[3])))
        return out
    except Exception as e:
        logger.warning("[national_team] minute fetch error %s: %s", code, e)
        return []


def detect_pulse(minute: List[Tuple[int, float, float]]) -> Dict:
    """检测护盘脉冲: 单分钟成交量 ≥ 当日分钟均量 × PULSE_MULT。

    剔除开盘前 PULSE_SKIP_MIN 分钟(集合竞价+首分钟自然放量), 只捕捉
    盘中/尾盘的"突然放量", 这才是护盘托底的典型盘口特征。
    返回 {pulse, max_ratio, pulse_count, peak_time}
    """
    if len(minute) < 2:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0, "peak_time": ""}
    # 相邻累计量相减 = 单分钟量
    per_min = []
    for i in range(1, len(minute)):
        dv = minute[i][1] - minute[i - 1][1]
        if dv > 0:
            per_min.append((minute[i][0], dv))
    if len(per_min) <= PULSE_SKIP_MIN:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0, "peak_time": ""}
    # 剔除开盘前 N 分钟(自然放量)
    per_min = per_min[PULSE_SKIP_MIN:]
    if not per_min:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0, "peak_time": ""}
    avg = sum(v for _, v in per_min) / len(per_min)
    if avg <= 0:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0, "peak_time": ""}
    max_v, max_t = 0.0, ""
    pulse_count = 0
    for t, v in per_min:
        ratio = v / avg
        if ratio >= PULSE_MULT:
            pulse_count += 1
        if v > max_v:
            max_v, max_t = v, t
    return {
        "pulse": pulse_count > 0,
        "max_ratio": round(max_v / avg, 2),
        "pulse_count": pulse_count,
        "peak_time": max_t,
    }


# --------------------------------------------------------------------------- #
# 4) 信号合成
# --------------------------------------------------------------------------- #
def evaluate_one(code: str, rt: dict, kl: List[list], minute: List[Tuple]) -> dict:
    """对单只 ETF 综合评估, 输出信号列表。"""
    signals = []
    vol_ratio = rt.get("vol_ratio", 0.0)
    premium = rt.get("premium", 0.0)
    today_vol = rt.get("vol", 0.0)

    # 信号1: 量比异常放大 (腾讯量比 或 20日均量比)
    vol20_ratio, price_pos = calc_daily_metrics(kl, today_vol)
    if vol_ratio >= VOL_RATIO_HI:
        signals.append(f"量比{vol_ratio:.1f}x")
    if vol20_ratio is not None and vol20_ratio >= VOL20_RATIO_HI:
        signals.append(f"20日均量{vol20_ratio:.1f}x")

    # 信号2: 护盘脉冲(参考信号, 噪声较大, 阈值严格)
    pulse = detect_pulse(minute)
    if pulse["pulse"]:
        signals.append(f"脉冲{pulse['pulse_count']}次(峰值{pulse['max_ratio']:.0f}x)")

    # 信号3: 溢价率
    if premium >= PREMIUM_HI:
        signals.append(f"溢价+{premium:.2f}%")
    elif premium <= PREMIUM_LO:
        signals.append(f"折价{premium:.2f}%")

    # 信号4/5: 共振判定
    resonance = ""
    if price_pos is not None:
        is_low = price_pos <= LOW_POS_PCT
        inflow = (vol20_ratio is not None and vol20_ratio >= 1.5) and premium >= 0
        if is_low and inflow:
            resonance = "🟢 机会共振(低位+放量+净流入)"
            signals.append("低位吸筹")
        elif (not is_low) and (vol20_ratio is not None and vol20_ratio >= 2.0) \
                and premium < 0:
            resonance = "🔴 风险共振(高位+放量+折价)"

    return {
        "code": code,
        "name": rt.get("name", ETF_WATCH.get(code, code)),
        "price": rt.get("price", 0.0),
        "vol_ratio": vol_ratio,
        "vol20_ratio": vol20_ratio,
        "premium": premium,
        "price_pos": price_pos,
        "pulse": pulse,
        "signals": signals,
        "resonance": resonance,
    }


def scan() -> List[dict]:
    """监控全部核心宽基 ETF, 返回评估结果列表。"""
    _disable_proxy()
    codes = list(ETF_WATCH.keys())
    rt = fetch_realtime(codes)
    results = []
    for code in codes:
        r = rt.get(code)
        if not r or r.get("price", 0) <= 0:
            continue
        kl = fetch_daily_kline(code, days=70)
        minute = fetch_minute(code)
        results.append(evaluate_one(code, r, kl, minute))
    return results


# --------------------------------------------------------------------------- #
# 5) 简报渲染
# --------------------------------------------------------------------------- #
def _fmt_ratio(v: Optional[float], nd: int = 1) -> str:
    if v is None:
        return "--"
    return f"{v:.{nd}f}"


def render_brief(results: List[dict]) -> str:
    """渲染国家队护盘信号简报。"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = [f"🛡️ 国家队护盘监控 | {now}", "─" * 40]

    if not results:
        return "\n".join(lines + ["(暂无数据)"])

    # 汇总: 有多少只触发信号
    alerted = [r for r in results if r["signals"]]
    if alerted:
        lines.append(f"⚠️ {len(alerted)}/{len(results)} 只 ETF 出现异动信号:")
        for r in alerted:
            sig = " ".join(r["signals"])
            lines.append(f"  {r['name']}({r['code']})  {sig}")
            if r["resonance"]:
                lines.append(f"      {r['resonance']}")
    else:
        lines.append("✅ 无显著异动, 核心宽基 ETF 交投平稳")

    # 明细表(全部 ETF 关键指标)
    lines.append("\n📋 核心宽基 ETF 一览:")
    lines.append(f"  {'名称':<16}{'量比':>6}{'20日均量比':>9}{'溢价率':>8}{'60日分位':>8}")
    for r in results:
        lines.append(
            f"  {r['name']:<16}{_fmt_ratio(r['vol_ratio']):>6}"
            f"{_fmt_ratio(r['vol20_ratio']):>9}"
            f"{_fmt_ratio(r['premium'], 2):>8}"
            f"{_fmt_ratio(r['price_pos']):>8}")
    return "\n".join(lines)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    res = scan()
    print(render_brief(res))
