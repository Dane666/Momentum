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
    返回 {pulse, max_ratio, pulse_count, peak_time, tail_pulse}
      tail_pulse: 峰值是否出现在尾盘 14:30 之后(护盘意义最高)。
    """
    if len(minute) < 2:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0,
                "peak_time": "", "tail_pulse": False}
    # 相邻累计量相减 = 单分钟量
    per_min = []
    for i in range(1, len(minute)):
        dv = minute[i][1] - minute[i - 1][1]
        if dv > 0:
            per_min.append((minute[i][0], dv))
    if len(per_min) <= PULSE_SKIP_MIN:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0,
                "peak_time": "", "tail_pulse": False}
    # 剔除开盘前 N 分钟(自然放量)
    per_min = per_min[PULSE_SKIP_MIN:]
    if not per_min:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0,
                "peak_time": "", "tail_pulse": False}
    avg = sum(v for _, v in per_min) / len(per_min)
    if avg <= 0:
        return {"pulse": False, "max_ratio": 0.0, "pulse_count": 0,
                "peak_time": "", "tail_pulse": False}
    max_v, max_t = 0.0, ""
    pulse_count = 0
    tail_pulse = False
    for t, v in per_min:
        ratio = v / avg
        if ratio >= PULSE_MULT:
            pulse_count += 1
            # 14:30 之后(>= "1430")的脉冲 → 尾盘护盘, 意义最高
            if str(t) >= "1430":
                tail_pulse = True
        if v > max_v:
            max_v, max_t = v, t
    return {
        "pulse": pulse_count > 0,
        "max_ratio": round(max_v / avg, 2),
        "pulse_count": pulse_count,
        "peak_time": max_t,
        "tail_pulse": tail_pulse,
    }


# --------------------------------------------------------------------------- #
# 4) 信号合成
# --------------------------------------------------------------------------- #
def evaluate_one(code: str, rt: dict, kl: List[list], minute: List[Tuple]) -> dict:
    """对单只 ETF 综合评估, 输出信号列表 + 梯队分类。

    量比为主信号(腾讯标准量比, 已时间归一化); 20日均量比仅作内部共振判定,
    不再单独展示(避免与量比冗余)。
    """
    signals = []
    vol_ratio = rt.get("vol_ratio", 0.0)
    premium = rt.get("premium", 0.0)
    today_vol = rt.get("vol", 0.0)

    # 20日均量比 + 60日价格分位(内部判定用, 不外显)
    vol20_ratio, price_pos = calc_daily_metrics(kl, today_vol)

    # 信号1: 量比异常放大(主信号)
    if vol_ratio >= VOL_RATIO_HI:
        signals.append(f"量比{vol_ratio:.1f}x")

    # 信号2: 护盘脉冲(含尾盘标记)
    pulse = detect_pulse(minute)
    if pulse["pulse"]:
        star = "★" if pulse["tail_pulse"] else ""
        signals.append(f"脉冲{pulse['pulse_count']}次(峰值{pulse['max_ratio']:.0f}x){star}")

    # 信号3: 溢价率
    if premium >= PREMIUM_HI:
        signals.append(f"溢价+{premium:.2f}%")
    elif premium <= PREMIUM_LO:
        signals.append(f"折价{premium:.2f}%")

    # 信号4/5: 共振判定(低位 + 放量 + 溢价方向)
    resonance = ""
    if price_pos is not None:
        is_low = price_pos <= LOW_POS_PCT
        inflow = (vol20_ratio is not None and vol20_ratio >= 1.5) and premium >= 0
        if is_low and inflow:
            resonance = "🟢 机会共振(低位+放量+净流入)"
        elif (not is_low) and (vol20_ratio is not None and vol20_ratio >= 2.0) \
                and premium < 0:
            resonance = "🔴 风险共振(高位+放量+折价)"

    # 梯队分类: 主攻(量比≥5) / 托底(量比2~5 或 脉冲) / 按兵不动(量比<2)
    if vol_ratio >= 5.0:
        tier = "主攻方向"
    elif vol_ratio >= 2.0 or pulse["pulse"]:
        tier = "托底方向"
    else:
        tier = "按兵不动"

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
        "tier": tier,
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
# 5) 联动评分 + 综合结论
# --------------------------------------------------------------------------- #
def score_linkage(results: List[dict]) -> Dict:
    """联动评分: 统计同时出现"强异动"(量比≥3 或 脉冲)的 ETF 数量, 判定综合信号。

    国家队护盘是"集团作战", 单只 ETF 放量是噪音, 多只同步异动才是信号。
    返回 {level, label, n_active, n_total, note}
      level: 'extreme' | 'normal' | 'calm'
    """
    n_total = len(results)
    if n_total == 0:
        return {"level": "calm", "label": "无数据", "n_active": 0,
                "n_total": 0, "note": ""}

    # 强异动: 量比≥3 或 出现脉冲(峰值≥6x)
    active = [r for r in results
              if r["vol_ratio"] >= 3.0 or r["pulse"]["pulse"]]
    n_active = len(active)

    # 同步脉冲的 ETF 数(护盘警报: ≥3 只 ETF 同步脉冲放量)
    n_pulse_etf = sum(1 for r in results if r["pulse"]["pulse"])

    if n_active >= 5:
        level = "extreme"
        label = "🚨 大资金异动（疑似护盘，待确认）"
        note = ("多只核心宽基同步异动，但实时申赎数据已停发，无法确认为国家队行为，"
                "脉冲中可能混入套利/量化噪音")
    elif n_active >= 2:
        level = "normal"
        label = "⚠️ 一般异动（局部资金异动）"
        note = "个别 ETF 放量，尚不构成集团护盘，需持续观察"
    else:
        level = "calm"
        label = "✅ 平稳（无护盘迹象）"
        note = "核心宽基交投平稳，未捕捉到集中护盘动作"
    return {"level": level, "label": label, "n_active": n_active,
            "n_total": n_total, "n_pulse_etf": n_pulse_etf, "note": note}


def _pos_desc(price_pos: Optional[float]) -> str:
    """把 60 日价格分位转成中文描述(底部/中低位/中高位/顶部)。"""
    if price_pos is None:
        return "未知"
    if price_pos <= 0.30:
        return f"底部区间（分位{price_pos:.1f}）"
    if price_pos <= 0.45:
        return f"中低位（分位{price_pos:.1f}）"
    if price_pos <= 0.60:
        return f"中高位（分位{price_pos:.1f}）"
    return f"顶部区间（分位{price_pos:.1f}）"


def _premium_desc(results: List[dict]) -> str:
    """整体溢价/折价描述: 多数 ETF 折价=护盘资金买、散户卖(左侧托底)。"""
    prem = [r["premium"] for r in results]
    n_disc = sum(1 for p in prem if p <= PREMIUM_LO)       # 明显折价
    n_prem = sum(1 for p in prem if p >= PREMIUM_HI)       # 明显溢价
    if n_disc >= len(prem) * 0.5:
        return ("多数 ETF 折价（护盘资金在买，但散户/机构在卖），"
                "典型「左侧托底」特征")
    if n_prem >= 2:
        return "部分 ETF 正溢价（资金顶价买入，承接意愿强）"
    return "溢价率中性，多空相对平衡"


def classify_tiers(results: List[dict]) -> Dict[str, List[dict]]:
    """按梯队分组: 主攻方向 / 托底方向 / 按兵不动。"""
    tiers: Dict[str, List[dict]] = {"主攻方向": [], "托底方向": [], "按兵不动": []}
    for r in results:
        tiers.setdefault(r["tier"], []).append(r)
    return tiers


# --------------------------------------------------------------------------- #
# 6) 简报渲染 (结论 → 理由 → 动作)
# --------------------------------------------------------------------------- #
def _fmt_ratio(v: Optional[float], nd: int = 1) -> str:
    if v is None:
        return "--"
    return f"{v:.{nd}f}"


def render_brief(results: List[dict]) -> str:
    """渲染「破案报告」式护盘简报: 先说结论 → 再给理由 → 最后给动作。"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    lines = [f"🛡️ 护盘异动监控 | {now}", "─" * 40]

    if not results:
        return "\n".join(lines + ["(暂无数据)"])

    link = score_linkage(results)
    tiers = classify_tiers(results)

    # 中位数价格分位(代表大盘整体位置)
    pos_vals = [r["price_pos"] for r in results if r["price_pos"] is not None]
    median_pos = sorted(pos_vals)[len(pos_vals) // 2] if pos_vals else None

    # ---- 一、结论 ----
    lines.append(link["label"])
    lines.append(f"联动判定：{link['n_active']}/{link['n_total']} 只 ETF 同步异动")

    # ---- 二、理由(全景分析) ----
    lines.append("\n📊 全景分析")
    # 整体位置(底层逻辑: 分位 vs 盘面)
    if median_pos is not None:
        pos_s = _pos_desc(median_pos)
        logic = ("具备护盘逻辑" if median_pos <= 0.45
                 else "高位，护盘必要性较低")
        lines.append(f"整体位置：近60日 {pos_s}，{logic}。")
    # 买入特征(脉冲)
    pulse_etfs = [r for r in results if r["pulse"]["pulse"]]
    if pulse_etfs:
        names = "、".join(r["name"].split("·")[0] for r in pulse_etfs[:4])
        lines.append(f"买入特征：瞬时扫货。{len(pulse_etfs)} 只 ETF 出现单分钟 6-10 倍量脉冲"
                     f"（{names}）。")
    else:
        lines.append("买入特征：未见明显瞬时脉冲，交投以常规为主。")
    # 市场承接(溢价/折价)
    lines.append(f"市场承接：{_premium_desc(results)}。")

    # ---- 三、重点标的(梯队, 剔除噪音) ----
    lines.append("\n🎯 重点标的（按梯队）")
    tier_emoji = {"主攻方向": "🔥", "托底方向": "🛡", "按兵不动": "⏸️"}
    for tier in ("主攻方向", "托底方向", "按兵不动"):
        group = tiers.get(tier, [])
        if not group:
            continue
        lines.append(f"{tier_emoji[tier]} {tier}：")
        for r in group:
            feat = []
            if r["vol_ratio"] >= 2.0:
                feat.append(f"量比{r['vol_ratio']:.1f}x")
            if r["pulse"]["pulse"]:
                star = "★" if r["pulse"]["tail_pulse"] else ""
                feat.append(f"脉冲{r['pulse']['pulse_count']}次{star}")
            if r["premium"] <= PREMIUM_LO:
                feat.append(f"折价{r['premium']:.2f}%")
            elif r["premium"] >= PREMIUM_HI:
                feat.append(f"溢价+{r['premium']:.2f}%")
            feat_s = "、".join(feat) if feat else "常规"
            lines.append(f"  {r['name']}({r['code']})  {feat_s}")

    # ---- 四、操作建议(行动指引) ----
    lines.append("\n💡 操作建议")
    prem_s = _premium_desc(results)
    if link["level"] == "extreme":
        if prem_s.startswith("多数"):
            lines.append("· 不盲目追高：折价严重=空头抛压大，勿立即满仓跟进。")
        else:
            lines.append("· 注意节奏：异动强烈但折价尚不明显，可小仓试探，勿追涨。")
        lines.append("· 观察窗口：尾盘 30 分钟（14:30-15:00）脉冲若持续且折价收敛（变正），"
                     "明日大概率惯性冲高，可考虑尾盘跟随。")
    elif link["level"] == "normal":
        lines.append("· 保持观察：仅局部异动，未确认集团护盘，等待更多 ETF 共振。")
    else:
        lines.append("· 无护盘迹象，按原策略执行，无需特别动作。")
    lines.append("· 规避误区：护盘买 ETF ≠ 你的持仓股会涨，宽基托底只护指数，个股（尤其高位题材）不跟。")

    # 尾盘提示
    now_hm = datetime.now().strftime("%H%M")
    if "1430" <= now_hm <= "1500":
        lines.append("· ⏰ 当前处于尾盘 30 分钟窗口，脉冲的护盘意义最高，重点关注。")
    return "\n".join(lines)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    res = scan()
    print(render_brief(res))
