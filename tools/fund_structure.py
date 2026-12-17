# -*- coding: utf-8 -*-
"""资金结构判别 (盘中雷达简报新增块)。

回答四个问题(全部可复核, 口径见下):
  1) 量能趋势: 全市场成交额 MA20 当期值 vs 5 个交易日前值(>+10% 增量倾向;
     走平偏缩/缩量 → 存量/缩量格局)。
  2) 集中度与主线: Top3 行业成交额合计 / 全市场成交额, 看 5 日变化(pp);
     近 3 个交易日都进行业涨幅前 5 的板块数(≥1 有主线, 0 快速轮动/无主线)。
  3) 量价与广度: 近 5 日上涨日成交额均值 vs 下跌日成交额均值(涨放/跌缩=承接好,
     涨缩/跌放=脆弱); 全市场上涨家数占比, 对比近 20 日中位。
  4) 高低位承接: 高位板块(近 20 日涨幅前 5)走弱时, 低位/防御板块(近 20 日
     涨幅后 10) RVOL 是否 ≥ 1.5; 有承接=轮动, 无承接=撤退。

数据口径:
  - 行业: 申万一级 31 个板块, 个股映射 `data/sw_industry_map.json`(随仓库分发)。
    历史日频: kline_cache 个股收盘/成交额 + market_stats 流通市值权重,
    行业涨幅 = 成分股流通市值加权平均涨跌幅(与腾讯行业指数 zdf 相关性 0.95)。
  - 全市场历史: kline_cache 全股票成交额汇总 / 涨跌家数; 当日: 腾讯批量实时
    行情(qt.gtimg.cn, 全市场 ~5200 只, 0.5s)。盘中成交额用分段外推(与
    market_sentiment._amount_line 同口径: 开盘 30 分钟成交额占比 27.6%)估全天,
    标注「盘中初值」, 09:33 前后同比只作参考, 不单独用于定性。
  - 历史落盘: `data/fund_structure_history.json`(近 60 交易日, 每日滚动)。
    当日收盘后由 volume-price-scan 调 finalize_fund_structure() 写入最终值;
    盘中不写历史, 只更新 `data/fund_structure_daily.csv` 的「盘中初值」行。
  - 每日记录表: `data/fund_structure_daily.csv`(UTF-8-SIG, Excel 可直接打开):
    日期/全市场成交额/MA20/5日变化/上涨家数占比/Top3行业成交占比/
    近3日持续领涨板块数/涨跌量比 等。

阈值(先经验值, 跑 1-2 个月回测再校准):
  - 量能: MA20 5日变化 > +10% 放量; -2%~0 走平偏缩; ≤ -5% 缩量(历史 P25 约 -4.5%)
  - 集中度: Top3 占比 ≥ 41.5% 高集中(P75), ≤ 38.0% 低集中(P25)(31 行业口径)
  - 量价: 涨跌量比 ≥ 1.03 涨放/跌缩, ≤ 0.97 涨缩/跌放, 其余中性
  - 持续领涨: 近 3 日连续进入行业涨幅前 5, ≥1 个有主线
  - 承接: 低位/防御板块 RVOL ≥ 1.5
"""
from __future__ import annotations

import csv
import json
import logging
import os
import re
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("fund_structure")

PROJ = Path(__file__).resolve().parent.parent
MAP_PATH = PROJ / "data" / "sw_industry_map.json"
HISTORY_PATH = PROJ / "data" / "fund_structure_history.json"
DAILY_CSV_PATH = PROJ / "data" / "fund_structure_daily.csv"
DEFAULT_DB = str(PROJ / "qlib_pro_v16.db")

# --------------------------------------------------------------------------- #
# 阈值 (经验值, 见模块 docstring)
# --------------------------------------------------------------------------- #
OPEN_30_SHARE = 0.276       # 开盘 30 分钟成交额占全天比例(与 market_sentiment 一致)
MA_WINDOW = 20              # 量能 MA20
MA_CHANGE_DAYS = 5          # 对比 5 个交易日前
VOL_INCREASE_PCT = 10.0     # MA20 5日变化 > +10% → 放量/增量倾向
VOL_FLAT_LOW_PCT = -2.0     # 0 ~ -2% 走平; -2% ~ -5% 走平偏缩; ≤ -5% 缩量
VOL_SHRINK_PCT = -5.0
TOP3_HIGH_PCT = 41.5        # 高集中(P75, 31 行业口径)
TOP3_LOW_PCT = 38.0         # 低集中(P25)
TOP3_TREND_FLAT_PP = 0.5    # 5日变化 < ±0.5pp 视为走平
TOP3_TREND_DOWN_PP = -1.0   # 5日变化 ≤ -1.0pp 视为明显下降
PV_UP_RATIO = 1.03          # 上涨日成交额均值 / 下跌日成交额均值 ≥ 1.03 → 涨放/跌缩
PV_DOWN_RATIO = 0.97        # ≤ 0.97 → 涨缩/跌放
LEAD_DAYS = 3               # 近 3 日持续领涨
LEAD_TOP_N = 5              # 行业涨幅前 5
RVOL_THRESHOLD = 1.5        # 低位/防御板块承接阈值
HIGH_SECTOR_N = 5           # 近 20 日涨幅前 5 为高位板块
LOW_SECTOR_N = 10           # 近 20 日涨幅后 10 为低位/防御板块
HISTORY_KEEP_DAYS = 60      # 落盘保留近 60 交易日
ZB_QUALITY_BAD = 0.30      # 炸板率 ≥30% 视为赚钱效应质量差(接力脆弱)
ETF_PULSE_MIN = 3          # ≥3 只宽基 ETF 同步脉冲才叫「大资金脉冲」(与 market_sentiment 一致)

DAILY_CSV_FIELDS = [
    "日期", "全市场成交额(亿)", "MA20(亿)", "5日变化(%)", "上涨家数占比(%)",
    "上涨占比20日中位(%)", "Top3行业成交占比(%)", "Top3占比5日变化(pp)",
    "近3日持续领涨板块数", "涨跌量比", "Top3行业", "近3日持续领涨板块",
    "量能状态", "量价状态", "定性", "数据时点", "更新时间",
]


# --------------------------------------------------------------------------- #
# 基础工具
# --------------------------------------------------------------------------- #
def _disable_proxy() -> None:
    for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
              "all_proxy", "ALL_PROXY"):
        os.environ.pop(k, None)


def _tx_symbol(code: str) -> Optional[str]:
    if code.startswith(("60", "68", "9")):
        return "sh" + code
    if code.startswith(("00", "30", "20")):
        return "sz" + code
    if code.startswith(("8", "4")) or code.startswith("92"):
        return "bj" + code
    return None


def load_industry_map(path: Optional[Path] = None) -> Dict:
    """读取申万一级映射(随仓库分发); 失败返回空结构。"""
    p = Path(path or MAP_PATH)
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        c2i = d.get("code2ind") or {}
        boards = d.get("boards") or {}
        if not c2i and boards:
            c2i = {c: ind for ind, cs in boards.items() for c in cs}
        return {"code2ind": c2i, "boards": boards,
                "updated_at": d.get("updated_at") or ""}
    except Exception as e:
        logger.warning("[fund_structure] load industry map error: %s", e)
        return {"code2ind": {}, "boards": {}, "updated_at": ""}


def load_weights(db_path: Optional[str] = None) -> Dict[str, float]:
    """最新 market_stats 快照的流通市值权重(元)。失败返回空 dict(回退等权)。"""
    p = db_path or os.environ.get("MOMENTUM_DB_PATH") or DEFAULT_DB
    if not os.path.exists(p):
        return {}
    con = sqlite3.connect(p)
    try:
        r = con.execute(
            "SELECT MAX(trade_date) FROM market_stats").fetchone()
        if not r or not r[0]:
            return {}
        rows = con.execute(
            "SELECT code, circ_mv FROM market_stats WHERE trade_date=?",
            (r[0],)).fetchall()
        return {c: float(v) for c, v in rows
                if c and v is not None and float(v) > 0}
    except Exception as e:
        logger.warning("[fund_structure] load weights error: %s", e)
        return {}
    finally:
        con.close()


def traded_minutes(now: Optional[datetime] = None) -> int:
    """连续竞价已交易分钟数(0~240)。"""
    now = now or datetime.now()
    cur = now.hour * 60 + now.minute
    am_s, am_e = 9 * 60 + 30, 11 * 60 + 30
    pm_s, pm_e = 13 * 60, 15 * 60
    if cur <= am_s:
        return 0
    traded = min(cur, am_e) - am_s
    if cur >= pm_s:
        traded += min(cur, pm_e) - pm_s
    return max(0, min(240, traded))


# 开盘前 30 分钟累计成交额占全天比例曲线(经验值):
#   开盘 30 分钟合计占全天 27.6%(与 market_sentiment 一致), 但分钟分布极端前置
#   (实测 2026-12-17 沪+深: 09:33 已走完前 30 分钟累计量的 ~25%, 线性会低估
#    开盘几分钟占比 → 外推全天严重高估)。前 30 分钟按实测曲线归一化后插值。
_OPEN30_CUM_POINTS = [
    (0, 0.0), (1, 0.038), (3, 0.068), (5, 0.091), (10, 0.141),
    (15, 0.180), (20, 0.215), (25, 0.243), (30, OPEN_30_SHARE),
]


def amount_profile_fraction(traded: int) -> float:
    """已交易分钟对应的全天成交额累计占比。

    ≤30 分钟: 实测开盘曲线插值(开盘 30 分钟合计仍为 27.6%);
    >30 分钟: 30 分钟后按均匀速率线性外推(与 market_sentiment 同口径)。
    """
    if traded is None:
        return 0.0
    traded = max(0, min(240, int(traded)))
    if traded <= 30:
        pts = _OPEN30_CUM_POINTS
        for (m1, v1), (m2, v2) in zip(pts, pts[1:]):
            if traded <= m2:
                if m2 == m1:
                    return v2
                return v1 + (v2 - v1) * (traded - m1) / (m2 - m1)
        return OPEN_30_SHARE
    return OPEN_30_SHARE + (1.0 - OPEN_30_SHARE) * (traded - 30) / 210.0


def _is_after_close(now: Optional[datetime] = None) -> bool:
    now = now or datetime.now()
    return now.hour >= 15


# --------------------------------------------------------------------------- #
# 实时全市场行情 (腾讯批量, 与 market_stats_store 同源)
# --------------------------------------------------------------------------- #
def fetch_live_quotes(codes: Optional[List[str]] = None,
                      timeout: float = 10.0,
                      workers: int = 8) -> Dict[str, Dict[str, float]]:
    """批量抓全市场实时行情 → {code: {"pct": 涨跌幅%, "amount": 成交额(元)}}。

    腾讯 qt.gtimg.cn 字段: p[2]=代码 p[32]=涨跌幅% p[37]=成交额(万元)。
    全市场 ~5200 只 / 87 批 / 8 线程约 0.5s。失败返回已抓到的部分(可能空)。
    """
    import requests
    _disable_proxy()
    if codes is None:
        codes = sorted(load_industry_map()["code2ind"].keys())
    if not codes:
        return {}
    syms = [s for s in (_tx_symbol(c) for c in codes) if s]
    if not syms:
        return {}
    chunks = [syms[i:i + 60] for i in range(0, len(syms), 60)]
    sess = requests.Session()
    sess.headers.update({"User-Agent": "Mozilla/5.0",
                         "Referer": "https://gu.qq.com/"})

    def _get(chunk: List[str]) -> str:
        for _ in range(2):
            try:
                r = sess.get("https://qt.gtimg.cn/q=" + ",".join(chunk),
                             timeout=timeout)
                return r.content.decode("gbk", "replace")
            except Exception:
                time.sleep(0.2)
        return ""

    try:
        with ThreadPoolExecutor(max_workers=workers) as ex:
            texts = list(ex.map(_get, chunks))
    except Exception as e:
        logger.warning("[fund_structure] live quotes thread error: %s", e)
        return {}
    out: Dict[str, Dict[str, float]] = {}
    for txt in texts:
        for line in (txt or "").split("\n"):
            if '="' not in line:
                continue
            p = line.split('="', 1)[1].rstrip('";\n ').split("~")
            if len(p) < 40:
                continue
            try:
                code = p[2].strip()
                if not code:
                    continue
                out[code] = {"pct": float(p[32]),
                             "amount": float(p[37]) * 1e4}
            except (TypeError, ValueError):
                continue
    return out


# --------------------------------------------------------------------------- #
# 日度聚合 (历史/当日共用同一套加权口径)
# --------------------------------------------------------------------------- #
def _weighted_pct(items: List[Tuple[float, float, float]],
                  weights: Dict[str, float]) -> Optional[float]:
    """items: [(code, pct, weight_fallback)] → 流通市值加权平均涨幅(%)。"""
    num = den = 0.0
    for code, pct, w in items:
        if pct is None:
            continue
        wt = weights.get(code) or w or 0.0
        if wt <= 0:
            wt = 1.0
        num += wt * pct
        den += wt
    return (num / den) if den > 0 else None


def _aggregate_day(records: Dict[str, Dict[str, float]],
                   code2ind: Dict[str, str],
                   weights: Dict[str, float]) -> Dict:
    """由个股 {code: {pct, amount}} 聚合当日市场与行业结构。

    records 中 pct 为百分数(如 -1.2 表示 -1.2%), amount 单位元。
    """
    total_amount = sum(max(0.0, float(v.get("amount") or 0)) for v in records.values())
    # 上涨家数占比: 分母 = 有有效行情的总家数(含平盘), 分子 = 涨幅>0
    valid = [(c, v.get("pct")) for c, v in records.items()
             if v.get("pct") is not None]
    n_total = len(valid)
    n_up = sum(1 for _, p in valid if p > 0)
    up_ratio = (n_up / n_total) if n_total else None

    med_w = 0.0
    ws = sorted(weights.values())
    if ws:
        med_w = ws[len(ws) // 2]
    mkt_items = [(c, v.get("pct"), med_w) for c, v in records.items()
                 if v.get("pct") is not None]
    market_pct = _weighted_pct(mkt_items, weights)

    ind_items: Dict[str, List[Tuple[str, float, float]]] = {}
    ind_amount: Dict[str, float] = {}
    for c, v in records.items():
        ind = code2ind.get(c)
        if not ind:
            continue
        amt = max(0.0, float(v.get("amount") or 0))
        ind_amount[ind] = ind_amount.get(ind, 0.0) + amt
        if v.get("pct") is not None:
            ind_items.setdefault(ind, []).append((c, v["pct"], med_w))
    ind_pct: Dict[str, float] = {}
    for ind, items in ind_items.items():
        p = _weighted_pct(items, weights)
        if p is not None:
            ind_pct[ind] = p

    ranked_amt = sorted(ind_amount.items(), key=lambda x: -x[1])
    top3 = ranked_amt[:3]
    top3_share = (sum(a for _, a in top3) / total_amount) if total_amount > 0 else None
    top5_gainers = [ind for ind, _ in
                    sorted(ind_pct.items(), key=lambda x: -x[1])[:LEAD_TOP_N]]
    return {
        "total_amount": total_amount,
        "up_ratio": up_ratio,
        "n_total": n_total,
        "n_up": n_up,
        "market_pct": market_pct,
        "top3_share": top3_share,
        "top3_industries": [ind for ind, _ in top3],
        "top5_gainers": top5_gainers,
        "industry_amount": ind_amount,
        "industry_pct": ind_pct,
    }


# --------------------------------------------------------------------------- #
# 历史引导 (本地 kline_cache 回填近 60 交易日) + 落盘
# --------------------------------------------------------------------------- #
def bootstrap_history(days: int = HISTORY_KEEP_DAYS,
                      db_path: Optional[str] = None,
                      write: bool = True) -> List[Dict]:
    """从本地 kline_cache + 行业映射 + 流通市值权重 回填历史日度结构。

    只在本地(DB 可用时)使用; CI 直接读取随仓库分发的
    data/fund_structure_history.json, 不依赖 CI 库的 kline_cache 覆盖度。
    """
    import numpy as np
    import pandas as pd

    p = db_path or os.environ.get("MOMENTUM_DB_PATH") or DEFAULT_DB
    mp = load_industry_map()
    code2ind = mp["code2ind"]
    if not code2ind:
        raise RuntimeError("行业映射为空(data/sw_industry_map.json 缺失)")
    weights = load_weights(p)
    con = sqlite3.connect(p)
    try:
        dates = [r[0] for r in con.execute(
            "SELECT DISTINCT trade_date FROM kline_cache "
            "ORDER BY trade_date DESC LIMIT ?", (days + 10,)).fetchall()]
        if not dates:
            return []
        start = dates[-1]
        df = pd.read_sql(
            "SELECT code, trade_date, close, volume, amount FROM kline_cache "
            "WHERE trade_date >= ? ORDER BY code, trade_date", con,
            params=(start,))
    finally:
        con.close()
    if df.empty:
        return []
    df["prev"] = df.groupby("code")["close"].shift(1)
    df["pct"] = (df["close"] / df["prev"] - 1.0) * 100.0
    # 异常值清洗: kline_cache 为不复权价, 除权/拆股/脏数据会产生 ±40%+ 跳变
    # (如 688256 2026-12-14 +4638%); 剔除 |pct|>35% 不参与涨幅/家数统计,
    # 成交额仍保留(仅影响行业占比分母, 不引入涨幅失真)。
    df.loc[df["pct"].abs() > 35.0, "pct"] = None
    df["valid"] = df["pct"].notna() & (df["volume"] > 0)
    rows: List[Dict] = []
    for dt, g in df.groupby("trade_date"):
        recs: Dict[str, Dict[str, float]] = {}
        for c, pct, vol, amt in zip(g["code"], g["pct"], g["volume"], g["amount"]):
            a = float(amt) if pd.notna(amt) else 0.0
            if not (vol > 0) or pd.isna(pct):
                recs[str(c)] = {"pct": None, "amount": a}
            else:
                recs[str(c)] = {"pct": float(pct), "amount": a}
        agg = _aggregate_day(recs, code2ind, weights)
        rows.append({"date": str(dt), **agg})
    rows.sort(key=lambda r: r["date"])
    rows = rows[-days:]
    if write:
        save_history(rows)
    return rows


def load_history(path: Optional[Path] = None) -> List[Dict]:
    p = Path(path or HISTORY_PATH)
    try:
        d = json.loads(p.read_text(encoding="utf-8"))
        rows = d.get("rows") if isinstance(d, dict) else d
        return list(rows or [])
    except Exception:
        return []


def save_history(rows: List[Dict], path: Optional[Path] = None) -> None:
    p = Path(path or HISTORY_PATH)
    rows = sorted(rows, key=lambda r: r["date"])[-HISTORY_KEEP_DAYS:]
    p.parent.mkdir(parents=True, exist_ok=True)
    payload = {
        "version": 1,
        "updated_at": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
        "note": "资金结构判别日度历史(全市场成交额/涨跌家数/31个申万一级行业成交额与加权涨幅)",
        "rows": rows,
    }
    p.write_text(json.dumps(payload, ensure_ascii=False, separators=(",", ":")),
                 encoding="utf-8")


# --------------------------------------------------------------------------- #
# 核心计算
# --------------------------------------------------------------------------- #
def _safe_float(v) -> Optional[float]:
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _median(vals: List[float]) -> Optional[float]:
    v = sorted(x for x in vals if x is not None)
    if not v:
        return None
    n = len(v)
    return v[n // 2] if n % 2 else (v[n // 2 - 1] + v[n // 2]) / 2.0


def compute_metrics(hist_rows: List[Dict], today: Dict,
                    now: Optional[datetime] = None,
                    after_close: Optional[bool] = None) -> Dict:
    """由历史日度行(不含今日) + 今日行 计算全部指标与定性。

    纯函数, 不抓网络、不写盘, 便于单元测试。
    """
    now = now or datetime.now()
    if after_close is None:
        after_close = _is_after_close(now)
    today_date = today["date"]
    hist = sorted([r for r in hist_rows if r.get("date") and r["date"] < today_date],
                  key=lambda r: r["date"])
    rows = hist + [today]
    amounts = [_safe_float(r.get("total_amount")) or 0.0 for r in rows]
    n = len(rows)

    # ---- 1) 量能趋势: 全市场成交额 MA20 当期 vs 5 日前 ----
    ma20 = ma20_prev5 = ma20_chg = None
    if n >= MA_WINDOW + MA_CHANGE_DAYS:
        w_now = amounts[-MA_WINDOW:]
        w_prev = amounts[-(MA_WINDOW + MA_CHANGE_DAYS):-MA_CHANGE_DAYS]
        ma20 = sum(w_now) / MA_WINDOW
        ma20_prev5 = sum(w_prev) / MA_WINDOW
        if ma20_prev5 > 0:
            ma20_chg = (ma20 / ma20_prev5 - 1.0) * 100.0
    elif n >= 5:
        # 历史不足 25 日时退化为 5 日均值差, 但标记为近似口径
        a_now = sum(amounts[-5:]) / 5.0
        a_prev = sum(amounts[-10:-5]) / 5.0 if n >= 10 else 0.0
        ma20 = a_now
        ma20_prev5 = a_prev or None
        ma20_chg = ((a_now / a_prev - 1.0) * 100.0) if a_prev > 0 else None

    _ts = str(today.get("price_ts") or "")
    early = bool(today.get("provisional") and _ts and _ts <= "09:35")
    if ma20_chg is None:
        vol_state, vol_desc = "数据不足", "数据不足"
    elif ma20_chg > VOL_INCREASE_PCT:
        vol_state, vol_desc = "放量", "放量→增量倾向"
    elif ma20_chg >= 0:
        vol_state, vol_desc = "走平", "走平→存量格局"
    elif ma20_chg >= VOL_SHRINK_PCT:
        vol_state, vol_desc = "走平偏缩", "走平偏缩→存量格局"
    else:
        vol_state, vol_desc = "缩量", "缩量→存量/缩量格局"
    vol_rule = ("放量" if vol_state == "放量"
                else "缩量" if vol_state == "缩量" else "走平")
    if early and vol_rule != "走平":
        # 09:35 前成交额预估/同比只作参考, 不单独用于定性
        vol_rule = "走平"

    # ---- 2) 集中度与主线 ----
    top3_share = _safe_float(today.get("top3_share"))   # 0~1
    prev_rows_for_share = hist
    top3_prev5 = None
    if len(prev_rows_for_share) >= 5:
        top3_prev5 = _safe_float(prev_rows_for_share[-5].get("top3_share"))
    top3_chg_pp = None
    if top3_share is not None and top3_prev5 is not None:
        top3_chg_pp = (top3_share - top3_prev5) * 100.0
    if top3_share is None:
        conc_level, conc_high, conc_low = "数据不足", False, False
    else:
        share_pct = top3_share * 100.0
        if share_pct >= TOP3_HIGH_PCT:
            conc_level = "高集中"
        elif share_pct <= TOP3_LOW_PCT:
            conc_level = "低集中"
        else:
            conc_level = "中性"
        if conc_level == "高集中" and top3_chg_pp is not None \
                and top3_chg_pp <= TOP3_TREND_DOWN_PP:
            conc_level = "中性"
        conc_high = conc_level == "高集中"
        conc_low = (conc_level == "低集中") or (
            top3_chg_pp is not None and top3_chg_pp <= TOP3_TREND_DOWN_PP
            and conc_level != "高集中")
        if top3_chg_pp is not None and top3_chg_pp < -TOP3_TREND_FLAT_PP:
            share_trend = "↓"
        elif top3_chg_pp is not None and top3_chg_pp > TOP3_TREND_FLAT_PP:
            share_trend = "↑"
        else:
            share_trend = "→"
    if top3_share is None:
        share_trend = "→"

    # 近 3 日持续领涨板块数(今日 + 前 2 个交易日 的行业涨幅前 5 交集)
    lead_sectors: List[str] = []
    lead_count = None
    if len(rows) >= LEAD_DAYS:
        sets = [set(r.get("top5_gainers") or []) for r in rows[-LEAD_DAYS:]]
        if all(sets):
            lead_sectors = sorted(set.intersection(*sets))
            lead_count = len(lead_sectors)
    has_main = bool(lead_count and lead_count >= 1)

    # ---- 3) 量价与广度 ----
    pv_ratio = None
    pv_state = "数据不足"
    if len(rows) >= 2:
        win = rows[-5:] if len(rows) >= 5 else rows
        up_amts = [_safe_float(r.get("total_amount")) or 0.0
                   for r in win if (_safe_float(r.get("market_pct")) or 0.0) > 0]
        dn_amts = [_safe_float(r.get("total_amount")) or 0.0
                   for r in win if (_safe_float(r.get("market_pct")) or 0.0) <= 0]
        if up_amts and dn_amts:
            ua = sum(up_amts) / len(up_amts)
            da = sum(dn_amts) / len(dn_amts)
            if da > 0:
                pv_ratio = ua / da
                if pv_ratio >= PV_UP_RATIO:
                    pv_state = "涨放/跌缩"
                elif pv_ratio <= PV_DOWN_RATIO:
                    pv_state = "涨缩/跌放"
                else:
                    pv_state = "中性"
        else:
            pv_state = "中性(单边日)"
    up_ratio = _safe_float(today.get("up_ratio"))
    prev_up = [_safe_float(r.get("up_ratio")) for r in hist[-20:]]
    prev_up = [x for x in prev_up if x is not None]
    up_median20 = _median(prev_up)

    # ---- 4) 高低位承接: 高位(20日涨幅前5)走弱时低位/防御(后10) RVOL ----
    low_rvol = None
    high_avg_pct = None
    high_sectors: List[str] = []
    low_sectors: List[str] = []
    if len(rows) >= 21:
        accum: Dict[str, float] = {}
        for r in rows[-21:-1]:   # 前 20 个交易日累计涨幅(不含今日)
            for ind, p in (r.get("industry_pct") or {}).items():
                p = _safe_float(p)
                if p is not None:
                    accum[ind] = accum.get(ind, 100.0) * (1.0 + p / 100.0)
        if accum:
            ranked = sorted(accum.items(), key=lambda x: -x[1])
            high_sectors = [ind for ind, _ in ranked[:HIGH_SECTOR_N]]
            low_sectors = [ind for ind, _ in ranked[-LOW_SECTOR_N:]]
            today_ip = today.get("industry_pct") or {}
            hp = [_safe_float(today_ip.get(i)) for i in high_sectors]
            hp = [x for x in hp if x is not None]
            high_avg_pct = sum(hp) / len(hp) if hp else None
            # 低位/防御板块 RVOL = 今日预估成交额 / 前5日均额
            avg5: Dict[str, float] = {}
            for ind in low_sectors:
                vals = [_safe_float(r.get("industry_amount", {}).get(ind))
                        for r in rows[-6:-1]]
                vals = [x for x in vals if x is not None and x > 0]
                if vals:
                    avg5[ind] = sum(vals) / len(vals)
            today_ia = today.get("industry_amount") or {}
            # 盘中: 用市场整体外推系数把行业部分成交额折算为全天口径
            est_scale = _safe_float(today.get("est_scale")) or 1.0
            rvols = []
            for ind in low_sectors:
                cur = _safe_float(today_ia.get(ind))
                if cur is not None and avg5.get(ind, 0) > 0:
                    rvols.append((cur * est_scale) / avg5[ind])
            if rvols:
                low_rvol = sum(rvols) / len(rvols)
    high_outflow = (high_avg_pct is not None and high_avg_pct < 0)
    low_holding = (low_rvol is not None and low_rvol >= RVOL_THRESHOLD)

    # ---- 定性规则 ----
    breadth_weak = bool(
        up_ratio is not None and up_median20 is not None
        and up_ratio < up_median20 - 0.05 and up_ratio < 0.45)
    breadth_repair = bool(
        up_ratio is not None and up_median20 is not None
        and up_ratio >= up_median20 + 0.05 and up_ratio >= 0.50)
    # 赚钱效应质量: 炸板率 ≥30% 或 ST涨停占比超历史P90 → 普涨/抱团含金量低
    zb_rate = _safe_float(today.get("zb_rate"))
    st_ratio_high = bool(today.get("st_ratio_high"))
    quality_bad = bool((zb_rate is not None and zb_rate >= ZB_QUALITY_BAD)
                       or st_ratio_high)
    verdict, verdict_short, verdict_note = classify_structure(
        vol_rule, vol_state, conc_high, conc_low, has_main, pv_state,
        lead_count, top3_chg_pp, top3_share, low_holding,
        breadth_weak=breadth_weak, breadth_repair=breadth_repair,
        quality_bad=quality_bad)
    _prov = today.get("provisional")
    return {
        "date": today_date,
        "provisional": (bool(_prov) if _prov is not None else not after_close),
        "early": early,
        "price_ts": today.get("price_ts") or now.strftime("%H:%M"),
        "total_amount_est": today.get("total_amount"),
        "total_amount_partial": today.get("total_amount_partial"),
        "est_scale": today.get("est_scale"),
        "ma20": ma20,
        "ma20_prev5": ma20_prev5,
        "ma20_chg5_pct": ma20_chg,
        "vol_state": vol_state,
        "vol_desc": vol_desc,
        "top3_share": top3_share,
        "top3_share_pct": (top3_share * 100.0) if top3_share is not None else None,
        "top3_prev5_pct": (top3_prev5 * 100.0) if top3_prev5 is not None else None,
        "top3_chg_pp": top3_chg_pp,
        "share_trend": share_trend,
        "top3_industries": today.get("top3_industries") or [],
        "conc_level": conc_level,
        "conc_high": conc_high,
        "conc_low": conc_low,
        "lead_sectors": lead_sectors,
        "lead_count": lead_count,
        "has_main": has_main,
        "pv_state": pv_state,
        "pv_ratio": pv_ratio,
        "up_ratio": up_ratio,
        "up_ratio_pct": (up_ratio * 100.0) if up_ratio is not None else None,
        "up_median20": up_median20,
        "up_median20_pct": (up_median20 * 100.0) if up_median20 is not None else None,
        "low_rvol": low_rvol,
        "high_avg_pct": high_avg_pct,
        "high_outflow": high_outflow,
        "low_holding": low_holding,
        "vol_rule": vol_rule,
        "breadth_weak": breadth_weak,
        "breadth_repair": breadth_repair,
        "zb_rate": zb_rate,
        "st_ratio_high": st_ratio_high,
        "quality_bad": quality_bad,
        "verdict": verdict,
        "verdict_short": verdict_short,
        "verdict_note": verdict_note,
        "is_retreat": verdict_short in ("资金撤退", "存量撤退倾向"),
    }


def classify_structure(vol_rule: str, vol_state: str, conc_high: bool,
                       conc_low: bool, has_main: bool, pv_state: str,
                       lead_count: Optional[int], top3_chg_pp: Optional[float],
                       top3_share: Optional[float],
                       low_holding: bool,
                       breadth_weak: bool = False,
                       breadth_repair: bool = False,
                       quality_bad: bool = False) -> Tuple[str, str, str]:
    """三行定性规则(顺序: 增量试探 → 存量抱团 → 撤退 → 存量轮动)。

    关键口径(修订):
      - 「增量试探/结构性进攻」只在 量能放量(MA20 5日 > +10%) + 高集中 +
        有持续主线 + 涨放/跌缩 时成立; 量能走平/缩量时不能称"增量"。
      - 量能走平 + 高集中 + 有主线 + 涨放/跌缩 → 「存量资金局部抱团/结构性进攻」
        (short=存量抱团): 钱向主线集中、情绪修复, 但非增量普涨、也非系统性撤退。
      - 质量差(炸板率高/ST炒壳)时在 note 里明确: 广度修复但含金量低、主线接力脆弱。
      - 缩量 + 低集中 + 无主线 + 涨缩/跌放 → 资金撤退/系统性降仓;
        其余缩量/走平 + 低集中/无主线 → 存量轮动(偏撤退/纯轮动)。
    """
    declining = (top3_chg_pp is not None and top3_chg_pp <= -0.3)
    # 1) 增量试探: 必须放量
    if vol_rule == "放量" and conc_high and has_main and pv_state == "涨放/跌缩":
        if breadth_weak:
            return ("结构性轮动/分歧（指数虚红）", "存量轮动",
                    "指数虚红、上涨家数占比明显低于近20日中位，非普涨型增量")
        if quality_bad:
            return ("增量试探/结构性进攻（主线质量差）", "增量试探",
                    "量能放大+主线集中，但炸板率高/ST炒壳，赚钱效应不健康、只低吸不追高")
        return ("增量试探/结构性进攻", "增量试探",
                "量能放大(MA20 5日显著抬升)+主线集中+涨放跌缩，有增量资金迹象")
    # 2) 存量抱团: 量能走平下的高集中+主线+涨放跌缩(不是增量)
    if vol_rule in ("走平",) and conc_high and has_main and pv_state == "涨放/跌缩":
        if breadth_weak:
            return ("结构性轮动/分歧（指数虚红）", "存量轮动",
                    "指数虚红、上涨家数占比明显低于近20日中位，非普涨型增量")
        if quality_bad and breadth_repair:
            return ("存量资金局部抱团/结构性进攻", "存量抱团",
                    "量能走平→存量格局，非增量试探；广度修复但炸板率高/ST炒壳、"
                    "含金量低，非健康普涨；只低吸不追高，也非系统性撤退")
        if quality_bad:
            return ("存量资金局部抱团/结构性进攻", "存量抱团",
                    "量能走平→存量格局，非增量试探；主线质量差/接力脆弱，只低吸不追高")
        if breadth_repair:
            return ("存量资金局部抱团/结构性进攻", "存量抱团",
                    "量能走平→存量格局，非增量试探；广度修复、资金向主线集中抱团")
        return ("存量资金局部抱团/结构性进攻", "存量抱团",
                "量能走平→存量格局，非增量试探；资金向主线集中局部抱团")
    # 3) 资金撤退
    if vol_rule == "缩量" and conc_low and not has_main \
            and pv_state == "涨缩/跌放":
        return ("资金撤退/系统性降仓", "资金撤退",
                "缩量+无持续主线+涨缩跌放，属存量撤退倾向、应系统性降仓")
    # 4) 存量轮动/偏撤退
    if vol_rule in ("缩量", "走平") and (conc_low or not conc_high) \
            and not has_main:
        if pv_state == "涨缩/跌放" and (declining or lead_count == 0) \
                and vol_rule != "放量":
            return ("存量轮动偏撤退", "存量撤退倾向",
                    "钱在换座位但低位承接不足，未见增量")
        return ("存量轮动：钱在换座位，未离场", "存量轮动",
                "钱在换座位、未离场，属存量博弈")
    if conc_high and has_main and pv_state == "涨放/跌缩":
        # 放量但广度弱/其他组合: 结构集中但量价未共振
        return ("结构性轮动/分歧", "存量轮动", "有主线但量能未确认，等待确认")
    if not has_main and pv_state == "涨缩/跌放" and vol_rule != "放量":
        return ("存量轮动偏撤退", "存量撤退倾向",
                "钱在换座位但低位承接不足，未见增量")
    if conc_high and has_main:
        return ("结构性轮动/分歧", "存量轮动", "有主线但量价未共振，等待确认")
    return ("存量轮动/分歧，待确认", "存量轮动", "信号分歧，待量价确认")


# --------------------------------------------------------------------------- #
# 当日行构造 + 历史更新 + 每日记录表
# --------------------------------------------------------------------------- #
def _make_today_row(live: Dict[str, Dict[str, float]],
                    code2ind: Dict[str, str], weights: Dict[str, float],
                    now: datetime, after_close: bool) -> Dict:
    agg = _aggregate_day(live, code2ind, weights)
    partial = agg["total_amount"]
    traded = traded_minutes(now)
    if after_close or traded >= 240:
        est_amount, est_scale, provisional = partial, 1.0, False
    else:
        frac = amount_profile_fraction(max(1, traded))
        if frac > 0 and partial > 0:
            est_scale = 1.0 / frac
            est_amount = partial * est_scale
        else:
            est_scale, est_amount = 1.0, partial
        provisional = True
    return {
        "date": now.strftime("%Y-%m-%d"),
        **agg,
        "total_amount_partial": partial,
        "total_amount": est_amount,
        "est_scale": est_scale,
        "provisional": provisional,
        "price_ts": now.strftime("%H:%M"),
    }


def research_today(now: Optional[datetime] = None,
                   live: Optional[Dict[str, Dict[str, float]]] = None,
                   code2ind: Optional[Dict[str, str]] = None,
                   weights: Optional[Dict[str, float]] = None,
                   after_close: Optional[bool] = None) -> Optional[Dict]:
    """抓取/注入实时行情 + 读历史 → 返回今日行(供 compute_metrics)。"""
    now = now or datetime.now()
    if after_close is None:
        after_close = _is_after_close(now)
    mp = load_industry_map()
    if code2ind is None:
        code2ind = mp["code2ind"]
    if not code2ind:
        return None
    if weights is None:
        weights = load_weights()
    if live is None:
        live = fetch_live_quotes(list(code2ind.keys()))
    if not live:
        return None
    return _make_today_row(live, code2ind, weights, now, after_close)


def build_fund_structure(now: Optional[datetime] = None,
                         live: Optional[Dict[str, Dict[str, float]]] = None,
                         hist_rows: Optional[List[Dict]] = None,
                         code2ind: Optional[Dict[str, str]] = None,
                         weights: Optional[Dict[str, float]] = None,
                         update_csv: bool = True,
                         update_history: bool = False,
                         market_quality: Optional[Dict] = None) -> Dict:
    """对外总入口: 返回资金结构判别 dict(含 "available" 与 "lines")。

    update_csv: 更新每日记录表(盘中写「盘中初值」, 收盘写「收盘」)。
    update_history: 收盘后(或 bootstrap) 把当日最终行写入历史 JSON; 盘中忽略。
    market_quality: 可选涨跌停池质量 {"zb_rate": 炸板率0~1, "st_ratio_high": bool},
      用于判断赚钱效应质量(炸板率高/ST炒壳 → 普涨含金量低、主线接力脆弱)。
    """
    now = now or datetime.now()
    after_close = _is_after_close(now)
    base = {"available": False, "date": now.strftime("%Y-%m-%d"),
            "provisional": not after_close}
    try:
        if hist_rows is None:
            hist_rows = load_history()
        today = research_today(now=now, live=live, code2ind=code2ind,
                               weights=weights, after_close=after_close)
        if not today:
            base["error"] = "实时行情/行业映射缺失"
            return base
        if market_quality:
            today["zb_rate"] = _safe_float(market_quality.get("zb_rate"))
            today["st_ratio_high"] = bool(market_quality.get("st_ratio_high"))
        metrics = compute_metrics(hist_rows, today, now=now,
                                  after_close=after_close)
        metrics["available"] = True
        metrics["lines"] = render_structure_lines(metrics)
        if update_csv:
            try:
                update_daily_csv(metrics, today)
            except Exception as e:
                logger.warning("[fund_structure] update csv error: %s", e)
        if update_history and after_close:
            try:
                persist_today_history(today)
            except Exception as e:
                logger.warning("[fund_structure] update history error: %s", e)
        return metrics
    except Exception as e:
        logger.warning("[fund_structure] build error: %s", e)
        base["error"] = str(e)
        return base


def persist_today_history(today: Dict) -> None:
    """把今日最终行合并进历史 JSON(同日期覆盖; 盘中行不调用)。"""
    rows = [r for r in load_history() if r.get("date") != today["date"]]
    rows.append(today)
    save_history(rows)


def _quality_from_limit_brief() -> Optional[Dict]:
    """从涨跌停池简报提取赚钱效应质量字段(炸板率/ST涨停占比超P90)。"""
    try:
        try:
            from momentum.tools.limit_board import build_brief
        except Exception:
            from tools.limit_board import build_brief
        lim = build_brief() or {}
        zt = lim.get("zt") or 0
        zb = lim.get("zb") or 0
        tot = zt + zb
        return {"zb_rate": (zb / tot) if tot > 0 else None,
                "st_ratio_high": bool(lim.get("st_ratio_high"))}
    except Exception as e:
        logger.warning("[fund_structure] load limit brief quality failed: %s", e)
        return None


def finalize_fund_structure(now: Optional[datetime] = None) -> Dict:
    """收盘后固化(volume-price-scan 15:30 调用): 用完整实时行情写历史+CSV。"""
    now = now or datetime.now()
    if not _is_after_close(now):
        logger.info("[fund_structure] finalize skipped: before close")
        return {"available": False, "error": "before close"}
    mq = _quality_from_limit_brief()
    return build_fund_structure(now=now, update_csv=True, update_history=True,
                                market_quality=mq)


def quality_notes(m: Dict) -> str:
    """赚钱效应质量差的证据串, 如 '炸板率39%、ST涨停占比超P90'; 质量正常返回 ''。"""
    if not m:
        return ""
    parts = []
    zb = _safe_float(m.get("zb_rate"))
    if zb is not None and zb >= ZB_QUALITY_BAD:
        parts.append(f"炸板率{zb:.0%}")
    if m.get("st_ratio_high"):
        parts.append("ST涨停占比超P90")
    return "、".join(parts)


def apply_market_context(m: Dict, limit: Optional[Dict] = None,
                         national: Optional[Dict] = None,
                         index: Optional[Dict] = None,
                         intraday_yoy_pct: Optional[float] = None) -> Dict:
    """渲染前补齐涨跌停池质量/ETF脉冲/盘中同比, 并据质量重算定性。

    生产调用方 position_monitor 已把质量字段传给 build_fund_structure;
    本函数兜底用于 render_report 内联标注(例如传入手工 structure 或单测)。
    """
    if not m or not m.get("available"):
        return m
    out = dict(m)
    lim = limit or {}
    zb_rate = _safe_float(out.get("zb_rate"))
    st_ratio_high = bool(out.get("st_ratio_high"))
    if lim:
        zb = lim.get("zb") or 0
        zt = lim.get("zt") or 0
        tot = (zt or 0) + zb
        if zb_rate is None and tot > 0:
            zb_rate = zb / tot
        if lim.get("st_ratio_high"):
            st_ratio_high = True
    out["zb_rate"] = zb_rate
    out["st_ratio_high"] = st_ratio_high
    out["quality_bad"] = bool(
        (zb_rate is not None and zb_rate >= ZB_QUALITY_BAD) or st_ratio_high)
    if national is not None:
        out["etf_n_pulse"] = national.get("n_pulse_etf", 0)
    if intraday_yoy_pct is not None:
        out["intraday_yoy_pct"] = intraday_yoy_pct
    # 广度标记(上游 compute_metrics 已算; 手工 dict 用 up_ratio 兜底)
    up = _safe_float(out.get("up_ratio"))
    if up is not None:
        med = _safe_float(out.get("up_median20"))
        if med is not None:
            if "breadth_weak" not in out:
                out["breadth_weak"] = bool(up < med - 0.05 and up < 0.45)
            if "breadth_repair" not in out:
                out["breadth_repair"] = bool(up >= med + 0.05 and up >= 0.50)
    # 质量/广度变化后重算定性(需保留规则输入; 手工 fixture 无这些键则保持原判定)
    raw_ok = all(k in out for k in ("vol_rule", "conc_high", "conc_low",
                                    "has_main", "pv_state", "lead_count",
                                    "top3_chg_pp"))
    if raw_ok:
        v, short, note = classify_structure(
            out["vol_rule"], out.get("vol_state", ""), out["conc_high"],
            out["conc_low"], out["has_main"], out["pv_state"],
            out["lead_count"], out["top3_chg_pp"],
            _safe_float(out.get("top3_share")), bool(out.get("low_holding")),
            breadth_weak=bool(out.get("breadth_weak")),
            breadth_repair=bool(out.get("breadth_repair")),
            quality_bad=out["quality_bad"])
        out["verdict"], out["verdict_short"], out["verdict_note"] = v, short, note
        out["is_retreat"] = short in ("资金撤退", "存量撤退倾向")
    return out


# --------------------------------------------------------------------------- #
# 渲染
# --------------------------------------------------------------------------- #
def _fmt_num(v: Optional[float], fmt: str = "{:.2f}", dash: str = "--") -> str:
    return dash if v is None else fmt.format(v)


def render_structure_lines(m: Dict) -> List[str]:
    """渲染 4 行: 标题(注明盘中初值/收盘) + 量能/集中度/量价 + 判别。"""
    if not m.get("available"):
        return [
            "🔀 资金结构判别（数据缺失）",
            "· 量能趋势：--",
            "· 集中度与主线：--",
            "· 量价与广度：--",
            "· 判别：数据不足，待补采",
        ]
    prov = bool(m.get("provisional"))
    header = ("🔀 资金结构判别（盘中初值）" if prov
              else "🔀 资金结构判别（收盘确认）")
    lines = [header]
    qual = quality_notes(m)
    quality_bad = bool(m.get("quality_bad")) or bool(qual)
    main_names = "、".join(m.get("lead_sectors") or []) or (
        (m.get("top3_industries") or [""])[0] or "")

    # --- 量能趋势: 走平/缩量时点明"非放量、ETF无脉冲 → 不构成增量证据" ---
    chg = m.get("ma20_chg5_pct")
    chg_s = "--" if chg is None else f"{chg:+.1f}%"
    vol_state = m.get("vol_state") or ""
    vol_suffix = ""
    if vol_state != "放量":
        yoy = _safe_float(m.get("intraday_yoy_pct"))
        n_pulse = m.get("etf_n_pulse")
        yoy_s = "" if yoy is None else f"盘中同比{yoy:+.1f}%"
        etf_s = ""
        if n_pulse is not None:
            n_pulse = int(n_pulse)
            if n_pulse >= ETF_PULSE_MIN:
                etf_s = f"{n_pulse}只ETF同步脉冲"
            elif n_pulse > 0:
                etf_s = f"ETF无脉冲(仅{n_pulse}只异动)"
            else:
                etf_s = "ETF无脉冲"
        tail = yoy_s + (("但" if (yoy_s and etf_s) else "") + etf_s)
        if tail:
            vol_suffix = f"；{tail}，不构成增量证据"
        else:
            vol_suffix = "；非放量，不构成增量证据"
    lines.append(
        f"· 量能趋势：成交额MA20 5日变化 {chg_s}（{m.get('vol_desc')}）{vol_suffix}")

    # --- 集中度与主线 ---
    top3 = m.get("top3_share_pct")
    top3_s = _fmt_num(top3, "{:.1f}%")
    delta = m.get("top3_chg_pp")
    delta_s = "" if delta is None else f"（近5日{m.get('share_trend')} {delta:+.1f}pp）"
    if delta is None:
        delta_s = f"（近5日{m.get('share_trend')}）"
    lead = m.get("lead_count")
    if lead is None:
        lead_s = "近3日持续领涨板块 --个"
        lead_tag = ""
    else:
        names = "、".join(m.get("lead_sectors") or [])
        if lead >= 1:
            lead_s = f"近3日持续领涨板块 {lead}个"
            lead_tag = f"（有主线{(':' + names) if names else ''}）"
        else:
            lead_s = "近3日持续领涨板块 0个"
            lead_tag = "（快速轮动/无主线）"
    main_arrow = ""
    if lead and lead >= 1:
        if quality_bad:
            main_arrow = (f" → 资金向{main_names or '主线'}集中，有局部主线，"
                          f"但{qual}，主线质量差/接力脆弱")
        else:
            main_arrow = f" → 资金向{main_names or '主线'}集中，有局部主线"
    elif quality_bad:
        main_arrow = f" → {qual}，赚钱效应质量差、接力脆弱"
    lines.append(
        f"· 集中度与主线：Top3行业成交占比 {top3_s}{delta_s}；{lead_s}{lead_tag}{main_arrow}")

    # --- 量价与广度 ---
    pv_ratio = m.get("pv_ratio")
    ratio_s = "" if pv_ratio is None else f"（量比{pv_ratio:.2f}）"
    up_pct = m.get("up_ratio_pct")
    med = m.get("up_median20_pct")
    up_s = _fmt_num(up_pct, "{:.0f}%")
    med_s = _fmt_num(med, "{:.0f}%")
    breadth_s = ""
    if m.get("breadth_repair"):
        if quality_bad:
            breadth_s = f"→ 广度修复，但含金量低（{qual}），非健康普涨"
        else:
            breadth_s = "→ 广度修复（偏普涨）"
    elif m.get("breadth_weak"):
        breadth_s = "→ 广度走弱（指数虚红，非普涨）"
    lines.append(
        f"· 量价与广度：近5日 {m.get('pv_state')}{ratio_s}；"
        f"上涨家数占比 {up_s}（近20日中位 {med_s}）"
        + (f" {breadth_s}" if breadth_s else ""))

    # --- 判别 ---
    verdict = m.get("verdict")
    note = m.get("verdict_note") or ""
    rvol = m.get("low_rvol")
    hold_s = ""
    if rvol is not None:
        if m.get("high_outflow"):
            hold_s = (f"；低位/防御RVOL {rvol:.2f}"
                      f"({'≥1.5 有承接' if rvol >= RVOL_THRESHOLD else '<1.5 承接不足'})")
        elif m.get("is_retreat"):
            hold_s = (f"；低位/防御RVOL {rvol:.2f}"
                      f"({'有承接' if rvol >= RVOL_THRESHOLD else '承接不足'})")
    early_note = ""
    if prov and (m.get("early") or (m.get("price_ts") and m["price_ts"] <= "09:35")):
        early_note = "（早盘09:33同比仅作参考，不单独定性）"
    lines.append(f"· 判别：{verdict}——{note}{hold_s}{early_note}")
    return lines


_SHORT_DISPLAY = {
    "存量抱团": "存量结构性抱团/情绪修复",
}


def cross_conclusion_text(m: Dict) -> str:
    """核心定性里的一句交叉结论: 量能X+集中度X+量价X+广度X → 定性。"""
    if not m or not m.get("available"):
        return ""
    vol = m.get("vol_state") or "--"
    if vol == "走平偏缩":
        vol_s = "走平偏缩"
    else:
        vol_s = vol
    delta = m.get("top3_chg_pp")
    if delta is not None and delta > 0.3:
        conc_s = "上升"
    elif delta is not None and delta < -0.3:
        conc_s = "下降"
    else:
        conc_s = "走平"
    pv = (m.get("pv_state") or "--").replace("/", "")
    breadth_s = ""
    if m.get("breadth_repair"):
        breadth_s = "+广度修复"
    elif m.get("breadth_weak"):
        breadth_s = "+广度走弱"
    short = m.get("verdict_short") or "--"
    display = _SHORT_DISPLAY.get(short, short)
    if short == "存量抱团":
        tail = "，非增量普涨，非系统性撤退"
    elif short == "增量试探":
        tail = "，有增量资金迹象"
    elif short == "存量撤退倾向":
        tail = "，钱在换座位但承接不足"
    elif short == "资金撤退":
        tail = "，应系统性降仓"
    else:
        tail = ""
    return (f"· 交叉结论：量能{vol_s}+集中度{conc_s}+量价{pv}{breadth_s}"
            f" → {display}{tail}")


# --------------------------------------------------------------------------- #
# 每日记录表 CSV
# --------------------------------------------------------------------------- #
def update_daily_csv(m: Dict, today: Optional[Dict] = None,
                     path: Optional[Path] = None) -> None:
    """写入/更新每日记录表。盘中只覆盖当日行(标盘中初值), 收盘写最终值。

    已存在当日「收盘」行时, 不被后续盘中行覆盖(幂等保护)。
    """
    if not m or not m.get("available"):
        return
    p = Path(path or DAILY_CSV_PATH)
    p.parent.mkdir(parents=True, exist_ok=True)
    date = m["date"]
    stage = "盘中初值" if m.get("provisional") else "收盘"
    top3_names = "、".join(m.get("top3_industries") or [])
    lead_names = "、".join(m.get("lead_sectors") or [])
    row = {
        "日期": date,
        "全市场成交额(亿)": _fmt_num(
            (m.get("total_amount_est") or 0) / 1e8 if m.get("total_amount_est") else None,
            "{:.1f}", ""),
        "MA20(亿)": _fmt_num(
            (m.get("ma20") or 0) / 1e8 if m.get("ma20") else None, "{:.1f}", ""),
        "5日变化(%)": _fmt_num(m.get("ma20_chg5_pct"), "{:+.2f}", ""),
        "上涨家数占比(%)": _fmt_num(m.get("up_ratio_pct"), "{:.1f}", ""),
        "上涨占比20日中位(%)": _fmt_num(m.get("up_median20_pct"), "{:.1f}", ""),
        "Top3行业成交占比(%)": _fmt_num(m.get("top3_share_pct"), "{:.1f}", ""),
        "Top3占比5日变化(pp)": _fmt_num(m.get("top3_chg_pp"), "{:+.2f}", ""),
        "近3日持续领涨板块数": ("" if m.get("lead_count") is None
                               else str(m.get("lead_count"))),
        "涨跌量比": _fmt_num(m.get("pv_ratio"), "{:.3f}", ""),
        "Top3行业": top3_names,
        "近3日持续领涨板块": lead_names,
        "量能状态": m.get("vol_state") or "",
        "量价状态": m.get("pv_state") or "",
        "定性": m.get("verdict") or "",
        "数据时点": stage,
        "更新时间": datetime.now().strftime("%Y-%m-%d %H:%M"),
    }
    rows: List[Dict] = []
    if p.exists():
        try:
            with open(p, "r", encoding="utf-8-sig", newline="") as f:
                rows = [dict(r) for r in csv.DictReader(f)]
        except Exception:
            rows = []
    existing = next((r for r in rows if r.get("日期") == date), None)
    if existing and existing.get("数据时点") == "收盘" and stage == "盘中初值":
        return  # 已有收盘终值, 不用盘中初值覆盖
    rows = [r for r in rows if r.get("日期") != date]
    rows.append(row)
    rows.sort(key=lambda r: r.get("日期") or "")
    with open(p, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=DAILY_CSV_FIELDS,
                           extrasaction="ignore")
        w.writeheader()
        for r in rows:
            w.writerow({k: r.get(k, "") for k in DAILY_CSV_FIELDS})


# --------------------------------------------------------------------------- #
# CLI
# --------------------------------------------------------------------------- #
def main(argv=None) -> int:
    import argparse
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    ap = argparse.ArgumentParser(description="资金结构判别(盘中雷达新增块)")
    ap.add_argument("--bootstrap", action="store_true",
                    help="用本地 kline_cache 回填近60交易日历史并重建每日记录表")
    ap.add_argument("--days", type=int, default=HISTORY_KEEP_DAYS)
    ap.add_argument("--print", dest="do_print", action="store_true",
                    help="抓实时行情并打印判别块(不落盘)")
    ap.add_argument("--finalize", action="store_true",
                    help="收盘后固化当日最终值到历史+CSV")
    ap.add_argument("--show-history", action="store_true")
    a = ap.parse_args(argv)
    if a.bootstrap:
        rows = bootstrap_history(days=a.days, write=True)
        print(f"[bootstrap] {len(rows)} 日历史 → {HISTORY_PATH.name}")
        # 重建每日记录表(从最后一日起, 需要前 25 日作窗口)
        try:
            DAILY_CSV_PATH.unlink()
        except OSError:
            pass
        for i in range(len(rows)):
            sub = rows[:i]
            m = compute_metrics(sub, rows[i], after_close=True)
            # bootstrap 行没有 est 字段, 用日终成交额补
            m["available"] = True
            m["total_amount_est"] = rows[i].get("total_amount")
            m["provisional"] = False
            update_daily_csv(m)
        print(f"[bootstrap] 每日记录表重建 → {DAILY_CSV_PATH.name}")
        return 0
    if a.do_print:
        m = build_fund_structure(update_csv=False)
        print("\n".join(m.get("lines") or []))
        if m.get("available"):
            print(cross_conclusion_text(m))
            print(f"[raw] vol={m['vol_state']} conc={m['conc_level']} "
                  f"top3={m['top3_share_pct']:.1f}% d={m['top3_chg_pp']} "
                  f"lead={m['lead_count']} pv={m['pv_state']}({m['pv_ratio']}) "
                  f"up={m['up_ratio_pct']:.1f}% med={m['up_median20_pct']} "
                  f"rvol={m['low_rvol']}")
        return 0
    if a.finalize:
        m = finalize_fund_structure()
        print("\n".join(m.get("lines") or ["finalize failed"]))
        return 0
    if a.show_history:
        rows = load_history()
        print(f"{len(rows)} rows: {rows[-1]['date'] if rows else '-'}")
        return 0
    ap.print_help()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
