# -*- coding: utf-8 -*-
"""资金结构判别(盘中雷达新增块)单元测试 — 纯逻辑/注入数据, 不依赖网络。"""
import csv
import os
import tempfile
from datetime import datetime, timedelta

import pytest

from tools.fund_structure import (
    classify_structure, compute_metrics, render_structure_lines,
    cross_conclusion_text, build_fund_structure, update_daily_csv,
    DAILY_CSV_FIELDS, amount_profile_fraction, traded_minutes,
    apply_market_context,
)


def _hist(n=30, total=1000e8, up=0.45, mkt=0.1, top3=0.40,
          top5=None, base_date="2026-11-01"):
    """构造 n 个交易日历史行(升序)。"""
    d0 = datetime.strptime(base_date, "%Y-%m-%d")
    rows = []
    cur = d0
    top5 = top5 or ["电子", "计算机", "机械设备", "医药生物", "银行"]
    while len(rows) < n:
        if cur.weekday() < 5:
            rows.append({
                "date": cur.strftime("%Y-%m-%d"),
                "total_amount": total,
                "up_ratio": up,
                "market_pct": mkt,
                "top3_share": top3,
                "top3_industries": ["电子", "计算机", "机械设备"],
                "top5_gainers": list(top5),
                "industry_amount": {"电子": 100e8, "计算机": 50e8,
                                    "机械设备": 40e8, "银行": 20e8},
                "industry_pct": {"电子": 0.5, "计算机": 0.3,
                                 "机械设备": 0.1, "银行": -0.2},
            })
        cur += timedelta(days=1)
    return rows


def _today(date="2026-12-17", total=1000e8, up=0.41, mkt=0.2,
           top3=0.37, top5=None, provisional=None):
    return {
        "date": date,
        "total_amount": total,
        "total_amount_partial": total,
        "est_scale": 1.0,
        "up_ratio": up,
        "market_pct": mkt,
        "top3_share": top3,
        "top3_industries": ["电子", "计算机", "机械设备"],
        "top5_gainers": top5 or ["电子", "计算机", "机械设备", "医药生物", "银行"],
        "industry_amount": {"电子": 100e8, "计算机": 50e8,
                            "机械设备": 40e8, "银行": 20e8},
        "industry_pct": {"电子": 0.5, "计算机": 0.3,
                         "机械设备": 0.1, "银行": -0.2},
        "provisional": provisional,
        "price_ts": "10:30",
    }


# --------------------------------------------------------------------------- #
# 定性规则
# --------------------------------------------------------------------------- #
def test_classify_offensive():
    """只有放量(MA20 5日 >+10%)才叫增量试探。"""
    v, short, note = classify_structure(
        "放量", "放量", True, False, True, "涨放/跌缩",
        lead_count=2, top3_chg_pp=0.8, top3_share=0.43, low_holding=True)
    assert v == "增量试探/结构性进攻"
    assert short == "增量试探"


def test_classify_flat_volume_is_not_increment():
    """量能走平→存量格局: 高集中+主线+涨放跌缩只能叫存量抱团, 不能叫增量试探。"""
    v, short, note = classify_structure(
        "走平", "走平", True, False, True, "涨放/跌缩",
        lead_count=1, top3_chg_pp=2.1, top3_share=0.467, low_holding=False,
        breadth_repair=True, quality_bad=False)
    assert v == "存量资金局部抱团/结构性进攻"
    assert short == "存量抱团"
    assert "非增量试探" in note
    assert "增量试探" not in v


def test_classify_flat_volume_quality_bad_breadth_repair():
    """炸板率/ST质量差 + 广度修复: note 写明含金量低、非健康普涨、只低吸不追高。"""
    v, short, note = classify_structure(
        "走平", "走平", True, False, True, "涨放/跌缩",
        lead_count=1, top3_chg_pp=2.1, top3_share=0.467, low_holding=False,
        breadth_repair=True, quality_bad=True)
    assert short == "存量抱团"
    assert "含金量低" in note and "非健康普涨" in note
    assert "只低吸不追高" in note
    assert "也非系统性撤退" in note


def test_classify_offensive_breadth_weak_is_index_fake_red():
    """指数虚红(上涨家数占比明显低于中位): 不判增量进攻。"""
    v, short, note = classify_structure(
        "走平", "走平", True, False, True, "涨放/跌缩",
        lead_count=1, top3_chg_pp=0.5, top3_share=0.43,
        low_holding=False, breadth_weak=True)
    assert "增量" not in v
    assert "指数虚红" in v
    assert short == "存量轮动"


def test_classify_retreat():
    v, short, note = classify_structure(
        "缩量", "缩量", False, True, False, "涨缩/跌放",
        lead_count=0, top3_chg_pp=-1.2, top3_share=0.36, low_holding=False)
    assert v == "资金撤退/系统性降仓"
    assert short == "资金撤退"
    assert "存量撤退倾向" in note


def test_classify_rotation_tilt_retreat():
    """模板示例: 走平偏缩 + Top3↓ + 持续领涨0 + 涨缩/跌放 → 存量轮动偏撤退。"""
    v, short, note = classify_structure(
        "走平", "走平偏缩", False, True, False, "涨缩/跌放",
        lead_count=0, top3_chg_pp=-1.5, top3_share=0.37, low_holding=False)
    assert v == "存量轮动偏撤退"
    assert short == "存量撤退倾向"
    assert "低位承接不足" in note


def test_classify_rotation_plain():
    v, short, note = classify_structure(
        "走平", "走平", False, True, False, "中性",
        lead_count=0, top3_chg_pp=-0.2, top3_share=0.38, low_holding=True)
    assert v.startswith("存量轮动")
    assert "偏撤退" not in v
    assert short == "存量轮动"


# --------------------------------------------------------------------------- #
# 指标计算
# --------------------------------------------------------------------------- #
def test_compute_metrics_core_values():
    hist = _hist(30, total=1000e8)
    # 让 20 日均值比 5 日前低 3%: 最近 20 日中把 5 日前的窗口抬高
    # 直接构造: hist 总量 1000; today 900 → 简单核对公式
    today = _today(total=900e8, up=0.41, top3=0.37)
    m = compute_metrics(hist, today, now=datetime(2026, 12, 17, 10, 30),
                        after_close=False)
    amounts = [r["total_amount"] for r in hist] + [900e8]
    exp_now = sum(amounts[-20:]) / 20
    exp_prev = sum(amounts[-25:-5]) / 20
    assert m["ma20"] == pytest.approx(exp_now)
    assert m["ma20_prev5"] == pytest.approx(exp_prev)
    assert m["ma20_chg5_pct"] == pytest.approx((exp_now / exp_prev - 1) * 100)
    # 集中度 5 日变化: 今日 37% vs 5 个交易日前 40% → -3.0pp ↓
    assert m["top3_share_pct"] == pytest.approx(37.0)
    assert m["top3_chg_pp"] == pytest.approx(-3.0)
    assert m["share_trend"] == "↓"
    assert m["conc_low"] is True
    # 上涨家数占比 & 20 日中位
    assert m["up_ratio_pct"] == pytest.approx(41.0)
    assert m["up_median20_pct"] == pytest.approx(45.0)
    assert m["lead_count"] == 5
    assert m["has_main"] is True
    assert m["provisional"] is True


def test_compute_metrics_volume_price_breadth():
    hist = _hist(30)
    # 近 5 日: 构造 2 个上涨日(额小) + 3 个下跌日(额大) → 涨缩/跌放
    for r in hist[-5:]:
        r["market_pct"] = -0.5
        r["total_amount"] = 1200e8
    hist[-5]["market_pct"] = 0.5
    hist[-5]["total_amount"] = 800e8
    hist[-4]["market_pct"] = 0.4
    hist[-4]["total_amount"] = 800e8
    today = _today(total=900e8, mkt=-0.3)
    m = compute_metrics(hist, today, after_close=True)
    # 近 5 日 = 1 个上涨日(800e8) + 3 个下跌日(1200e8) + 今日下跌(900e8)
    assert m["pv_ratio"] == pytest.approx(800.0 / ((1200 * 3 + 900) / 4))
    assert m["pv_state"] == "涨缩/跌放"
    assert m["provisional"] is False


def test_compute_metrics_lead_sectors_intersection():
    hist = _hist(30)
    hist[-1]["top5_gainers"] = ["电子", "计算机", "通信", "汽车", "银行"]
    hist[-2]["top5_gainers"] = ["电子", "计算机", "医药生物", "机械", "煤炭"]
    today = _today(top5=["电子", "计算机", "机械设备", "传媒", "食品饮料"])
    m = compute_metrics(hist, today, after_close=True)
    assert m["lead_sectors"] == ["电子", "计算机"]
    assert m["lead_count"] == 2
    assert m["has_main"] is True


def test_compute_metrics_rvol_and_holding():
    hist = _hist(30)
    # 让银行/机械设备为低位板块(20日累跌), 今日成交额放大
    for r in hist[:-1]:
        r["industry_pct"] = {"电子": 2.0, "计算机": 1.5,
                             "机械设备": -1.0, "银行": -1.0}
        r["industry_amount"] = {"电子": 100e8, "计算机": 50e8,
                                "机械设备": 30e8, "银行": 20e8}
    today = _today()
    today["industry_pct"] = {"电子": -1.0, "计算机": -0.5,
                             "机械设备": -0.2, "银行": 0.3}
    today["industry_amount"] = {"电子": 80e8, "计算机": 40e8,
                                "机械设备": 90e8, "银行": 60e8}
    m = compute_metrics(hist, today, after_close=True)
    # 低位/防御两板块(银行/机械设备) RVOL≈3, 高位(电子/计算机)走弱
    assert m["low_rvol"] > 1.5
    assert m["high_outflow"] is True
    assert m["low_holding"] is True


# --------------------------------------------------------------------------- #
# 渲染
# --------------------------------------------------------------------------- #
def test_render_lines_intraday_and_close():
    m = {
        "available": True, "provisional": True, "price_ts": "10:30",
        "date": "2026-12-17", "vol_state": "走平偏缩",
        "vol_desc": "走平偏缩→存量格局", "ma20_chg5_pct": -3.2,
        "top3_share_pct": 37.8, "top3_chg_pp": -1.6, "share_trend": "↓",
        "lead_count": 0, "lead_sectors": [], "pv_state": "涨缩/跌放",
        "pv_ratio": 0.94, "up_ratio_pct": 41.0, "up_median20_pct": 46.0,
        "verdict": "存量轮动偏撤退",
        "verdict_note": "钱在换座位但低位承接不足，未见增量",
        "low_rvol": 1.12, "high_outflow": True, "is_retreat": True,
    }
    lines = render_structure_lines(m)
    s = "\n".join(lines)
    assert lines[0] == "🔀 资金结构判别（盘中初值）"
    assert "量能趋势：成交额MA20 5日变化 -3.2%" in s
    assert "走平偏缩→存量格局" in s
    assert "Top3行业成交占比 37.8%（近5日↓ -1.6pp）" in s
    assert "近3日持续领涨板块 0个（快速轮动/无主线）" in s
    assert "近5日 涨缩/跌放（量比0.94）" in s
    assert "上涨家数占比 41%（近20日中位 46%）" in s
    assert "判别：存量轮动偏撤退" in s
    assert "承接不足" in s
    assert "盘中初值" in s

    m2 = dict(m, provisional=False, price_ts="15:05")
    lines2 = render_structure_lines(m2)
    assert lines2[0] == "🔀 资金结构判别（收盘确认）"


def test_render_missing_data_placeholder():
    lines = render_structure_lines({"available": False})
    s = "\n".join(lines)
    assert "数据缺失" in s
    assert "数据不足" in s


def test_cross_conclusion_text():
    m = {
        "available": True, "vol_state": "走平偏缩", "conc_high": False,
        "conc_low": True, "top3_chg_pp": -1.6, "pv_state": "涨缩/跌放",
        "verdict_short": "存量撤退倾向",
    }
    s = cross_conclusion_text(m)
    assert s.startswith("· 交叉结论：")
    assert "量能走平偏缩+集中度下降+量价涨缩跌放" in s
    assert "→ 存量撤退倾向" in s
    # 存量抱团: 交叉结论写成「存量结构性抱团/情绪修复，非增量普涨，非系统性撤退」
    m2 = {"available": True, "vol_state": "走平", "top3_chg_pp": 2.1,
          "pv_state": "涨放/跌缩", "verdict_short": "存量抱团",
          "breadth_repair": True}
    s2 = cross_conclusion_text(m2)
    assert "量能走平+集中度上升+量价涨放跌缩+广度修复" in s2
    assert "→ 存量结构性抱团/情绪修复，非增量普涨，非系统性撤退" in s2


def test_build_fund_structure_with_injected_live():
    """注入全市场实时行情(不触网): 盘中初值外推 + 结构完整。"""
    code2ind = {"600001": "电子", "600002": "银行", "000001": "计算机",
                "300001": "医药生物"}
    live = {
        "600001": {"pct": 2.0, "amount": 100e8},
        "600002": {"pct": -0.5, "amount": 300e8},
        "000001": {"pct": 1.0, "amount": 50e8},
        "300001": {"pct": -1.0, "amount": 50e8},
    }
    hist = _hist(30)
    m = build_fund_structure(now=datetime(2026, 12, 17, 10, 30),
                             live=live, hist_rows=hist,
                             code2ind=code2ind, weights={},
                             update_csv=False)
    assert m["available"] is True
    assert m["provisional"] is True
    # 09:30~10:30 = 60 分钟 → frac = 0.276 + 0.724*30/210
    frac = amount_profile_fraction(60)
    assert m["total_amount_est"] == pytest.approx(500e8 / frac)
    # 银行300+电子100+计算机50 = 450 / 全市场500 → 90%
    assert m["top3_share_pct"] == pytest.approx(90.0)
    assert m["top3_industries"][0] == "银行"
    assert m["up_ratio_pct"] == pytest.approx(50.0)
    assert any("🔀 资金结构判别" in x for x in m["lines"])


# --------------------------------------------------------------------------- #
# 每日记录表
# --------------------------------------------------------------------------- #
def test_update_daily_csv_and_final_protection():
    import pathlib
    p = pathlib.Path(tempfile.mkdtemp(prefix="fs_csv_")) / "daily.csv"
    m = {
        "available": True, "prov": True, "provisional": True,
        "date": "2026-12-17", "total_amount_est": 15000e8,
        "ma20": 15500e8, "ma20_chg5_pct": -1.2, "up_ratio_pct": 41.0,
        "up_median20_pct": 46.0, "top3_share_pct": 37.8,
        "top3_chg_pp": -1.6, "lead_count": 0, "pv_ratio": 0.94,
        "top3_industries": ["电子", "计算机", "机械设备"],
        "lead_sectors": [], "vol_state": "走平偏缩",
        "pv_state": "涨缩/跌放", "verdict": "存量轮动偏撤退",
    }
    update_daily_csv(m, path=p)
    with open(p, encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    assert list(rows[0].keys()) == DAILY_CSV_FIELDS
    assert rows[0]["日期"] == "2026-12-17"
    assert rows[0]["数据时点"] == "盘中初值"
    assert rows[0]["全市场成交额(亿)"] == "15000.0"
    # 收盘终值覆盖盘中初值
    m_final = dict(m, provisional=False, ma20_chg5_pct=-2.0)
    update_daily_csv(m_final, path=p)
    with open(p, encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    assert len(rows) == 1
    assert rows[0]["数据时点"] == "收盘"
    assert rows[0]["5日变化(%)"] == "-2.00"
    # 收盘终值不被后续盘中初值覆盖
    update_daily_csv(dict(m, ma20_chg5_pct=-9.9), path=p)
    with open(p, encoding="utf-8-sig") as f:
        rows = list(csv.DictReader(f))
    assert rows[0]["5日变化(%)"] == "-2.00"


def test_traded_minutes_and_profile():
    assert traded_minutes(datetime(2026, 12, 17, 9, 0)) == 0
    assert traded_minutes(datetime(2026, 12, 17, 9, 33)) == 3
    assert traded_minutes(datetime(2026, 12, 17, 10, 30)) == 60
    assert traded_minutes(datetime(2026, 12, 17, 12, 0)) == 120
    assert traded_minutes(datetime(2026, 12, 17, 15, 0)) == 240
    assert amount_profile_fraction(240) == pytest.approx(1.0)
    assert amount_profile_fraction(30) == pytest.approx(0.276)


# --------------------------------------------------------------------------- #
# 与情绪雷达整合
# --------------------------------------------------------------------------- #
def _mk_index():
    return {
        "000001": {"name": "上证指数", "chg_pct": -0.52, "amount": 88729626},
        "000300": {"name": "沪深300", "chg_pct": -0.78, "amount": 50762203},
        "399006": {"name": "创业板指", "chg_pct": -2.88, "amount": 50398207},
        "000688": {"name": "科创50", "chg_pct": -3.54, "amount": 11504550},
        "000016": {"name": "上证50", "chg_pct": -0.32, "amount": 14415379},
        "399001": {"name": "深证成指", "chg_pct": -1.37, "amount": 101226843},
    }


def _structure(retreat=True, available=True):
    if not available:
        return {"available": False}
    return {
        "available": True, "provisional": True, "price_ts": "10:30",
        "date": "2026-12-17", "vol_state": "缩量",
        "vol_desc": "缩量→存量/缩量格局", "ma20_chg5_pct": -5.8,
        "top3_share_pct": 36.2, "top3_chg_pp": -1.8, "share_trend": "↓",
        "conc_high": False, "conc_low": True, "lead_count": 0,
        "lead_sectors": [], "has_main": False, "pv_state": "涨缩/跌放",
        "pv_ratio": 0.92, "up_ratio_pct": 41.0, "up_median20_pct": 46.0,
        "verdict": "资金撤退/系统性降仓",
        "verdict_short": "资金撤退",
        "verdict_note": "缩量+无持续主线+涨缩跌放，属存量撤退倾向、应系统性降仓",
        "low_rvol": 1.1, "high_outflow": True, "low_holding": False,
        "is_retreat": retreat,
    }


def test_render_report_inserts_structure_between_sections():
    from tools.market_sentiment import render_report
    nat = {"level": "calm", "label": "x", "n_active": 0, "n_total": 9,
           "n_pulse_etf": 0}
    lim = {"zt": 10, "dt": 30, "delta_zt": 0, "delta_dt": 8,
           "zb": 5, "delta_zb": None, "trend_dt": "worsening",
           "dt_accel": True, "max_lb": 3,
           "themes": [("化学制药", 6), ("软件开发", 3)]}
    s = render_report(nat, lim, _mk_index(), structure=_structure())
    i_emo = s.index("📊 情绪与资金")
    i_str = s.index("🔀 资金结构判别")
    i_core = s.index("🚨 核心定性")
    assert i_emo < i_str < i_core
    assert "量能趋势" in s and "集中度与主线" in s and "量价与广度" in s
    assert "交叉结论：量能缩量+集中度下降+量价涨缩跌放 → 资金撤退" in s
    # 存量撤退倾向改写核心定性 + 题材不再写高切低
    assert "存量撤退倾向" in s
    assert "高切低" not in s


def test_render_report_structure_missing_placeholder():
    from tools.market_sentiment import render_report
    nat = {"level": "calm", "label": "x", "n_active": 0, "n_total": 9,
           "n_pulse_etf": 0}
    lim = {"zt": 50, "dt": 5, "delta_zt": 5, "delta_dt": 0, "zb": 3,
           "delta_zb": 0, "trend_dt": None}
    s = render_report(nat, lim, _mk_index(), structure=_structure(available=False))
    assert "🔀 资金结构判别（数据缺失）" in s
    assert "数据不足" in s


def test_render_report_without_structure_unchanged():
    """不传 structure 时保持原行为(离线单测兼容)。"""
    from tools.market_sentiment import render_report
    nat = {"level": "calm", "label": "x", "n_active": 0, "n_total": 9,
           "n_pulse_etf": 0}
    lim = {"zt": 65, "dt": 16, "delta_zt": 8, "delta_dt": 3,
           "zb": 38, "delta_zb": None, "trend_dt": "creeping",
           "max_lb": 5, "themes": [("化学制品", 4), ("汽车零部", 4)]}
    s = render_report(nat, lim, _mk_index())
    assert "资金结构判别" not in s
    assert "资金集中/局部抱团方向" in s
    assert "高切低" not in s
    # 进攻信号必须三条件同时成立(跌停≤10 + 指数翻红 + ETF脉冲/成交额趋势放大)
    assert "ETF出现脉冲/成交额趋势放大" in s
    assert "三者同时才视为托底成功" in s
    assert "当前仅满足" in s or "当前三项均未满足" in s


# --------------------------------------------------------------------------- #
# 定性修正(存量抱团/质量差/广度修复/进攻信号三条件)
# --------------------------------------------------------------------------- #
def _flat_main_metrics():
    return {
        "available": True, "provisional": True, "price_ts": "10:15",
        "date": "2026-12-17", "vol_state": "走平", "vol_desc": "走平→存量格局",
        "ma20_chg5_pct": 1.1, "top3_share_pct": 46.8, "top3_chg_pp": 2.2,
        "share_trend": "↑", "conc_high": True, "conc_low": False,
        "lead_count": 1, "lead_sectors": ["电子"], "has_main": True,
        "top3_industries": ["电子", "机械设备", "计算机"],
        "pv_state": "涨放/跌缩", "pv_ratio": 1.07,
        "up_ratio": 0.56, "up_median20": 0.37,
        "up_ratio_pct": 56.0, "up_median20_pct": 37.0,
        "breadth_repair": True, "breadth_weak": False,
        "zb_rate": 0.39, "st_ratio_high": True, "quality_bad": True,
        "etf_n_pulse": 0, "intraday_yoy_pct": 9.9,
        "low_rvol": None, "high_outflow": False, "low_holding": False,
    }


def test_apply_context_recomputes_verdict_with_quality():
    m = _flat_main_metrics()
    m.update({"vol_rule": "走平", "top3_share": 0.468})
    m.pop("verdict_short", None)
    out = apply_market_context(m, limit={"zt": 30, "zb": 15,
                                         "st_ratio_high": True},
                               national={"n_pulse_etf": 0})
    assert out["verdict_short"] == "存量抱团"
    assert out["verdict"] == "存量资金局部抱团/结构性进攻"
    assert "非增量试探" in out["verdict_note"]
    assert "含金量低" in out["verdict_note"]
    assert "非健康普涨" in out["verdict_note"]
    assert out["quality_bad"] is True
    assert out["etf_n_pulse"] == 0


def test_render_lines_flat_volume_quality_suffixes():
    m = _flat_main_metrics()
    v, short, note = classify_structure(
        "走平", "走平", True, False, True, "涨放/跌缩",
        lead_count=1, top3_chg_pp=2.2, top3_share=0.468, low_holding=False,
        breadth_repair=True, quality_bad=True)
    m.update({"verdict": v, "verdict_short": short, "verdict_note": note})
    s = "\n".join(render_structure_lines(m))
    assert "盘中同比+9.9%但ETF无脉冲，不构成增量证据" in s
    assert "资金向电子集中，有局部主线，但炸板率39%、ST涨停占比超P90，主线质量差/接力脆弱" in s
    assert "广度修复，但含金量低（炸板率39%、ST涨停占比超P90），非健康普涨" in s
    assert "判别：存量资金局部抱团/结构性进攻" in s
    assert "增量试探/结构性进攻" not in s


def test_watch_plan_requires_three_conditions():
    from tools.market_sentiment import _watch_plan
    lim = {"dt": 8, "zt": 30}
    idx_red = {"000001": {"chg_pct": 0.4}}
    idx_green = {"000001": {"chg_pct": -0.4}}
    calm = {"n_pulse_etf": 0}
    pulse = {"n_pulse_etf": 3}
    flat = {"vol_state": "走平", "intraday_yoy_pct": 5.0}
    # 仅满足跌停≤10 + 指数翻红, 无ETF脉冲/量能放大 → 不构成加仓
    t1 = _watch_plan(lim, False, national=calm, index=idx_red, structure=flat)
    assert "三者同时才视为托底成功" in t1
    assert "当前仅满足跌停8家≤10、指数翻红，不构成加仓条件" in t1
    # 三项全满足 → 托底成功
    t2 = _watch_plan(lim, False, national=pulse, index=idx_red, structure=flat)
    assert "当前三项同时满足，视为托底成功" in t2
    # 指数绿 + 仅跌停满足
    t3 = _watch_plan(lim, False, national=calm, index=idx_green, structure=flat)
    assert "当前仅满足跌停8家≤10，不构成加仓条件" in t3
    # 成交额趋势放大(放量)也算第三条件
    t4 = _watch_plan(lim, False, national=calm, index=idx_red,
                     structure={"vol_state": "放量", "intraday_yoy_pct": None})
    assert "当前三项同时满足" in t4


def test_render_report_repair_override_and_stock_guidance():
    from tools.market_sentiment import render_report
    nat = {"level": "calm", "label": "x", "n_active": 1, "n_total": 9,
           "n_pulse_etf": 0}
    lim = {"zt": 65, "dt": 5, "delta_zt": 5, "delta_dt": 0, "zb": 15,
           "delta_zb": None, "trend_dt": None, "max_lb": 3,
           "themes": [("消费电子", 5), ("通信设备", 3), ("半导体", 1)],
           "st_ratio_high": True}
    m = _flat_main_metrics()
    m.update({"verdict_short": "存量抱团",
              "verdict": "存量资金局部抱团/结构性进攻",
              "verdict_note": "量能走平→存量格局，非增量试探"})
    s = render_report(nat, lim, _mk_index(), structure=m)
    assert "【存量抱团 / 情绪修复】" in s
    assert "宽基ETF无脉冲" in s
    assert "说明广度修复，但炸板率39%、ST涨停占比超P90" in s
    assert "只做电子主线低位低吸，不追高标；ST/垃圾股不参与" in s
    assert "非增量普涨，非系统性撤退" in s
    assert "主线题材（资金集中/局部抱团方向）" in s
    assert "避险方向" not in s
    assert "高切低" not in s
