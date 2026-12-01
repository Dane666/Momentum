# -*- coding: utf-8 -*-
"""national_team_monitor 国家队护盘监控单元测试 (纯逻辑, 不依赖网络)。"""
import pytest

from tools.national_team_monitor import (
    detect_pulse, calc_daily_metrics, evaluate_one, _tx_symbol,
    score_linkage, classify_tiers, _pos_desc,
    PULSE_MULT, PULSE_SKIP_MIN,
)


def test_tx_symbol():
    assert _tx_symbol("510300") == "sh510300"
    assert _tx_symbol("600519") == "sh600519"
    assert _tx_symbol("159915") == "sz159915"
    assert _tx_symbol("000001") == "sz000001"


def _make_minute(ratios):
    """构造分时数据: 传入每分钟量(手), 前 PULSE_SKIP_MIN 分钟填充正常量。"""
    base = 10000
    seq = [base] * (PULSE_SKIP_MIN + 1)
    cum = base * (PULSE_SKIP_MIN + 1)
    out = []
    for r in ratios:
        cum += int(base * r)
        out.append((f"{9 + (len(out) // 60):02d}{len(out) % 60:02d}", cum, 0.0))
    return out


def test_detect_pulse_no_pulse():
    minute = _make_minute([1.0] * 50)
    r = detect_pulse(minute)
    assert r["pulse"] is False


def test_detect_pulse_triggers():
    ratios = [1.0] * 50
    ratios[20] = 8.0
    minute = _make_minute(ratios)
    r = detect_pulse(minute)
    assert r["pulse"] is True
    assert r["max_ratio"] >= PULSE_MULT


def test_detect_pulse_skips_open():
    minute = _make_minute([1.0] * 50)
    r = detect_pulse(minute)
    assert r["pulse"] is False


def test_detect_pulse_tail_flag():
    """尾盘(14:30后)脉冲应打 tail_pulse 标记。"""
    # 构造分钟序列: 前 30 分钟正常量, 最后 1 分钟(尾盘 14:50)巨量 12x。
    # 注意: 单个巨量分钟会拉高均量, 需足够大倍数才能突破 PULSE_MULT 阈值。
    base = 10000
    minute = []
    acc = 0
    for i in range(30):
        acc += base
        minute.append((f"14{10 + i:02d}", acc, 0.0))   # 14:10~14:39
    acc += base * 12
    minute.append(("1450", acc, 0.0))                   # 尾盘 14:50 巨量 12x
    r = detect_pulse(minute)
    assert r["pulse"] is True
    assert r["tail_pulse"] is True
    assert r["peak_time"] == "1450"


def test_detect_pulse_not_tail():
    """盘中(14:30前)脉冲不应打尾盘标记。"""
    base = 10000
    minute = []
    acc = 0
    for i in range(30):
        acc += base
        minute.append((f"10{10 + i:02d}", acc, 0.0))   # 10:10~10:39
    acc += base * 12
    minute.append(("1040", acc, 0.0))                   # 10:40 巨量(盘中)
    r = detect_pulse(minute)
    assert r["pulse"] is True
    assert r["tail_pulse"] is False


def test_calc_daily_metrics_insufficient():
    kl = [["2026-01-01", "1", "1", "1", "1", "100"]] * 10
    assert calc_daily_metrics(kl, 1000) == (None, None)


def test_evaluate_one_signals():
    rt = {"name": "测试ETF", "price": 4.0, "vol": 100000,
          "vol_ratio": 3.5, "premium": 0.5, "iopv": 3.98}
    r = evaluate_one("510300", rt, [], [])
    assert any("量比" in s for s in r["signals"])
    assert any("溢价" in s for s in r["signals"])


def test_evaluate_one_no_signal():
    rt = {"name": "测试ETF", "price": 4.0, "vol": 1000,
          "vol_ratio": 0.8, "premium": -0.1, "iopv": 4.0}
    r = evaluate_one("510300", rt, [], [])
    assert r["signals"] == []


def test_evaluate_one_tier():
    """梯队分类: 量比≥5主攻 / 2~5托底 / <2按兵不动。"""
    rt_attack = {"name": "A", "price": 4.0, "vol": 1000,
                 "vol_ratio": 6.0, "premium": 0.0, "iopv": 4.0}
    rt_hold = {"name": "B", "price": 4.0, "vol": 1000,
               "vol_ratio": 3.0, "premium": 0.0, "iopv": 4.0}
    rt_calm = {"name": "C", "price": 4.0, "vol": 1000,
               "vol_ratio": 0.5, "premium": 0.0, "iopv": 4.0}
    assert evaluate_one("510300", rt_attack, [], [])["tier"] == "主攻方向"
    assert evaluate_one("510300", rt_hold, [], [])["tier"] == "托底方向"
    assert evaluate_one("510300", rt_calm, [], [])["tier"] == "按兵不动"


def _mk_result(vol_ratio, pulse=False, premium=0.0):
    return {"vol_ratio": vol_ratio, "premium": premium, "price_pos": 0.3,
            "pulse": {"pulse": pulse, "tail_pulse": False}}


def test_score_linkage_extreme():
    """≥5 只强异动 → 极度异常(高置信度护盘)。"""
    res = [_mk_result(3.5) for _ in range(6)] + [_mk_result(0.5) for _ in range(3)]
    s = score_linkage(res)
    assert s["level"] == "extreme"
    assert s["n_active"] == 6


def test_score_linkage_calm():
    """0~1 只异动 → 平稳。"""
    res = [_mk_result(0.5) for _ in range(9)]
    s = score_linkage(res)
    assert s["level"] == "calm"


def test_score_linkage_normal():
    """2~4 只异动 → 一般异动。"""
    res = [_mk_result(3.5), _mk_result(4.0)] + [_mk_result(0.5) for _ in range(7)]
    s = score_linkage(res)
    assert s["level"] == "normal"


def test_score_linkage_empty():
    s = score_linkage([])
    assert s["level"] == "calm"


def test_classify_tiers():
    res = [_mk_result(6.0), _mk_result(3.0), _mk_result(0.5)]
    for r in res:
        r["tier"] = ("主攻方向" if r["vol_ratio"] >= 5
                     else "托底方向" if r["vol_ratio"] >= 2 else "按兵不动")
        r["code"] = "510300"
        r["name"] = "测试"
    tiers = classify_tiers(res)
    assert len(tiers["主攻方向"]) == 1
    assert len(tiers["托底方向"]) == 1
    assert len(tiers["按兵不动"]) == 1


def test_pos_desc():
    assert "底部" in _pos_desc(0.2)
    assert "中低位" in _pos_desc(0.35)
    assert "中高位" in _pos_desc(0.55)
    assert "顶部" in _pos_desc(0.8)
    assert _pos_desc(None) == "未知"
