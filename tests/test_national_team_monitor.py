# -*- coding: utf-8 -*-
"""national_team_monitor 国家队护盘监控单元测试 (纯逻辑, 不依赖网络)。"""
import pytest

from tools.national_team_monitor import (
    detect_pulse, calc_daily_metrics, evaluate_one, _tx_symbol,
    PULSE_MULT, PULSE_SKIP_MIN,
)


def test_tx_symbol():
    assert _tx_symbol("510300") == "sh510300"
    assert _tx_symbol("600519") == "sh600519"
    assert _tx_symbol("159915") == "sz159915"
    assert _tx_symbol("000001") == "sz000001"


def _make_minute(ratios):
    """构造分时数据: 传入每分钟量(手), 前 PULSE_SKIP_MIN 分钟填充正常量。"""
    # 开盘前 PULSE_SKIP_MIN 分钟 + 传入的盘中分钟
    base = 10000
    seq = [base] * (PULSE_SKIP_MIN + 1)  # 首分钟累计基准
    cum = base * (PULSE_SKIP_MIN + 1)
    out = []
    for r in ratios:
        cum += int(base * r)
        out.append((f"{9 + (len(out) // 60):02d}{len(out) % 60:02d}", cum, 0.0))
    return out


def test_detect_pulse_no_pulse():
    """盘中量平稳(均 1x), 不应触发脉冲。"""
    minute = _make_minute([1.0] * 50)
    r = detect_pulse(minute)
    assert r["pulse"] is False


def test_detect_pulse_triggers():
    """盘中某分钟量达 8x, 应触发脉冲。"""
    ratios = [1.0] * 50
    ratios[20] = 8.0  # 第20分钟突然放量
    minute = _make_minute(ratios)
    r = detect_pulse(minute)
    assert r["pulse"] is True
    assert r["max_ratio"] >= PULSE_MULT


def test_detect_pulse_skips_open():
    """开盘前 PULSE_SKIP_MIN 分钟的巨量不应算脉冲(自然放量)。"""
    minute = _make_minute([1.0] * 50)
    # 开盘首分钟(索引0)是自然放量, 但 detect_pulse 应剔除它
    r = detect_pulse(minute)
    # 首分钟在 per_min 里是 minute[1]-minute[0], 属于被剔除的开盘段
    assert r["pulse"] is False


def test_calc_daily_metrics_insufficient():
    """K线不足 21 条返回 (None, None)。"""
    kl = [["2026-01-01", "1", "1", "1", "1", "100"]] * 10
    assert calc_daily_metrics(kl, 1000) == (None, None)


def test_evaluate_one_signals():
    """合成信号: 量比高 + 正溢价 应产生信号。"""
    rt = {"name": "测试ETF", "price": 4.0, "vol": 100000,
          "vol_ratio": 3.5, "premium": 0.5, "iopv": 3.98}
    kl = []
    minute = []
    r = evaluate_one("510300", rt, kl, minute)
    assert any("量比" in s for s in r["signals"])
    assert any("溢价" in s for s in r["signals"])


def test_evaluate_one_no_signal():
    """量比/溢价都正常, 不应产生信号。"""
    rt = {"name": "测试ETF", "price": 4.0, "vol": 1000,
          "vol_ratio": 0.8, "premium": -0.1, "iopv": 4.0}
    r = evaluate_one("510300", rt, [], [])
    assert r["signals"] == []
