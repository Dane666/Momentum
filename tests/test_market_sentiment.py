# -*- coding: utf-8 -*-
"""market_sentiment 四象限交叉判断单元测试 (纯逻辑, 不依赖网络)。"""
import pytest

from tools.market_sentiment import (
    classify_quadrant, _sentiment_state, detect_anomalies, render_report,
    PANIC_DT_DELTA, PANIC_DT_TOTAL,
)


# --------------------------------------------------------------------------- #
# 情绪状态判定
# --------------------------------------------------------------------------- #
def test_sentiment_hot():
    """涨停多且增加 + 跌停少 → hot。"""
    assert _sentiment_state(80, 5, 25, -2) == "hot"


def test_sentiment_cold_panic():
    """半小时跌停增量 > 20 → cold(恶化)。"""
    assert _sentiment_state(30, 60, 0, 25) == "cold"


def test_sentiment_cold_total():
    """跌停总数 > 50 且涨停停滞 → cold。"""
    assert _sentiment_state(20, 55, -3, 0) == "cold"


def test_sentiment_frozen():
    """涨停少 + 跌停增加 → frozen(冰点)。"""
    assert _sentiment_state(10, 30, 0, 8) == "frozen"


def test_sentiment_warm():
    """跌停减少 → warm(回暖)。"""
    assert _sentiment_state(40, 20, 2, -5) == "warm"


def test_sentiment_first_run():
    """首测(无增量)退化为绝对水平。"""
    # 涨停 120 且跌停少 → 极佳
    assert _sentiment_state(120, 8, None, None) == "hot"
    # 涨停 80(活跃水平, 未达极佳) → 回暖
    assert _sentiment_state(80, 8, None, None) == "warm"
    # 跌停 60 → 恶化
    assert _sentiment_state(20, 60, None, None) == "cold"


def test_sentiment_turning_overrides_absolute():
    """拐点优先于数量: 跌停拐头向下, 即使绝对数仍高也判回暖而非恶化。"""
    # 跌停总数 45(仍高), 但趋势拐头向下 + 涨停修复
    assert _sentiment_state(50, 45, 3, -2, "turning", "repairing") == "warm"


def test_sentiment_converging():
    """恐慌收敛: 跌停降幅>30%, 即使绝对数>10也回暖。"""
    assert _sentiment_state(50, 20, 5, -8, "converging", None) == "warm"


def test_sentiment_surging_hot():
    """涨停跳增(情绪修复) + 跌停不增 → hot。"""
    assert _sentiment_state(70, 8, 25, 0, None, "surging") == "hot"


# --------------------------------------------------------------------------- #
# 四象限分类
# --------------------------------------------------------------------------- #
def _nat(level):
    return {"level": level, "label": "x", "n_active": 6, "n_total": 9,
            "n_pulse_etf": 0}


def _lim(zt=50, dt=20, dz=None, dd=None):
    return {"zt": zt, "dt": dt, "delta_zt": dz, "delta_dt": dd,
            "zb": 5, "delta_zb": None}


def test_quadrant_resonance():
    """国家队强 + 情绪回暖 → 共振做多。"""
    q = classify_quadrant(_nat("extreme"), _lim(dz=15, dd=-3))
    assert q["quadrant"] == "resonance"


def test_quadrant_divergence():
    """国家队强 + 情绪恶化 → 背离/托底失败。"""
    q = classify_quadrant(_nat("extreme"), _lim(dt=60, dd=25))
    assert q["quadrant"] == "divergence"


def test_quadrant_speculation():
    """国家队不动作 + 情绪极佳 → 游资主导。"""
    q = classify_quadrant(_nat("calm"), _lim(zt=80, dt=5, dz=20, dd=0))
    assert q["quadrant"] == "speculation"


def test_quadrant_risk():
    """国家队不动作 + 情绪冰点 → 系统风险。"""
    q = classify_quadrant(_nat("calm"), _lim(zt=10, dt=30, dz=0, dd=8))
    assert q["quadrant"] == "risk"


# --------------------------------------------------------------------------- #
# 猫腻预警
# --------------------------------------------------------------------------- #
def test_anomaly_panic():
    """恐慌报警: 跌停增量>20 且总数>50。"""
    w = detect_anomalies(_nat("calm"),
                         _lim(dt=60, dd=25))
    assert any("恐慌" in x for x in w)


def test_anomaly_fake_prosperity():
    """虚假繁荣: 无 ETF 信号 + 跌停增加。"""
    w = detect_anomalies(_nat("calm"), _lim(dt=30, dd=5))
    assert any("虚假繁荣" in x for x in w)


def test_anomaly_invalid_hupan():
    """无效护盘: ETF 狂买 + 跌停加速。"""
    w = detect_anomalies(_nat("extreme"), _lim(dt=40, dd=12))
    assert any("无效护盘" in x for x in w)


def test_anomaly_climax():
    """情绪高潮: 涨停急增 + 炸板激增。"""
    w = detect_anomalies(_nat("calm"),
                         _lim(zt=80, dt=5, dz=30),
                         )
    w = detect_anomalies(_nat("calm"),
                         {"zt": 80, "dt": 5, "delta_zt": 30, "delta_dt": 0,
                          "zb": 20, "delta_zb": 15})
    assert any("情绪高潮" in x for x in w)


def test_anomaly_hupan_alert():
    """大资金异动警报: ≥3 只 ETF 同步脉冲。"""
    nat = _nat("extreme"); nat["n_pulse_etf"] = 4
    w = detect_anomalies(nat, _lim())
    assert any("大资金异动" in x for x in w)


def test_anomaly_none():
    """平稳无异常。"""
    w = detect_anomalies(_nat("calm"), _lim(dz=0, dd=0))
    # 无脉冲(0只)、无跌停增加 → 无预警
    assert w == []


# --------------------------------------------------------------------------- #
# 渲染
# --------------------------------------------------------------------------- #
def test_render_report():
    nat = _nat("extreme"); nat["label"] = "🚨 极度异常"
    lim = _lim(zt=65, dt=55, dz=8, dd=25)
    lim["zb"] = 15; lim["delta_zb"] = 12
    lim["max_lb"] = 5; lim["max_lb_n"] = 1
    lim["themes"] = [("化学制药", 6), ("软件开发", 3)]
    s = render_report(nat, lim)
    assert "市场情绪雷达" in s
    assert "背离" in s          # 四象限结论
    assert "预警" in s          # 含猫腻预警
    assert "操作" in s
