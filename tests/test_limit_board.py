# -*- coding: utf-8 -*-
"""limit_board 涨跌停统计模块单元测试 (纯逻辑, 不依赖网络)。"""
import pytest

from tools.limit_board import (
    aggregate_theme, heat_level, max_lianban, top_limit_stocks,
    _delta, _delta_str, trend_dt, trend_zt, trend_dt_detail,
    zt_level, dt_level, traded_minutes, zt_completion, zt_full_day_est,
)


def _mk_pool():
    """构造涨停股池样例(字段名对齐东财 getTopicZTPool pool 元素)。"""
    return [
        {"c": "002197", "n": "证通电子", "p": 9390, "zdp": 10.05,
         "amount": 3.1e8, "lbc": 5, "hybk": "计算机设"},
        {"c": "000158", "n": "常山北明", "p": 18480, "zdp": 10.02,
         "amount": 1.3e9, "lbc": 4, "hybk": "IT服务Ⅱ"},
        {"c": "600123", "n": "甲药业", "p": 12000, "zdp": 10.01,
         "amount": 5e8, "lbc": 1, "hybk": "化学制药"},
        {"c": "600456", "n": "乙药业", "p": 8000, "zdp": 10.00,
         "amount": 4e8, "lbc": 1, "hybk": "化学制药"},
        {"c": "600789", "n": "丙药业", "p": 15000, "zdp": 10.03,
         "amount": 6e8, "lbc": 2, "hybk": "化学制药"},
    ]


def test_heat_level_thresholds():
    """热度分档改用 81 个交易日真实分位: P10=30/P25=39/P50=54/P75=74/P90=96。"""
    assert heat_level(0)[0] == "⚪ 冰冷"      # <P10
    assert heat_level(22)[0] == "⚪ 冰冷"     # 早盘累积值, 由 zt_full_day_est 折算后再判
    assert heat_level(35)[0] == "🟡 偏冷"     # P10~P25
    assert heat_level(45)[0] == "🟡 温和"     # P25~P50
    assert heat_level(60)[0] == "🟢 正常偏暖"  # P50~P75
    assert heat_level(80)[0] == "🟢 活跃"     # P75~P90
    assert heat_level(150)[0] == "🔥 亢奋"    # >=P90
    assert heat_level(300)[0] == "🔥🔥 极度亢奋"


def test_zt_dt_level_real_pcts():
    """涨停/跌停分档走真实分位, 不是主观阈值。"""
    assert zt_level(20)[0] == "⚪ 冰点"
    assert zt_level(35)[0] == "🟡 偏冷"
    assert zt_level(45)[0] == "🟡 温和"
    assert zt_level(60)[0] == "🟢 正常偏暖"
    assert zt_level(80)[0] == "🟢 活跃"
    assert zt_level(120)[0] == "🔥 亢奋"
    assert dt_level(1)[0] == "🟢 极健康"
    assert dt_level(4)[0] == "🟢 健康"
    assert dt_level(10)[0] == "🟢 正常"
    assert dt_level(20)[0] == "🟡 偏弱"
    assert dt_level(40)[0] == "🟠 恐慌"
    assert dt_level(100)[0] == "🔴 踩踏"


def test_traded_minutes_and_completion():
    """日内完成度: 处理午休, 早盘折算避免把 22 家判成冰点。"""
    from datetime import datetime
    # 09:33 = 开盘3分钟
    assert traded_minutes(datetime(2026, 12, 2, 9, 33)) == 3
    # 09:52 = 22分钟
    assert traded_minutes(datetime(2026, 12, 2, 9, 52)) == 22
    # 午休期间固定 120 分钟
    assert traded_minutes(datetime(2026, 12, 2, 12, 0)) == 120
    # 收盘后 240
    assert traded_minutes(datetime(2026, 12, 2, 15, 30)) == 240
    # 完成度单调递增
    c1 = zt_completion(datetime(2026, 12, 2, 9, 33))
    c2 = zt_completion(datetime(2026, 12, 2, 9, 52))
    c3 = zt_completion(datetime(2026, 12, 2, 14, 30))
    assert 0 < c1 < c2 < c3 <= 1.0
    # 22 家 @09:33 折算后不应落在"冰点"
    est, comp = zt_full_day_est(22, datetime(2026, 12, 2, 9, 33))
    assert est is not None and est > 50
    # 开盘瞬间完成度过低 → 不折算
    est2, comp2 = zt_full_day_est(5, datetime(2026, 12, 2, 9, 31))
    assert est2 is None


def test_aggregate_theme():
    pool = _mk_pool()
    themes = aggregate_theme(pool, top_n=3)
    assert themes[0] == ("化学制药", 3)  # 化学制药 3 只最多
    # 其余行业各 1 只, 排序稳定(按计数降序, 同计数按出现顺序)
    assert themes[1][0] in ("计算机设", "IT服务Ⅱ")


def test_max_lianban():
    pool = _mk_pool()
    mx, n = max_lianban(pool)
    assert mx == 5          # 证通电子 5 连板最高
    assert n == 1           # 仅 1 只 5 连板


def test_max_lianban_empty():
    assert max_lianban([]) == (0, 0)


def test_top_limit_stocks():
    pool = _mk_pool()
    leaders = top_limit_stocks(pool, top_n=3)
    # 按连板高度优先排序: 5连板 > 4连板 > 2连板
    assert leaders[0]["n"] == "证通电子"
    assert leaders[1]["n"] == "常山北明"
    assert len(leaders) == 3


def test_delta():
    assert _delta(35, 30) == 5
    assert _delta(30, 35) == -5
    assert _delta(30, 30) == 0
    assert _delta(30, None) is None  # 无上次快照 -> 无从对比


def test_delta_str():
    assert "增多" in _delta_str(5)
    assert "减少" in _delta_str(-3)
    assert "持平" in _delta_str(0)
    assert "无对比" in _delta_str(None)


# --------------------------------------------------------------------------- #
# 趋势斜率(拐点识别)
# --------------------------------------------------------------------------- #
def test_trend_dt_converging():
    """跌停降幅>30% → 恐慌收敛。"""
    hist = [{"zt": 40, "dt": 20, "zb": 5}]
    assert trend_dt(hist, 10) == "converging"   # (10-20)/20 = -50%


def test_trend_dt_worsening():
    """跌停增加 → 加剧。"""
    hist = [{"zt": 40, "dt": 10, "zb": 5}]
    assert trend_dt(hist, 20) == "worsening"


def test_trend_dt_turning():
    """上次在增、本次转减 → 拐头向下。"""
    hist = [{"zt": 40, "dt": 5, "zb": 3},
            {"zt": 40, "dt": 15, "zb": 8}]   # 上次 +10
    assert trend_dt(hist, 12) == "turning"    # 本次 -3


def test_trend_dt_no_history():
    assert trend_dt([], 10) is None


def test_trend_zt_surging():
    """涨停半小时跳增 ≥20 → 情绪修复。"""
    hist = [{"zt": 40, "dt": 10, "zb": 5}]
    assert trend_zt(hist, 65) == "surging"


def test_trend_zt_fading():
    """涨停转弱 ≤-10 → fading。"""
    hist = [{"zt": 60, "dt": 10, "zb": 5}]
    assert trend_zt(hist, 40) == "fading"


# --------------------------------------------------------------------------- #
# 方向2: 拉长窗口, 区分「加速蔓延」与「缓慢累积」
# --------------------------------------------------------------------------- #
def test_trend_dt_creeping_slow_accumulation():
    """缩量阴跌: 跌停 10→12→14→16 (每切片+2, 未加速) → 缓慢累积而非加速。"""
    hist = [{"dt": 10}, {"dt": 12}, {"dt": 14}]
    d = trend_dt_detail(hist, 16)
    assert d["trend"] == "creeping"
    assert d["accel"] is False
    assert d["cum"] == 6          # 近3切片累计 +6
    assert d["slices"] == 3


def test_trend_dt_worsening_accel():
    """真·加速: 跌停 10→12→16→22 (增量 +2→+4→+6) → 加速蔓延。"""
    hist = [{"dt": 10}, {"dt": 12}, {"dt": 16}]
    d = trend_dt_detail(hist, 22)
    assert d["trend"] == "worsening"
    assert d["accel"] is True
    assert d["cum"] == 12


def test_trend_dt_single_slice_small_creep():
    """仅1个历史切片且增量很小(≤5) → 保守判缓慢累积(不误报加速)。"""
    hist = [{"dt": 10}]
    assert trend_dt(hist, 13) == "creeping"


def test_trend_dt_single_slice_large_worsen():
    """仅1个历史切片且增量较大(>5) → 加剧。"""
    hist = [{"dt": 10}]
    assert trend_dt(hist, 25) == "worsening"


def test_trend_dt_detail_no_history():
    d = trend_dt_detail([], 10)
    assert d["trend"] is None
    assert d["cum"] == 0
    assert d["accel"] is False
