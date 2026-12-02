# -*- coding: utf-8 -*-
"""limit_board 涨跌停统计模块单元测试 (纯逻辑, 不依赖网络)。"""
import pytest

from tools.limit_board import (
    aggregate_theme, heat_level, max_lianban, top_limit_stocks,
    _delta, _delta_str, trend_dt, trend_zt, trend_dt_detail,
    zt_level, dt_level, traded_minutes, zt_completion, zt_full_day_est,
    _st_limit_pct, _limit_of,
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
    # 2026-12-02 修正 ST 误判后重算: ZT 30/38/51/68/91, DT 2/5/10/19/55
    assert zt_level(20)[0] == "⚪ 冰点"      # <P10 30
    assert zt_level(35)[0] == "🟡 偏冷"      # P10-P25 30-38
    assert zt_level(45)[0] == "🟡 温和"      # P25-P50 38-51
    assert zt_level(60)[0] == "🟢 正常偏暖"  # P50-P75 51-68
    assert zt_level(80)[0] == "🟢 活跃"      # P75-P90 68-91
    assert zt_level(120)[0] == "🔥 亢奋"     # >=P90 91
    assert dt_level(1)[0] == "🟢 极健康"     # <P10 2
    assert dt_level(4)[0] == "🟢 健康"       # P10-P25 2-5
    assert dt_level(8)[0] == "🟢 正常"       # P25-P50 5-10
    assert dt_level(15)[0] == "🟡 偏弱"      # P50-P75 10-19
    assert dt_level(30)[0] == "🟠 恐慌"      # P75-P90 19-55
    assert dt_level(80)[0] == "🔴 踩踏"      # >=P90 55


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


# --------------------------------------------------------------------------- #
# ST 补丁 (2026-12-02: 东财涨跌停池剔 ST, 导致"跌停 0 极健康"假信号)
# --------------------------------------------------------------------------- #
def test_st_limit_pct_board_rules():
    """限幅判定: 主板ST 5%, 创业板/科创板 20%, 北交所 30%; 且须通过价格校验。

    价格校验的意义: 名字含*ST 但当日涨幅已破 5.6% 的股票其实已摘帽/属退市整理,
    按 5% 判会把 +10% 误算成 ST 涨停(names.json 是静态缓存, 摘帽后名称常滞后)。
    """
    assert _limit_of("600537", "*ST亿晶", 5.0)[0] == 5.0     # 主板ST 真5%板
    assert _limit_of("000056", "*ST皇庭", -5.07)[0] == 5.0
    assert _limit_of("600759", "ST洲际", 10.18)[0] == 10.0   # 名带ST但破5.6% → 按普通股
    assert _limit_of("600759", "ST洲际", 10.18)[1] is False
    assert _limit_of("300044", "*ST赛为", -17.9)[0] == 20.0  # 创业板ST=20%
    assert _limit_of("688270", "ST臻镭", 6.46)[0] == 20.0
    assert _limit_of("830799", "ST某某", 12.0)[0] == 30.0
    assert _limit_of("600000", "浦发银行", 3.0)[0] == 10.0


def _fake_tx(rows):
    """构造腾讯 qt.gtimg.cn 的假响应 (rows: [(code, name, cur, pre)])。

    对齐真实字段: p[1]=名称 p[2]=代码 p[3]=现价 p[4]=昨收 p[32]=涨跌幅%。
    """
    chunks = []
    for i, (code, name, cur, pre) in enumerate(rows):
        mkt = "sh" if code.startswith("6") else ("bj" if code.startswith(("4", "8")) else "sz")
        pct = (cur / pre - 1) * 100 if pre else 0.0
        parts = [str(i), name, code, f"{cur}", f"{pre}"]
        parts += ["0"] * 27          # 索引 5..31 填充
        parts.append(f"{pct:.2f}")   # 索引 32 = 涨跌幅%
        parts += ["0"] * 20
        chunks.append(f'v_{mkt}{code}="' + "~".join(parts) + '"')
    text = ";".join(chunks) + ";"

    class _R:
        status_code = 200
        encoding = "utf-8"

        @property
        def text(self):
            return text

    class _Req:
        @staticmethod
        def get(*a, **kw):
            return _R()
    return _Req


def test_fetch_st_limit_counts(monkeypatch):
    """ST 跌停/涨停按各自板块限幅判定: 主板5% / 创业板ST20%。"""
    import tools.limit_board as lb
    monkeypatch.setattr(lb, "_st_name_map", lambda: {
        "000056": "*ST皇庭", "000826": "*ST启环", "300044": "*ST赛为",
        "600537": "*ST亿晶",
    })
    monkeypatch.setattr(lb, "requests", _fake_tx([
        ("000056", "*ST皇庭", 2.06, 2.17),   # 主板ST, -5% 跌停
        ("000826", "*ST启环", 0.77, 0.86),   # -10.47%: 已破5.6% → 10%板(摘帽/退市整理), 不计ST
        ("300044", "*ST赛为", 1.86, 2.24),   # 创业板ST(-17%), 20%限幅下未跌停
        ("600537", "*ST亿晶", 1.47, 1.40),   # +5% 涨停
    ]))
    d = lb.fetch_st_limit_counts()
    assert d["scanned"] == 4
    assert d["st_dt"] == 1        # 只有 000056 是真 5% 板跌停
    assert d["st_zt"] == 1        # 600537
    assert d["st_effective"] == 3  # 000826 破5.6%被剔除; 300044 是创业板ST(20%板)仍计ST


def test_fetch_st_limit_counts_all_fail(monkeypatch):
    """行情全失败 → None(不是 0), 避免渲染成"无跌停"。"""
    import tools.limit_board as lb
    monkeypatch.setattr(lb, "_st_name_map", lambda: {"000056": "*ST皇庭"})

    class _Req:
        @staticmethod
        def get(*a, **kw):
            raise RuntimeError("network down")
    monkeypatch.setattr(lb, "requests", _Req)
    d = lb.fetch_st_limit_counts()
    assert d["st_dt"] is None and d["st_zt"] is None


def _patch_brief_deps(monkeypatch, zt_ns, dt_ns, st):
    import tools.limit_board as lb
    monkeypatch.setattr(lb, "fetch_zt_pool", lambda: (zt_ns, _mk_pool()))
    monkeypatch.setattr(lb, "fetch_dt_count", lambda: dt_ns)
    monkeypatch.setattr(lb, "fetch_zb_count", lambda: 14)
    monkeypatch.setattr(lb, "fetch_st_limit_counts", lambda: st)
    monkeypatch.setattr(lb, "_load_snapshots", lambda: [])
    monkeypatch.setattr(lb, "_save_snapshots", lambda h: None)
    return lb


def test_build_brief_merges_st(monkeypatch):
    """合计口径 = 东财(非ST) + ST补算, 与历史分位基准(全市场含ST)一致。"""
    lb = _patch_brief_deps(monkeypatch, 41, 0, {"st_zt": 7, "st_dt": 7, "scanned": 206})
    b = lb.build_brief()
    assert b["zt"] == 48 and b["dt"] == 7
    assert b["zt_nonst"] == 41 and b["dt_nonst"] == 0
    assert b["st_zt"] == 7 and b["st_dt"] == 7
    assert b["data_ok"] is True
    # 7 家跌停仍在历史中位(13)以下 → 正常, 不该被判恐慌
    assert b["dt_level"] == "🟢 正常"


def test_build_brief_no_fake_zero_on_failure(monkeypatch):
    """接口挂了 → zt/dt 为 None + data_ok=False, 绝不伪装成 0(否则报"情绪冰点")。"""
    lb = _patch_brief_deps(monkeypatch, None, None, {"st_zt": None, "st_dt": None})
    b = lb.build_brief()
    assert b["zt"] is None and b["dt"] is None
    assert b["data_ok"] is False
    assert b["zt_est"] is None
    assert b["zt_level"] == "" and b["dt_level"] == "⚠️ 数据缺失"
    assert "数据缺失" in b["heat"]


def test_fetch_st_ignores_delisted_name(monkeypatch):
    """名带ST但涨幅破5.6% → 已摘帽/退市整理, 不得计为 ST 涨停。

    2026-12-01 实测有 15 只"ST"股涨幅 >5%(ST洲际+10.18%), 旧逻辑按5%判会虚增涨停。
    """
    import tools.limit_board as lb
    monkeypatch.setattr(lb, "_st_name_map", lambda: {
        "600759": "ST洲际", "600537": "*ST亿晶", "603378": "*ST亚士",
    })
    monkeypatch.setattr(lb, "requests", _fake_tx([
        ("600759", "ST洲际", 1.84, 1.67),    # +10.18% → 非5%板, 剔除
        ("603378", "*ST亚士", 3.58, 3.25),   # +10.15% → 剔除
        ("600537", "*ST亿晶", 1.47, 1.40),   # +5.0%   → 真 ST 涨停
    ]))
    d = lb.fetch_st_limit_counts()
    assert d["st_zt"] == 1
    assert d["st_effective"] == 1      # 只认 1 只真ST


def test_build_brief_st_ratio_tail(monkeypatch):
    """ST占比≥P90(7%) 时打尾标: 主线缺失/炒垃圾股, 但不并进情绪分。"""
    lb = _patch_brief_deps(monkeypatch, 40, 0, {"st_zt": 8, "st_dt": 0, "scanned": 200})
    b = lb.build_brief()
    assert b["zt"] == 48
    assert abs(b["st_ratio"] - 8 / 48) < 1e-6
    assert b["st_ratio_high"] is True

    lb2 = _patch_brief_deps(monkeypatch, 40, 0, {"st_zt": 1, "st_dt": 0, "scanned": 200})
    b2 = lb2.build_brief()
    assert b2["st_ratio_high"] is False
