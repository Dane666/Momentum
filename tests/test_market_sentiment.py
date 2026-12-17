# -*- coding: utf-8 -*-
"""market_sentiment 四象限交叉判断单元测试 (纯逻辑, 不依赖网络)。"""
import pytest
from datetime import datetime

from tools.market_sentiment import (
    classify_quadrant, _sentiment_state, detect_anomalies, render_report,
    _zt_desc, _dt_desc, _hist_ref_line,
    PANIC_DT_DELTA, PANIC_DT_TOTAL,
)


# --------------------------------------------------------------------------- #
# 情绪状态判定
# --------------------------------------------------------------------------- #
def test_sentiment_hot():
    """涨停多且增加 + 跌停少 → hot。"""
    assert _sentiment_state(80, 5, 25, -2) == "hot"


def test_sentiment_noise_floor_small_dt_bump():
    """跌停仅 +1~2 家(单只ST股封板)且总数低于中位 → 噪声, 不得判"恶化"。

    2026-12-02 实盘回归: 涨停49/跌停8/增量+1 曾被判 cold, 进而误报"系统风险"。
    """
    assert _sentiment_state(49, 8, 1, 1) == "warm"
    assert _sentiment_state(49, 8, 1, 2) == "warm"


def test_sentiment_noise_floor_disabled_above_median():
    """总数已高于中位(13)时, 小增量仍按恶化处理(不做无脑吞噪声)。"""
    assert _sentiment_state(49, 20, 1, 2) == "cold"


def test_sentiment_real_dt_surge_still_cold():
    """真·增加(≥3家) 仍判恶化, 噪声地板不掩盖真实走弱。"""
    assert _sentiment_state(49, 20, 1, 5) == "cold"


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


def _lim(zt=50, dt=20, dz=None, dd=None, trend_dt=None, dt_accel=False):
    return {"zt": zt, "dt": dt, "delta_zt": dz, "delta_dt": dd,
            "zb": 5, "delta_zb": None,
            "trend_dt": trend_dt, "dt_accel": dt_accel}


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
    """跌停加速报警: 跌停加速 + 增量>20 且总数>50(措辞降级为「跌停加速」)。"""
    w = detect_anomalies(_nat("calm"),
                         _lim(dt=60, dd=25, trend_dt="worsening"))
    assert any("跌停加速" in x for x in w)
    assert not any("恐慌" in x for x in w)   # 降级后不再用"恐慌"字样


def test_anomaly_panic_creeping_no_alert():
    """缓慢累积(非加速)不触发跌停加速报警——避免缩量阴跌的假加速。"""
    w = detect_anomalies(_nat("calm"),
                         _lim(dt=60, dd=25, trend_dt="creeping"))
    assert not any("跌停加速" in x for x in w)


def test_anomaly_fake_prosperity():
    """虚假繁荣: 无 ETF 信号 + 跌停加速。"""
    w = detect_anomalies(_nat("calm"), _lim(dt=30, dd=5, trend_dt="worsening"))
    assert any("虚假繁荣" in x for x in w)


def test_anomaly_invalid_hupan():
    """托底遇阻: ETF 狂买 + 跌停加速(措辞降级为「托底遇阻」)。"""
    w = detect_anomalies(_nat("extreme"), _lim(dt=40, dd=12, trend_dt="worsening"))
    assert any("托底遇阻" in x for x in w)


def test_anomaly_invalid_hupan_creeping_downgrade():
    """缓慢累积时「托底遇阻」降级为「托底遇阻(缓慢)」, 措辞不再恐慌。"""
    w = detect_anomalies(_nat("extreme"), _lim(dt=40, dd=12, trend_dt="creeping"))
    assert any("托底遇阻" in x for x in w)
    assert any("缓慢" in x for x in w)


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
def _mk_index():
    """构造实时指数样例(用户模板场景: 缩量阴跌 + 防御端托底)。"""
    return {
        "000001": {"name": "上证指数", "chg_pct": -0.52, "amount": 88729626},
        "000300": {"name": "沪深300", "chg_pct": -0.78, "amount": 50762203},
        "399006": {"name": "创业板指", "chg_pct": -2.88, "amount": 50398207},
        "000688": {"name": "科创50", "chg_pct": -3.54, "amount": 11504550},
        "000016": {"name": "上证50", "chg_pct": -0.32, "amount": 14415379},
        "399001": {"name": "深证成指", "chg_pct": -1.37, "amount": 101226843},
    }


def test_render_report():
    nat = _nat("extreme"); nat["label"] = "🚨 极度异常"
    lim = _lim(zt=65, dt=55, dz=8, dd=25, trend_dt="worsening")
    lim["zb"] = 15; lim["delta_zb"] = 12
    lim["max_lb"] = 5; lim["max_lb_n"] = 1
    lim["themes"] = [("化学制药", 6), ("软件开发", 3)]
    s = render_report(nat, lim, _mk_index())
    assert "市场情绪雷达" in s
    assert "背离" in s          # 四象限结论
    assert "指数读数" in s       # 缺口一
    assert "风格裂差" in s       # 缺口三
    assert "成交额" in s         # 成交额字段
    assert "预警" in s          # 含猫腻预警
    assert "操作" in s


def test_render_report_index_omitted():
    """指数抓取失败时, 报告降级省略指数段, 不崩溃。"""
    nat = _nat("extreme"); nat["label"] = "🚨 极度异常"
    lim = _lim(zt=65, dt=55, dz=8, dd=25, trend_dt="worsening")
    s = render_report(nat, lim, {})   # 空 index
    assert "市场情绪雷达" in s
    assert "指数读数" not in s        # 无指数则省略该段
    assert "操作" in s


def test_style_gap():
    from tools.market_sentiment import style_gap, _style_gap_desc
    idx = _mk_index()
    # 上证50 -0.32% vs 创业板指 -2.88% → 裂差 +2.56% (防御强于成长)
    assert round(style_gap(idx), 2) == 2.56
    assert "防御强于成长" in _style_gap_desc(style_gap(idx))


def test_style_gap_missing():
    from tools.market_sentiment import style_gap
    assert style_gap({}) is None
    assert style_gap({"000016": {"chg_pct": -0.3}}) is None


def test_render_report_creeping():
    """缓慢累积(非加速)时, 报告用「缓慢累积」措辞而非「恐慌蔓延」。"""
    nat = _nat("extreme"); nat["label"] = "🚨 大资金异动（疑似护盘，待确认）"
    lim = _lim(zt=65, dt=16, dz=8, dd=3, trend_dt="creeping")
    lim["dt_cum"] = 6; lim["dt_cum_slices"] = 3; lim["dt_accel"] = False
    lim["zb"] = 25
    s = render_report(nat, lim, _mk_index())
    assert "缓慢累积" in s           # 趋势定性
    assert "恐慌蔓延" not in s       # 不误判为加速
    assert "防御端" in s             # 风格裂差指引


# --------------------------------------------------------------------------- #
# 终极打磨版: 四优化点回归
# --------------------------------------------------------------------------- #
def test_no_systemic_crisis_wording():
    """第1点: 全报告不再出现「系统性流动性风险/恐慌蔓延」等过度恐慌措辞。"""
    nat = _nat("extreme"); nat["label"] = "🚨 大资金异动（疑似护盘，待确认）"
    lim = _lim(zt=65, dt=16, dz=8, dd=3, trend_dt="worsening")
    lim["zb"] = 38; lim["max_lb"] = 5
    lim["themes"] = [("化学制品", 4)]
    s = render_report(nat, lim, _mk_index())
    assert "系统性流动性风险" not in s
    assert "恐慌蔓延" not in s
    assert "恐慌踩踏" not in s
    assert "弱势阴跌" in s          # 降级后的趋势定性


def test_etf_stock_split():
    """第2点: ETF端(试错)与个股端(管住手)拆分为明确动作。"""
    nat = _nat("extreme"); nat["label"] = "🚨 大资金异动（疑似护盘，待确认）"
    lim = _lim(zt=65, dt=16, dz=8, dd=3, trend_dt="creeping")
    lim["zb"] = 38; lim["max_lb"] = 5
    lim["themes"] = [("化学制品", 4)]
    s = render_report(nat, lim, _mk_index())
    assert "ETF端" in s
    assert "个股端" in s
    assert "分2-3批轻仓" in s or "分批" in s   # 傻瓜化买入方式(替代金字塔/网格术语)


def test_theme_label_is_capital_concentration():
    """第3点: 主线题材标签改为「资金集中/局部抱团方向」, 不再误标「避险方向」或写「高切低」。"""
    nat = _nat("extreme"); nat["label"] = "🚨 大资金异动（疑似护盘，待确认）"
    lim = _lim(zt=65, dt=16, dz=8, dd=3, trend_dt="creeping")
    lim["zb"] = 38; lim["max_lb"] = 5
    lim["themes"] = [("消费电子", 5), ("通信设备", 3), ("半导体", 1)]
    s = render_report(nat, lim, _mk_index())
    assert "主线题材（资金集中/局部抱团方向）" in s
    assert "避险方向" not in s
    assert "高切低" not in s
    assert "盘面普跌" not in s


def test_after_close_vs_intraday():
    """第4点: 盘后版给「明日计划」, 盘中版给「尾盘盯盘」。"""
    from tools.market_sentiment import _is_after_close
    from datetime import datetime
    assert _is_after_close(datetime(2026, 12, 1, 15, 41)) is True
    assert _is_after_close(datetime(2026, 12, 1, 14, 30)) is False


# --------------------------------------------------------------------------- #
# 跨天隔离 + 首测 + 盘中折算 (修复"早上第一条雷达"口径错配)
# --------------------------------------------------------------------------- #
def test_first_run_pending_quadrant():
    """首测: 不硬套四象限, 给「待观察」, 避免早盘涨停少被误判成「系统风险」。"""
    lim = _lim(zt=22, dt=1)
    lim["is_first"] = True
    q = classify_quadrant(_nat("extreme"), lim)
    assert q["quadrant"] == "pending"
    assert "待观察" in q["label"]


def test_first_run_render_no_fake_signals():
    """首测渲染: 不出现跨天鬼影(↓) / 假趋势("情绪修复"/"转弱") / "系统风险"。"""
    nat = _nat("extreme"); nat["label"] = "🚨 大资金异动（疑似护盘，待确认）"
    lim = _lim(zt=22, dt=1)          # 早盘: 22家涨停, 1家跌停
    lim.update({"is_first": True, "zt_est": 64.7, "zt_completion": 0.34,
                "zt_level": "🟢 正常偏暖", "dt_level": "🟢 极健康",
                "zb": 5, "max_lb": 5, "themes": [("化学制品", 3)]})
    s = render_report(nat, lim, _mk_index())
    assert "今日首测" in s
    assert "系统风险" not in s        # 不能把早盘误判成系统风险
    assert "跌停收敛" not in s        # 不能凭跨天对比说"情绪修复"
    assert "涨停转弱" not in s
    assert "折算全天" in s            # 盘中折算展示
    assert "正常偏暖" in s            # 折算后不是"冰点"


def test_first_run_no_delta_no_risk():
    """首测: 不展示 delta, 不判风险方向。"""
    lim = _lim(zt=22, dt=1)
    lim["is_first"] = True
    s = render_report(_nat("extreme"), lim, _mk_index())
    assert "(首测)" not in s          # 首测不重复显示两次
    assert "2. 个股端: 首测观望" in s


def test_intraday_est_avoids_ice_point():
    """盘中折算: 09:33 的 22 家折算全天≈65家, 判"正常偏暖"而非"冰点"。"""
    lim = _lim(zt=22, dt=1)
    lim.update({"is_first": True, "zt_est": 64.7, "zt_completion": 0.34,
                "zt_level": "🟢 正常偏暖", "dt_level": "🟢 极健康"})
    zt_s = _zt_desc(lim)
    assert "开盘34%完成" in zt_s
    assert "折算全天≈65家" in zt_s
    assert "冰点" not in zt_s


def test_dt_desc_intraday_accumulating():
    """跌停盘中不做线性折算(跌停多尾盘聚集), 只标"累积中"。"""
    lim = _lim(zt=45, dt=0)
    lim.update({"zt_completion": 0.72, "dt_level": "🟢 极健康"})
    assert "盘中累积中" in _dt_desc(lim)


def test_hist_ref_line():
    """历史参照行: 用中位数+分位, 不是均值。"""
    s = _hist_ref_line()
    assert "中位51" in s
    assert "38-68" in s
    assert "中位10" in s
    assert "5-19" in s


# --------------------------------------------------------------------------- #
# 成交额字段(2026-12-09 优化): 同时段对比 vs 分段外推降级
# --------------------------------------------------------------------------- #
import tempfile


def _tmp_cache_dir(monkeypatch):
    """创建隔离的临时缓存目录并 monkeypatch 到模块常量(避免 tmp_path 沙箱冲突)。"""
    import tools.market_sentiment as ms
    d = tempfile.mkdtemp(prefix="ms_minute_cache_")
    import pathlib
    monkeypatch.setattr(ms, "_MINUTE_CACHE_DIR", pathlib.Path(d))
    return pathlib.Path(d)


def test_traded_minutes_intraday():
    """已开盘分钟数: 上午/午休/下午正确计算。"""
    from tools.market_sentiment import _traded_minutes
    assert _traded_minutes("20261209100500") == 35   # 10:05 → 35 分钟
    assert _traded_minutes("20261209113000") == 120  # 11:30 上午收盘
    assert _traded_minutes("20261209120000") == 120  # 12:00 午休(不计下午)
    assert _traded_minutes("20261209140000") == 180  # 14:00 → 120+60
    assert _traded_minutes("20261209090000") is None  # 未开盘


def test_amount_line_same_time_compare(monkeypatch):
    """方案①: 有昨日基准时, 输出「较昨日同时段放/缩量 X%」。"""
    import json
    import tools.market_sentiment as ms
    cache = _tmp_cache_dir(monkeypatch)
    # 构造昨日基准(2026-12-08)
    for code, amt in (("000001", 3000e8), ("399001", 3200e8)):
        d = cache / code
        d.mkdir()
        (d / "2026-12-08.json").write_text(json.dumps({
            "date": "2026-12-08",
            "points": [{"t": "0930", "amt": 50e8}, {"t": "1005", "amt": amt}],
        }))
    # 今日 10:05 合计 5400 亿 vs 昨日同时段 6200 亿 → 缩量 13%
    idx = {
        "000001": {"name": "上证指数", "amount": 28000000, "ts": "20261209100500"},
        "399001": {"name": "深证成指", "amount": 26000000, "ts": "20261209100500"},
    }
    s = ms._amount_line(idx)
    assert "较昨日同时段(10:05)缩量约 13%" in s
    assert "6200 亿" in s


def test_amount_line_fallback_no_baseline(monkeypatch):
    """方案②③: 无昨日基准时, 降级为分段外推 + 偏早待确认(不盖「缩量」章)。"""
    import tools.market_sentiment as ms
    _tmp_cache_dir(monkeypatch)  # 空目录 = 无基准
    idx = {
        "000001": {"name": "上证指数", "amount": 28000000, "ts": "20261209100500"},
        "399001": {"name": "深证成指", "amount": 26000000, "ts": "20261209100500"},
    }
    s = ms._amount_line(idx)
    assert "偏早" in s            # 10:05 属于偏早待确认
    assert "10:30—11:00" in s     # 提示看衰减斜率
    assert "(缩量)" not in s      # 不盖「缩量」的定性章
    assert "(放量)" not in s      # 不盖「放量」的定性章
    assert "待确认" in s or "是否全天" in s  # 保留待确认的审慎措辞


def test_load_prev_skips_today(monkeypatch):
    """缓存里只有「今日」文件时, 不得当作昨日基准(避免盘中刷新污染)。"""
    import json
    import tools.market_sentiment as ms
    cache = _tmp_cache_dir(monkeypatch)
    from datetime import datetime
    today = datetime.now().strftime("%Y-%m-%d")
    d = cache / "000001"
    d.mkdir()
    (d / f"{today}.json").write_text(json.dumps({
        "date": today, "points": [{"t": "1005", "amt": 9999e8}]}))
    assert ms._load_prev_same_time("000001", "1005") is None


def test_persist_guard_before_close(monkeypatch):
    """persist_today_minute 收盘守卫: 15:00 前不固化(避免盘中残缺分时入库)。"""
    import tools.market_sentiment as ms
    _tmp_cache_dir(monkeypatch)
    # monkeypatch datetime.now 为盘中 10:30(绕过网络, 直接断言早退)
    class _FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 9, 10, 30, 0)
    monkeypatch.setattr(ms, "datetime", _FakeDT)
    assert ms.persist_today_minute() == 0


def test_persist_guard_incomplete(monkeypatch):
    """persist_today_minute 完整性守卫: 分时点数 <235 不固化。"""
    import tools.market_sentiment as ms
    cache = _tmp_cache_dir(monkeypatch)
    class _FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 9, 16, 0, 0)
    monkeypatch.setattr(ms, "datetime", _FakeDT)
    # mock 抓取返回 82 个残缺点(不是完整 240)
    monkeypatch.setattr(ms, "_fetch_index_minute",
                        lambda code: [{"t": "0930", "amt": 1e9}] * 82)
    assert ms.persist_today_minute() == 0  # 不完整, 拒绝固化


def test_persist_success_after_close(monkeypatch):
    """persist_today_minute 正向: 收盘后 + 完整分时(≥235点) → 成功固化 2/2。"""
    import json
    import tools.market_sentiment as ms
    cache = _tmp_cache_dir(monkeypatch)
    class _FakeDT(datetime):
        @classmethod
        def now(cls, tz=None):
            return cls(2026, 12, 10, 15, 5, 0)
    monkeypatch.setattr(ms, "datetime", _FakeDT)
    # mock 抓取返回完整 240 点(全天连续竞价 09:30~15:00 共 240 分钟)
    pts = [{"t": f"{i:04d}", "amt": 1e9} for i in range(240)]
    monkeypatch.setattr(ms, "_fetch_index_minute", lambda code: pts)
    assert ms.persist_today_minute() == 2
    # 验证两个指数文件都按「当日日期」写入
    for code in ("000001", "399001"):
        fp = cache / code / "2026-12-10.json"
        assert fp.exists()
        d = json.loads(fp.read_text(encoding="utf-8"))
        assert d["date"] == "2026-12-10"
        assert len(d["points"]) == len(pts)
