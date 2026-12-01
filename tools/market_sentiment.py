# -*- coding: utf-8 -*-
"""市场情绪雷达: 把「国家队 ETF 信号」与「涨跌停家数情绪」合成四象限判断。

核心思想: 同时看两个维度——
  维度A(国家队 ETF 信号)  = "主力托底意愿"(谁在买权重/面子)
  维度B(涨跌停家数情绪)    = "市场真实赚钱效应"(买什么个股/里子)

两者共振是牛市, 背离是绞肉机。本模块把两条数据流交叉成四象限结论
+ 三类"猫腻"预警, 让报告从"报流水账"变成"预警危险"。

四象限:
  🟢 共振做多   国家队强流入 + 情绪回暖
  🔴 背离/托底失败 国家队强流入 + 情绪恶化(硬扛, 别接飞刀)
  🟡 游资主导   国家队不动作 + 情绪极佳(轻指数重个股)
  ⚫ 系统风险   国家队不动作 + 情绪冰点(空仓休息)

猫腻预警(进阶):
  虚假繁荣  指数涨(权重拉抬) + ETF无信号 + 跌停增加 → 中小盘失血
  无效护盘  ETF狂买 + 跌停加速 → 托底遭遇踩踏, 别接飞刀
  情绪高潮  涨停急增 + 炸板同时激增 → 分歧极大, 随时跳水

依赖: limit_board (涨跌停/炸板/题材) + national_team_monitor (ETF信号)。
本模块只做「交叉判断 + 统一渲染」, 不重复抓取数据。
"""
from __future__ import annotations

import logging
from datetime import datetime
from typing import Dict, List, Optional

logger = logging.getLogger("market_sentiment")


# --------------------------------------------------------------------------- #
# 阈值 (对应"脚本监控阈值建议")
# --------------------------------------------------------------------------- #
# 恐慌报警: 半小时跌停增量 > 20 家, 且跌停总数 > 50 家
PANIC_DT_DELTA = 20
PANIC_DT_TOTAL = 50
# 护盘警报: ≥3 只核心宽基 ETF 在同一分钟出现 >5 倍脉冲, 且量比 > 2
HUPPAN_MIN_ETF = 3
HUPPAN_PULSE_MULT = 5.0
HUPPAN_VOL_RATIO = 2.0
# 矛盾警报: 护盘触发时, 跌停数比上一半小时增加 > 30%
CONTRADICT_DT_RISE = 0.30
# 情绪高潮: 涨停数急增(半小时增量) + 炸板数同时激增
CLIMAX_ZT_DELTA = 20
CLIMAX_ZB_DELTA = 10
# 风格裂差(方向3): 上证50 vs 创业板指 日内涨跌幅差, 判断「防御端 vs 进攻端」。
#   裂差 > +1.5% → 防御强于成长(资金避险); 裂差 < -1.5% → 成长强于防御(进攻)。
STYLE_GAP_DEFENSIVE = 1.5
STYLE_GAP_OFFENSIVE = -1.5


# --------------------------------------------------------------------------- #
# 指数读数 (缺口一: 判断"托底"发生在什么位置)
# --------------------------------------------------------------------------- #
# 报告展示的指数: 代码 -> (简称, 是否参与风格裂差)。涨跌幅来自腾讯实时接口。
INDEX_READOUTS = [
    ("000001", "沪指", False),      # 上证指数
    ("000300", "沪深300", False),   # 沪深300
    ("399006", "创业板指", True),   # 创业板指(进攻端)
    ("000688", "科创50", False),    # 科创50
    ("000016", "上证50", True),     # 上证50(防御端)
]


def fetch_index_readings() -> Dict[str, dict]:
    """惰性抓取实时指数(腾讯 qt.gtimg.cn)。失败返回空 dict(报告降级省略该段)。

    兼容两种导入路径: CI 以 momentum 为包根, 本地微测直接以 tools 为根。
    """
    try:
        from momentum.tools.index_data import fetch_index_realtime
    except Exception:
        try:
            from tools.index_data import fetch_index_realtime
        except Exception as e:
            logger.warning("[market_sentiment] import index_data error: %s", e)
            return {}
    try:
        return fetch_index_realtime()
    except Exception as e:
        logger.warning("[market_sentiment] fetch index readings error: %s", e)
        return {}


def _pct(v: Optional[float]) -> str:
    """涨跌幅格式化, None/异常 -> '--'。"""
    if v is None:
        return "--"
    try:
        return f"{v:+.2f}%"
    except (TypeError, ValueError):
        return "--"


def style_gap(index: Dict[str, dict]) -> Optional[float]:
    """风格裂差 = 上证50日内涨跌幅 - 创业板指日内涨跌幅(方向3)。

    正=防御强于成长(资金避险, 买防御端); 负=成长强于防御(进攻, 买成长端)。
    任一缺失返回 None(报告降级不展示裂差)。
    """
    sz50 = index.get("000016")
    cyb = index.get("399006")
    if not sz50 or not cyb:
        return None
    try:
        return float(sz50["chg_pct"]) - float(cyb["chg_pct"])
    except (TypeError, ValueError, KeyError):
        return None


def _style_gap_desc(gap: Optional[float]) -> str:
    """把风格裂差转成中文描述(防御/进攻/均衡)。"""
    if gap is None:
        return ""
    if gap >= STYLE_GAP_DEFENSIVE:
        return f"风格裂差 +{gap:.1f}% (防御强于成长, 资金避险)"
    if gap <= STYLE_GAP_OFFENSIVE:
        return f"风格裂差 {gap:.1f}% (成长强于防御, 进攻抄底)"
    return f"风格裂差 {gap:+.1f}% (风格均衡)"



def classify_quadrant(national: Dict, limit: Dict) -> Dict:
    """四象限交叉判断。

    参数:
      national: score_linkage() 的结果 (level: extreme/normal/calm, n_active)
      limit:    limit_board 简报 dict (zt/dt/delta_zt/delta_dt/炸板等)

    返回 {quadrant, label, reading, action}
      quadrant: 'resonance' | 'divergence' | 'speculation' | 'risk'
    """
    # 维度A: 国家队是否有动作 (extreme/normal 视为"有动作")
    national_on = national.get("level") in ("extreme", "normal")
    # 维度B: 情绪状态 —— 用"跌停增量 + 涨停变化"综合判断
    #   情绪回暖: 跌停不再增加(增量<=0) 或 涨停上升
    #   情绪恶化: 跌停激增 或 涨停停滞+跌停增加
    #   情绪极佳: 涨停多且跌停极少
    #   情绪冰点: 涨停少且跌停持续增加
    zt = limit.get("zt", 0)
    dt = limit.get("dt", 0)
    delta_zt = limit.get("delta_zt")   # 半小时涨停增量 (None=首测)
    delta_dt = limit.get("delta_dt")   # 半小时跌停增量
    trend_dt = limit.get("trend_dt")   # 跌停趋势(converging/worsening/turning)
    trend_zt = limit.get("trend_zt")   # 涨停趋势(repairing/surging/fading)

    # 情绪打分
    sentiment = _sentiment_state(zt, dt, delta_zt, delta_dt, trend_dt, trend_zt)

    if national_on and sentiment in ("warm", "hot"):
        q = "resonance"
        label = "🟢 共振做多"
        reading = "大资金真金白银托底 + 市场敢于跟风打板, 政策底与市场底共振。"
        action = ("最安全的做多窗口。可跟随买入宽基 ETF, 或积极布局跟随指数"
                  "共振走强的核心题材主线。")
    elif national_on and sentiment == "cold":
        q = "divergence"
        label = "🔴 背离 / 托底遇阻"
        # 方向2: 按趋势定性措辞——「缓慢累积」≠「加速蔓延」, 不能一概写"踩踏"
        if trend_dt == "worsening":
            reading = ("大资金持续爆量护指数(面子), 但跌停加速蔓延/题材踩踏(里子烂了), "
                       "流动性危机或主力掩护出货, 疑似硬扛。")
        elif trend_dt == "creeping":
            reading = ("大资金在护指数(面子), 但跌停仍在缓慢累积、情绪未修复(里子偏弱), "
                       "结构性托底而非系统性崩溃, 尚待市场确认。")
        else:
            reading = ("大资金持续爆量护指数(面子), 但跌停增加/题材走弱(里子烂了), "
                       "疑似硬扛, 托底效果待观察。")
        action = ("绝对不要抄底个股! 极易遭遇「指数红盘、个股跌停」。可轻仓跟随"
                  "买点宽基 ETF 但要设好止损, 历史上托底往往需多次才能成功。")
    elif (not national_on) and sentiment in ("warm", "hot"):
        q = "speculation"
        label = "🟡 游资主导 / 结构性行情"
        reading = ("宽基无脉冲、量比平平(大资金按兵不动), 但涨停增加、跌停极少、"
                   "连板高(游资散户在局部题材抱团), 轻指数重个股。")
        action = ("忽略大盘指数, 紧跟主线龙头。但注意: 一旦最高连板股炸板, "
                  "情绪可能瞬间反转。")
    else:
        q = "risk"
        label = "⚫ 系统风险 / 阴跌"
        reading = ("ETF 无托底 + 跌停持续增加 + 无主线缩量, 泥沙俱下无量阴跌, "
                   "最难受的熊市末期或调整期。")
        action = ("空仓休息或极小仓位试错。耐心等待背离信号(跌停极值后拐头, "
                  "或 ETF 突然异动)。")
    return {"quadrant": q, "label": label, "reading": reading, "action": action}


def _sentiment_state(zt, dt, delta_zt, delta_dt, trend_dt=None, trend_zt=None) -> str:
    """由涨跌停家数及其半小时增量 + 趋势斜率(拐点)判断情绪状态。

    返回 'hot'(极佳) | 'warm'(回暖) | 'cold'(恶化) | 'frozen'(冰点)。

    核心原则:
      1) 跌停增量比涨停增量更危险(跌停=恐慌踩踏, 涨停=赚钱效应)。
      2) 跌停的"拐点"比跌停的"数量"重要得多——跌停从增转减(拐头),
         即使绝对数仍高, 也应视为"恐慌收敛"而非继续"踩踏"。
    """
    # 首测无增量时, 退化为绝对水平判断
    if delta_zt is None and delta_dt is None:
        if zt >= 100 and dt <= 10:
            return "hot"
        if zt >= 60 and dt <= 30:
            return "warm"
        if dt >= 50:
            return "cold"
        return "frozen"

    dz = delta_zt or 0
    dd = delta_dt or 0

    # 拐点优先(方向三的核心): 跌停拐头向下/恐慌收敛 → 即使绝对数高也不算恶化
    if trend_dt in ("turning", "converging"):
        # 恐慌收敛: 跌停停增转减, 情绪开始修复
        if trend_zt in ("surging", "repairing"):
            return "warm"   # 跌停拐头 + 涨停修复 → 明确回暖
        return "warm"       # 跌停拐头 → 至少不是恶化

    # 涨停跳增(情绪修复): 半小时涨停 +20 家, 即使指数未翻红也是右侧信号
    if trend_zt == "surging" and dd <= 0:
        return "hot"

    # 情绪恶化(优先判定): 跌停激增, 或跌停总数已高且涨停不涨
    if dd >= PANIC_DT_DELTA:
        return "cold"
    if dd > 0 and dt >= PANIC_DT_TOTAL:
        return "cold"
    # 跌停总数已极高(≥50) 且涨停很少 → 深度弱势
    if dt >= PANIC_DT_TOTAL and zt < 60:
        return "cold"
    # 情绪冰点: 涨停少 + 跌停增加
    if zt < 30 and dd > 0:
        return "frozen"
    # 情绪极佳: 涨停多且快速增加 + 跌停不增
    if dd <= 0 and zt >= 60 and dz >= 0 and dt <= 15:
        return "hot"
    if dd <= 0 and dz >= 20:
        return "hot"
    # 情绪回暖: 跌停减少(且涨停不崩)
    if dd < 0 and dz >= 0:
        return "warm"
    # 跌停增加但未到恐慌阈值(涨停也在涨) → 分歧, 视为恶化(偏谨慎)
    if dd > 0:
        return "cold"
    # 其余: 中性偏暖
    return "warm"


def detect_anomalies(national: Dict, limit: Dict) -> List[str]:
    """三类"猫腻"预警 + 阈值警报。返回告警文案列表(空=无)。

    方向2口径: 恐慌类预警(无效护盘/矛盾警报/虚假繁荣)只在跌停「加速蔓延」时
    触发强恐慌措辞; 「缓慢累积」时降级为中性提示, 避免与趋势定性自相矛盾。
    """
    warns = []
    zt = limit.get("zt", 0)
    dt = limit.get("dt", 0)
    delta_zt = limit.get("delta_zt")
    delta_dt = limit.get("delta_dt")
    zb = limit.get("zb", 0)          # 炸板家数
    delta_zb = limit.get("delta_zb")  # 半小时炸板增量
    national_on = national.get("level") in ("extreme", "normal")
    trend_dt = limit.get("trend_dt")
    # 跌停是否「加速蔓延」(非缓慢累积/收敛/拐头)
    dt_accel = (trend_dt == "worsening") or limit.get("dt_accel", False)

    # 1) 恐慌报警: 半小时跌停增量 > 20 且总数 > 50 (真·加速才报)
    if (delta_dt is not None and delta_dt > PANIC_DT_DELTA
            and dt > PANIC_DT_TOTAL and dt_accel):
        warns.append(f"🚨 恐慌报警: 半小时跌停 +{delta_dt} 家(总数 {dt}), 恐慌踩踏蔓延")

    # 2) 虚假繁荣: 指数被权重拉抬(无 ETF 信号) + 跌停加速
    if (not national_on) and dt_accel and (delta_dt is not None and delta_dt > 0):
        warns.append("⚠️ 虚假繁荣: 指数疑似被少数权重拉抬, 中小盘正失血, 检查持仓")

    # 3) 无效护盘: ETF 狂买 + 跌停加速; 缓慢累积时降级为中性提示
    if national_on and (delta_dt is not None and delta_dt > 0):
        if dt_accel:
            warns.append("🔴 无效护盘: 大资金托底遭遇踩踏抛压, 别接飞刀, 等跌停拐头")
        else:
            warns.append("🟡 托底遇阻(缓慢): 大资金护盘但跌停仍缓慢累积, "
                         "情绪未修复, 暂不追高")

    # 4) 情绪高潮: 涨停急增 + 炸板同时激增(封不住, 分歧大)
    if (delta_zt is not None and delta_zt >= CLIMAX_ZT_DELTA
            and delta_zb is not None and delta_zb >= CLIMAX_ZB_DELTA):
        warns.append("🟡 情绪高潮: 涨停急增但炸板同步激增, 多空分歧极大, 短线减仓")

    # 5) 大资金异动警报(降权后): ≥3 只 ETF 强脉冲 + 量比>2
    #    (实时申赎数据停发, 无法确认为国家队, 仅为"大资金异动")
    if national.get("n_pulse_etf", 0) >= HUPPAN_MIN_ETF:
        warns.append(f"🛡️ 大资金异动: {national['n_pulse_etf']} 只宽基 ETF 同步脉冲放量"
                     f"(实时申赎停发, 无法确认为国家队)")

    # 6) 矛盾警报: 护盘触发 + 跌停加速(比上半小时 +30% 或超阈值)
    if (national_on and dt_accel and delta_dt is not None and dt > 0):
        if delta_dt > dt * CONTRADICT_DT_RISE or delta_dt > PANIC_DT_DELTA:
            warns.append("🔴 矛盾警报: 护盘与情绪背离, 托底遇阻, 防系统性流动性风险")
    return warns


# --------------------------------------------------------------------------- #
# 统一渲染: 指数读数 → 情绪资金 → 结论操作
# --------------------------------------------------------------------------- #
def render_report(national: Dict, limit: Dict, index: Optional[Dict] = None) -> str:
    """渲染「市场情绪雷达」综合报告(单条 Bark)。

    参数:
      national: score_linkage() 结果
      limit:    build_brief() 简报 dict
      index:    实时指数 dict(可选; None 则惰性抓取, 失败降级省略指数段)
    """
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    quad = classify_quadrant(national, limit)
    warns = detect_anomalies(national, limit)

    if index is None:
        index = fetch_index_readings()

    lines = [f"📡 市场情绪雷达 | {now}", "─" * 36]

    # ---- 一、指数读数(缺口一: "托底"发生在什么位置) ----
    if index:
        lines.append("\n📉 指数读数")
        parts = []
        for code, label, _ in INDEX_READOUTS:
            r = index.get(code)
            if not r:
                continue
            parts.append(f"{label} {_pct(r.get('chg_pct'))}")
        if parts:
            lines.append(" | ".join(parts))
        # 风格裂差(缺口三: 防御端 vs 进攻端)
        gap = style_gap(index)
        gap_s = _style_gap_desc(gap)
        if gap_s:
            lines.append(f"· {gap_s}")
        # 成交额(新增字段: 两市成交额, 判断放量/缩量)
        amt_line = _amount_line(index)
        if amt_line:
            lines.append(f"· {amt_line}")

    # ---- 二、情绪与资金 ----
    lines.append("\n📊 情绪与资金")
    zt = limit.get("zt", 0); dt = limit.get("dt", 0)
    dz = _delta_s(limit.get("delta_zt"))
    dd = _delta_s(limit.get("delta_dt"))
    zb = limit.get("zb", 0)
    zt_zb = zt + zb
    zb_rate = (zb / zt_zb) if zt_zb > 0 else 0.0
    # 跌停累计增量(方向2: 拉长窗口看累计, 避免缩量阴跌的假加速)
    dt_cum = limit.get("dt_cum")
    dt_cum_slices = limit.get("dt_cum_slices", 0)
    trend_dt_v = limit.get("trend_dt")
    dt_s = f"跌停 {dt} {dd}"
    if dt_cum is not None and dt_cum_slices >= 2:
        cum_s = f"近{dt_cum_slices}切片累计{dt_cum:+d}"
        # 仅在趋势定性明确时标注「加速/缓慢累积」
        if trend_dt_v == "worsening" or limit.get("dt_accel"):
            cum_s += " 加速"
        elif trend_dt_v == "creeping":
            cum_s += " 缓慢累积非加速"
        dt_s += f" ({cum_s})"
    zb_s = f"炸板 {zb}"
    if zb_rate >= 0.30 and zb > 0:
        zb_s += f" (炸板率{zb_rate:.0%}偏高)"
    lines.append(f"· 涨停 {zt} {dz} | {dt_s} | {zb_s}")

    # 大资金(降权: 实时申赎停发, 无法确认为国家队)
    lines.append(f"· 大资金异动(面子): {national['label']} "
                 f"({national['n_active']}/{national['n_total']} ETF 异动)")
    if national.get("n_pulse_etf", 0) > 0:
        lines.append(f"· {national['n_pulse_etf']} 只宽基同步脉冲放量"
                     f"(实时申赎停发, 待确认)")

    # 趋势斜率(拐点识别, 方向2: 区分加速/缓慢累积)
    trend = _trend_line(limit)
    if trend:
        lines.append(f"· 趋势: {trend}")

    # ---- 三、猫腻预警 ----
    if warns:
        lines.append("\n🚨 预警")
        for w in warns:
            lines.append(f"· {w}")

    # ---- 四、结论与操作(方向3: 按风格裂差给出「买什么」) ----
    lines.append("\n💡 结论与操作")
    lines.append(f"· 象限: {quad['label']}")
    lines.append(f"· 状态: {quad['reading']}")
    lines.append(f"· ETF: {_etf_guidance(index, national)}")
    lines.append(f"· 个股: {quad['action']}")
    risk = _risk_line(index, limit, national)
    if risk:
        lines.append(f"· 风险: {risk}")

    # 题材/龙头(锦上添花, 仅在情绪活跃时展示)
    if limit.get("max_lb") and limit["max_lb"] > 0:
        lines.append(f"· 连板高度 {limit['max_lb']}板 ×{limit.get('max_lb_n', 0)}只, "
                     f"题材热度参考")
    if limit.get("themes"):
        top = "、".join(f"{hb}{n}" for hb, n in limit["themes"][:5])
        lines.append(f"· 主线题材: {top}")
    return "\n".join(lines)


def _amount_line(index: Dict) -> str:
    """成交额读数: 沪市+深市合计, 判断放量/缩量(新增字段展示)。"""
    sh = index.get("000001")
    sz = index.get("399001")
    amts = []
    if sh and sh.get("amount"):
        amts.append(sh["amount"])
    if sz and sz.get("amount"):
        amts.append(sz["amount"])
    if not amts:
        return ""
    total_wan = sum(amts)          # 万元
    total_yi = total_wan / 10000.0  # 亿元
    return f"两市成交额 {total_yi:.0f} 亿"


def _etf_guidance(index: Dict, national: Dict) -> str:
    """ETF 操作指引(方向3: 告诉用户「买哪个方向」, 而非笼统「买宽基」)。

    风格裂差决定资金在防御端(上证50/沪深300)还是进攻端(创业板/科创)托底:
      - 防御强于成长 → 跟随大资金买防御端, 不碰今日领跌的成长端
      - 成长强于防御 → 抄底进攻端
      - 无大资金异动 → 不追买
    """
    national_on = national.get("level") in ("extreme", "normal")
    gap = style_gap(index)
    if not national_on:
        return "暂无大资金异动, 不追买宽基, 等待明确护盘信号。"
    if gap is None:
        return "可轻仓跟随宽基, 但需设止损(风格裂差缺失, 方向不明)。"
    if gap >= STYLE_GAP_DEFENSIVE:
        return ("防御强于成长: 仅考虑沪深300/上证50等防御端, "
                "不追买创业板/科创类ETF(今日领跌方向), 轻仓, 止损设今日低点下方。")
    if gap <= STYLE_GAP_OFFENSIVE:
        return ("成长强于防御: 可跟随抄底创业板/科创类ETF, "
                "但今日若已大跌需防惯性, 分批轻仓。")
    return "风格均衡, 可均衡配置宽基, 但当前无明确方向, 轻仓试错。"


def _risk_line(index: Dict, limit: Dict, national: Dict) -> str:
    """风险提示: 缩量环境下「托底遇阻」可能演变为「托而不举」。"""
    gap = style_gap(index)
    dt = limit.get("dt", 0)
    delta_dt = limit.get("delta_dt")
    national_on = national.get("level") in ("extreme", "normal")
    # 缩量阴跌(风格裂差偏防御) + 跌停仍在累积 → 托而不举风险
    if national_on and gap is not None and gap >= STYLE_GAP_DEFENSIVE:
        if dt > 0 and (delta_dt is None or delta_dt >= 0):
            return "缩量环境下「托底遇阻」可能演变为「托而不举」, 明日仍有低开惯性。"
    if delta_dt is not None and delta_dt > 0 and dt > PANIC_DT_TOTAL:
        return "跌停仍加速且总数偏高, 防系统性流动性风险。"
    return ""


def _delta_s(v: Optional[int]) -> str:
    if v is None:
        return "(首测)"
    if v > 0:
        return f"↑{v}"
    if v < 0:
        return f"↓{abs(v)}"
    return "→0"


def _trend_line(limit: Dict) -> str:
    """把趋势斜率字段转成中文描述(变化方向比绝对值更重要)。

    方向2: 区分「加速蔓延」与「缓慢累积」——缩量阴跌下跌停缓慢累积
    不再被误判为「恐慌蔓延」。
    """
    t_dt = limit.get("trend_dt")
    t_zt = limit.get("trend_zt")
    parts = []
    dt_map = {
        "converging": "跌停收敛↓(恐慌退潮)",
        "worsening": "跌停加速↑(恐慌蔓延)",
        "turning": "跌停拐头↓(踩踏停止)",
        "creeping": "跌停缓增(缓慢累积, 非加速)",
    }
    zt_map = {
        "surging": "涨停跳增↑(情绪修复)",
        "repairing": "涨停回升↑",
        "fading": "涨停转弱↓",
    }
    if t_dt in dt_map:
        parts.append(dt_map[t_dt])
    if t_zt in zt_map:
        parts.append(zt_map[t_zt])
    return " | ".join(parts) if parts else ""


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    # 自测: 构造样例数据渲染
    national = {"level": "extreme", "label": "🚨 极度异常", "n_active": 7,
                "n_total": 9, "n_pulse_etf": 4}
    limit = {"zt": 65, "dt": 55, "delta_zt": 8, "delta_dt": 25,
             "zb": 15, "delta_zb": 12, "max_lb": 5, "max_lb_n": 1,
             "themes": [("化学制药", 6), ("软件开发", 3)]}
    print(render_report(national, limit))
