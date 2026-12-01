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
        reading = ("大资金持续爆量护指数(面子), 但跌停激增/题材踩踏(里子烂了), "
                   "流动性危机或主力掩护出货, 疑似硬扛。")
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
    """三类"猫腻"预警 + 阈值警报。返回告警文案列表(空=无)。"""
    warns = []
    zt = limit.get("zt", 0)
    dt = limit.get("dt", 0)
    delta_zt = limit.get("delta_zt")
    delta_dt = limit.get("delta_dt")
    zb = limit.get("zb", 0)          # 炸板家数
    delta_zb = limit.get("delta_zb")  # 半小时炸板增量
    national_on = national.get("level") in ("extreme", "normal")

    # 1) 恐慌报警: 半小时跌停增量 > 20 且总数 > 50
    if (delta_dt is not None and delta_dt > PANIC_DT_DELTA
            and dt > PANIC_DT_TOTAL):
        warns.append(f"🚨 恐慌报警: 半小时跌停 +{delta_dt} 家(总数 {dt}), 恐慌踩踏蔓延")

    # 2) 虚假繁荣: 指数被权重拉抬(无 ETF 信号) + 跌停增加
    if (not national_on) and (delta_dt is not None and delta_dt > 0):
        warns.append("⚠️ 虚假繁荣: 指数疑似被少数权重拉抬, 中小盘正失血, 检查持仓")

    # 3) 无效护盘: ETF 狂买 + 跌停加速
    if national_on and (delta_dt is not None and delta_dt > 0):
        warns.append("🔴 无效护盘: 大资金托底遭遇踩踏抛压, 别接飞刀, 等跌停拐头")

    # 4) 情绪高潮: 涨停急增 + 炸板同时激增(封不住, 分歧大)
    if (delta_zt is not None and delta_zt >= CLIMAX_ZT_DELTA
            and delta_zb is not None and delta_zb >= CLIMAX_ZB_DELTA):
        warns.append("🟡 情绪高潮: 涨停急增但炸板同步激增, 多空分歧极大, 短线减仓")

    # 5) 大资金异动警报(降权后): ≥3 只 ETF 强脉冲 + 量比>2
    #    (实时申赎数据停发, 无法确认为国家队, 仅为"大资金异动")
    if national.get("n_pulse_etf", 0) >= HUPPAN_MIN_ETF:
        warns.append(f"🛡️ 大资金异动: {national['n_pulse_etf']} 只宽基 ETF 同步脉冲放量"
                     f"(实时申赎停发, 无法确认为国家队)")

    # 6) 矛盾警报: 护盘触发 + 跌停比上半小时 +30%
    if (national_on and delta_dt is not None and dt > 0):
        if delta_dt > dt * CONTRADICT_DT_RISE or delta_dt > PANIC_DT_DELTA:
            warns.append("🔴 矛盾警报: 护盘与情绪背离, 托底遇阻, 防系统性流动性风险")
    return warns


# --------------------------------------------------------------------------- #
# 统一渲染: 结论 → 四象限 → 猫腻预警 → 操作
# --------------------------------------------------------------------------- #
def render_report(national: Dict, limit: Dict) -> str:
    """渲染「市场情绪雷达」综合报告(单条 Bark)。"""
    now = datetime.now().strftime("%Y-%m-%d %H:%M")
    quad = classify_quadrant(national, limit)
    warns = detect_anomalies(national, limit)

    lines = [f"📡 市场情绪雷达 | {now}", "─" * 36]

    # ---- 一、结论(四象限) ----
    lines.append(quad["label"])
    lines.append(f"解读: {quad['reading']}")

    # ---- 二、两个维度读数 ----
    lines.append("\n📊 双维度读数")
    # 维度A: 大资金(降权: 实时申赎停发, 无法确认为国家队)
    lines.append(f"· 大资金异动(面子): {national['label']} "
                 f"({national['n_active']}/{national['n_total']} ETF 异动)")
    # 维度B: 情绪
    zt = limit.get("zt", 0); dt = limit.get("dt", 0)
    dz = _delta_s(limit.get("delta_zt"))
    dd = _delta_s(limit.get("delta_dt"))
    zb = limit.get("zb", 0)
    zt_zb = zt + zb
    zb_rate = (zb / zt_zb) if zt_zb > 0 else 0.0
    zb_s = f"{zb}"
    if zb_rate >= 0.30 and zb > 0:
        zb_s += f"(炸板率{zb_rate:.0%}偏高)"
    lines.append(f"· 市场情绪(里子): 涨停 {zt} {dz} / 跌停 {dt} {dd} / 炸板 {zb_s}")

    # 趋势斜率(拐点识别, 变化方向比绝对值更重要)
    trend = _trend_line(limit)
    if trend:
        lines.append(f"· 趋势: {trend}")

    # ---- 三、猫腻预警 ----
    if warns:
        lines.append("\n🚨 预警")
        for w in warns:
            lines.append(f"· {w}")
    else:
        lines.append("\n✅ 无异常预警, 信号一致")

    # ---- 四、操作建议 ----
    lines.append("\n💡 操作")
    lines.append(f"· {quad['action']}")

    # 题材/龙头(锦上添花, 仅在情绪活跃时展示)
    if limit.get("max_lb") and limit["max_lb"] > 0:
        lines.append(f"· 连板高度 {limit['max_lb']}板 ×{limit.get('max_lb_n', 0)}只, "
                     f"题材热度参考")
    if limit.get("themes"):
        top = "、".join(f"{hb}{n}" for hb, n in limit["themes"][:5])
        lines.append(f"· 主线题材: {top}")
    return "\n".join(lines)


def _delta_s(v: Optional[int]) -> str:
    if v is None:
        return "(首测)"
    if v > 0:
        return f"↑{v}"
    if v < 0:
        return f"↓{abs(v)}"
    return "→0"


def _trend_line(limit: Dict) -> str:
    """把趋势斜率字段转成中文描述(变化方向比绝对值更重要)。"""
    t_dt = limit.get("trend_dt")
    t_zt = limit.get("trend_zt")
    parts = []
    dt_map = {
        "converging": "跌停收敛↓(恐慌退潮)",
        "worsening": "跌停加速↑(恐慌蔓延)",
        "turning": "跌停拐头↓(踩踏停止)",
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
