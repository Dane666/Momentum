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

import json
import logging
import os
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional

logger = logging.getLogger("market_sentiment")

# 分时缓存目录: 缓存「最近交易日」的指数分时累计成交额, 供次日「同时段」对比。
# 路径与 data/index_daily_cache 平行, 语义一致(跨运行持久化)。
_PROJ = Path(__file__).resolve().parent.parent
_MINUTE_CACHE_DIR = _PROJ / "data" / "index_minute_cache"

# 指数代码 -> 腾讯 symbol 前缀(显式映射; 上证 000001 与深市个股 000001 冲突,
# 不能用「按首字母判沪/深」的通用逻辑)。
_INDEX_SYMBOL = {
    "000001": "sh000001",   # 上证指数
    "399001": "sz399001",   # 深证成指
    "399006": "sz399006",   # 创业板指
    "000300": "sh000300",   # 沪深300
    "000016": "sh000016",   # 上证50
    "000688": "sh000688",   # 科创50
}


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
# 跌停增量噪声地板(2026-12-02): 半小时跌停 +1~2 家常来自单只(ST)股封板/开板,
#   若直接判"跌停增加 → 恶化", 会把「涨停49、跌停8」的正常盘面翻成「系统风险」。
#   规则: 增量 < 该值 且 总数未超历史中位(P50) 时, 视为噪声, 不计入情绪方向。
DT_NOISE_FLOOR = 3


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


def _fmt_signed(v: Optional[float], suffix: str = "%") -> str:
    if v is None:
        return "--"
    try:
        return f"{float(v):+.1f}{suffix}"
    except (TypeError, ValueError):
        return "--"


def _fmt_pct(v: Optional[float]) -> str:
    if v is None:
        return "--"
    try:
        return f"{float(v):.1f}%"
    except (TypeError, ValueError):
        return "--"


def _fs():
    """返回 fund_structure 模块(双路径 import 兼容包/脚本两种运行方式)。"""
    try:
        from momentum.tools import fund_structure as fs
    except Exception:
        from tools import fund_structure as fs
    return fs


def _intraday_amount_yoy(index: Optional[Dict]) -> Optional[float]:
    """盘中两市成交额较昨日同时段变化(%), 无缓存基准返回 None。"""
    if not index:
        return None
    total_wan = 0.0
    ts = None
    for code in ("000001", "399001"):
        r = index.get(code)
        if r and r.get("amount"):
            total_wan += r["amount"]
            ts = r.get("ts") or ts
    if total_wan <= 0:
        return None
    hhmm = _hhmm_from_ts(ts)
    if not hhmm:
        return None
    prev_total = 0.0
    prev_ok = 0
    for code in ("000001", "399001"):
        if not index.get(code):
            continue
        prev_amt = _load_prev_same_time(code, hhmm)
        if prev_amt is not None:
            prev_total += prev_amt
            prev_ok += 1
    if prev_ok == 2 and prev_total > 0:
        return ((total_wan * 1e4) - prev_total) / prev_total * 100.0
    return None


def _main_sector_name(structure: Optional[Dict]) -> str:
    """主线方向名: 优先近3日持续领涨板块, 否则 Top 成交行业第一位。"""
    s = structure or {}
    leads = s.get("lead_sectors") or []
    if leads:
        return "、".join(leads[:2])
    top3 = s.get("top3_industries") or []
    return top3[0] if top3 else ""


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
    """把风格裂差转成中文描述(防御/进攻/均衡, 定性升级)。"""
    if gap is None:
        return ""
    if gap >= 3.0:
        return f"风格裂差 +{gap:.1f}% (极端分化): 资金全面转入防御, 中小创失血"
    if gap >= STYLE_GAP_DEFENSIVE:
        return f"风格裂差 +{gap:.1f}% (防御强于成长): 资金避险, 上证50抗跌"
    if gap <= STYLE_GAP_OFFENSIVE:
        return f"风格裂差 {gap:.1f}% (成长强于防御): 资金进攻抄底"
    return f"风格裂差 {gap:+.1f}% (风格均衡)"



def classify_quadrant(national: Dict, limit: Dict) -> Dict:
    """四象限交叉判断。

    参数:
      national: score_linkage() 的结果 (level: extreme/normal/calm, n_active)
      limit:    limit_board 简报 dict (zt/dt/delta_zt/delta_dt/炸板等)

    返回 {quadrant, label, reading, action}
      quadrant: 'resonance' | 'divergence' | 'speculation' | 'risk' | 'pending'
    """
    # 首测(今日第一条): 没有同期切片基准, 硬套四象限必然误判——
    #   早盘涨停少会被判"系统风险", 跌停少会被判"情绪修复"。
    #   此时只给中性「待观察」, 等第二个切片再定性。
    if limit.get("is_first"):
        return {
            "quadrant": "pending",
            "label": "⚪ 待观察 / 今日首测",
            "reading": ("今日首测, 尚无同期切片可对比。当前仅以绝对水平 + 历史分位"
                        "定位情绪(见上方情绪读数), 待后续半小时切片确认趋势方向。"),
            "action": "",
        }

    # 维度A: 国家队是否有动作 (extreme/normal 视为"有动作")
    national_on = national.get("level") in ("extreme", "normal")
    # 维度B: 情绪状态 —— 用"跌停增量 + 涨停变化"综合判断
    #   情绪回暖: 跌停不再增加(增量<=0) 或 涨停上升
    #   情绪恶化: 跌停激增 或 涨停停滞+跌停增加
    #   情绪极佳: 涨停多且跌停极少
    #   情绪冰点: 涨停少且跌停持续增加
    zt = limit.get("zt") or 0
    dt = limit.get("dt") or 0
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
            reading = ("大资金在权重端护指数(面子), 但跌停加速、题材股失血(里子弱), "
                       "缩量环境下情绪脆弱, 属于「托而不举, 防守为主」的弱势震荡。")
        elif trend_dt == "creeping":
            reading = ("大资金在权重端护指数(面子), 但跌停缓慢累积、情绪未修复(里子偏弱), "
                       "结构性托底而非系统性崩溃, 防守为主, 尚待市场确认。")
        else:
            reading = ("大资金在权重端护指数(面子), 但跌停增加、题材走弱(里子弱), "
                       "托底效果待观察, 防守为主。")
        action = ""  # 个股/ETF 动作由 render_report 分级拆分, 这里不再复用旧文案
    elif (not national_on) and sentiment in ("warm", "hot"):
        q = "speculation"
        label = "🟡 游资主导 / 结构性行情"
        reading = ("宽基无脉冲、量比平平(大资金按兵不动), 但涨停维持在高位、跌停极少、"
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


def _dt_median() -> int:
    """跌停家数的历史中位数(P50, 用以区分"噪声增量"与"真走弱")。"""
    try:
        try:
            from momentum.tools.limit_board import DT_PCTS
        except Exception:
            from tools.limit_board import DT_PCTS
        return int(DT_PCTS.get("p50", 13))
    except Exception:
        return 13


def _sentiment_state(zt, dt, delta_zt, delta_dt, trend_dt=None, trend_zt=None) -> str:
    """由涨跌停家数及其半小时增量 + 趋势斜率(拐点)判断情绪状态。

    返回 'hot'(极佳) | 'warm'(回暖) | 'cold'(恶化) | 'frozen'(冰点)。

    核心原则:
      1) 跌停增量比涨停增量更危险(跌停=恐慌踩踏, 涨停=赚钱效应)。
      2) 跌停的"拐点"比跌停的"数量"重要得多——跌停从增转减(拐头),
         即使绝对数仍高, 也应视为"恐慌收敛"而非继续"踩踏"。
    """
    # 首测无增量时, 退化为绝对水平判断
    # 注意: 阈值改用真实分位(中位54/13), 不再用主观 100/60/50;
    #   默认返回 'warm'(中性)而非 'frozen', 避免把「信息不足」误判成「情绪冰点」
    if delta_zt is None and delta_dt is None:
        if zt >= 96 and dt <= 13:
            return "hot"      # 涨停≥P90 且 跌停≤P50 → 明显偏强
        if zt >= 39 and dt <= 13:
            return "warm"     # 涨停≥P25 且 跌停≤P50 → 正常偏暖
        if dt >= 27:
            return "cold"     # 跌停≥P75 → 明显偏弱
        return "warm"         # 其余: 中性(信息不足时不硬判冰点)

    dz = delta_zt or 0
    dd = delta_dt or 0

    # 噪声地板: 跌停 +1~2 家(常见于单只ST股封板)不足以改变情绪方向,
    # 否则「涨停增加、跌停仅 +1」会被判成"恶化"进而误报"系统风险"。
    if 0 < dd < DT_NOISE_FLOOR and dt <= _dt_median():
        dd = 0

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
    zt = limit.get("zt") or 0
    dt = limit.get("dt") or 0
    delta_zt = limit.get("delta_zt")
    delta_dt = limit.get("delta_dt")
    zb = limit.get("zb") or 0          # 炸板家数
    delta_zb = limit.get("delta_zb")  # 半小时炸板增量
    national_on = national.get("level") in ("extreme", "normal")
    trend_dt = limit.get("trend_dt")
    # 跌停是否「加速蔓延」(非缓慢累积/收敛/拐头)
    dt_accel = (trend_dt == "worsening") or limit.get("dt_accel", False)

    # 1) 恐慌报警: 半小时跌停增量 > 20 且总数 > 50 (真·加速才报, 措辞降级)
    if (delta_dt is not None and delta_dt > PANIC_DT_DELTA
            and dt > PANIC_DT_TOTAL and dt_accel):
        warns.append(f"🚨 跌停加速: 半小时跌停 +{delta_dt} 家(总数 {dt}), 局部风险释放")

    # 2) 虚假繁荣: 指数被权重拉抬(无 ETF 信号) + 跌停加速
    if (not national_on) and dt_accel and (delta_dt is not None and delta_dt > 0):
        warns.append("⚠️ 虚假繁荣: 指数疑似被少数权重拉抬, 中小盘正失血, 检查持仓")

    # 3) 无效护盘: ETF 狂买 + 跌停加速; 缓慢累积时降级为中性提示
    if national_on and (delta_dt is not None and delta_dt > 0):
        if dt_accel:
            warns.append("🔴 托底遇阻: 大资金托底但跌停加速, 防守为主, 等跌停拐头")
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

    # 6) 矛盾警报: 护盘触发 + 跌停加速(比上半小时 +30% 或超阈值), 措辞降级
    if (national_on and dt_accel and delta_dt is not None and dt > 0):
        if delta_dt > dt * CONTRADICT_DT_RISE or delta_dt > PANIC_DT_DELTA:
            warns.append("🔴 背离加剧: 护盘与情绪背离, 托底遇阻, 缩量阴跌风险上升")
    return warns


# --------------------------------------------------------------------------- #
# 统一渲染: 指数读数 → 情绪资金 → 核心定性 → 分级操作指令
# --------------------------------------------------------------------------- #
def _is_after_close(now: Optional[datetime] = None) -> bool:
    """是否已收盘(≥15:00)。盘后版给「明日计划」, 盘中版给「当前趋势」。"""
    now = now or datetime.now()
    return now.hour >= 15


def render_report(national: Dict, limit: Dict, index: Optional[Dict] = None,
                  structure: Optional[Dict] = None) -> str:
    """渲染「市场情绪雷达」综合报告(单条 Bark)。

    参数:
      national: score_linkage() 结果
      limit:    build_brief() 简报 dict
      index:    实时指数 dict(可选; None 则惰性抓取, 失败降级省略指数段)
      structure: 资金结构判别 dict(tools.fund_structure.build_fund_structure 结果;
                 None 则跳过该块以保持纯离线单测, 生产调用方 position_monitor
                 始终传入)

    场景感知(第4点): 收盘后 → 「盘后复盘版」+ 明日交易计划;
    盘中 → 「盘中版」+ 尾盘/当前趋势盯盘。
    """
    now = datetime.now()
    after_close = _is_after_close(now)
    ver = "盘后复盘版" if after_close else "盘中版"
    quad = classify_quadrant(national, limit)
    warns = detect_anomalies(national, limit)

    if index is None:
        index = fetch_index_readings()

    # 资金结构判别: 补齐涨跌停池质量(炸板率/ST占比)/ETF脉冲/盘中同比, 并据此重算定性
    if structure is not None and structure.get("available"):
        try:
            structure = _fs().apply_market_context(
                structure, limit=limit, national=national, index=index,
                intraday_yoy_pct=_intraday_amount_yoy(index))
        except Exception as e:
            logger.warning("[market_sentiment] annotate structure error: %s", e)

    lines = [f"📡 市场情绪雷达 | {now.strftime('%Y-%m-%d %H:%M')}（{ver}）", "─" * 36]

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
        # 风格裂差(缺口三: 防御端 vs 进攻端, 定性升级)
        gap = style_gap(index)
        gap_s = _style_gap_desc(gap)
        if gap_s:
            lines.append(f"· {gap_s}")
        # 成交额(判断放量/缩量)
        amt_line = _amount_line(index)
        if amt_line:
            lines.append(f"· {amt_line}")

    # ---- 二、情绪与资金 ----
    lines.append("\n📊 情绪与资金")
    zt = limit.get("zt"); dt = limit.get("dt")   # 数据故障时为 None, 不可当 0
    # 首测: 不展示 delta(跨天隔离后首条无同期基准, 显示"(首测)"只会重复两遍)
    if limit.get("is_first"):
        dz = dd = ""
    else:
        dz = _delta_s(limit.get("delta_zt"))
        dd = _delta_s(limit.get("delta_dt"))
    zb = limit.get("zb") or 0
    zt_zb = (zt or 0) + zb
    zb_rate = (zb / zt_zb) if zt_zb > 0 else 0.0
    # 情绪读数(真实分位分档 + 盘中折算, 替代主观阈值)
    zt_s = "⚠️缺失" if zt is None else str(zt)
    dt_s = "⚠️缺失" if dt is None else str(dt)
    zt_part = f"{zt_s}{_zt_desc(limit)}{dz}".replace("  ", " ").strip()
    dt_part = f"{dt_s}{_dt_desc(limit)}{dd}".replace("  ", " ").strip()
    lines.append(f"· 情绪读数: 涨停 {zt_part} | 跌停 {dt_part} | "
                 f"炸板 {zb}(炸板率{zb_rate:.0%}{_zb_tag(zb_rate)})")
    # 口径说明: 东财涨跌停池剔 ST, 若不标注会让人以为"跌停 0"是数据错
    comp = []
    if limit.get("st_zt"):
        comp.append(f"ST涨停{limit['st_zt']}")
    if limit.get("st_dt"):
        comp.append(f"ST跌停{limit['st_dt']}")
    if comp:
        ratio_s = ""
        if limit.get("st_zt") and limit.get("st_ratio") is not None:
            ratio_s = f", ST占涨停{limit['st_ratio']:.0%}"
        lines.append(f"· 口径: 东财池不含ST, 已补算({'/'.join(comp)}; "
                     f"非ST 涨停{limit.get('zt_nonst')}/跌停{limit.get('dt_nonst')}{ratio_s})")
        # ST 涨停潮 = 主线缺失(尾部信号), 不并入情绪分, 单独提示
        if limit.get("st_ratio_high"):
            lines.append(f"  ⚠️ ST涨停占比超P90(6.5%), 资金在炒垃圾股/保壳, 非赚钱效应扩散, "
                         f"主线不清需谨慎")

    # 历史参照(回答"多少家涨停是什么情绪"——给出真实分位基准)
    ref = _hist_ref_line()
    if ref:
        lines.append(f"· {ref}")
    # 资金异动(降权)
    n_active = national.get("n_active", 0)
    n_total = national.get("n_total", 0)
    n_pulse = national.get("n_pulse_etf", 0)
    if n_pulse > 0:
        lines.append(f"· 资金异动: {n_active}/{n_total} 宽基 ETF 异动, "
                     f"{n_pulse}只同步脉冲(大资金疑似托底, 待确认)")
    else:
        lines.append(f"· 资金异动: {n_active}/{n_total} 宽基 ETF 异动, 无同步脉冲")
    # 趋势定性(第1点: 统一"弱势阴跌"口径)
    # 跨天隔离修复后, 每天第一条没有同期基准 → 不判趋势, 避免"跌停收敛/涨停转弱"假信号
    if limit.get("is_first"):
        lines.append("· 趋势定性: 今日首测(无同期切片基准), 待本轮后续对比")
    else:
        trend = _trend_line(limit, after_close)
        if trend:
            lines.append(f"· 趋势定性: {trend}")

    # ---- 二·五、资金结构判别(量能趋势/集中度与主线/量价与广度 → 定性) ----
    if structure is not None:
        try:
            lines.append("")
            lines.extend(_fs().render_structure_lines(structure))
        except Exception as e:
            logger.warning("[market_sentiment] render fund structure error: %s", e)

    # ---- 三、核心定性(四象限结论) ----
    lines.append("\n🚨 核心定性")
    _emoji = ("🔴", "🟢", "🟡", "⚫")
    _clean_label = quad["label"]
    for _e in _emoji:
        _clean_label = _clean_label.replace(_e + " ", "").replace(_e, "")
    # 存量撤退倾向: ETF无托底/背离 + 资金结构判别为撤退 → 定性升级(而非高切低轮动)
    if structure and structure.get("available"):
        if structure.get("is_retreat") and quad.get("quadrant") in ("risk", "divergence"):
            if quad.get("quadrant") == "risk":
                _prefix = "ETF 无托底 + 跌停未收敛 + "
            else:
                _prefix = "托底与情绪背离 + "
            quad = dict(quad)
            quad["reading"] = (
                f"{_prefix}存量撤退倾向: 量能{structure.get('vol_state')}"
                f"(MA20 5日{_fmt_signed(structure.get('ma20_chg5_pct'))}), "
                f"Top3行业成交占比{_fmt_pct(structure.get('top3_share_pct'))}"
                f"({structure.get('share_trend')}), 近3日持续领涨板块"
                f"{structure.get('lead_count')}个, 量价{structure.get('pv_state')}; "
                f"资金在离场而非高低切换轮动。")
        elif structure.get("verdict_short") == "存量抱团" \
                and quad.get("quadrant") == "speculation":
            # 存量资金局部抱团 + 质量差(炸板/ST) 的情绪修复: 改判为「存量抱团 / 情绪修复」,
            # 不写成「游资主导/结构性行情」下可积极跟随的措辞
            quad = dict(quad)
            _clean_label = "存量抱团 / 情绪修复"
            quad["reading"] = _repair_reading(structure, national)
    lines.append(f"【{_clean_label}】{quad['reading']}")
    if structure and structure.get("available"):
        try:
            _cc = _fs().cross_conclusion_text(structure)
            if _cc:
                lines.append(_cc)
        except Exception:
            pass

    # ---- 四、操作指令(分级执行) ----
    lines.append("\n💡 操作指令")
    lines.append("· 1. ETF端: " + _etf_guidance(index, national))
    lines.append("· 2. 个股端: " + _stock_guidance(limit, quad, structure))
    lines.append("· 3. " + _watch_plan(limit, after_close, national=national,
                                        index=index, structure=structure))
    risk = _risk_line(index, limit, national, after_close)
    if risk:
        lines.append("· 4. 风险: " + risk)

    # ---- 五、题材避险定性(第3点) ----
    theme_note = _theme_guidance(limit, structure)
    if theme_note:
        lines.append("\n📌 " + theme_note)
    return "\n".join(lines)


def _hist_ref_line() -> str:
    """历史分位基准行(回答"多少家涨停算什么情绪")。

    基准来自 limit_board.ZT_PCTS / DT_PCTS —— 81 个交易日全市场日线自算,
    用中位数+分位数而非均值(均值会被 2026-11-27 涨停453家这种极端日拉高)。
    """
    try:
        try:
            from momentum.tools.limit_board import ZT_PCTS, DT_PCTS
        except Exception:
            from tools.limit_board import ZT_PCTS, DT_PCTS
    except Exception:
        return ""
    return (f"历史参照(近81日·全市场含ST): 涨停 中位{ZT_PCTS['p50']}"
            f"(P25-P75 {ZT_PCTS['p25']}-{ZT_PCTS['p75']}) | "
            f"跌停 中位{DT_PCTS['p50']}"
            f"(P25-P75 {DT_PCTS['p25']}-{DT_PCTS['p75']})")


def _zt_desc(limit: Dict) -> str:
    """涨停定性: 盘中给折算估算(解决早盘累积值被判冰点), 收盘后给真实分位档。"""
    est = limit.get("zt_est")
    comp = limit.get("zt_completion") or 1.0
    lb = limit.get("zt_level") or ""
    if est is not None and comp < 0.97:
        # 盘中: 累积累积值 -> 折算全天等效值, 明确标"约"
        return f"({lb}, 开盘{comp:.0%}完成, 折算全天≈{est:.0f}家) "
    return f"({lb}) " if lb else ""


def _dt_desc(limit: Dict) -> str:
    """跌停定性: 跌停多在尾盘聚集, 盘中不做线性折算, 仅标注"累积中"。"""
    comp = limit.get("zt_completion") or 1.0
    lb = limit.get("dt_level") or ""
    if not lb:
        return ""
    if comp < 0.97:
        return f"({lb}, 盘中累积中) "
    return f"({lb}) "


def _zb_tag(zb_rate: float) -> str:
    """炸板率定性: 亏钱效应。"""
    if zb_rate >= 0.40:
        return " 亏钱效应强"
    if zb_rate >= 0.30:
        return " 偏高"
    return ""


def _repair_reading(s: Dict, national: Optional[Dict] = None) -> str:
    """存量抱团/情绪修复的核心定性段(存量局部抱团 + 低质量普涨修复)。"""
    n_pulse = s.get("etf_n_pulse")
    if n_pulse is None and national is not None:
        n_pulse = national.get("n_pulse_etf", 0)
    n_pulse = int(n_pulse or 0)
    if n_pulse >= HUPPAN_MIN_ETF:
        etf_s = f"宽基ETF {n_pulse}只同步脉冲"
    elif n_pulse > 0:
        etf_s = f"宽基ETF无脉冲（仅{n_pulse}只异动）"
    else:
        etf_s = "宽基ETF无脉冲"
    chg = s.get("ma20_chg5_pct")
    chg_s = "--" if chg is None else f"{chg:+.1f}%"
    parts = [f"{etf_s}、MA20 5日{chg_s}（{s.get('vol_state') or '--'}），无增量资金"]
    up = _safe_num(s.get("up_ratio_pct"))
    med = _safe_num(s.get("up_median20_pct"))
    qual = _fs().quality_notes(s)
    if up is not None:
        base_up = f"上涨占比{up:.0f}%（近20日中位{med:.0f}%）" if med is not None \
            else f"上涨占比{up:.0f}%"
        if s.get("breadth_repair"):
            if qual:
                parts.append(f"{base_up}说明广度修复，但{qual}，说明普涨含金量低、游资炒小炒差")
            else:
                parts.append(f"{base_up}说明广度修复")
        else:
            parts.append(base_up)
    elif qual:
        parts.append(f"{qual}，赚钱效应质量低")
    lead = _main_sector_name(s)
    if lead:
        parts.append(f"资金向{lead}集中抱团，属存量结构性博弈，轻指数重个股但只低吸不追高")
    else:
        parts.append("属存量结构性博弈，轻指数重个股但只低吸不追高")
    return "；".join(parts) + "。"


def _safe_num(v) -> Optional[float]:
    try:
        f = float(v)
        return f if f == f else None
    except (TypeError, ValueError):
        return None


def _stock_guidance(limit: Dict, quad: Dict,
                    structure: Optional[Dict] = None) -> str:
    """个股端操作(第2点: 管住手 + 只低吸不追高)。

    普跌/背离环境下不抄高位题材; 质量差(炸板率高/ST炒壳)时明确:
    只做主线低位低吸, 不追高标, ST/垃圾股不参与, 见炸板即减。
    """
    q = quad.get("quadrant")
    max_lb = limit.get("max_lb", 0)
    s = structure or {}
    qual = _fs().quality_notes(s) if s.get("available") else ""
    quality_bad = bool(qual) or bool(s.get("quality_bad"))
    main = _main_sector_name(s) if s.get("available") else ""
    if q == "pending":
        return ("首测观望为主, 待趋势确认后再动手; 不追高位题材股, "
                "可先观察低位有承接方向的承接力度。")
    if q == "divergence" or q == "risk":
        base = ("坚决不抄底跌幅榜的高位题材股(易遇「指数红盘、个股跌停」), "
                "只做低位有承接方向的低吸(防御/高股息优先), 或干脆空仓。")
        if quality_bad and main:
            base += f"当前只低吸{main}主线低位, ST/垃圾股不参与。"
        if max_lb > 0:
            base += f"最高{max_lb}板高标一旦断板, 立即停止连板接力。"
        return base
    if q == "speculation" or quality_bad:
        if quality_bad and main:
            return (f"只做{main}主线低位低吸，不追高标；ST/垃圾股不参与；"
                    f"最高连板一旦炸板立即减仓。")
        if quality_bad:
            return ("只低吸主线低位，不追高标；ST/垃圾股不参与；"
                    "最高连板一旦炸板立即减仓。")
        return ("紧跟主线龙头低吸(游资抱团), 但最高连板股一旦炸板情绪会瞬间反转, "
                "见炸板即减仓。")
    # resonance: 可跟随主线(质量差时仍限制追高)
    if quality_bad:
        return ("可跟随主线但只低吸不追高; ST/垃圾股不参与; 最高连板炸板即减仓。")
    return "可积极参与跟随指数共振走强的核心题材主线。"


def _watch_plan(limit: Dict, after_close: bool,
                national: Optional[Dict] = None,
                index: Optional[Dict] = None,
                structure: Optional[Dict] = None) -> str:
    """盯盘预警(第4点+微调: 既设防守底线, 也设进攻信号)。

    进攻信号必须三条件同时成立, 避免「跌停少+指数红」就被误读为托底成功:
      跌停≤10家 + 指数翻红 + ETF脉冲/成交额趋势放大。
    """
    s = structure or {}
    dt = limit.get("dt")
    cond_dt = dt is not None and dt <= 10
    sh = (index or {}).get("000001") or {}
    chg = _safe_num(sh.get("chg_pct"))
    cond_idx = chg is not None and chg > 0
    pulse = (national or {}).get("n_pulse_etf", 0) >= HUPPAN_MIN_ETF
    # 成交额趋势放大以 MA20 5日变化放量(>+10%)为准; 盘中分时同比(几分钟窗口)
    # 抖动大, 不作为「趋势放大」依据, 避免 10:15 的同比跳升就误判托底成功
    cond_amt = s.get("vol_state") == "放量"
    cond_etf = pulse or cond_amt
    met = []
    if cond_dt:
        met.append(f"跌停{dt}家≤10")
    if cond_idx:
        met.append("指数翻红")
    if cond_etf:
        met.append("ETF脉冲" if pulse else "成交额趋势放大")
    if cond_dt and cond_idx and cond_etf:
        status = "当前三项同时满足，视为托底成功，可寻机加仓防御ETF"
    elif met:
        status = f"当前仅满足{'、'.join(met)}，不构成加仓条件"
    else:
        status = "当前三项均未满足，不构成加仓条件"
    if after_close:
        head = ("明日盯盘预警: 🔴 防守底线——若明日开盘跌停迅速增至20家以上, "
                "或沪指跌破今日低点, 放弃买入并止损")
    else:
        head = ("尾盘盯盘预警: 🔴 防守底线——若后续半小时跌停迅速增至20家以上, "
                "或沪指跌破今日低点, 放弃买入并止损")
    return (head + "; 🟢 进攻信号——跌停≤10家 且 指数翻红 且 ETF出现脉冲/成交额趋势放大, "
            f"三者同时才视为托底成功; {status}。")


def _theme_guidance(limit: Dict, structure: Optional[Dict] = None) -> str:
    """主线题材定性(第3点)。

    标签改为「资金集中/局部抱团方向」, 不把消费电子/通信/半导体等科技成长
    误标成「避险方向」, 也不再把量能走平/广度修复的盘面写成「盘面普跌」「高切低」。
    """
    themes = limit.get("themes") or []
    if not themes:
        return ""
    top = "、".join(f"{hb}{n}" for hb, n in themes[:5])
    max_lb = limit.get("max_lb", 0)
    lb_s = f" 最高{max_lb}板" if max_lb > 0 else ""
    s = structure or {}
    avail = bool(s.get("available"))
    if avail and s.get("is_retreat"):
        return (f"主线题材(退潮期局部抱团): {top}{lb_s}。资金结构判别为"
                f"{s.get('verdict_short')}, 这些连板是存量资金退潮期的局部抱团, "
                f"未见低位承接, 只可低吸不可追高。")
    qual = _fs().quality_notes(s) if avail else ""
    name = _main_sector_name(s) if avail else ""
    target = f"向{name}集中抱团" if name else "局部抱团"
    if avail and s.get("quality_bad"):
        tail = f"但{qual}，主线接力脆弱，ST/垃圾股不参与，见炸板即减仓"
    elif avail and s.get("breadth_repair"):
        tail = "广度修复但非健康普涨，只能低吸不可追高"
    else:
        tail = "只能低吸不可追高"
    return (f"主线题材（资金集中/局部抱团方向）: {top}{lb_s}。"
            f"属存量资金{target}，{tail}。")


def _traded_minutes(ts: Optional[str] = None) -> Optional[int]:
    """由盘中时间戳(YYYYMMDDHHMMSS)或当前时间计算已开盘分钟数。

    返回 None 表示不在连续竞价时段(无法可靠外推)。
    与 national_team_monitor.calc_daily_metrics 的时间归一化口径一致。
    """
    try:
        if ts:
            h = int(ts[8:10]); m = int(ts[10:12])
        else:
            now = datetime.now(); h = now.hour; m = now.minute
        cur = h * 60 + m
        am_s, am_e = 9 * 60 + 30, 11 * 60 + 30   # 09:30~11:30
        pm_s, pm_e = 13 * 60, 15 * 60            # 13:00~15:00
        if cur < am_s:
            return None  # 未开盘
        traded = 0
        if cur >= am_s:
            traded += min(cur, am_e) - am_s
        if cur >= pm_s:
            traded += min(cur, pm_e) - pm_s
        return traded
    except Exception:
        return None


# --------------------------------------------------------------------------- #
# 指数分时缓存: 供「较昨日同时段」精确对比(方案①)
# --------------------------------------------------------------------------- #
def _fetch_index_minute(code: str) -> List[Dict]:
    """拉取当日指数分时, 返回 [{"t": "0930", "amt": 累计成交额元}, ...](升序)。

    数据源: 腾讯分时 web.ifzq.gtimg.cn/appstock/app/minute/query。
    仅返回当日分时(该接口不支持历史日期), 失败返回 []。
    """
    import urllib.request
    sym = _INDEX_SYMBOL.get(code)
    if not sym:
        return []
    try:
        url = f"https://web.ifzq.gtimg.cn/appstock/app/minute/query?code={sym}"
        req = urllib.request.Request(url, headers={
            "User-Agent": "Mozilla/5.0", "Referer": "https://gu.qq.com/"})
        d = json.loads(urllib.request.urlopen(req, timeout=12).read().decode("utf-8", "ignore"))
        data = d.get("data", {}).get(sym, {})
        inner = data.get("data", {}) if isinstance(data.get("data"), dict) else {}
        arr = inner.get("data", []) or []
        out = []
        for s in arr:
            parts = str(s).split()
            if len(parts) < 4:
                continue
            # '0930 3630.07 4134536 5650289833.00'
            try:
                amt = float(parts[3])  # 累计成交额(元)
            except (TypeError, ValueError):
                continue
            out.append({"t": parts[0], "amt": amt})
        return out
    except Exception as e:
        logger.warning("[market_sentiment] index minute fetch error %s: %s", code, e)
        return []


def _cache_minute(code: str, points: List[Dict]) -> None:
    """把当日分时序列写盘(按日期分文件, 供日后「同时段」对比)。

    写入 `{code}/{YYYY-MM-DD}.json`, 与昨日文件隔离, 盘中反复刷新不影响昨日基准。
    失败静默(缓存属增强, 不阻塞报告)。
    """
    if not points:
        return
    try:
        today = datetime.now().strftime("%Y-%m-%d")
        day_dir = _MINUTE_CACHE_DIR / code
        day_dir.mkdir(parents=True, exist_ok=True)
        fp = day_dir / f"{today}.json"
        payload = {"date": today, "points": points}
        fp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    except Exception as e:
        logger.warning("[market_sentiment] cache minute %s error: %s", code, e)


def _load_prev_same_time(code: str, hhmm: str) -> Optional[float]:
    """读「最近一个非今日交易日」的分时, 返回 ≤ hhmm 的最近时刻累计成交额(元)。

    无缓存 / 缓存为空 / 找不到同时刻 → None(调用方降级)。
    hhmm 格式如 "1005"; 分时点 t 如 "0930"/"1037"。
    """
    try:
        today = datetime.now().strftime("%Y-%m-%d")
        day_dir = _MINUTE_CACHE_DIR / code
        if not day_dir.exists():
            return None
        # 找 < 今日 的最近一个交易日缓存文件(按日期倒序)
        files = sorted(
            (f for f in day_dir.iterdir() if f.suffix == ".json" and f.stem < today),
            reverse=True)
        if not files:
            return None
        data = json.loads(files[0].read_text(encoding="utf-8"))
        points = data.get("points") or []
        if not points:
            return None
        best = None
        for p in points:
            t = str(p.get("t", ""))
            if t and t <= hhmm:
                best = p.get("amt")
            else:
                break
        return best if best is not None else None
    except Exception as e:
        logger.warning("[market_sentiment] load prev minute %s error: %s", code, e)
        return None


def _hhmm_from_ts(ts: Optional[str]) -> Optional[str]:
    """从时间戳 YYYYMMDDHHMMSS 提取 HHMM(如 "1005")。失败回退当前时间。"""
    try:
        if ts and len(ts) >= 12:
            return ts[8:12]
        return datetime.now().strftime("%H%M")
    except Exception:
        return None


def _amount_line(index: Dict) -> str:
    """成交额读数: 沪市+深市合计, 优先「较昨日同时段」精确对比, 否则降级外推。

    背景(2026-12-09 修订): 原实现把「当日累计成交额」硬套绝对阈值(<2万亿=缩量)
    做定性, 问题在于 10:05 这种偏早时点拿「已有量 × 240 ÷ 已开盘分钟」线性外推,
    时间越靠前越偏大, 且开盘半小时后量能是否衰减尚未展开, 此时盖「缩量」章等于
    用最不可靠的时间窗口下结论。

    方案①(首选): 用本地缓存「最近交易日」分时, 拿「昨日同一时刻」累计成交额
      做精确对比——今日 HHMM 累计 vs 缓存里同日 HHMM 累计, 得放/缩量 X%。
      分时基准由盘后 eod_analysis 调 persist_today_minute() 固化入库(收盘后
      抓当日完整 240 分钟分时), 盘中只读不写; 首日/缓存缺失时降级方案②③。
    方案②③(降级): 无昨日参照时, 用分段外推(开盘半小时集中度 27.6%)给「预估
      全天区间」, 标注「盘中外推误差较大、仅方向参考」; 开盘 ≤60 分钟(10:30 前)
      标注「偏早、待确认」, 不盖「缩量」章。
    """
    sh = index.get("000001")
    sz = index.get("399001")
    amts = []
    ts = None
    if sh and sh.get("amount"):
        amts.append(sh["amount"])
        ts = sh.get("ts") or ts
    if sz and sz.get("amount"):
        amts.append(sz["amount"])
        ts = sz.get("ts") or ts
    if not amts:
        return ""
    total_wan = sum(amts)             # 万元
    total_yi = total_wan / 10000.0    # 亿元
    total_yuan = total_wan * 10000.0  # 元(与分时缓存单位一致)

    # 已开盘分钟数(来自实时时间戳 ts, 兜底当前系统时间)
    traded = _traded_minutes(ts)
    hhmm = _hhmm_from_ts(ts)

    # ---- 方案①: 昨日同时段精确对比(优先) ----
    # 分时基准由盘后 eod_analysis 固化(见 persist_today_minute), 盘中只读不写,
    # 避免每 30 分钟一次运行反复污染基准。
    prev_total = 0.0
    prev_ok = 0
    for code in ("000001", "399001"):
        if not index.get(code):
            continue
        prev_amt = _load_prev_same_time(code, hhmm) if hhmm else None
        if prev_amt is not None:
            prev_total += prev_amt
            prev_ok += 1

    if prev_ok == 2 and prev_total > 0 and hhmm:
        prev_yi = prev_total / 1e8    # 昨日同时段(元 -> 亿元)
        rel = (total_yi - prev_yi) / prev_yi * 100.0
        if rel <= -10:
            vol_s = f"较昨日同时段({hhmm[:2]}:{hhmm[2:]})缩量约 {abs(rel):.0f}%"
        elif rel >= 10:
            vol_s = f"较昨日同时段({hhmm[:2]}:{hhmm[2:]})放量约 {rel:.0f}%"
        else:
            vol_s = f"较昨日同时段({hhmm[:2]}:{hhmm[2:]})基本持平"
        return (f"两市成交额 {total_yi:.0f} 亿({vol_s}; 昨日同时段 {prev_yi:.0f} 亿)。")

    # ---- 方案②③: 无昨日参照时降级为分段外推 + 待确认 ----
    if traded is None or traded <= 0:
        return f"两市成交额 {total_yi:.0f} 亿"

    # 分段外推(避免线性外推越早越偏大): 开盘 30 分钟集中度 27.6%
    OPEN_30_SHARE = 0.276
    if traded <= 30:
        frac = OPEN_30_SHARE * (traded / 30.0)
    else:
        frac = OPEN_30_SHARE + (1 - OPEN_30_SHARE) * (traded - 30) / 210.0
    ext = total_yi / frac if frac > 0 else total_yi * 240.0 / traded
    ext_lo = ext * 0.88
    ext_hi = ext * 1.12

    if traded <= 60:
        return (f"两市成交额 {total_yi:.0f} 亿(开盘 {traded} 分钟, 偏早)。"
                f"按当前速率估算全天约 {ext_lo:.0f}—{ext_hi:.0f} 亿, "
                f"但早盘估算误差较大、仅作方向参考; 开盘半小时后量能仍在释放, "
                f"是否全天放量/缩量需看 10:30—11:00 的衰减斜率。")

    return (f"两市成交额 {total_yi:.0f} 亿(开盘 {traded} 分钟)。"
            f"按当前速率估算全天约 {ext_lo:.0f}—{ext_hi:.0f} 亿"
            f"(盘中外推误差较大, 仅方向参考)。")


def persist_today_minute() -> int:
    """盘后固化「当日指数分时」为次日同时段对比基准(供 eod_analysis 调用)。

    收盘后(≥15:00)抓上证/深证成指当日完整分时, 写入
    data/index_minute_cache/{code}/{YYYY-MM-DD}.json, 由 eod-analysis.yml git
    提交入库。

    守卫(2026-12-09 修复): 盘中触发会抓到「截至当前」的残缺分时(如 10:51 仅
    82 点), 污染次日对比基准。故加两道校验:
      ① 时间守卫: 当前时刻 < 15:00 直接跳过(未收盘);
      ② 完整性守卫: 分时点数 < 235(全天 240 分钟)视为不完整, 拒绝固化。
    返回成功写入的指数个数(0/1/2), 失败/未收盘/不完整返回 0。
    """
    # ① 时间守卫: 未收盘不固化(避免盘中残缺分时入库)
    now = datetime.now()
    if now.hour < 15:
        logger.info("[market_sentiment] persist_today_minute skipped: before close (%s)", now.strftime("%H:%M"))
        return 0

    ok = 0
    for code in ("000001", "399001"):
        pts = _fetch_index_minute(code)
        # ② 完整性守卫: 全天 240 分钟, 要求 ≥235 点(容差)才算完整收盘分时
        if pts and len(pts) >= 235:
            _cache_minute(code, pts)
            ok += 1
        else:
            logger.warning("[market_sentiment] persist_today_minute %s incomplete (%d points), skip", code, len(pts))
    return ok


def _etf_guidance(index: Dict, national: Dict) -> str:
    """ETF 操作指引(方向3+第2点: 告诉用户「买哪个方向、怎么买」)。

    微调口径(傻瓜化): 去掉「金字塔/网格」量化术语, 翻译成大白话——
      「分2-3批轻仓买入, 单只ETF总仓位不超过X%, 切忌一把梭」。
    """
    national_on = national.get("level") in ("extreme", "normal")
    gap = style_gap(index)
    if not national_on:
        return "无大资金异动, 不追买宽基, 等待明确护盘信号。"
    if gap is None:
        return ("方向不明, 若参与请分2-3批轻仓买入(单只ETF总仓位不超过10%), "
                "切忌一把梭, 严设止损。")
    if gap >= STYLE_GAP_DEFENSIVE:
        return ("只买防御端(沪深300/上证50), 绝不碰创业板/科创等今日领跌的成长类ETF。"
                "若明日急跌企稳, 可分2-3批轻仓买入, 单只ETF总仓位不超过10%, "
                "切忌一把梭, 跌破今日低点坚决止损。")
    if gap <= STYLE_GAP_OFFENSIVE:
        return ("成长强于防御: 可跟随买创业板/科创类ETF, 但已大跌需防惯性, "
                "分2-3批轻仓(单只不超过10%), 切忌一次性满仓。")
    return ("风格均衡: 宽基方向不明, 若参与请分2-3批轻仓试错(单只不超过10%), "
            "切忌一把梭。")


def _risk_line(index: Dict, limit: Dict, national: Dict, is_after_close: bool) -> str:
    """风险提示(降级措辞): 缩量阴跌 ≠ 系统性流动性危机。

    is_after_close: 是否盘后(收盘后)。盘后版给「明日计划」口径, 盘中版给「当前趋势」口径。
    """
    gap = style_gap(index)
    dt = limit.get("dt") or 0
    delta_dt = limit.get("delta_dt")
    national_on = national.get("level") in ("extreme", "normal")
    # 首测不判风险方向(无同期基准, 只凭绝对数容易误报"缩量阴跌")
    if limit.get("is_first"):
        return ""
    # 缩量阴跌(风格裂差偏防御) + 跌停仍在累积 → 托而不举风险
    if national_on and gap is not None and gap >= STYLE_GAP_DEFENSIVE:
        if dt > 0 and (delta_dt is None or delta_dt >= 0):
            if is_after_close:
                return "缩量阴跌, 托底未确认; 明日若低开需防惯性, 观察跌停是否止增。"
            return "缩量阴跌, 托底未确认; 当前趋势未见拐点, 不宜左侧重仓。"
    if delta_dt is not None and delta_dt > 0 and dt > PANIC_DT_TOTAL:
        return "跌停仍在累积且总数偏高, 缩量阴跌风险上升。"
    return ""


def _delta_s(v: Optional[int]) -> str:
    if v is None:
        return "(首测)"
    if v > 0:
        return f"↑{v}"
    if v < 0:
        return f"↓{abs(v)}"
    return "→持平"


def _trend_line(limit: Dict, after_close: bool = True) -> str:
    """把趋势斜率字段转成中文趋势定性(变化方向比绝对值更重要)。

    微调口径(消除小矛盾):
      - 去掉「↑/↓」盘中动态符号(盘后复盘版下今天已收盘, 动态箭头无意义);
      - 不再在括号里写「跌停加速/缓慢累积」(与「弱势阴跌」定性有轻微冲突),
        改为用「跌停数是否收敛」「涨停数是否回升」的客观陈述;
      - 时段无关措辞: 盘中说「当前」、盘后说「尾盘」; 涨停用「较前值回升」
        而非「午后回升」(上午切片说"午后"是错的)。
    """
    t_dt = limit.get("trend_dt")
    t_zt = limit.get("trend_zt")
    dt = limit.get("dt") or 0
    when = "尾盘" if after_close else "当前"

    # 主判词: 弱势阴跌(恐慌措辞已降级) / 跌停收敛 / 跌停拐头
    if t_dt in ("worsening", "creeping"):
        main = "弱势阴跌, 局部风险释放"
    elif t_dt == "turning":
        main = "跌停拐头, 踩踏停止"
    elif t_dt == "converging":
        main = "跌停收敛, 情绪修复"
    else:
        main = ""

    # 客观细节陈述(替代盘中动态箭头, 且不绑定"午后"等时段词)
    detail = []
    if dt > 0:
        if t_dt in ("turning", "converging"):
            detail.append(f"跌停数{when}已收敛({dt}家)")
        elif t_dt == "worsening":
            detail.append(f"跌停数{when}仍在增加({dt}家)")
        elif t_dt == "creeping":
            detail.append(f"跌停数{when}未收敛({dt}家)")
        else:
            detail.append(f"跌停数{when}与前值持平({dt}家)")
    if t_zt in ("surging", "repairing"):
        detail.append("涨停数较前值回升")
    elif t_zt == "fading":
        detail.append("涨停数较前值转弱")

    parts = []
    if main:
        parts.append(main)
    if detail:
        parts.append(" | ".join(detail))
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
