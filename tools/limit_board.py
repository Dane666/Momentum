# -*- coding: utf-8 -*-
"""涨跌停家数统计 + 市场热度/题材解析。

数据源: 东方财富涨停/跌停股池接口 (push2ex.eastmoney.com)
  - getTopicZTPool: 当日实时涨停股池 (含行业板块 hybk / 连板数 lbc / 涨停统计 zttj)
  - getTopicDTPool: 当日实时跌停股池 (仅取 tc 总家数; pool 明细盘中常为空, 不依赖)

用途: position_monitor 每半小时触发时生成「市场热度简报」——
  1) 涨停/跌停家数 (绝对热度)
  2) 相邻两次运行的增减对比 (热度变化方向)
  3) 涨停题材聚合 (哪个行业/题材最热) + 连板高度 (情绪高度)

接口字段 (getTopicZTPool pool[]):
  c=代码 n=名称 p=价(×1000) zdp=涨跌幅 amount=成交额 lbc=连板数 fbt/lbt=首/末封板时间
  hybk=行业板块 zttj={days:近N天涨停次数, ct:连续涨停天数} tc=总家数 qdate=数据日期
"""
from __future__ import annotations

import json
import logging
import os
from collections import Counter
from datetime import datetime
from pathlib import Path
from typing import Dict, List, Optional, Tuple

logger = logging.getLogger("limit_board")

try:
    import requests
except Exception:  # pragma: no cover
    requests = None

_PROJ = Path(__file__).resolve().parent.parent
SNAPSHOT_FILE = str(_PROJ / "data" / "limit_board_snapshot.json")

_UT = "7eea3edcaed734bea9cbfc24409ed989"
_HEADERS = {"Referer": "https://quote.eastmoney.com/",
            "User-Agent": "Mozilla/5.0"}

# 热度评级阈值 (以涨停家数为主要刻度, 经验值, 基于 A股日均涨停分布):
#  熊市 20~60 / 震荡市 50~100 / 牛市 100~200 / 高潮 200+。
#  注意: 盘中为动态累积值, 早盘偏低、尾盘偏高属正常。
HEAT_LEVELS = [
    (200, "🔥🔥 极度亢奋", "涨停潮, 情绪高潮, 谨防次日分歧/炸板见顶"),
    (100, "🔥 亢奋", "赚钱效应强, 题材扩散, 但需警惕高位接力风险"),
    (60, "🟢 活跃", "市场情绪健康偏暖, 主线清晰可参与"),
    (30, "🟡 温和", "结构性行情, 仅局部题材有赚钱效应"),
    (0, "⚪ 冰冷", "情绪冰点, 涨停稀少, 观望或博情绪修复"),
]


def _disable_proxy():
    """清除代理环境变量(东财接口须直连), 复用项目 proxy_guard 或手动清除。"""
    try:
        from momentum.data.proxy_guard import disable_proxy
        disable_proxy()
    except Exception:
        for k in ("http_proxy", "https_proxy", "HTTP_PROXY", "HTTPS_PROXY",
                  "all_proxy", "ALL_PROXY"):
            os.environ.pop(k, None)


def _get(url: str, timeout: int = 12) -> Optional[dict]:
    if requests is None:
        return None
    try:
        r = requests.get(url, headers=_HEADERS, timeout=timeout)
        if r.status_code != 200:
            return None
        return r.json()
    except Exception as e:
        logger.warning("[limit_board] fetch error: %s", e)
        return None


def fetch_zt_pool() -> Tuple[int, List[dict]]:
    """抓取当日实时涨停股池。返回 (总家数, 明细列表)。失败返回 (0, [])。"""
    url = (f"https://push2ex.eastmoney.com/getTopicZTPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return 0, []
    data = d.get("data") or {}
    tc = int(data.get("tc") or 0)
    pool = data.get("pool") or []
    return tc, pool


def fetch_dt_count() -> int:
    """抓取当日实时跌停家数(仅取 tc, 跌停 pool 明细盘中常为空)。失败返回 0。"""
    url = (f"https://push2ex.eastmoney.com/getTopicDTPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return 0
    data = d.get("data") or {}
    return int(data.get("tc") or 0)


def fetch_zb_count() -> int:
    """抓取当日实时炸板家数(仅取 tc)。失败返回 0。

    炸板率 = 炸板家数 / (涨停家数 + 炸板家数), 是判断"多空分歧"的关键。
    """
    url = (f"https://push2ex.eastmoney.com/getTopicZBPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return 0
    data = d.get("data") or {}
    return int(data.get("tc") or 0)


def heat_level(zt_count: int) -> Tuple[str, str]:
    """按涨停家数给出热度评级。返回 (评级标签, 解读)。"""
    for th, label, note in HEAT_LEVELS:
        if zt_count >= th:
            return label, note
    return "⚪ 冰冷", "情绪冰点"


def aggregate_theme(pool: List[dict], top_n: int = 8) -> List[Tuple[str, int]]:
    """按行业板块(hybk)聚合涨停题材, 返回 [(行业, 涨停家数)] 降序。"""
    cnt = Counter()
    for p in pool:
        hb = (p.get("hybk") or "").strip()
        if hb:
            cnt[hb] += 1
    return cnt.most_common(top_n)


def max_lianban(pool: List[dict]) -> Tuple[int, int]:
    """返回 (最高连板数, 该高度股票数)。lbc=连板数。"""
    if not pool:
        return 0, 0
    mx = max(int(p.get("lbc") or 0) for p in pool)
    n = sum(1 for p in pool if int(p.get("lbc") or 0) == mx)
    return mx, n


def top_limit_stocks(pool: List[dict], top_n: int = 6) -> List[dict]:
    """按连板高度优先、成交额次之, 返回代表性涨停股(龙头梯队)。"""
    def key(p):
        try:
            lb = int(p.get("lbc") or 0)
        except (TypeError, ValueError):
            lb = 0
        try:
            amt = float(p.get("amount") or 0)
        except (TypeError, ValueError):
            amt = 0
        return (lb, amt)
    ordered = sorted(pool, key=key, reverse=True)
    return ordered[:top_n]


# --------------------------------------------------------------------------- #
# 快照持久化: 存最近 N 次运行(用于趋势斜率/拐点识别)
# --------------------------------------------------------------------------- #
SNAPSHOT_KEEP = 4  # 保留最近 4 次快照(本次+前3次), 用于算"近3切片累计增量 + 加速与否"


def _load_snapshots() -> List[dict]:
    """读取快照历史列表(升序, 最旧在前)。兼容旧版单次快照 dict 结构。"""
    try:
        raw = json.loads(Path(SNAPSHOT_FILE).read_text(encoding="utf-8"))
    except Exception:
        return []
    if isinstance(raw, list):
        return raw
    # 兼容旧版: 单次 dict → 包成单元素列表
    if isinstance(raw, dict) and raw.get("zt") is not None:
        return [raw]
    return []


def _save_snapshots(history: List[dict]):
    try:
        Path(SNAPSHOT_FILE).parent.mkdir(parents=True, exist_ok=True)
        Path(SNAPSHOT_FILE).write_text(
            json.dumps(history, ensure_ascii=False, indent=2), encoding="utf-8")
    except Exception as e:
        logger.warning("[limit_board] save snapshot error: %s", e)


def _delta(cur: int, prev: Optional[int]) -> Optional[int]:
    """当前 vs 上次家数的差值; 上次缺失时返回 None(表示无从对比)。"""
    if prev is None:
        return None
    return cur - prev


def _delta_str(delta: Optional[int]) -> str:
    if delta is None:
        return "(首测, 无对比)"
    if delta > 0:
        return f"↑ +{delta} (较上次增多)"
    if delta < 0:
        return f"↓ {delta} (较上次减少)"
    return "→ 0 (持平)"


# ---- 趋势斜率(拐点识别) ----
def trend_dt_detail(history: List[dict], cur_dt: int) -> Dict:
    """跌停家数趋势的完整刻画(方向2: 拉长窗口, 区分「加速蔓延」与「缓慢累积」)。

    问题: 缩量阴跌下, 跌停可能 10→12→14→16 缓慢累积, 若只对比相邻两个
    半小时切片, 每半小时增量 +2 会被误判为「跌停加速↑(恐慌蔓延)」, 产生假加速。
    解法: 用最近 2~3 个切片算二阶差分(增量在扩大还是收窄), 并给出累计增量。

    返回 dict:
      trend : 'worsening'(加速蔓延) | 'creeping'(缓慢累积) | 'converging'(收敛)
              | 'turning'(拐头向下) | None(无对比)
      cum   : 近窗口跌停累计增量(最早历史切片 → 当前)
      slices: 参与累计的切片数(不含本次)
      accel : bool, 是否「加速」(最近一次增量 > 上一次增量)
    """
    out: Dict = {"trend": None, "cum": 0, "slices": 0, "accel": False}
    if not history:
        return out
    prev_dt = history[-1].get("dt")
    if prev_dt is None:
        return out
    cur_delta = cur_dt - prev_dt
    # 近窗口累计增量: 最早历史切片 → 当前
    first_dt = history[0].get("dt")
    if first_dt is not None:
        out["cum"] = cur_dt - first_dt
        out["slices"] = len(history)

    # 单次增量方向
    if cur_delta < 0:
        # 有≥2个历史切片时, 判断是否「拐头向下」(上次在增、本次转减)
        if len(history) >= 2:
            prev2_dt = history[-2].get("dt")
            if prev2_dt is not None and (prev_dt - prev2_dt) > 0:
                out["trend"] = "turning"
                return out
        # 跌停在减少, 且降幅明显(>30%) → 恐慌收敛
        if prev_dt > 0 and abs(cur_delta) / prev_dt >= 0.30:
            out["trend"] = "converging"
        return out

    if cur_delta > 0:
        # 有≥2个历史切片时, 用二阶差分区分「加速」vs「缓慢累积」
        if len(history) >= 2:
            prev2_dt = history[-2].get("dt")
            if prev2_dt is not None:
                prev_delta = prev_dt - prev2_dt   # 上一次增量
                # 上次在增、本次增幅收窄或持平 → 收敛(非加速)
                if prev_delta > 0 and cur_delta < prev_delta:
                    out["trend"] = "converging"
                    return out
                # 本次增量 > 上次增量(且上次也在增) → 真·加速蔓延
                if prev_delta > 0 and cur_delta > prev_delta:
                    out["trend"] = "worsening"
                    out["accel"] = True
                    return out
                # 上次未增(≤0)而本次在增 → 由降转增, 但量级不大时视为「缓慢累积」起点
                if prev_delta <= 0 and cur_delta <= 5:
                    out["trend"] = "creeping"
                    return out
        # 仅1个历史切片或无法算二阶: 增量很小 → 缓慢累积; 增量较大 → 加剧
        if cur_delta <= 5:
            out["trend"] = "creeping"
        else:
            out["trend"] = "worsening"
        return out

    # cur_delta == 0
    return out


def trend_dt(history: List[dict], cur_dt: int) -> Optional[str]:
    """跌停家数趋势(向后兼容封装): 返回 trend_dt_detail 的 trend 字段。

    返回 'converging' | 'worsening' | 'turning' | 'creeping' | None。
    """
    return trend_dt_detail(history, cur_dt)["trend"]


def trend_zt(history: List[dict], cur_zt: int) -> Optional[str]:
    """涨停家数趋势: 判断"情绪修复/情绪转弱"。

    返回 'repairing'(修复) | 'fading'(转弱) | 'surging'(跳增) | None。
    """
    if not history:
        return None
    prev_zt = history[-1].get("zt")
    if prev_zt is None:
        return None
    cur_delta = cur_zt - prev_zt
    if cur_delta >= 20:
        return "surging"       # 半小时涨停跳增 ≥20 家 → 情绪修复中
    if cur_delta >= 5:
        return "repairing"
    if cur_delta <= -10:
        return "fading"
    return None


def build_brief() -> Dict:
    """构建市场热度简报数据(抓取 + 聚合 + 增减对比 + 趋势斜率 + 写快照)。

    返回 dict: {zt, dt, zb, delta_zt, delta_dt, delta_zb, trend_dt, trend_zt,
               heat, heat_note, themes, max_lb, max_lb_n, leaders,
               prev_zt, prev_dt, prev_zb, ts}
    """
    _disable_proxy()
    now = datetime.now()
    ts = now.strftime("%Y-%m-%d %H:%M:%S")

    zt, pool = fetch_zt_pool()
    dt = fetch_dt_count()
    zb = fetch_zb_count()

    history = _load_snapshots()
    prev = history[-1] if history else None
    prev_zt = prev.get("zt") if prev else None
    prev_dt = prev.get("dt") if prev else None
    prev_zb = prev.get("zb") if prev else None

    heat, heat_note = heat_level(zt)
    themes = aggregate_theme(pool)
    max_lb, max_lb_n = max_lianban(pool)
    leaders = top_limit_stocks(pool)

    # 趋势斜率(拐点识别, 方向2: 拉长窗口区分加速/缓慢累积)
    t_detail = trend_dt_detail(history, dt)
    t_dt = t_detail["trend"]
    t_zt = trend_zt(history, zt)

    # 写快照历史(本次追加, 保留最近 N 次)
    history.append({
        "zt": zt, "dt": dt, "zb": zb, "ts": ts,
        "heat": heat,
        "max_lb": max_lb,
    })
    _save_snapshots(history[-SNAPSHOT_KEEP:])

    return {
        "zt": zt, "dt": dt, "zb": zb,
        "delta_zt": _delta(zt, prev_zt), "delta_dt": _delta(dt, prev_dt),
        "delta_zb": _delta(zb, prev_zb),
        "trend_dt": t_dt, "trend_zt": t_zt,
        # 方向2新增: 近窗口累计增量 + 是否加速(用于区分「缓慢累积」vs「加速蔓延」)
        "dt_cum": t_detail["cum"], "dt_cum_slices": t_detail["slices"],
        "dt_accel": t_detail["accel"],
        "prev_zt": prev_zt, "prev_dt": prev_dt, "prev_zb": prev_zb,
        "heat": heat, "heat_note": heat_note,
        "themes": themes,
        "max_lb": max_lb, "max_lb_n": max_lb_n,
        "leaders": leaders,
        "ts": ts,
    }


def render_brief(b: Dict) -> str:
    """把简报数据渲染成 Bark 文本。"""
    lines = [f"🌡️ 市场热度简报 | {b['ts']}", "─" * 40]

    # 涨跌停家数 + 增减对比
    zt_d = _delta_str(b["delta_zt"])
    dt_d = _delta_str(b["delta_dt"])
    lines.append(f"🚀 涨停 {b['zt']} 只   {zt_d}")
    lines.append(f"💥 跌停 {b['dt']} 只   {dt_d}")

    # 热度评级
    lines.append(f"\n{b['heat']}")
    if b["heat_note"]:
        lines.append(f"  {b['heat_note']}")

    # 连板高度
    if b["max_lb"] and b["max_lb"] > 0:
        lines.append(f"\n🎢 连板高度: {b['max_lb']}连板 ×{b['max_lb_n']}只")

    # 题材聚合
    if b["themes"]:
        lines.append("\n📌 涨停题材 Top:")
        for hb, n in b["themes"]:
            lines.append(f"  {hb}: {n}只")

    # 龙头梯队
    if b["leaders"]:
        lines.append("\n🏆 龙头梯队:")
        for p in b["leaders"]:
            nm = p.get("n", "?")
            lb = int(p.get("lbc") or 0)
            price = float(p.get("p") or 0) / 1000
            zdp = float(p.get("zdp") or 0)
            lb_s = f"{lb}连板" if lb >= 2 else "首板"
            lines.append(f"  {nm}  ¥{price:.2f} {zdp:+.1f}%  {lb_s}")

    return "\n".join(lines)


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s [%(levelname)s] %(message)s")
    b = build_brief()
    print(render_brief(b))
