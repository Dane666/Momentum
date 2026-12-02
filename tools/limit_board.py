# -*- coding: utf-8 -*-
"""涨跌停家数统计 + 市场热度/题材解析。

数据源: 东方财富涨停/跌停股池接口 (push2ex.eastmoney.com)
  - getTopicZTPool: 当日实时涨停股池 (含行业板块 hybk / 连板数 lbc / 涨停统计 zttj)
  - getTopicDTPool: 当日实时跌停股池 (仅取 tc 总家数; pool 明细盘中常为空, 不依赖)

🔑 ST 补丁(2026-12-02 实证): 东财涨跌停池**剔除 ST/*ST 股**(池内 ST 家数恒为 0)。
  例: 2026-12-02 10:10 接口返回 dt=0, 但腾讯全市场扫描实为 6 家跌停(全是 *ST),
  导致报告输出"跌停 0 极健康"这种严重低估风险的结论。
  故本模块在 东财(非ST) 之外, 用腾讯行情对 data/stock_names.json 里的 ST 名单
  (约 209 只) 补算 ST 涨跌停, 合计值才与历史分位基准(全市场含ST)口径一致。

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

# --------------------------------------------------------------------------- #
# 历史分位基准 (收盘终值口径)
# --------------------------------------------------------------------------- #
# 数据来源: 本地 qlib_pro_v16.db kline_cache 全市场日线(约4230只)自算,
#   按板块限幅(主板10%/创业板科创板20%/北交所30%/ST 5%), 剔除异常涨跌幅。
#   区间 2026-08-03 ~ 2026-12-01, 共 81 个交易日。
# 关键教训: 均值会被极端日严重污染 —— 2026-11-27 涨停 453 家(主板352只涨停,
#   经核查为真实普涨日), 单日即把涨停均值从 54 拉到 68。故情绪基准一律用
#   中位数 + 分位数, 不用算术平均。
# ⚠️ 局限: kline_cache 只有约 4228 只(缺北交所及部分新股/次新), 故绝对值低于
#   东财/行情软件的全市场口径约 15~20%; 但分位是同一口径下算的, 用于分档可比。
# 🔁 2026-12-02 重算: 修正 ST 误判(旧名含*ST 的已摘帽股被按 5% 判成涨停/跌停),
#   涨停 P50 54→51、跌停 P50 13→10; 东财历史接口只能回捞最近数日(更早返回 0),
#   无法用东财口径重建 81 日历史, 故基线仍取 kline 口径。
ZT_PCTS = {"p10": 30, "p25": 38, "p50": 51, "p75": 68, "p90": 91, "mean": 60}
DT_PCTS = {"p10": 2, "p25": 5, "p50": 10, "p75": 19, "p90": 55, "mean": 19}

# ST 占比尾部基准(2026-12-02 重算): ST涨停/涨停总数 中位 2.9%, P75 4.4%, P90 6.5%, 最大 17%。
# 用途: ST 涨停潮 != 赚钱效应, 而是"主线缺失、资金炒垃圾股"的尾部信号。
#   实测 ST占比 与当日全市场中位涨幅相关性 ≈0(+0.005), 与次日 ≈+0.077 → 不是反向指标,
#   故并入情绪总分无益; 但占比 >P90(7%) 时定性提示"垃圾股行情"。
ST_RATIO_P90 = 0.065

# 热度评级阈值 (以涨停家数为刻度, 采用上述真实分位数, 替代原先的主观 200/100/60/30):
HEAT_LEVELS = [
    (200, "🔥🔥 极度亢奋", "涨停潮, 情绪高潮, 谨防次日分歧/炸板见顶"),
    (96,  "🔥 亢奋", "赚钱效应强(≥P90), 题材扩散, 警惕高位接力风险"),
    (74,  "🟢 活跃", "情绪偏热(P75~P90), 主线较清晰可参与"),
    (54,  "🟢 正常偏暖", "情绪健康(P50~P75), 可正常参与"),
    (39,  "🟡 温和", "结构性行情(P25~P50), 仅局部题材有赚钱效应"),
    (30,  "🟡 偏冷", "赚钱效应偏弱(P10~P25), 谨慎参与"),
    (0,   "⚪ 冰冷", "情绪冰点(低于P10), 观望或博情绪修复"),
]

# --------------------------------------------------------------------------- #
# 日内完成度曲线 (解决"盘中累积值 vs 收盘终值"口径错配)
# --------------------------------------------------------------------------- #
# 涨停/跌停家数是当日累积值: 早盘必然少, 直接拿去比"全天中位54"会把正常早盘
# 误判成"冰点"。用完成度曲线把盘中值折算成"全天等效值"再分档。
# 校准依据(2026-12 实盘两个交易日):
#   12-01: 10:14 涨停51 -> 收盘65, 44分钟约完成 78%
#   12-02: 09:33 涨停22 / 09:52 涨停43, 若全天约65则分别约完成 34% / 66%
# 注: 这是经验曲线(涨停多在早盘形成), 折算仅为估算, 报告须标注"约"。
_ZT_COMPLETION = [
    (0, 0.00), (3, 0.34), (10, 0.48), (15, 0.56), (22, 0.66),
    (30, 0.72), (45, 0.79), (60, 0.83), (90, 0.88),
    (120, 0.93), (180, 0.97), (240, 1.00),
]


def traded_minutes(now: Optional[datetime] = None) -> int:
    """已交易分钟数(0~240), 自动处理午休 11:30-13:00。"""
    now = now or datetime.now()
    t = now.hour * 60 + now.minute
    am_open, am_close = 9 * 60 + 30, 11 * 60 + 30
    pm_open, pm_close = 13 * 60, 15 * 60
    if t <= am_open:
        return 0
    if t <= am_close:
        return t - am_open
    if t <= pm_open:
        return 120
    if t <= pm_close:
        return 120 + (t - pm_open)
    return 240


def zt_completion(now: Optional[datetime] = None) -> float:
    """当前时点涨停家数约占全天终值的比例(0~1), 线性插值。"""
    m = traded_minutes(now)
    prev_t, prev_v = _ZT_COMPLETION[0]
    for t, v in _ZT_COMPLETION:
        if m <= t:
            if t == prev_t:
                return v
            return prev_v + (v - prev_v) * (m - prev_t) / (t - prev_t)
        prev_t, prev_v = t, v
    return 1.0


def zt_full_day_est(zt: int, now: Optional[datetime] = None):
    """把盘中涨停家数折算为"全天等效值"。返回 (估算值, 完成度)。

    完成度过低(<20%, 约开盘2分钟内)时估算无意义, 返回 (None, 完成度) 让调用方降级。
    """
    c = zt_completion(now)
    if c < 0.20:
        return None, c
    return zt / c, c


def zt_level(zt: int) -> Tuple[str, str]:
    """涨停家数分档(收盘口径, 真实分位)。返回 (标签, 分位描述)。"""
    if zt >= ZT_PCTS["p90"]:
        return "🔥 亢奋", "P90以上"
    if zt >= ZT_PCTS["p75"]:
        return "🟢 活跃", "P75-P90"
    if zt >= ZT_PCTS["p50"]:
        return "🟢 正常偏暖", "P50-P75"
    if zt >= ZT_PCTS["p25"]:
        return "🟡 温和", "P25-P50"
    if zt >= ZT_PCTS["p10"]:
        return "🟡 偏冷", "P10-P25"
    return "⚪ 冰点", "P10以下"


def dt_level(dt: int) -> Tuple[str, str]:
    """跌停家数分档(收盘口径, 真实分位)。跌停越多越弱。"""
    if dt >= DT_PCTS["p90"]:
        return "🔴 踩踏", "P90以上"
    if dt >= DT_PCTS["p75"]:
        return "🟠 恐慌", "P75-P90"
    if dt >= DT_PCTS["p50"]:
        return "🟡 偏弱", "P50-P75"
    if dt >= DT_PCTS["p25"]:
        return "🟢 正常", "P25-P50"
    if dt >= DT_PCTS["p10"]:
        return "🟢 健康", "P10-P25"
    return "🟢 极健康", "P10以下"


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


def fetch_zt_pool() -> Tuple[Optional[int], List[dict]]:
    """抓取当日实时涨停股池。返回 (总家数, 明细列表)。

    🔑 失败时家数返回 None(**不是 0**): "接口挂了"与"真的没人涨停"必须区分,
    否则会把数据故障渲染成"⚪ 冰冷 情绪冰点"这种反向信号。
    """
    url = (f"https://push2ex.eastmoney.com/getTopicZTPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return None, []
    data = d.get("data") or {}
    tc = int(data.get("tc") or 0)
    pool = data.get("pool") or []
    return tc, pool


def fetch_dt_count() -> Optional[int]:
    """抓取当日实时跌停家数(仅取 tc, 跌停 pool 明细盘中常为空)。

    失败返回 None(不是 0); 注意此值**不含 ST**(东财池剔除风险警示股),
    实际取值请用 fetch_st_limit_counts() 补算后合计。
    """
    url = (f"https://push2ex.eastmoney.com/getTopicDTPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return None
    data = d.get("data") or {}
    return int(data.get("tc") or 0)


def fetch_zb_count() -> Optional[int]:
    """抓取当日实时炸板家数(仅取 tc)。失败返回 None。

    炸板率 = 炸板家数 / (涨停家数 + 炸板家数), 是判断"多空分歧"的关键。
    """
    url = (f"https://push2ex.eastmoney.com/getTopicZBPool"
           f"?ut={_UT}&dpt=wz.ztzt&Pageindex=0&pagesize=1000&sort=fbt:asc"
           f"&date={datetime.now().strftime('%Y%m%d')}")
    d = _get(url)
    if not d:
        return None
    data = d.get("data") or {}
    return int(data.get("tc") or 0)


# --------------------------------------------------------------------------- #
# ST 涨跌停补丁 (东财池不含 ST, 用腾讯行情补)
# --------------------------------------------------------------------------- #
_ST_NAMES_FILE = _PROJ / "data" / "stock_names.json"


def _st_name_map() -> Dict[str, str]:
    """返回 {code: name} 且 name 含 ST 的名单(约 200 只)。读取失败返回空 dict。"""
    try:
        raw = json.loads(_ST_NAMES_FILE.read_text(encoding="utf-8"))
    except Exception as e:
        logger.warning("[limit_board] 读 ST 名单失败: %s", e)
        return {}
    out = {}
    for code, name in (raw or {}).items():
        if "ST" in str(name).upper():
            out[str(code).zfill(6)] = str(name)
    return out


def _tx_symbol(code: str) -> str:
    c = str(code).zfill(6)
    if c.startswith(("6", "9")):
        return "sh" + c
    if c.startswith(("0", "3", "2")):
        return "sz" + c
    if c.startswith(("4", "8")):
        return "bj" + c
    return "sh" + c


def _limit_of(code: str, name: str, pct: float) -> Tuple[float, bool]:
    """判定当日涨跌幅限制(%), 以及是否按「5%板 ST」处理。

    🔑 名称会过期(2026-12-02 教训): `data/stock_names.json` 是静态缓存, 摘帽股
    仍留着 *ST 旧名。若只凭名字给 5% 限幅, 会把 +10% 的已摘帽股判成 ST 涨停
    (实盘核到 12-01 有 15 只「ST」涨幅 >5%), 涨跌停家数会被系统性虚增。

    故加价格校验: **主板 + 名字含ST + |当日涨跌幅|≤5.6%** 才认定为 5% 板;
    一旦突破 5.6%, 说明它适用 10%(退市整理/已摘帽), 按普通股处理。
    创业板/科创板 ST 本就是 20% 限幅, 与普通股相同, 无需特殊判断。

    返回 (限幅%, 是否计为 ST)。
    """
    c = str(code).zfill(6)
    is_st_name = "ST" in (name or "").upper()
    if c.startswith(("300", "301", "688", "689")):
        return 20.0, is_st_name and abs(pct) <= 20.6
    if c.startswith(("4", "8")):
        return 30.0, is_st_name and abs(pct) <= 30.6
    if is_st_name and abs(pct) <= 5.6:
        return 5.0, True
    return 10.0, False


def _st_limit_pct(code: str, name: str = "", pct: float = 0.0) -> float:
    """向后兼容封装: 返回 _limit_of 的限幅部分。"""
    return _limit_of(code, name, pct)[0]



def fetch_st_limit_counts() -> Dict:
    """用腾讯行情补算 ST 股的涨停/跌停家数。

    返回 {'st_zt': int|None, 'st_dt': int|None, 'scanned': int}
    失败(全部请求异常)时 st_zt/st_dt 为 None, 调用方须降级而非当 0。
    """
    names = _st_name_map()
    if not names:
        return {"st_zt": None, "st_dt": None, "scanned": 0}
    if requests is None:
        return {"st_zt": None, "st_dt": None, "scanned": 0}

    codes = list(names.keys())
    syms = [_tx_symbol(c) for c in codes]
    headers = {"Referer": "https://finance.sina.com.cn", "User-Agent": "Mozilla/5.0"}
    got: Dict[str, Tuple[float, float, float, str]] = {}   # code -> (cur, pre, pct, 实时名)
    ok_req = 0
    batch = 60
    for i in range(0, len(syms), batch):
        chunk = syms[i:i + batch]
        try:
            r = requests.get("https://qt.gtimg.cn/q=" + ",".join(chunk),
                             headers=headers, timeout=10)
            if r.status_code != 200:
                continue
            r.encoding = "gbk"
            ok_req += 1
            for line in r.text.split(";"):
                if "~" not in line:
                    continue
                p = line.split("~")
                if len(p) < 40:
                    continue
                try:
                    got[str(p[2]).zfill(6)] = (float(p[3]), float(p[4]),
                                               float(p[32]), str(p[1]))
                except (TypeError, ValueError):
                    continue
        except Exception as e:
            logger.warning("[limit_board] ST 行情批次失败: %s", e)

    if ok_req == 0:
        return {"st_zt": None, "st_dt": None, "scanned": 0}

    st_zt = st_dt = 0
    eff = 0        # 经价格校验后真正按 ST(5%板) 计的只数
    for code, (cur, pre, pct, rt_name) in got.items():
        if cur <= 0 or pre <= 0:      # 停牌 / 无报价
            continue
        # 用腾讯实时名字(而非静态 names.json)判定 ST, 并做价格校验防"已摘帽"误判
        lim, is_st = _limit_of(code, rt_name, pct)
        if not is_st:
            continue
        eff += 1
        up = round(pre * (1 + lim / 100) + 1e-9, 2)
        dn = round(pre * (1 - lim / 100) + 1e-9, 2)
        if cur >= up - 0.005:
            st_zt += 1
        elif cur <= dn + 0.005:       # 含跌破跌停价(退市整理/数据跳变), 一律算极弱
            st_dt += 1
    return {"st_zt": st_zt, "st_dt": st_dt, "scanned": len(got), "st_effective": eff}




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

    口径: zt/dt 为**全市场合计**(东财非ST池 + 腾讯ST补算), 与历史分位基准一致。
          非ST / ST 的拆分另存 zt_nonst / dt_nonst / st_zt / st_dt, 供报告标注。
    数据故障时 zt/dt 为 None(不再伪装成 0), data_ok=False。

    返回 dict: {zt, dt, zb, delta_zt, delta_dt, delta_zb, trend_dt, trend_zt,
               heat, heat_note, themes, max_lb, max_lb_n, leaders,
               prev_zt, prev_dt, prev_zb, ts, ...}
    """
    _disable_proxy()
    now = datetime.now()
    ts = now.strftime("%Y-%m-%d %H:%M:%S")

    zt_nonst, pool = fetch_zt_pool()
    dt_nonst = fetch_dt_count()
    zb = fetch_zb_count()
    # ST 补丁: 东财涨跌停池剔 ST, 不补算会得出"跌停 0 极健康"的假信号
    st_info = fetch_st_limit_counts()
    st_zt, st_dt = st_info.get("st_zt"), st_info.get("st_dt")

    zt = None if zt_nonst is None else zt_nonst + (st_zt or 0)
    dt = None if dt_nonst is None else dt_nonst + (st_dt or 0)
    data_ok = zt is not None and dt is not None
    # ST 涨停占比: 回答"ST涨停算不算赚钱效应"—— 不是坏事也不是好事, 是"主线缺失"的尾部信号
    st_ratio = ((st_zt or 0) / zt) if zt else 0.0

    history = _load_snapshots()
    # 🔑 跨天隔离: 涨跌停是「当日重新计数」的累积值, 绝不能拿今天早盘去比昨天收盘
    # (否则会算出"涨停↓29"这类跨日鬼影, 并把早盘误判成"跌停收敛/情绪修复")。
    # 只保留今日快照 → 每天第一条自动退化为"今日首测"(无 delta / 无趋势)。
    today = now.strftime("%Y-%m-%d")
    history = [h for h in history if str(h.get("ts", "")).startswith(today)]
    prev = history[-1] if history else None
    prev_zt = prev.get("zt") if prev else None
    prev_dt = prev.get("dt") if prev else None
    prev_zb = prev.get("zb") if prev else None

    # 盘中折算: 涨停累积值 -> 全天等效值(解决"早盘22家被判冰点"的口径错配)
    # 注意: heat 也须用折算值, 否则早盘 44 家会被评成"温和"而 zt_level 是"正常偏暖", 自相矛盾
    if zt is None:
        zt_est, zt_comp = None, 1.0
        heat, heat_note = "⚠️ 数据缺失", "涨停池接口异常, 本次不评级(勿当情绪冰点)"
        zt_lb, zt_pct_s = "", ""
    else:
        zt_est, zt_comp = zt_full_day_est(zt, now)
        heat, heat_note = heat_level(zt_est if zt_est is not None else zt)
        zt_lb, zt_pct_s = zt_level(zt_est if zt_est is not None else zt)
    if dt is None:
        dt_lb, dt_pct_s = "⚠️ 数据缺失", ""
    else:
        dt_lb, dt_pct_s = dt_level(dt)

    themes = aggregate_theme(pool)
    max_lb, max_lb_n = max_lianban(pool)
    leaders = top_limit_stocks(pool)

    # 趋势斜率(拐点识别, 方向2: 拉长窗口区分加速/缓慢累积)
    if dt is None:
        t_detail = {"trend": None, "cum": 0, "slices": 0, "accel": False}
    else:
        t_detail = trend_dt_detail(history, dt)
    t_dt = t_detail["trend"]
    t_zt = trend_zt(history, zt) if zt is not None else None

    # 写快照历史(本次追加, 保留最近 N 次); 数据缺失时不写, 避免污染趋势基准
    if data_ok:
        history.append({
            "zt": zt, "dt": dt, "zb": zb, "ts": ts, "date": today,
            "heat": heat,
            "max_lb": max_lb,
        })
        _save_snapshots(history[-SNAPSHOT_KEEP:])

    return {
        "zt": zt, "dt": dt, "zb": zb,
        "delta_zt": _delta(zt, prev_zt), "delta_dt": _delta(dt, prev_dt),
        "delta_zb": _delta(zb, prev_zb),
        "trend_dt": t_dt, "trend_zt": t_zt,
        # 口径拆分: 东财(非ST) + 腾讯(ST补算) = 全市场合计
        "zt_nonst": zt_nonst, "dt_nonst": dt_nonst,
        "st_zt": st_zt, "st_dt": st_dt, "st_scanned": st_info.get("scanned", 0),
        "st_effective": st_info.get("st_effective"),
        "st_ratio": st_ratio, "st_ratio_high": st_ratio >= ST_RATIO_P90,
        "data_ok": data_ok,
        # 方向2新增: 近窗口累计增量 + 是否加速(用于区分「缓慢累积」vs「加速蔓延」)
        "dt_cum": t_detail["cum"], "dt_cum_slices": t_detail["slices"],
        "dt_accel": t_detail["accel"],
        # 跨天隔离 + 盘中口径: is_first(今日首测) / zt_est(全天等效估算) /
        #   zt_completion(完成度) / zt_level & dt_level(真实分位分档)
        "is_first": prev is None,
        "zt_est": zt_est, "zt_completion": zt_comp,
        "zt_level": zt_lb, "zt_pct": zt_pct_s,
        "dt_level": dt_lb, "dt_pct": dt_pct_s,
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

    # 涨跌停家数 + 增减对比(合计口径: 非ST + ST)
    zt_d = _delta_str(b["delta_zt"])
    dt_d = _delta_str(b["delta_dt"])
    zt_v = "⚠️ 缺失" if b.get("zt") is None else b["zt"]
    dt_v = "⚠️ 缺失" if b.get("dt") is None else b["dt"]
    lines.append(f"🚀 涨停 {zt_v} 只   {zt_d}")
    lines.append(f"💥 跌停 {dt_v} 只   {dt_d}")
    # ST 拆分(东财池剔 ST, 不标注会让人误以为数据错)
    comp = []
    if b.get("st_zt"):
        comp.append(f"ST涨停{b['st_zt']}")
    if b.get("st_dt"):
        comp.append(f"ST跌停{b['st_dt']}")
    if comp:
        lines.append(f"  (口径: 非ST 涨停{b.get('zt_nonst')}/跌停{b.get('dt_nonst')}"
                     f" + {'/'.join(comp)})")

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
