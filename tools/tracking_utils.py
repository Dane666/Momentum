# -*- coding: utf-8 -*-
"""统一持仓跟踪公共方法 — 任何策略选出的股票都经此注册到 position-monitor 监控。

设计目的:
  之前 low_quality_scan / c_tail_scan / leader_scan / add_manual_position 各自
  实现了一份 save_to_tracking + sync_to_db + bark_push(几乎逐字重复)。本模块把
  "选股 → data/picks_tracking.json + stock_picks 表 → 供 position_monitor 监控
  + Bark 推送" 收敛为单一公共入口, 以后新增策略只需:

      from momentum.tools.tracking_utils import add_picks
      add_picks(picks, 'MY_STRATEGY', sl_ratio=0.92, tp_ratio=1.12)

  即可被 position_monitor 统一监控(止盈/止损触发 Bark 告警), 无需各自造轮子。

公共 API:
  add_picks(picks, pick_type, sl_ratio=0.95, tp_ratio=1.10,
            date=None, status='WATCHING', track_file=None, db_path=None) -> int
      将选股追加到 data/picks_tracking.json(按 date+code 跨策略去重) 并同步
      stock_picks 表, 供 position_monitor 统一监控。返回新增条数。
  bark_notify(title, body)
      统一 Bark 推送(自动解析 device key, 含 http 前缀兼容)。
"""
import json
import logging
import os
import sqlite3
from datetime import datetime, timedelta
from pathlib import Path

logging.basicConfig(level=logging.INFO,
                    format='%(asctime)s [%(levelname)s] %(message)s')
logger = logging.getLogger('tracking_utils')

# momentum 包根目录(tools/tracking_utils.py -> parent=tools -> parent=momentum 根)
PROJ = Path(__file__).resolve().parent.parent
TRACK_FILE = str(PROJ / 'data' / 'picks_tracking.json')


def _db_path(db_path=None):
    return db_path or os.environ.get(
        'MOMENTUM_DB_PATH', str(PROJ / 'qlib_pro_v16.db'))


def _split_utf8_bytes(text: str, limit: int = 3500):
    """按 UTF-8 字节切分(尽量以行边界), 每段 <= limit 字节。

    Bark 服务端限制的是 payload 字节数, 中文 1 字≈3 字节, 旧的 body[:3800] 字符截断
    实际可达 11KB, 会返回 500 PayloadTooLarge 导致整条推送丢失。
    """
    if len(text.encode('utf-8')) <= limit:
        return [text]
    chunks, cur, cur_b = [], [], 0
    for line in text.splitlines(keepends=True):
        lb = len(line.encode('utf-8'))
        if lb > limit:
            for ch in line:
                cb = len(ch.encode('utf-8'))
                if cur_b + cb > limit:
                    chunks.append(''.join(cur)); cur, cur_b = [], 0
                cur.append(ch); cur_b += cb
            continue
        if cur_b + lb > limit:
            chunks.append(''.join(cur)); cur, cur_b = [], 0
        cur.append(line); cur_b += lb
    if cur:
        chunks.append(''.join(cur))
    return chunks or ['']


def bark_notify(title: str, body: str):
    """统一 Bark 推送(自动解析 device key, 兼容 https://api.day.app/<key>/ 形式)."""
    try:
        import requests
    except Exception as e:
        logger.warning("[tracking] requests 不可用, 跳过推送: %s", e)
        return
    key = os.environ.get('BARK_DEVICE_KEY', '').strip()
    if not key:
        logger.warning("[tracking] BARK_DEVICE_KEY 未配置, 跳过推送")
        return
    if key.startswith('http'):
        parts = key.rstrip('/').split('/')
        key = parts[-1] if parts[-1] else (parts[-2] if len(parts) > 1 else key)
    # Bark 按 UTF-8 字节限流, 中文长报告按字符截断仍会 PayloadTooLarge -> 按字节分条发送
    chunks = _split_utf8_bytes(body or '')
    total = len(chunks)
    for i, chunk in enumerate(chunks, 1):
        t = title if total == 1 else f"{title} ({i}/{total})"
        try:
            r = requests.post(
                'https://api.day.app/push',
                json={'device_key': key, 'title': t,
                      'body': chunk, 'group': 'Momentum'},
                timeout=10)
            if r.status_code == 200:
                logger.info("[tracking] Bark 推送成功: %s%s", t,
                            "" if total == 1 else f" [{i}/{total}]")
            else:
                logger.error("[tracking] Bark 失败: %s", r.text)
        except Exception as e:
            logger.error("[tracking] Bark 推送异常: %s", e)


def _sync_db(recs, db_path=None):
    """将新增记录同步到 stock_picks 表(按 date+code 去重)."""
    if not recs:
        return
    try:
        con = sqlite3.connect(_db_path(db_path))
        cur = con.cursor()
        cur.execute('''CREATE TABLE IF NOT EXISTS stock_picks (
            id INTEGER PRIMARY KEY AUTOINCREMENT, date TEXT, code TEXT, name TEXT,
            price REAL, status TEXT, sl_price REAL, tp_price REAL, type TEXT,
            exit_price REAL, pnl_pct REAL, trigger_type TEXT, trigger_time TEXT,
            pnl_ratio REAL, track_status TEXT DEFAULT 'TRACKING',
            track_count INTEGER DEFAULT 0, day1_pnl REAL, day2_pnl REAL,
            day3_pnl REAL, max_pnl_3d REAL DEFAULT 0.0, weight REAL DEFAULT NULL,
            regime_state TEXT DEFAULT NULL, regime_scale REAL DEFAULT NULL)''')
        # 兼容旧库: 缺列则补(不重建表)
        for col, typ in [('weight', 'REAL'), ('regime_state', 'TEXT'),
                         ('regime_scale', 'REAL')]:
            try:
                cur.execute(f"ALTER TABLE stock_picks ADD COLUMN {col} {typ}")
            except Exception:
                pass
        for r in recs:
            cur.execute('SELECT id FROM stock_picks WHERE date=? AND code=?',
                        (r['date'], r['code']))
            if cur.fetchone():
                continue
            cur.execute('''INSERT INTO stock_picks
                (date,code,name,price,status,sl_price,tp_price,type,
                 track_status,track_count,max_pnl_3d,weight,regime_state,regime_scale)
                VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?)''',
                (r['date'], r['code'], r['name'], r['price'], r['status'],
                 r['sl_price'], r['tp_price'], r['type'],
                 'TRACKING', 0, 0.0, r.get('weight'),
                 r.get('regime_state'), r.get('regime_scale')))
        con.commit()
        con.close()
        logger.info("[tracking] DB 同步 %d 只", len(recs))
    except Exception as e:
        logger.warning("[tracking] DB 同步失败(不影响 json 监控): %s", e)


def _delete_from_db(recs, db_path=None):
    """从 stock_picks 表删除指定记录(与 json 清理保持一致)。"""
    if not recs:
        return
    try:
        con = sqlite3.connect(_db_path(db_path))
        cur = con.cursor()
        for r in recs:
            cur.execute(
                'DELETE FROM stock_picks WHERE date=? AND code=? AND type=?',
                (r.get('date'), r.get('code'), r.get('type')))
        con.commit()
        con.close()
    except Exception as e:
        logger.warning("[tracking] DB 清理失败(不影响 json): %s", e)


def expire_old_picks(ttl_days: int = 5, statuses: tuple = ('PLAN', 'WATCHING'),
                     track_file: str = None, db_path: str = None) -> int:
    """定时清理: 删除 date 早于 ttl_days 天且 status 在 statuses 内的旧记录。

    设计: 仅清理"计划/观察类"记录(PLAN 盘后计划池, WATCHING 模拟观察股)。
    真实持仓(MANUAL / HOLDING)永不被自动删除, 避免误清导致止损监控丢失。
    date 字段缺失或格式异常者保守保留(不删)。
    返回被删除条数。
    """
    track_file = track_file or TRACK_FILE
    if not os.path.exists(track_file):
        return 0
    try:
        tracking = json.loads(Path(track_file).read_text(encoding='utf-8'))
    except Exception:
        return 0
    if not tracking:
        return 0
    cutoff = datetime.now() - timedelta(days=ttl_days)
    kept, removed = [], []
    for p in tracking:
        st = p.get('status')
        if st in statuses:
            d = p.get('date', '')
            try:
                pd_ = datetime.strptime(d, '%Y-%m-%d')
            except Exception:
                kept.append(p)  # 无有效日期 -> 保留
                continue
            if pd_ < cutoff:
                removed.append(p)
                continue
        kept.append(p)
    if removed:
        try:
            Path(track_file).write_text(
                json.dumps(kept, ensure_ascii=False, indent=2), encoding='utf-8')
            logger.info("[tracking] 清理 %d 只过期记录(>%d天, status=%s)",
                        len(removed), ttl_days, statuses)
        except Exception as e:
            logger.error("[tracking] 写入清理结果失败: %s", e)
            return 0
        _delete_from_db(removed, db_path)
    return len(removed)


# TRIGGERED 归档文件(历史触发流水, 与主监控文件分离, 避免主文件线性膨胀)
ARCHIVE_FILE = str(PROJ / 'data' / 'picks_archive.json')


def archive_triggered_picks(ttl_days: int = 30, track_file: str = None,
                            archive_file: str = None) -> int:
    """把已触发(status=TRIGGERED / SL_TRIGGERED)且触发时间超过 ttl_days 天的
    历史记录, 从主 picks_tracking.json 移入独立归档文件 picks_archive.json。

    设计:
      - 仅移动"已退出"记录(TRIGGERED 等), 永不动 WATCHING / HOLDING / MANUAL
        等活跃监控, 不影响 position_monitor 止损/止盈扫描。
      - 归档不删数据, 只是挪到旁路文件, 保留完整流水可追溯(用于复盘/评估)。
      - 若记录无有效 trigger_time, 保守保留在主文件(不归档)。
      - 归档文件为 append-only, 重复归档按 date+code+trigger_time 去重。
    Returns:
        本次归档条数。
    """
    track_file = track_file or TRACK_FILE
    archive_file = archive_file or ARCHIVE_FILE
    if not os.path.exists(track_file):
        return 0
    try:
        tracking = json.loads(Path(track_file).read_text(encoding='utf-8'))
    except Exception:
        return 0
    if not tracking:
        return 0

    cutoff = datetime.now() - timedelta(days=ttl_days)
    kept, moved = [], []
    for p in tracking:
        if p.get('status') in ('TRIGGERED', 'SL_TRIGGERED'):
            ts = p.get('trigger_time', '')
            try:
                # trigger_time 形如 'YYYY-MM-DD HH:MM:SS'
                t_ = datetime.strptime(str(ts)[:19], '%Y-%m-%d %H:%M:%S')
            except Exception:
                kept.append(p)  # 无有效触发时间 -> 保留主文件
                continue
            if t_ < cutoff:
                moved.append(p)
                continue
        kept.append(p)

    if not moved:
        return 0

    # 读取已有归档(可能不存在), 按 (date, code, trigger_time) 去重后追加
    try:
        existing = (json.loads(Path(archive_file).read_text(encoding='utf-8'))
                    if os.path.exists(archive_file) else [])
    except Exception:
        existing = []
    seen = {(r.get('date'), r.get('code'), r.get('trigger_time'))
            for r in existing}
    appended = 0
    for p in moved:
        key = (p.get('date'), p.get('code'), p.get('trigger_time'))
        if key in seen:
            continue
        existing.append(p)
        seen.add(key)
        appended += 1

    try:
        Path(track_file).write_text(
            json.dumps(kept, ensure_ascii=False, indent=2), encoding='utf-8')
        os.makedirs(os.path.dirname(archive_file), exist_ok=True)
        Path(archive_file).write_text(
            json.dumps(existing, ensure_ascii=False, indent=2), encoding='utf-8')
        logger.info("[tracking] 归档 %d 条已触发记录(>%d天) -> %s",
                    appended, ttl_days, archive_file)
    except Exception as e:
        logger.error("[tracking] 归档写入失败: %s", e)
        return 0
    return appended


def add_picks(picks: list, pick_type: str, sl_ratio: float = 0.95,
              tp_ratio: float = 1.10, date: str = None,
              status: str = 'WATCHING', track_file: str = None,
              db_path: str = None, hold_max_days: int = None) -> int:
    """将策略选股统一注册到 position-monitor 监控。

    Args:
        picks: 选股列表, 每项为 dict(至少含 code/name/price)。
        pick_type: 策略类型标识(LOW_QUALITY / C_TAIL / LEADER / MANUAL / ...)。
        sl_ratio / tp_ratio: 止损/止盈比例(相对买入价)。
        date: 选股日期(默认今天)。
        status: 监控初始状态(默认 WATCHING; 手动持仓用 HOLDING)。
        track_file / db_path: 测试或特殊部署可覆盖路径。
        hold_max_days: 该笔持仓的"到期减仓提醒"天数(按策略覆盖全局 HOLD_MAX_DAYS,
            如模型通道=10 / 价量回踩=20)。None 则不写, 由 position_monitor 用全局默认。
    Returns:
        新增条数(已存在的 date+code 组合自动跳过, 跨策略去重, 以首次入库为准)。
    """
    if not picks:
        return 0
    track_file = track_file or TRACK_FILE
    date = date or datetime.now().strftime('%Y-%m-%d')

    try:
        tracking = (json.loads(Path(track_file).read_text(encoding='utf-8'))
                    if os.path.exists(track_file) else [])
    except Exception:
        tracking = []
    # 同日同票去重(跨策略): 以第一次入库记录为准。同一交易日同一 code 若已存在
    # (无论之前由哪个策略 type 登记), 后续策略重复选到该票则跳过, 不覆盖首次记录。
    seen = {(p.get('date'), p.get('code')) for p in tracking}
    new_recs = []
    for p in picks:
        code = str(p.get('code', '')).strip()
        if not code:
            continue
        try:
            price = float(p.get('price'))
        except (TypeError, ValueError):
            logger.warning("[tracking] 跳过无效价格: %s", p)
            continue
        key = (date, code)
        if key in seen:
            logger.info("[tracking] 同日同票已存在(%s), 以首次入库为准, 跳过", code)
            continue
        rec = dict(date=date, code=code, name=p.get('name') or code,
                   price=round(price, 2),
                   sl_price=round(p.get('sl_price', price * sl_ratio), 2),
                   tp_price=round(p.get('tp_price', price * tp_ratio), 2),
                   status=p.get('status', status), type=pick_type,
                   support=round(p['support'], 2) if p.get('support') is not None else None,
                   pressure=round(p['pressure'], 2) if p.get('pressure') is not None else None,
                   weight=round(p['weight'], 4) if p.get('weight') is not None else None,
                   regime_state=p.get('regime_state'),
                   regime_scale=round(p['regime_scale'], 3)
                   if p.get('regime_scale') is not None else None)
        # 按策略覆盖全局持有上限(模型通道=10 / 价量回踩=20 等)
        hmd = p.get('hold_max_days', hold_max_days)
        if hmd is not None:
            rec['hold_max_days'] = int(hmd)
        tracking.append(rec)
        new_recs.append(rec)
        seen.add(key)

    if new_recs:
        try:
            os.makedirs(os.path.dirname(track_file), exist_ok=True)
            Path(track_file).write_text(
                json.dumps(tracking, ensure_ascii=False, indent=2),
                encoding='utf-8')
            logger.info("[tracking] 追加 %d 只(%s) 到 %s",
                        len(new_recs), pick_type, track_file)
        except Exception as e:
            logger.error("[tracking] 写入 %s 失败: %s", track_file, e)
            return 0
        _sync_db(new_recs, db_path)
    return len(new_recs)
