# -*- coding: utf-8 -*-
"""tracking_utils.archive_triggered_picks 归档逻辑测试。

规则: 把 status=TRIGGERED/SL_TRIGGERED 且 trigger_time 超过 ttl_days 的记录,
从主文件移入独立归档文件; 活跃状态(WATCHING/HOLDING/MANUAL)与近期触发记录保留。
"""
import json
import tempfile
from datetime import datetime, timedelta

from tools.tracking_utils import archive_triggered_picks


def _read(path):
    return json.loads(open(path, encoding='utf-8').read())


def _ts(days_ago):
    return (datetime.now() - timedelta(days=days_ago)).strftime('%Y-%m-%d %H:%M:%S')


def test_archive_old_triggered_only():
    """超期 TRIGGERED 移入归档; 活跃记录保留; 归档文件生成。"""
    tmp = tempfile.mktemp(suffix='.json')
    arch = tempfile.mktemp(suffix='.json')
    now = datetime.now().strftime('%Y-%m-%d')
    data = [
        # 超期触发 -> 归档
        {'date': '2026-06-01', 'code': '000001', 'name': 'A', 'price': 10.0,
         'status': 'TRIGGERED', 'trigger_time': _ts(40)},
        # 近期触发(未超 30 天) -> 保留
        {'date': now, 'code': '000002', 'name': 'B', 'price': 10.0,
         'status': 'TRIGGERED', 'trigger_time': _ts(5)},
        # 活跃 WATCHING -> 保留
        {'date': now, 'code': '000003', 'name': 'C', 'price': 10.0,
         'status': 'WATCHING'},
        # MANUAL 真实持仓 -> 保留
        {'date': now, 'code': '000004', 'name': 'D', 'price': 10.0,
         'status': 'MANUAL', 'type': 'MANUAL'},
        # 无 trigger_time 的 TRIGGERED -> 保守保留
        {'date': '2026-06-01', 'code': '000005', 'name': 'E', 'price': 10.0,
         'status': 'TRIGGERED'},
    ]
    open(tmp, 'w', encoding='utf-8').write(json.dumps(data, ensure_ascii=False))

    n = archive_triggered_picks(ttl_days=30, track_file=tmp, archive_file=arch)

    assert n == 1
    kept = _read(tmp)
    codes = {p['code'] for p in kept}
    assert '000001' not in codes          # 超期触发已移走
    assert {'000002', '000003', '000004', '000005'} <= codes  # 其余全保留
    archived = _read(arch)
    assert len(archived) == 1
    assert archived[0]['code'] == '000001'


def test_archive_idempotent_no_duplicate():
    """重复归档同一记录不会在归档文件里产生重复。"""
    tmp = tempfile.mktemp(suffix='.json')
    arch = tempfile.mktemp(suffix='.json')
    old = {'date': '2026-05-01', 'code': '600001', 'name': 'X', 'price': 5.0,
           'status': 'TRIGGERED', 'trigger_time': _ts(50)}
    open(tmp, 'w', encoding='utf-8').write(json.dumps([old], ensure_ascii=False))

    archive_triggered_picks(ttl_days=30, track_file=tmp, archive_file=arch)
    # 手动把记录塞回主文件, 模拟再次扫描
    open(tmp, 'w', encoding='utf-8').write(json.dumps([old], ensure_ascii=False))
    archive_triggered_picks(ttl_days=30, track_file=tmp, archive_file=arch)

    archived = _read(arch)
    assert len(archived) == 1  # 仍只有一条, 未重复


def test_empty_or_missing_returns_zero():
    """文件缺失或空时返回 0, 不抛异常。"""
    tmp = tempfile.mktemp(suffix='.json')
    arch = tempfile.mktemp(suffix='.json')
    assert archive_triggered_picks(ttl_days=30, track_file=tmp, archive_file=arch) == 0
