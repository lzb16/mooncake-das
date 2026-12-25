#!/usr/bin/env python3
"""Summarize one CMX perf run. Input may contain unrelated glog records."""

import argparse
import bisect
import collections
import json
import math
import re
import statistics


MARK = re.compile(r"\bCMX_PERF_(BATCH|CHUNK) ")
PAIR = re.compile(r"(\w+)=([a-z]+|\d+)\b")
COMMON = 'pid driver batch type trace restore ops errors completed accepted'.split()
TIMES = 'total wait exec resume cpu submit busy_wait poll sleep copy tail low adapter'.split()
BATCH = 'caller owner depth requests planned chunks area_ns peak busy'.split()
CHUNK = 'queued start end index'.split()


def percentiles(values):
    data = sorted(values)
    return dict(p50=statistics.median(data), p95=data[math.ceil(len(data)*.95)-1],
                p99=data[math.ceil(len(data)*.99)-1])


def summarize(rows):
    duration = sum(r['exec_ns'] for r in rows)
    area = sum(r['area_ns'] for r in rows)
    capacity = sum(r['depth'] * r['exec_ns'] for r in rows)
    objects = sum(r['ops'] for r in rows)
    attempts = sum(r['attempts'] for r in rows)
    direct = sum(r['direct_bytes'] for r in rows)
    copied = sum(r['copied'] for r in rows)
    submit = sum(r['submit_ns'] for r in rows)
    object_area = sum(r['object_area_ns'] for r in rows)
    return {
        'direct_objects': sum(r['direct_objects'] for r in rows),
        'direct_bytes': direct,
        'copied_bytes': copied,
        'direct_byte_ratio': direct / (direct + copied) if direct + copied else None,
        'dispatches': sum(r['dispatches'] for r in rows),
        'attempts': attempts,
        'submit_us_per_call': submit / attempts / 1000 if attempts else None,
        'submit_us_per_object': submit / objects / 1000 if objects else None,
        'avg_inflight_objects': object_area / duration if duration else None,
        'object_peak': max(r['object_peak'] for r in rows),
        **{k: sum(r[k] for r in rows) for k in
           ('accepted', 'completed', 'descriptors', 'harvested', 'fallbacks', 'promoted', 'yielded',
            'window_splits', 'capacity_splits', 'path_splits')},
        'count': len(rows),
        'ms': {t: percentiles(r[t+'_ns']/1e6 for r in rows) for t in TIMES},
        'avg_inflight': area / duration if duration else None,
        'utilization': area / capacity if capacity else None,
        'peak': max(r['peak'] for r in rows),
        'busy': sum(r['busy'] for r in rows),
        'ops': objects,
        'chunks': sum(r['chunks'] for r in rows),
    }


def owner_intervals(rows):
    # Intersect foreground waits only with service on the same process/driver.
    rows.sort(key=lambda r: r['start'])
    ends = [r['end'] for r in rows]
    if any(a > b['start'] for a, b in zip(ends, rows[1:])):
        return {'invalid': 'overlapping owner executions; check run boundaries'}
    waits = collections.Counter()
    for r in rows:
        if r['type'] != 'fg':
            continue
        i = bisect.bisect_right(ends, r['queued'])
        while i < len(rows) and rows[i]['start'] < r['start']:
            other = rows[i]
            waits[other['type']] += other['end'] - max(other['start'], r['queued'])
            i += 1
    span = ends[-1] - rows[0]['start']
    service = sum(r['end']-r['start'] for r in rows)
    return {'chunks': len(rows), 'observed_span_ms': span/1e6,
            'service_ms': service/1e6, 'uncovered_ms': (span-service)/1e6,
            'fg_wait_overlapping_ms': {k: v/1e6 for k, v in waits.items()}}


def analyze(lines):
    groups = collections.defaultdict(list)
    details = collections.defaultdict(list)
    callers = collections.defaultdict(set)
    expected = {}
    seen = collections.Counter()
    l4 = collections.defaultdict(list)
    windows = collections.defaultdict(collections.Counter)
    bad = failed = 0
    for line in lines:
        if 'execute_session_dfs_range_reads: trace_id=' in line:
            x = dict(PAIR.findall(line))
            try:
                if int(x['dfs_batch_entries']):
                    kind = 'pf' if int(x['prefetch_only']) else 'fg'
                    size = '771' if int(x['input_entries']) == 771 else 'other'
                    l4[f'{kind}:{size}'].append(int(x['dfs_read_us']) / 1000)
            except (KeyError, ValueError):
                bad += 1
            continue
        if 'CMX_PERF_WINDOW ' in line:
            fields = dict(PAIR.findall(line.split('CMX_PERF_WINDOW ', 1)[1]))
            try:
                row = {k: int(fields[k]) for k in (
                    'pid driver duration_ns area_ns depth peak active_peak peak_bytes '
                    'refills cross polls empty poll_ns sleep_ns cpu_ns').split()}
            except (KeyError, ValueError):
                bad += 1
                continue
            w = windows[f"{row['pid']}:{row['driver']}"]
            for name in ('peak', 'active_peak', 'peak_bytes'):
                w[name] = max(w[name], row[name])
            for name in ('duration_ns', 'area_ns', 'refills', 'cross', 'polls',
                         'empty', 'poll_ns', 'sleep_ns', 'cpu_ns'):
                w[name] += row[name]
            w['capacity_ns'] += row['duration_ns'] * row['depth']
            continue
        m = MARK.search(line)
        if not m:
            continue
        batch = m[1] == 'BATCH'
        fields = dict(PAIR.findall(line[m.end():]))
        required = COMMON + (BATCH + [t+'_ns' for t in TIMES] if batch else CHUNK)
        try:
            r = {k: int(fields[k]) if k != 'type' else fields[k] for k in required}
            if batch:
                # Older one-object logs omit separate operation/object counters.
                for name, default in [('dispatches', 'chunks'), ('descriptors', 'accepted'),
                                      ('harvested', 'completed'), ('object_peak', 'peak'),
                                      ('object_area_ns', 'area_ns')]:
                    r[name] = int(fields.get(name, r[default]))
                for name in ('attempts', 'fallbacks', 'promoted', 'yielded',
                             'direct_objects', 'direct_bytes', 'copied',
                             'window_splits', 'capacity_splits', 'path_splits'):
                    r[name] = int(fields.get(name, 0))
        except (KeyError, ValueError):
            bad += 1
            continue
        owner = f"{r['pid']}:{r['driver']}"
        key = (owner, r['batch'])
        if not batch:
            if not r['queued'] <= r['start'] <= r['end']:
                bad += 1
                continue
            seen[key] += 1
            details[owner].append(r)
            continue
        expected[key] = r['chunks']
        callers[owner].add((r['owner'], r['caller'], r['type']))
        if (r['errors'] or r['completed'] != r['accepted']
                or r['harvested'] != r['descriptors'] or r['harvested'] < r['ops']
                or (not r['fallbacks'] and r['harvested'] != r['ops'])
                or r['planned'] != r['chunks'] or r['requests'] != r['ops']):
            failed += 1
            continue
        n = r['requests']
        size = '771' if n == 771 else ('small' if n < 771 else 'large')
        mode = ':shared' if fields.get('shared') == '1' else ''
        groups[f"{r['type']}:{size}{mode}"].append(r)
    for w in windows.values():
        if w['duration_ns']:
            w['avg_inflight'] = w['area_ns'] / w['duration_ns']
        if w['capacity_ns']:
            w['utilization'] = w['area_ns'] / w['capacity_ns']
    return {'malformed': bad, 'failed_or_incomplete_batches': failed,
            'shared_windows': dict(windows),
            'batch_records': len(expected),
            'detail_mismatches': sum(expected.get(k) != seen[k] for k in expected.keys() | seen.keys()) if seen else None,
            'l4_read_ms': {k: dict(count=len(v), **percentiles(v)) for k, v in l4.items()},
            'groups': {k: summarize(v) for k, v in groups.items()},
            'owner_caller_type': {k: sorted(v) for k, v in callers.items()},
            'owner_intervals': {k: owner_intervals(v) for k, v in details.items()}}


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('log')
    args = parser.parse_args()
    with open(args.log, encoding='utf-8', errors='replace') as f:
        result = analyze(f)
    if not result['batch_records']:
        parser.error('no usable CMX_PERF_BATCH records; check flags and log integrity')
    print(json.dumps(result, indent=2, sort_keys=True))


if __name__ == '__main__':
    main()
