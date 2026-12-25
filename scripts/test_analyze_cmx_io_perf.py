import unittest

import analyze_cmx_io_perf as perf


def record(kind='BATCH', **changes):
    row = dict.fromkeys(perf.COMMON + perf.BATCH + perf.CHUNK, 1)
    row.update({t+'_ns': 0 for t in perf.TIMES})
    row.update(type='fg', errors=0, busy=0, exec_ns=100, depth=4, area_ns=250)
    row.update(changes)
    return 'I1221 log] CMX_PERF_' + kind + ' ' + ' '.join(
        f'{k}={v}' for k, v in row.items())


class PerfTest(unittest.TestCase):
    def test_weighted_and_failed(self):
        result = perf.analyze([record(), record(batch=2, area_ns=150, exec_ns=300),
                               record(batch=3, errors=1), 'CMX_PERF_BATCH pid=1'])
        group = result['groups']['fg:small']
        self.assertEqual(group['avg_inflight'], 1)
        self.assertEqual(group['utilization'], .25)
        self.assertEqual(result['malformed'], 1)
        self.assertEqual(result['failed_or_incomplete_batches'], 1)
        self.assertIsNone(result['detail_mismatches'])

    def test_grouped_and_retried_operations(self):
        row = record(ops=64, requests=64, accepted=4, completed=4, attempts=4,
                     descriptors=64, harvested=64, submit_ns=64000, object_area_ns=3200)
        group = perf.analyze([row])['groups']['fg:small']
        self.assertEqual(group['submit_us_per_call'], 16)
        self.assertEqual(group['submit_us_per_object'], 1)
        self.assertEqual(group['avg_inflight_objects'], 32)
        retry = record(ops=2, requests=2, accepted=3, completed=3,
                       descriptors=4, harvested=4, fallbacks=1)
        self.assertEqual(perf.analyze([retry])['failed_or_incomplete_batches'], 0)
        self.assertEqual(perf.analyze([row.replace('harvested=64', 'harvested=63')])
                         ['failed_or_incomplete_batches'], 1)

    def test_direct_bytes_weighted_with_legacy_staging(self):
        rows = [record(direct_objects=1, direct_bytes=3072), record(batch=2, copied=1024)]
        group = perf.analyze(rows)['groups']['fg:small']
        self.assertEqual(group['direct_objects'], 1)
        self.assertEqual(group['direct_byte_ratio'], .75)
        self.assertEqual(group['copied_bytes'], 1024)

    def test_direct_save_separate_from_load(self):
        rows = [record(type='put', direct_objects=1, direct_bytes=8192),
                record(type='pf', batch=2, copied=8192)]
        groups = perf.analyze(rows)['groups']
        self.assertEqual(groups['put:small']['direct_byte_ratio'], 1)
        self.assertEqual(groups['pf:small']['direct_byte_ratio'], 0)

    def test_chunk_split_reasons_and_legacy_defaults(self):
        rows = [record(window_splits=2, capacity_splits=1, path_splits=3,
                       chunks=7, planned=7), record(batch=2)]
        group = perf.analyze(rows)['groups']['fg:small']
        self.assertEqual(group['window_splits'], 2)
        self.assertEqual(group['capacity_splits'], 1)
        self.assertEqual(group['path_splits'], 3)

    def test_shared_owner_time_not_summed_from_overlapping_reads(self):
        window = ('CMX_PERF_WINDOW pid=1 driver=1 duration_ns=100 area_ns=150 '
                  'depth=2 peak=2 active_peak=2 peak_bytes=4096 refills=2 cross=1 '
                  'polls=4 empty=1 poll_ns=20 sleep_ns=10 cpu_ns=90')
        result = perf.analyze([window, record(shared=1, planned=0, chunks=0),
                               record(shared=1, planned=0, chunks=0, batch=2)])
        self.assertEqual(result['groups']['fg:small:shared']['count'], 2)
        stats = result['shared_windows']['1:1']
        self.assertEqual(stats['utilization'], .75)
        self.assertEqual(stats['avg_inflight'], 1.5)
        self.assertEqual(stats['duration_ns'], 100)

    def test_wait_attribution(self):
        rows = [record('CHUNK', queued=5, start=20, end=30),
                record('CHUNK', type='pf', batch=2, start=1, end=15),
                record('CHUNK', type='put', pid=2, start=1, end=20)]
        result = perf.analyze(rows)
        owner = result['owner_intervals']['1:1']
        self.assertEqual(owner['fg_wait_overlapping_ms'], {'pf': 10/1e6})
        self.assertEqual(owner['uncovered_ms'], 5/1e6)
        self.assertEqual(result['detail_mismatches'], 3)

    def test_l4_is_separate_from_driver(self):
        result = perf.analyze([record(), 'execute_session_dfs_range_reads: trace_id=1, '
                               'input_entries=771, prefetch_only=1, '
                               'dfs_batch_entries=771, dfs_read_us=379470'])
        self.assertEqual(result['l4_read_ms']['pf:771']['p50'], 379.47)
        self.assertEqual(result['batch_records'], 1)

    def test_incomplete_or_unrelated(self):
        result = perf.analyze(['CMX_TXN_TIMELINE phase=complete', record(completed=0)])
        self.assertEqual(result['groups'], {})
        self.assertEqual(result['failed_or_incomplete_batches'], 1)


if __name__ == '__main__':
    unittest.main()
