import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

import guard
import policy
from test_watch import datetime_iso

NOW = 1796134200


class SmartSessionUsageTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.state = Path(temp.name) / 'usage-pacer'
        self.state.mkdir()
        self.recorder = Path(temp.name) / 'smart-session'
        self.recorder.mkdir()
        sharing = patch.object(policy.pace, 'read_sharing', return_value='on')
        sharing.start()
        self.addCleanup(sharing.stop)

    def record(self, age=60, pct=21, **fields):
        sample = dict(at=datetime_iso(NOW), fetchedAt=datetime_iso(NOW - age), src='upstream', login='cli',
                      windows={'seven_day': {'pct': pct, 'resetsAt': datetime_iso(NOW + 3 * 86400)},
                               'weekly_model:fable': {'pct': 3, 'resetsAt': datetime_iso(NOW + 3 * 86400)}})
        sample.update(fields)
        (self.recorder / 'usage-2026-12.jsonl').write_text(json.dumps(sample) + '\n')

    def decide(self, previous=None, live=None):
        signal, source = guard.provider_usage(live or {'providers': []}, 'claude', self.state, previous or {}, NOW)
        return policy.decide(signal, previous or {}, NOW, **source)

    def test_missing_claude_uses_the_direct_reading_with_its_original_timestamp(self):
        self.record()
        result = self.decide()
        self.assertEqual(result.get('fetched_at'), NOW - 60)
        self.assertEqual(result['cap'], 1)
        self.assertEqual(result['known_windows'], ['weekly', 'weekly_model_fable'])
        self.assertEqual(result['history'][-1]['windows']['weekly']['usedPct'], 21)

    def test_each_run_reads_the_new_sample_and_a_high_model_window_still_stops_work(self):
        self.record(age=180)
        before = self.decide()
        self.record(windows={'seven_day': {'pct': 21, 'resetsAt': datetime_iso(NOW + 3 * 86400)},
                             'weekly_model:fable': {'pct': 95, 'resetsAt': datetime_iso(NOW + 3 * 86400)}})
        after = self.decide(before)
        self.assertEqual(after.get('fetched_at'), NOW - 60)
        self.assertEqual((after['cap'], after['reason']), (0, 'actual usage >=90%'))

    def test_ten_minute_recorder_heartbeat_uses_the_existing_fifteen_minute_fallback_limit(self):
        self.record(age=600)
        self.assertEqual(self.decide().get('fetched_at'), NOW - 600)
        for age in [901, -60]:
            self.record(age=age)
            self.assertEqual(self.decide()['cap'], 0)

    def test_a_later_paseo_sample_is_used_including_when_it_reports_high_usage(self):
        self.record(age=180)
        log = self.recorder / 'usage-2026-12.jsonl'
        direct = log.read_text()
        for pct, cap in [(21, 1), (95, 0)]:
            self.record(pct=pct, src='paseo')
            log.write_text(direct + log.read_text())
            result = self.decide()
            self.assertEqual(result.get('fetched_at'), NOW - 60)
            self.assertEqual(result['cap'], cap)

    def test_new_file_time_does_not_refresh_stale_usage_or_reopen_a_high_gate(self):
        self.record(pct=95)
        high = self.decide()
        self.record(age=901, pct=21)
        held = self.decide(high)
        self.assertEqual(held['cap'], 0)
        self.assertEqual(held.get('fetched_at'), NOW - 60)
        self.assertIn('invalid or stale usage', held['reason'])

    def test_available_paseo_and_explicit_fallback_keep_precedence(self):
        self.record()
        reading = {'fetchedAt': datetime_iso(NOW), 'windows': [
            {'id': 'weekly', 'usedPct': 95, 'resetsAt': datetime_iso(NOW + 3 * 86400)}]}
        live = {'fetchedAt': reading['fetchedAt'], 'providers': [dict(reading, providerId='claude', status='available')]}
        self.assertEqual(self.decide(live=live)['cap'], 0)
        (self.state / 'fallback-usage.json').write_text(json.dumps({'claude': reading}))
        self.assertEqual(self.decide()['cap'], 0)

    def test_untrusted_samples_cannot_supply_a_reading(self):
        for fields in [{'src': 'claudejson'}, {'login': 'other'}, {'fetchedAt': None},
                       {'windows': {}}, {'windows': {'seven_day': {'pct': True}}}, {'windows': []}]:
            with self.subTest(fields=fields):
                self.record(**fields)
                self.assertEqual(self.decide()['cap'], 0)

    def test_bad_log_keeps_the_last_good_decision_and_reports_the_source(self):
        self.record()
        before = self.decide()
        (self.recorder / 'usage-2026-12.jsonl').write_text('{broken\n')
        result = self.decide(before)
        self.assertEqual(result.get('fetched_at'), NOW - 60)
        self.assertIn('smart-session', result['reason'])

    def test_missing_log_does_not_invent_a_reading(self):
        self.assertEqual(self.decide()['cap'], 0)
