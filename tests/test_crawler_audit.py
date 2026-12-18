from datetime import datetime, timezone
import json
import sqlite3

import pytest

from traffic_platform.crawler_audit import audit, slots, assess, load_policy
from traffic_platform.crawler_spool import SCHEMA


def timestamp(t):
    return datetime.fromtimestamp(t, timezone.utc)


def ledger(tmp_path):
    conn = sqlite3.connect(tmp_path / 'ledger.sqlite3')
    conn.executescript(SCHEMA)
    config = {'collector_id': 'test', 'cohort_id': 'cohort', 'node_ids': ['a', 'b'], 'capture_interval_seconds': 13}
    conn.execute('INSERT INTO settings VALUES(1,?,?)', (json.dumps(config), 1001))
    return conn


def test_offered_slots_include_downtime_errors_unchanged_and_pending(tmp_path):
    with ledger(tmp_path) as conn:
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state,uploaded_at,accepted_at) VALUES('a1','a',130,'accepted',132,134)")
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state,error) VALUES('b1','b',130,'fetch_error','TIMEOUT')")
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state) VALUES('a2','a',143,'unchanged')")
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state,error) VALUES('b2','b',143,'quarantined','HTTP_422')")
        conn.execute("INSERT INTO gaps VALUES(156,169,'DOWNTIME')")
    report = audit(tmp_path, timestamp(130), timestamp(169), now=200)
    assert report['totals']['expected_slots'] == 6 and report['totals']['unrecorded_slots'] == 2
    assert report['totals']['captured_images'] == 2 and report['totals']['accepted_images'] == 1
    assert report['totals']['unchanged_slots'] == 1 and report['capture_coverage'] == pytest.approx(2/6)
    assert report['latency']['slot_to_ack_seconds']['p95'] == 4
    assert report['pending'][0]['state'] == 'quarantined'
    assert report['acceptance']['state'] == 'NOT_EVALUATED'
    assert audit(tmp_path, timestamp(130), timestamp(169), now=200, min_capture_coverage=.9)['acceptance']['state'] == 'FAIL'


def test_first_retained_slot_does_not_invent_full_coverage(tmp_path):
    with ledger(tmp_path) as conn:
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state) VALUES('a1','a',130,'accepted')")
    report = audit(tmp_path, timestamp(0), timestamp(169), now=200, min_capture_coverage=0)
    assert not report['retained_window_verified'] and report['acceptance']['state'] == 'NOT_EVALUATED'
    assert slots(131, 156, 13) == 1  # include 143; exclude 156
    with pytest.raises(ValueError, match='WINDOW'):
        audit(tmp_path, timestamp(0), timestamp(500), now=200)


def test_read_only_and_exact_24h_window(tmp_path):
    with ledger(tmp_path) as conn:
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state) VALUES('a1','a',0,'accepted')")
    report = audit(tmp_path, timestamp(0), timestamp(86400), now=86500)
    assert report['long_run_window_observed']
    assert report['totals']['expected_slots'] == 2 * slots(0, 86400, 13)
    with sqlite3.connect(tmp_path / 'ledger.sqlite3') as conn:
        assert conn.execute('SELECT count(*) FROM slots').fetchone()[0] == 1


def policy_report():
    policy = load_policy('config/coverage-28.json')
    report = {'collector_id': policy['collector_id'], 'capture_interval_seconds': 13,
              'window_seconds': 86400, 'limitations': [],
              'totals': {'expected_slots': 280, 'accepted_images': 280},
              'cameras': [{'camera_id': node, 'accepted_coverage': 1., 'captured_images': 10}
                          for node in policy['node_ids']]}
    return policy, report


def test_good_aggregate_cannot_hide_one_unavailable_camera():
    policy, report = policy_report()
    report['totals']['accepted_images'] = 270  # 96.4% overall; one camera has no image.
    report['cameras'][0].update(accepted_coverage=0., captured_images=0)
    result = assess(report, policy)
    assert result['acceptance']['state'] == 'FAIL'
    assert len(result['acceptance']['violations']) == 1
    assert result['unavailable_cameras'] == [policy['node_ids'][0]]
    assert result['totals']['expected_slots'] == 280


def test_policy_requires_the_full_window_exact_cohort_and_both_thresholds():
    policy, report = policy_report()
    assert assess(report, policy)['acceptance']['state'] == 'PASS'
    report['totals']['accepted_images'] = 260
    assert assess(report, policy)['acceptance']['state'] == 'FAIL'
    report['window_seconds'] = 3600
    assert assess(report, policy)['acceptance']['state'] == 'NOT_EVALUATED'
    report['cameras'].pop()
    with pytest.raises(ValueError, match='SCOPE_MISMATCH'):
        assess(report, policy)
