import hashlib
import json
from types import SimpleNamespace
from unittest.mock import MagicMock
import sqlite3

from traffic_platform.crawler_repair import repair
from traffic_platform.crawler_spool import SCHEMA


def seed(root):
    (root / 'images').mkdir()
    body = b'jpeg-test-bytes'
    (root / 'images/a.jpg').write_bytes(body)
    with sqlite3.connect(root / 'ledger.sqlite3') as conn:
        conn.executescript(SCHEMA)
        conn.execute('INSERT INTO settings(id,config) VALUES(1,?)',
                     (json.dumps({'collector_id': 'test', 'bucket_uri': 'hf://buckets/test/images'}),))
        conn.execute("INSERT INTO slots(image_id,camera_id,slot,state,captured_at,sha256,object_key,error) "
                     "VALUES('a','camera',100,'quarantined','2026-12-15T00:00:00Z',?,'images/a.jpg','HTTP_422')",
                     (hashlib.sha256(body).hexdigest(),))


def state(root):
    with sqlite3.connect(root / 'ledger.sqlite3') as conn:
        return conn.execute('SELECT state,sha256,uploaded_at,accepted_at FROM slots').fetchone()


def test_repair_needs_verified_upload_and_api_ack(tmp_path):
    seed(tmp_path)
    original = state(tmp_path)
    ingress = SimpleNamespace(send=MagicMock(side_effect=TimeoutError()))
    uploader = SimpleNamespace(put_many_verified=lambda items: {row[0]: None for row in items})
    assert repair(tmp_path)['apply'] is False
    assert repair(tmp_path, apply=True, uploader=uploader, ingress=ingress)['results'][0]['state'] == 'quarantined'
    assert state(tmp_path) == original
    ingress.send.side_effect = None
    result = repair(tmp_path, apply=True, uploader=uploader, ingress=ingress)
    assert result['results'][0]['api_ack_verified']
    assert state(tmp_path)[0] == 'accepted' and state(tmp_path)[1] == original[1]
    assert (tmp_path / 'images/a.jpg').exists()  # normal crawler cleanup owns deletion
    assert repair(tmp_path, apply=True, uploader=uploader, ingress=ingress)['selected'] == 0


def test_corrupt_spool_is_not_relabelled_or_published(tmp_path):
    seed(tmp_path)
    (tmp_path / 'images/a.jpg').write_bytes(b'corrupt')
    ingress = SimpleNamespace(send=MagicMock())
    uploader = SimpleNamespace(put_many_verified=lambda items: {})
    result = repair(tmp_path, apply=True, uploader=uploader, ingress=ingress)
    assert result['results'][0]['error'] == 'LOCAL_IMAGE_REPAIR_REQUIRED'
    assert state(tmp_path)[0] == 'quarantined'
    ingress.send.assert_not_called()
