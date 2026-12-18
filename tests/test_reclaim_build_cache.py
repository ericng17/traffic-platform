import importlib.util
import json
from pathlib import Path

import pytest

spec = importlib.util.spec_from_file_location('reclaim', Path(__file__).parents[1] / 'scripts/ops/reclaim_build_cache.py')
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)


def test_reclaim_requires_all_checksums_before_first_delete(tmp_path):
    base = tmp_path / 'history-28-20261210/build'
    (base / 'parts').mkdir(parents=True)
    (base / 'manifest.json').write_text('{}')
    (base / 'publication.json').write_text(json.dumps({'state': 'COMMITTED'}))
    first, second = base / 'parts/a.parquet', base / 'parts/b.parquet'
    first.write_bytes(b'one')
    second.write_bytes(b'two')
    proof = {'manifest_file_sha256': module.sha256(base / 'manifest.json'), 'publication': 'publication.json',
             'operator_copy_verified': True, 'files': {str(p.relative_to(base)): {'bytes': p.stat().st_size,
              'sha256': module.sha256(p)} for p in [first, second]}}
    second.write_bytes(b'bad')
    with pytest.raises(ValueError, match='CHECKSUM'):
        module.reclaim(base, proof, True)
    assert first.exists()
    second.write_bytes(b'two')
    assert module.reclaim(base, proof)['bytes'] == 6 and first.exists()
    assert module.reclaim(base, proof, True)['files'] == 2
    assert not first.exists() and (base / 'manifest.json').exists()
    assert module.reclaim(base, proof, True)['files'] == 0
