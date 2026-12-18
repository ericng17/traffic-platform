from types import SimpleNamespace

import pytest

from traffic_platform import bus


def test_dispatch_reuses_one_producer_across_batches(monkeypatch):
    instances, seen = [], []
    def factory(settings):
        client = object()
        instances.append(client)
        return client
    def once(store, settings, producer):
        seen.append(producer)
        if len(seen) == 3:
            raise RuntimeError('end test loop')
        return 1
    monkeypatch.setattr(bus, 'make_producer', factory)
    monkeypatch.setattr(bus, 'dispatch_once', once)
    with pytest.raises(RuntimeError, match='end test'):
        bus.dispatch(None, SimpleNamespace())
    assert len(instances) == 1 and all(client is instances[0] for client in seen)
