"""Portable crawler configuration; no credentials, database or fixed node count."""

import json
import re
from pathlib import Path
from urllib.parse import urlsplit

from .contracts import digest
from .lake_storage import safe_key


def load_config(path):
    path = Path(path).resolve()
    config = json.loads(path.read_text())
    roster = (path.parent / config['cohort_manifest']).resolve()
    cohort = json.loads(roster.read_text())
    identity = cohort.pop('cohort_id')
    nodes = cohort['node_ids']
    if (digest(cohort) != identity or identity != config['cohort_id'] or not nodes
            or len(set(nodes)) != len(nodes) or cohort['camera_count'] != len(nodes)
            or any(not re.fullmatch(r'[A-Za-z0-9_-]{1,128}', node) for node in nodes)):
        raise ValueError('INVALID_CRAWLER_COHORT')
    if config['schema_version'] != 1 or not re.fullmatch(r'[A-Za-z0-9_-]{1,80}', config['collector_id']):
        raise ValueError('INVALID_CRAWLER_ID_OR_SCHEMA')
    safe_key(config['object_prefix'])
    if not re.fullmatch(r'hf://buckets/[A-Za-z0-9_-]+/[A-Za-z0-9_.-]+', config['bucket_uri']):
        raise ValueError('CRAWLER_REQUIRES_ONE_HF_BUCKET')
    for key in ('endpoint', 'api_url'):
        value = urlsplit(config[key])
        if (value.scheme not in ('http', 'https') or not value.hostname or value.username or value.password
                or value.query or value.fragment or (key == 'endpoint' and value.scheme != 'https')):
            raise ValueError('INVALID_CRAWLER_ENDPOINT')
        if key == 'api_url' and value.scheme == 'http' and value.hostname not in ('127.0.0.1', 'localhost', '::1'):
            raise ValueError('API_REQUIRES_HTTPS_OR_LOOPBACK_TUNNEL')
    limits = {
        'capture_interval_seconds': (1, 3600), 'workers': (1, 144), 'upload_workers': (1, 16),
        'request_timeout_seconds': (1, 30), 'api_timeout_seconds': (1, 60),
        'max_image_bytes': (5000, 5 * 1024**2), 'max_pending_images': (1, 1_000_000),
        'max_pending_bytes': (5 * 1024**2, 1024**4), 'min_free_bytes': (0, 1024**4),
        'retry_base_seconds': (1, 60), 'retry_max_seconds': (60, 3600), 'history_days': (1, 365),
    }
    for key, (low, high) in limits.items():
        if type(config.get(key)) is not int or not low <= config[key] <= high:
            raise ValueError('INVALID_CRAWLER_LIMIT_' + key.upper())
    for key, default, low, high in [('upload_batch_images', 32, 1, 128),
                                   ('upload_batch_timeout_seconds', 180, 30, 1800),
                                   ('upload_batch_bytes', 8 * 1024**2, config['max_image_bytes'], 64 * 1024**2)]:
        config.setdefault(key, default)
        if type(config[key]) is not int or not low <= config[key] <= high:
            raise ValueError('INVALID_CRAWLER_LIMIT_' + key.upper())
    if (config['request_timeout_seconds'] >= config['capture_interval_seconds']
            or config['max_pending_bytes'] < config['max_image_bytes']):
        raise ValueError('INCONSISTENT_CRAWLER_LIMITS')
    if config.get('aggregation_window_seconds') != 60:
        raise ValueError('AGGREGATION_REQUIRES_UTC_MINUTES')
    return config, nodes
