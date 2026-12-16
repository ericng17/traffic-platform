"""Verified object transfer and a small, retryable ingress protocol."""

import json
import random
import re
import time
from datetime import timezone
from email.utils import parsedate_to_datetime
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, Request, build_opener

from .collector import error_code


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


class Ingress:
    def __init__(self, url, token, timeout):
        self.url, self.token, self.timeout = url.rstrip('/') + '/images', token, timeout

    def send(self, event):
        request = Request(self.url, data=event.model_dump_json().encode(), method='POST',
                          headers={'Content-Type': 'application/json', 'Authorization': 'Bearer ' + self.token})
        with build_opener(NoRedirect).open(request, timeout=self.timeout) as response:
            body = response.read(65537)
            if response.status != 202 or len(body) > 65536:
                raise ValueError('INVALID_INGRESS_ACK')
            ack = json.loads(body)
        if (ack.get('image_id') != event.image_id or ack.get('indexed') is not True
                or type(ack.get('queued')) is not bool):
            raise ValueError('INGRESS_REQUIRES_DURABLE_IMAGE_INDEX')


def retry_policy(error, attempts, config):
    code = getattr(error, 'safe_code', None) or error_code(error)
    response = getattr(error, 'response', None)
    status = error.code if isinstance(error, HTTPError) else getattr(response, 'status_code', None)
    if status is None and isinstance(error, ConnectionError):
        # hf_xet wraps HTTP failures without exposing a response object. Extract only
        # the numeric status; signed URLs/tokens in its message never enter logs/ledger.
        match = re.search(r'HTTP status (?:client|server) error\s*\((\d{3})\b', str(error))
        if match:
            status = int(match[1])
    if status is not None:
        code = 'HTTP_' + str(status)
    headers = error.headers if isinstance(error, HTTPError) else getattr(response, 'headers', {})
    retry_after = (headers or {}).get('Retry-After')
    delay = min(config['retry_max_seconds'], config['retry_base_seconds'] * 2 ** min(attempts, 12))
    delay = random.uniform(delay / 2, delay)
    if retry_after:
        try:
            seconds = float(retry_after)
        except ValueError:
            try:
                seconds = parsedate_to_datetime(retry_after).replace(tzinfo=timezone.utc).timestamp() - time.time()
            except (TypeError, ValueError, OverflowError):
                seconds = 0
        delay = max(delay, min(86400, max(0, seconds)))
    if status in (401, 403, 404):
        delay = max(delay, 300)
    permanent = status in (400, 409, 413, 422) or code in (
        'IMMUTABLE_REMOTE_OBJECT_COLLISION', 'LOCAL_LAKE_CHECKSUM_MISMATCH',
        'REMOTE_LAKE_CHECKSUM_MISMATCH', 'MISSING_LOCAL_IMAGE')
    return code, delay, permanent
