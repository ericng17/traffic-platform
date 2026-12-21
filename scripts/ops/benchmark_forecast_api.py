#!/usr/bin/env python3
"""Measure public forecast reads from the operator machine; credentials stay in memory."""

import argparse
import asyncio
import getpass
import json
import os
from pathlib import Path
import shlex
import subprocess
import tempfile

from traffic_platform.forecast_benchmark import api_benchmark

REMOTE = r'''
import json,subprocess
from urllib.request import Request,urlopen
info=json.loads(subprocess.check_output(['docker','inspect','traffic-platform-api-1'],text=True))[0]
env=dict(v.split('=',1) for v in info['Config']['Env'] if '=' in v)
with urlopen(Request('http://127.0.0.1:28000/dashboard/data',headers={'Authorization':'Bearer '+env['API_TOKEN']}),timeout=20) as stream:
 dashboard=json.load(stream)
model=next(m for m in dashboard['models'] if m['kind']=='graphwavenet')
print(json.dumps({'token':env['API_TOKEN'],'deployment_id':model['deployment_id']}))
'''


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', required=True)
    parser.add_argument('--base', default='https://hcmtraffic.duckdns.org')
    args = parser.parse_args()
    output = Path(args.output)
    output.mkdir(parents=True, exist_ok=True)
    password = getpass.getpass('VPS SSH password: ')
    with tempfile.TemporaryDirectory(prefix='forecast-api-benchmark-') as directory:
        askpass = Path(directory) / 'askpass'
        askpass.write_text('#!/bin/sh\nprintf "%s\\n" "$TRAFFIC_API_BENCHMARK_PASSWORD"\n')
        askpass.chmod(0o700)
        env = dict(os.environ, SSH_ASKPASS=str(askpass), SSH_ASKPASS_REQUIRE='force',
                   TRAFFIC_API_BENCHMARK_PASSWORD=password)
        command = ['ssh', '-F', '/dev/null', '-o', 'StrictHostKeyChecking=yes', '-o', 'ConnectTimeout=10',
                   '-o', 'PreferredAuthentications=password,keyboard-interactive',
                   '-o', 'NumberOfPasswordPrompts=1', '-p', '6418', 'root@103.238.234.214',
                   shlex.join(['python3', '-c', REMOTE])]
        response = subprocess.run(command, env=env, stdin=subprocess.DEVNULL, capture_output=True,
                                  text=True, timeout=60)
        if response.returncode:
            print(response.stderr[-1500:])
            raise SystemExit(response.returncode)
        access = json.loads(response.stdout)
        asyncio.run(api_benchmark(args.base, access['token'], access['deployment_id'],
                                  '56df807bc062921100c143da', output, public=True))


if __name__ == '__main__':
    main()
