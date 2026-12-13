"""Install the pinned age release without changing system packages."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import tarfile
import urllib.request

parser = argparse.ArgumentParser(description=__doc__)
parser.add_argument('--manifest', default='config/backup-tools.json')
parser.add_argument('--prefix', default='.tools/age-v1.4.0')
args = parser.parse_args()
manifest = json.loads(Path(args.manifest).read_text())
prefix = Path(args.prefix)
prefix.mkdir(parents=True, exist_ok=True)
archive = prefix / manifest['url'].rsplit('/', 1)[-1]
if not archive.exists():
    urllib.request.urlretrieve(manifest['url'], archive)
if hashlib.sha256(archive.read_bytes()).hexdigest() != manifest['sha256']:
    raise ValueError('AGE_RELEASE_CHECKSUM_MISMATCH')
with tarfile.open(archive) as source:
    source.extractall(prefix, filter='data')
for name in ['age', 'age-keygen']:
    os.chmod(prefix / 'age' / name, 0o755)
print(json.dumps({'version': manifest['age_version'], 'binary_directory': str(prefix / 'age')}))
