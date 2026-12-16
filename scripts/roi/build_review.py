"""Build an offline SVG ROI review page without modifying photograph pixels."""

import argparse
import base64
import hashlib
import json
from pathlib import Path

from PIL import Image
from shapely.geometry import Polygon


def build(config_path, output, root):
    config = json.loads(config_path.read_text())
    if config['camera_count'] != len(config['cameras']):
        raise ValueError('CAMERA_COUNT_MISMATCH')
    seen = set()
    for camera in config['cameras']:
        identity = camera['camera_id']
        if identity in seen or not camera['regions']:
            raise ValueError('DUPLICATE_CAMERA_OR_EMPTY_REGIONS')
        seen.add(identity)
        for reference in camera['references']:
            path = (root / reference['image']).resolve()
            if not path.is_relative_to(root.resolve()):
                raise ValueError('REFERENCE_OUTSIDE_PROJECT')
            raw = path.read_bytes()
            if hashlib.sha256(raw).hexdigest() != reference['sha256']:
                raise ValueError('REFERENCE_CHECKSUM_MISMATCH')
            with Image.open(path) as image:
                if list(image.size) != reference['size']:
                    raise ValueError('REFERENCE_SIZE_MISMATCH')
            reference['image_data'] = 'data:image/jpeg;base64,' + base64.b64encode(raw).decode()
        for region in camera['regions']:
            points = region['points_normalized']
            polygon = Polygon(points)
            if (len(points) < 3 or not polygon.is_valid or polygon.area <= .0001
                    or any(not 0 <= v <= 1 for point in points for v in point)):
                raise ValueError('INVALID_POLYGON: ' + identity)
    template = Path(__file__).with_name('review_template.html').read_text()
    encoded = json.dumps(config, ensure_ascii=False).replace('<', '\\u003c')
    output.parent.mkdir(parents=True, exist_ok=True)
    output.write_text(template.replace('__ROI_DATA__', encoded), encoding='utf-8')
    print(output)


def main():
    root = Path(__file__).resolve().parents[2]
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=root/'config/cameras/roi-138-sample.draft.json')
    parser.add_argument('--output', type=Path, default=root/'data/roi-review/138cam-sample-v1/review.html')
    args = parser.parse_args()
    build(args.config, args.output, root)


if __name__ == '__main__':
    main()
