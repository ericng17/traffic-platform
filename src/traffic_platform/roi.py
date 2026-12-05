import math

from shapely.geometry import Point, Polygon, box
from shapely.ops import unary_union

ConfigurationError = ValueError

COUNT_RULE = "bottom_center_inside_or_on_boundary_of_polygon_union"
OVERLAP_COUNT_RULE = "bounding_box_positive_area_overlap_with_polygon_union"
HYBRID_COUNT_RULE = "bottom_center_inside_or_overlap_ratio"


class ROI:
    def __init__(self, data):
        if (
            data.get("schema_version") != 1
            or data.get("review_status") != "approved"
            or data.get("missing_cameras") != []
            or data.get("count_rule") not in (COUNT_RULE, OVERLAP_COUNT_RULE, HYBRID_COUNT_RULE)
        ):
            raise ConfigurationError("ROI_NOT_APPROVED_OR_WRONG_SCHEMA")
        self.count_rule = data["count_rule"]
        self.overlap_ratio_threshold = data.get("overlap_ratio_threshold")
        if self.count_rule == HYBRID_COUNT_RULE and not self._valid_threshold(self.overlap_ratio_threshold):
            raise ConfigurationError("ROI_OVERLAP_RATIO_THRESHOLD_INVALID")
        self.comparison_thresholds = data.get("comparison_thresholds", [])
        if not isinstance(self.comparison_thresholds, list) or any(
            not self._valid_threshold(value) for value in self.comparison_thresholds
        ):
            raise ConfigurationError("ROI_COMPARISON_THRESHOLDS_INVALID")
        self.cameras = {}
        for camera in data["cameras"]:
            key = camera["camera_id"]
            if key in self.cameras or camera.get("review_status") != "approved":
                raise ConfigurationError("ROI_CAMERA_NOT_APPROVED_OR_DUPLICATE")
            size = camera["reference_size"]
            if len(size) != 2 or min(size) <= 0:
                raise ConfigurationError("ROI_REFERENCE_SIZE_INVALID")
            polygons = []
            for region in camera["regions"]:
                points = region["points_normalized"]
                if len(points) < 3 or any(
                    len(p) != 2 or any(not math.isfinite(v) or not 0 <= v <= 1 for v in p) for p in points
                ):
                    raise ConfigurationError("ROI_POLYGON_INVALID")
                polygon = Polygon(points)
                if not polygon.is_valid or polygon.area <= 0:
                    raise ConfigurationError("ROI_POLYGON_INVALID")
                polygons.append(polygon)
            if not polygons:
                raise ConfigurationError("ROI_EMPTY")
            self.cameras[key] = (size[0] / size[1], unary_union(polygons))

    @staticmethod
    def _valid_threshold(value):
        return type(value) in (int, float) and math.isfinite(value) and 0 < value <= 1

    def require(self, camera):
        if camera not in self.cameras:
            raise ConfigurationError(f"ROI_CAMERA_MISSING: {camera}")

    def check_size(self, camera, width, height):
        self.require(camera)
        if abs((width / height) / self.cameras[camera][0] - 1) > 0.01:
            raise ConfigurationError(f"ROI_ASPECT_RATIO_MISMATCH: {camera}")

    def counts(self, camera, size, detections):
        self.check_size(camera, *size)
        width, height = size
        polygon = self.cameras[camera][1]
        counts = [0, 0, 0, 0]
        for x1, y1, x2, y2, cls, confidence in detections:
            if int(cls) != cls or int(cls) not in range(4):
                raise ConfigurationError("DETECTION_CLASS_INVALID")
            if not all(math.isfinite(x) for x in (x1, y1, x2, y2, confidence)):
                raise ConfigurationError("DETECTION_COORDINATES_INVALID")
            inside = polygon.covers(Point((x1 + x2) / (2 * width), y2 / height))
            if self.count_rule == COUNT_RULE:
                overlaps = inside
            elif x2 <= x1 or y2 <= y1:
                overlaps = False
            elif self.count_rule == HYBRID_COUNT_RULE and inside:
                overlaps = True
            else:
                bbox = box(x1 / width, y1 / height, x2 / width, y2 / height)
                intersection = polygon.intersection(bbox).area
                overlaps = (
                    intersection > 0
                    if self.count_rule == OVERLAP_COUNT_RULE
                    else intersection / bbox.area >= self.overlap_ratio_threshold
                )
            if overlaps:
                counts[int(cls)] += 1
        return counts
