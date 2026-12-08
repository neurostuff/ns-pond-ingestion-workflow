"""Data models for parsed analyses and cache payloads."""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from enum import Enum
from pathlib import Path
from typing import Any, Dict, List, Mapping, Optional

from study_schema.spaces import normalize_space
from study_schema.statistics import point_side

from .ids import Identifier
from .statistics import ALLOWED_STATISTIC_KINDS, point_values


class CoordinateSpace(str, Enum):
    """Coordinate space for stereotactic coordinates."""

    MNI = "MNI"
    TALAIRACH = "TAL"
    OTHER = "OTHER"

    @classmethod
    def from_label(cls, label: Any) -> Optional["CoordinateSpace"]:
        """Any spelling of a space, through study_schema's alias table.

        None when the label states no space or names both ("mni2tal"); a caller
        that needs a member picks its own fallback.
        """
        space = normalize_space(label)
        return cls(space) if space else None


#: A space nothing states. `OTHER` is a stated space (neither MNI nor TAL)
#: and is kept.
UNKNOWN_SPACES = (None, "")



@dataclass
class PointsValue:
    """Represents a value associated with a coordinate point."""

    value: Optional[float | str] = None
    kind: Optional[str] = None

    def __post_init__(self) -> None:
        if self.kind is None:
            return
        normalized = str(self.kind).strip()
        upper = normalized.upper()
        if upper not in ALLOWED_STATISTIC_KINDS:
            raise ValueError(f"Invalid value kind: {self.kind}")
        self.kind = upper


@dataclass
class CoordinatePoint:
    """Represents a single coordinate point with its space information."""

    coordinates: List[float]
    space: Optional[str] = None
    values: Optional[List[PointsValue]] = None
    cluster_size: Optional[int] = None
    cluster_measure: Optional[str] = None
    is_subpeak: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.coordinates, list):
            raise ValueError("coordinates must be provided as a list")
        if len(self.coordinates) != 3:
            raise ValueError("coordinates must contain exactly 3 values [x, y, z]")
        coerced: List[float] = []
        for index, coord in enumerate(self.coordinates):
            try:
                coerced.append(float(coord))
            except (TypeError, ValueError) as exc:
                raise ValueError(f"Coordinate at index {index} must be numeric") from exc
        self.coordinates = coerced

        # A table's stray dash before a size: the size is its magnitude.
        if self.cluster_size is not None:
            try:
                size = int(self.cluster_size)
                self.cluster_size = abs(size)
            except (TypeError, ValueError):
                self.cluster_size = None

        if self.cluster_measure is not None:
            normalized_measure = str(self.cluster_measure).strip().lower()
            if normalized_measure in {"voxels", "mm^3", "mm3"}:
                self.cluster_measure = "mm^3" if normalized_measure in {"mm^3", "mm3"} else "voxels"
            else:
                self.cluster_measure = None

        if self.values is None:
            return
        if not isinstance(self.values, list):
            raise ValueError("values must be a list when provided")
        parsed_values: List[PointsValue] = []
        for value in self.values:
            if isinstance(value, PointsValue):
                parsed_values.append(value)
                continue
            if isinstance(value, Mapping):
                parsed_values.append(PointsValue(**value))
                continue
            if isinstance(value, (int, float, str)):
                parsed_values.append(PointsValue(value=value, kind=None))
                continue
            raise ValueError("values entries must be PointsValue, mapping, number, or string")
        self.values = parsed_values


@dataclass
class ParsedAnalysis:
    """Represents a single analysis with its metadata and points."""

    name: Optional[str] = None
    description: Optional[str] = None
    points: List[CoordinatePoint] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.points is None:
            self.points = []
        if not isinstance(self.points, list):
            raise ValueError("points must be a list")
        coerced: List[CoordinatePoint] = []
        for point in self.points:
            if isinstance(point, CoordinatePoint):
                coerced.append(point)
            elif isinstance(point, Mapping):
                coerced.append(CoordinatePoint(**point))
            else:
                raise ValueError("points entries must be CoordinatePoint instances or mappings")
        self.points = coerced


@dataclass
class ParseAnalysesOutput:
    """Output schema for the parse_analyses function."""

    analyses: List[ParsedAnalysis] = field(default_factory=list)

    def __post_init__(self) -> None:
        if self.analyses is None:
            self.analyses = []
        if not isinstance(self.analyses, list):
            raise ValueError("analyses must be a list")
        parsed: List[ParsedAnalysis] = []
        for analysis in self.analyses:
            if isinstance(analysis, ParsedAnalysis):
                parsed.append(analysis)
            elif isinstance(analysis, Mapping):
                parsed.append(ParsedAnalysis(**analysis))
            else:
                raise ValueError("analyses entries must be ParsedAnalysis instances or mappings")
        self.analyses = parsed


@dataclass
class Coordinate:
    """Single stereotactic coordinate point."""

    x: float
    y: float
    z: float
    #: None when nothing states it. Never defaulted to MNI.
    space: Optional[CoordinateSpace] = None
    statistic_value: Optional[float] = None
    statistic_type: Optional[str] = None
    cluster_size: Optional[int] = None
    cluster_measure: Optional[str] = None
    is_subpeak: bool = False
    #: The point's other statistics, as `{"statistic_type", "statistic_value"}` in the
    #: order given: a place printed once each as t, Z and p is one point carrying all three.
    other_statistics: List[Dict[str, Any]] = field(default_factory=list)

    #: Keys a payload may carry that are not constructor fields: the two
    #: retired flags, which nothing reads any more (a negative point is the
    #: inverse contrast, its own analysis by the sign split, and a seed is a
    #: set's role, which the roles stage decides), and `sign`, which `to_dict`
    #: writes but is always derived again on read.
    NON_FIELD_KEYS = ("is_deactivation", "is_seed", "sign")

    def __post_init__(self) -> None:
        # A cluster size is a count; one printed or read with a minus is its magnitude,
        # as a table's is (CoordinatePoint). What is not a finite number is no size.
        size = self.cluster_size
        if size is None:
            return
        if isinstance(size, bool) or not isinstance(size, (int, float)) or not math.isfinite(size):
            self.cluster_size = self.cluster_measure = None
        else:
            self.cluster_size = abs(int(size))

    @property
    def sign(self) -> str:
        """`positive`, `negative` or `unsigned`, from its statistics (study_schema's `point_side`).

        Derived, never stored, so it cannot disagree with the value it reads,
        and a payload written before it existed reads the same.
        """
        return point_side(self.values()) or "unsigned"

    def values(self) -> List[Dict[str, Any]]:
        """Every statistic at the point, as study_schema PointValue dicts."""
        return [v for value, kind in [(self.statistic_value, self.statistic_type)] + [
            (s["statistic_value"], s["statistic_type"]) for s in self.other_statistics]
            for v in point_values(value, kind)]

    def to_dict(self) -> Dict[str, Any]:
        out = {
            "x": self.x,
            "y": self.y,
            "z": self.z,
            "space": self.space.value if self.space else None,
            "statistic_value": self.statistic_value,
            "statistic_type": self.statistic_type,
            "cluster_size": self.cluster_size,
            "cluster_measure": self.cluster_measure,
            "is_subpeak": self.is_subpeak,
            "sign": self.sign,
        }
        if self.other_statistics:
            out["other_statistics"] = self.other_statistics
        return out

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Coordinate":
        space_value = payload.get("space")
        return cls(
            x=float(payload["x"]),
            y=float(payload["y"]),
            z=float(payload["z"]),
            space=CoordinateSpace(space_value) if space_value else None,
            statistic_value=payload.get("statistic_value"),
            statistic_type=payload.get("statistic_type"),
            cluster_size=payload.get("cluster_size"),
            cluster_measure=payload.get("cluster_measure"),
            is_subpeak=bool(payload.get("is_subpeak", False)),
            other_statistics=list(payload.get("other_statistics") or []),
        )


@dataclass
class Condition:
    """Condition participating in a contrast."""

    name: str
    description: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {"name": self.name, "description": self.description}

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Condition":
        return cls(
            name=str(payload["name"]),
            description=payload.get("description"),
        )


@dataclass
class Contrast:
    """Statistical contrast definition."""

    name: str
    conditions: List[str] = field(default_factory=list)
    weights: List[float] = field(default_factory=list)
    description: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "conditions": list(self.conditions),
            "weights": list(self.weights),
            "description": self.description,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Contrast":
        return cls(
            name=str(payload["name"]),
            conditions=[str(value) for value in payload.get("conditions", [])],
            weights=[float(value) for value in payload.get("weights", [])],
            description=payload.get("description"),
        )


@dataclass
class Image:
    """Reference to a statistical brain image."""

    url: Optional[str] = None
    local_path: Optional[str] = None
    image_type: str = "statistic_map"
    space: Optional[CoordinateSpace] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "url": self.url,
            "local_path": self.local_path,
            "image_type": self.image_type,
            "space": self.space.value if self.space else None,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Image":
        space = payload.get("space")
        return cls(
            url=payload.get("url"),
            local_path=payload.get("local_path"),
            image_type=str(payload.get("image_type", "statistic_map")),
            space=CoordinateSpace(space) if space else None,
        )


@dataclass
class Analysis:
    """Single analysis extracted from a coordinate table."""

    name: str
    description: Optional[str] = None
    coordinates: List[Coordinate] = field(default_factory=list)
    contrasts: List[Contrast] = field(default_factory=list)
    images: List[Image] = field(default_factory=list)
    table_id: Optional[str] = None
    table_number: Optional[int] = None
    table_caption: str = ""
    table_footer: str = ""
    metadata: Dict[str, Any] = field(default_factory=dict)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "name": self.name,
            "description": self.description,
            "coordinates": [coord.to_dict() for coord in self.coordinates],
            "contrasts": [contrast.to_dict() for contrast in self.contrasts],
            "images": [image.to_dict() for image in self.images],
            "table_id": self.table_id,
            "table_number": self.table_number,
            "table_caption": self.table_caption,
            "table_footer": self.table_footer,
            "metadata": dict(self.metadata),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "Analysis":
        return cls(
            name=str(payload["name"]),
            description=payload.get("description"),
            coordinates=[Coordinate.from_dict(item) for item in payload.get("coordinates", [])],
            contrasts=[Contrast.from_dict(item) for item in payload.get("contrasts", [])],
            images=[Image.from_dict(item) for item in payload.get("images", [])],
            table_id=payload.get("table_id"),
            table_number=payload.get("table_number"),
            table_caption=str(payload.get("table_caption", "")),
            table_footer=str(payload.get("table_footer", "")),
            metadata=dict(payload.get("metadata", {})),
        )


#: The analyses payload's key for the analyses read from a paper's text.
PROSE = "prose"
#: Sync's key for those read from the supplements appended to the text, which follow the
#: supplements' tables (`sync.in_paper_order`).
SUPPLEMENT_PROSE = "prose-supplements"
PROSE_KEYS = (PROSE, SUPPLEMENT_PROSE)


@dataclass
class AnalysisCollection:
    """Collection of analyses for a single table or article."""

    slug: str
    analyses: List[Analysis] = field(default_factory=list)
    coordinate_space: Optional[CoordinateSpace] = None
    identifier: Optional[Identifier] = None
    def add_analysis(self, analysis: Analysis) -> None:
        self.analyses.append(analysis)

    def to_dict(self) -> Dict[str, Any]:
        return {
            "slug": self.slug,
            "coordinate_space": self.coordinate_space.value if self.coordinate_space else None,
            "analyses": [analysis.to_dict() for analysis in self.analyses],
            "identifier": (self.identifier.__dict__.copy() if self.identifier else None),
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "AnalysisCollection":
        identifier_payload = payload.get("identifier")
        identifier = Identifier(**identifier_payload) if identifier_payload is not None else None
        slug = payload.get("slug") or ""
        space = payload.get("coordinate_space")
        return cls(
            slug=str(slug),
            analyses=[Analysis.from_dict(item) for item in payload.get("analyses", [])],
            coordinate_space=CoordinateSpace(space) if space else None,
            identifier=identifier,
        )


@dataclass
class CreateAnalysesResult:
    """Cache payload for a parsed table's analyses."""

    slug: str
    article_slug: str
    table_id: str
    sanitized_table_id: str
    analysis_collection: AnalysisCollection
    analysis_paths: List[Path] = field(default_factory=list)
    metadata: Dict[str, Any] = field(default_factory=dict)
    error_message: Optional[str] = None

    def to_dict(self) -> Dict[str, Any]:
        return {
            "slug": self.slug,
            "article_slug": self.article_slug,
            "table_id": self.table_id,
            "sanitized_table_id": self.sanitized_table_id,
            "analysis_collection": self.analysis_collection.to_dict(),
            "analysis_paths": [str(path) for path in self.analysis_paths],
            "metadata": dict(self.metadata),
            "error_message": self.error_message,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "CreateAnalysesResult":
        paths = [Path(str(item)) for item in payload.get("analysis_paths", [])]
        slug = payload.get("slug") or ""
        article_slug = payload.get("article_slug") or ""
        return cls(
            slug=str(slug),
            article_slug=str(article_slug),
            table_id=str(payload.get("table_id", "")),
            sanitized_table_id=str(payload.get("sanitized_table_id", "")),
            analysis_collection=AnalysisCollection.from_dict(payload["analysis_collection"]),
            analysis_paths=paths,
            metadata=dict(payload.get("metadata", {})),
            error_message=payload.get("error_message"),
        )


__all__ = [
    "Analysis",
    "AnalysisCollection",
    "Condition",
    "Contrast",
    "Coordinate",
    "CoordinateSpace",
    "CreateAnalysesResult",
    "Image",
    "CoordinatePoint",
    "ParseAnalysesOutput",
    "ParsedAnalysis",
    "PointsValue",
]
