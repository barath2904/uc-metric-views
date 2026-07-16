"""Pydantic models for Databricks metric view YAML spec v1.1."""

from __future__ import annotations

from enum import Enum
from typing import Annotated, Any, Literal

from pydantic import AliasChoices, BaseModel, BeforeValidator, ConfigDict, Field, model_validator


def _strip_str(v: object) -> object:
    """Strip whitespace before min_length check — '   ' becomes '' and fails."""
    return v.strip() if isinstance(v, str) else v


def _coerce_version(v: object) -> object:
    """YAML 'version: 1.1' (unquoted) parses as a float — Databricks' own docs use this form.

    bool is excluded even though it's an int subclass — 'version: true' should fail
    the string-type check with a clear message, not silently become "True".
    """
    return str(v) if isinstance(v, (int, float)) and not isinstance(v, bool) else v


# Required string fields: strip whitespace so min_length=1 rejects "   ".
StrippedStr = Annotated[str, BeforeValidator(_strip_str), Field(min_length=1)]

VersionStr = Annotated[str, BeforeValidator(_coerce_version), Field(min_length=1)]


class ColumnRole(str, Enum):
    """Classification of a discovered column."""

    DIMENSION = "dimension"
    MEASURE = "measure"
    IGNORE = "ignore"


# ── YAML Spec Models ──────────────────────────────────────────────────


class WindowSpec(BaseModel):
    """Experimental — window specification for windowed/cumulative/semiadditive measures."""

    model_config = ConfigDict(extra="forbid")

    order: StrippedStr
    range: StrippedStr
    semiadditive: str | None = None
    offset: str | None = None


class DimensionDef(BaseModel):
    """A groupable attribute (column or expression) in the metric view."""

    model_config = ConfigDict(extra="forbid")

    name: StrippedStr
    expr: StrippedStr
    comment: str | None = None
    display_name: str | None = None
    format: dict[str, Any] | None = None
    synonyms: list[str] | None = None


class MeasureDef(BaseModel):
    """An aggregate expression (metric) in the metric view."""

    model_config = ConfigDict(extra="forbid")

    name: StrippedStr
    expr: StrippedStr
    comment: str | None = None
    display_name: str | None = None
    format: dict[str, Any] | None = None
    synonyms: list[str] | None = None
    window: list[WindowSpec] | None = None


class ParameterDef(BaseModel):
    """Public Preview — a named, query-time-bound parameter."""

    model_config = ConfigDict(extra="forbid")

    name: StrippedStr
    data_type: StrippedStr
    default: Any | None = None


class RelyConfig(BaseModel):
    """Optimization hint declaring a guarantee about the join relationship."""

    model_config = ConfigDict(extra="forbid")

    at_most_one_match: bool | None = None


class JoinDef(BaseModel):
    """A dimension table joined into the metric view, with optional nested joins."""

    model_config = ConfigDict(extra="forbid")

    name: StrippedStr
    source: StrippedStr
    on: str | None = None
    using: list[str] | None = None
    joins: list[JoinDef] | None = None
    cardinality: Literal["many_to_one", "one_to_many"] = "many_to_one"
    rely: RelyConfig | None = None

    @model_validator(mode="after")
    def exactly_one_join_key(self) -> JoinDef:
        on = self.on.strip() if self.on else None
        if on and self.using:
            raise ValueError(f"Join '{self.name}': specify 'on' or 'using', not both")
        if not on and not self.using:
            raise ValueError(f"Join '{self.name}': specify either 'on' or 'using'")
        self.on = on
        return self


JoinDef.model_rebuild()


class MaterializedViewDef(BaseModel):
    """A single pre-aggregated view within a materialization config."""

    model_config = ConfigDict(extra="forbid")

    name: StrippedStr
    type: Literal["aggregated", "unaggregated"]
    dimensions: list[str] | None = None
    measures: list[str] | None = None
    # Kept loose (like DimensionDef.format) — Databricks docs show both a
    # {cols: [...]} form and an {auto: true} shorthand for cluster_by.
    cluster_by: dict[str, Any] | None = None
    partition_by: list[str] | None = None


class MaterializationConfig(BaseModel):
    """Public Preview — schedule and mode for pre-aggregating the metric view."""

    model_config = ConfigDict(extra="forbid")

    schedule: str
    mode: Literal["relaxed"] = "relaxed"
    materialized_views: list[MaterializedViewDef] = Field(min_length=1)


class MetricViewSpec(BaseModel):
    """1:1 mapping to Databricks metric view YAML spec v1.1."""

    model_config = ConfigDict(extra="forbid")

    version: VersionStr = "1.1"
    source: str
    comment: str | None = None
    filter: str | None = None
    parameters: list[ParameterDef] | None = None
    joins: list[JoinDef] | None = None
    # 'fields' is Databricks' preferred term as of the current spec; 'dimensions' is
    # the older, still-accepted key. Both populate this same attribute.
    dimensions: list[DimensionDef] = Field(
        default_factory=list, validation_alias=AliasChoices("fields", "dimensions")
    )
    measures: list[MeasureDef] = Field(default_factory=list)
    materialization: MaterializationConfig | None = None

    @model_validator(mode="after")
    def no_duplicate_names(self) -> MetricViewSpec:
        names = [d.name for d in self.dimensions] + [m.name for m in self.measures]
        dupes = [n for n in names if names.count(n) > 1]
        if dupes:
            raise ValueError(f"Duplicate column names: {set(dupes)}")
        return self

    @model_validator(mode="after")
    def at_least_one_of_dimensions_or_measures(self) -> MetricViewSpec:
        if not self.dimensions and not self.measures:
            raise ValueError("At least one of 'fields'/'dimensions' or 'measures' is required")
        return self

    @model_validator(mode="after")
    def no_materialization_on_parameterized_view(self) -> MetricViewSpec:
        if self.parameters and self.materialization:
            raise ValueError("materialization is not supported on metric views with 'parameters'")
        return self


# ── Discovery Models ──────────────────────────────────────────────────


class DiscoveredColumn(BaseModel):
    """A column discovered from Unity Catalog introspection."""

    name: str
    type_name: str
    comment: str | None = None
    role: ColumnRole | None = None


class DiscoveredTable(BaseModel):
    """A table discovered from Unity Catalog."""

    catalog: str
    schema_name: str
    table_name: str
    columns: list[DiscoveredColumn]
    comment: str | None = None

    @property
    def fqn(self) -> str:
        return f"{self.catalog}.{self.schema_name}.{self.table_name}"


class DeployResult(BaseModel):
    """Result of deploying a single metric view."""

    yaml_file: str
    view_fqn: str
    status: Literal["success", "failed", "dry_run"]
    sql: str
    error: str | None = None
