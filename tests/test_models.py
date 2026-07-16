"""Tests for Pydantic domain models."""

import pydantic
import pytest

from metricviews.models import (
    DeployResult,
    DimensionDef,
    DiscoveredColumn,
    DiscoveredTable,
    JoinDef,
    MaterializationConfig,
    MaterializedViewDef,
    MeasureDef,
    MetricViewSpec,
    ParameterDef,
    RelyConfig,
    WindowSpec,
)


class TestMetricViewSpec:
    def test_minimal_valid_spec(self):
        spec = MetricViewSpec(
            source="cat.sch.tbl",
            dimensions=[DimensionDef(name="D1", expr="col1")],
            measures=[MeasureDef(name="M1", expr="SUM(col2)")],
        )
        assert spec.version == "1.1"
        assert spec.source == "cat.sch.tbl"

    def test_requires_at_least_one_of_dimensions_or_measures(self):
        with pytest.raises(pydantic.ValidationError, match="At least one"):
            MetricViewSpec(source="cat.sch.tbl", dimensions=[], measures=[])

    def test_dimensions_only_is_valid(self):
        """fields/dimensions and measures are each independently optional."""
        spec = MetricViewSpec(
            source="cat.sch.tbl", dimensions=[DimensionDef(name="D1", expr="col1")], measures=[]
        )
        assert spec.measures == []

    def test_measures_only_is_valid(self):
        spec = MetricViewSpec(
            source="cat.sch.tbl", dimensions=[], measures=[MeasureDef(name="M1", expr="SUM(col2)")]
        )
        assert spec.dimensions == []

    def test_fields_key_populates_dimensions(self):
        """'fields' is Databricks' preferred term and an accepted alias for 'dimensions'."""
        spec = MetricViewSpec(
            source="cat.sch.tbl",
            fields=[{"name": "D1", "expr": "col1"}],
            measures=[MeasureDef(name="M1", expr="SUM(col2)")],
        )
        assert spec.dimensions == [DimensionDef(name="D1", expr="col1")]

    def test_both_fields_and_dimensions_keys_rejected(self):
        """Ambiguous input — specifying both spellings at once is a typo, not intent."""
        with pytest.raises(pydantic.ValidationError):
            MetricViewSpec(
                source="cat.sch.tbl",
                fields=[{"name": "D1", "expr": "col1"}],
                dimensions=[{"name": "D2", "expr": "col2"}],
                measures=[MeasureDef(name="M1", expr="SUM(col2)")],
            )

    def test_bare_numeric_version_coerced_to_string(self):
        """YAML 'version: 1.1' (unquoted) parses as a float — Databricks' docs use this form."""
        spec = MetricViewSpec(
            source="cat.sch.tbl",
            version=1.1,  # type: ignore[arg-type]
            dimensions=[DimensionDef(name="D1", expr="col1")],
        )
        assert spec.version == "1.1"

    def test_bool_version_rejected_not_coerced(self):
        """bool is an int subclass — must not be silently coerced to 'True'/'False'."""
        with pytest.raises(pydantic.ValidationError):
            MetricViewSpec(
                source="cat.sch.tbl",
                version=True,  # type: ignore[arg-type]
                dimensions=[DimensionDef(name="D1", expr="col1")],
            )

    def test_rejects_duplicate_names(self):
        with pytest.raises(ValueError, match="Duplicate"):
            MetricViewSpec(
                source="cat.sch.tbl",
                dimensions=[DimensionDef(name="Revenue", expr="col1")],
                measures=[MeasureDef(name="Revenue", expr="SUM(col2)")],
            )

    def test_rejects_unknown_keys(self):
        """ConfigDict(extra='forbid') catches YAML typos like 'dimnsions'."""
        with pytest.raises(pydantic.ValidationError, match="extra"):
            MetricViewSpec(
                source="cat.sch.tbl",
                dimensions=[DimensionDef(name="D1", expr="col1")],
                measures=[MeasureDef(name="M1", expr="SUM(col2)")],
                unknown_field="oops",
            )

    def test_full_spec_with_optionals(self):
        spec = MetricViewSpec(
            source="cat.sch.tbl",
            comment="Test metric view",
            filter="col1 > 0",
            dimensions=[
                DimensionDef(
                    name="D1",
                    expr="col1",
                    display_name="Dim One",
                    format={"type": "date", "date_format": "year_month_day"},
                    synonyms=["dim one", "first dim"],
                )
            ],
            measures=[
                MeasureDef(
                    name="M1",
                    expr="SUM(col2)",
                    window=[WindowSpec(order="D1", range="trailing 7 day")],
                )
            ],
            materialization=MaterializationConfig(
                schedule="every 6 hours",
                materialized_views=[
                    MaterializedViewDef(
                        name="baseline",
                        type="unaggregated",
                    )
                ],
            ),
        )
        assert spec.comment == "Test metric view"
        assert spec.materialization is not None


class TestJoinDef:
    def test_valid_on_join(self):
        j = JoinDef(name="dim", source="cat.sch.dim", on="source.key = dim.key")
        assert j.on == "source.key = dim.key"

    def test_valid_using_join(self):
        j = JoinDef(name="dim", source="cat.sch.dim", using=["shared_key"])
        assert j.using == ["shared_key"]

    def test_rejects_both_on_and_using(self):
        with pytest.raises(ValueError, match="not both"):
            JoinDef(name="dim", source="cat.sch.dim", on="a = b", using=["c"])

    def test_rejects_neither_on_nor_using(self):
        with pytest.raises(ValueError, match="either"):
            JoinDef(name="dim", source="cat.sch.dim")

    def test_recursive_snowflake_joins(self):
        j = JoinDef(
            name="customer",
            source="cat.sch.customer",
            on="source.cust_key = customer.cust_key",
            joins=[
                JoinDef(
                    name="nation",
                    source="cat.sch.nation",
                    on="customer.nation_key = nation.nation_key",
                )
            ],
        )
        assert len(j.joins) == 1
        assert j.joins[0].name == "nation"


class TestJoinCardinalityAndRely:
    def test_cardinality_defaults_to_many_to_one(self):
        j = JoinDef(name="dim", source="cat.sch.dim", on="a = b")
        assert j.cardinality == "many_to_one"

    def test_cardinality_one_to_many_accepted(self):
        j = JoinDef(name="dim", source="cat.sch.dim", on="a = b", cardinality="one_to_many")
        assert j.cardinality == "one_to_many"

    def test_invalid_cardinality_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            JoinDef(name="dim", source="cat.sch.dim", on="a = b", cardinality="one_to_one")

    def test_rely_at_most_one_match(self):
        j = JoinDef(
            name="dim",
            source="cat.sch.dim",
            on="a = b",
            rely=RelyConfig(at_most_one_match=True),
        )
        assert j.rely.at_most_one_match is True


class TestWindowOffset:
    def test_offset_defaults_to_none(self):
        w = WindowSpec(order="d", range="trailing 7 day")
        assert w.offset is None

    def test_offset_accepted(self):
        w = WindowSpec(order="d", range="current", offset="-12 month")
        assert w.offset == "-12 month"


class TestMaterializedViewLayout:
    def test_cluster_by_and_partition_by_accepted(self):
        mv = MaterializedViewDef(
            name="rollup",
            type="aggregated",
            dimensions=["D1"],
            measures=["M1"],
            cluster_by={"cols": ["D1"]},
            partition_by=["D1"],
        )
        assert mv.cluster_by == {"cols": ["D1"]}
        assert mv.partition_by == ["D1"]

    def test_mode_defaults_to_relaxed(self):
        cfg = MaterializationConfig(
            schedule="every 6 hours",
            materialized_views=[MaterializedViewDef(name="baseline", type="unaggregated")],
        )
        assert cfg.mode == "relaxed"

    def test_invalid_mode_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            MaterializationConfig(
                schedule="every 6 hours",
                mode="strict",
                materialized_views=[MaterializedViewDef(name="baseline", type="unaggregated")],
            )


class TestParameterDef:
    def test_minimal_parameter(self):
        p = ParameterDef(name="discount", data_type="double")
        assert p.default is None

    def test_parameter_with_default(self):
        p = ParameterDef(name="discount", data_type="double", default=0)
        assert p.default == 0

    def test_spec_with_parameters(self):
        spec = MetricViewSpec(
            source="cat.sch.tbl",
            parameters=[ParameterDef(name="discount", data_type="double", default=0)],
            dimensions=[DimensionDef(name="D1", expr="col1")],
            measures=[MeasureDef(name="M1", expr="SUM((1 - discount) * col2)")],
        )
        assert spec.parameters[0].name == "discount"

    def test_materialization_rejected_on_parameterized_spec(self):
        """Databricks docs: parameterized metric views cannot be materialized."""
        with pytest.raises(pydantic.ValidationError, match="parameters"):
            MetricViewSpec(
                source="cat.sch.tbl",
                parameters=[ParameterDef(name="discount", data_type="double", default=0)],
                dimensions=[DimensionDef(name="D1", expr="col1")],
                materialization=MaterializationConfig(
                    schedule="every 6 hours",
                    materialized_views=[MaterializedViewDef(name="baseline", type="unaggregated")],
                ),
            )


class TestDiscoveredTable:
    def test_fqn_property(self):
        t = DiscoveredTable(
            catalog="cat",
            schema_name="sch",
            table_name="tbl",
            columns=[DiscoveredColumn(name="col1", type_name="STRING")],
        )
        assert t.fqn == "cat.sch.tbl"


class TestSubModelExtraForbid:
    """Sub-models must reject unknown fields — catches YAML typos silently swallowed before."""

    def test_dimension_rejects_unknown_field(self):
        with pytest.raises(pydantic.ValidationError):
            DimensionDef(name="D1", expr="col1", dispaly_name="typo")

    def test_measure_rejects_unknown_field(self):
        with pytest.raises(pydantic.ValidationError):
            MeasureDef(name="M1", expr="SUM(x)", synomyns=["typo"])

    def test_join_rejects_unknown_field(self):
        with pytest.raises(pydantic.ValidationError):
            JoinDef(name="dim", source="c.s.t", on="a = b", unkown="field")


class TestBlankStringFields:
    """Required string fields must reject empty and whitespace-only values."""

    def test_blank_dimension_name_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            DimensionDef(name="", expr="col1")

    def test_blank_dimension_expr_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            DimensionDef(name="D1", expr="")

    def test_blank_measure_name_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            MeasureDef(name="", expr="SUM(x)")

    def test_blank_measure_expr_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            MeasureDef(name="M1", expr="")

    def test_blank_join_name_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            JoinDef(name="", source="c.s.t", on="a = b")

    def test_blank_join_source_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            JoinDef(name="dim", source="", on="a = b")

    def test_whitespace_only_on_is_rejected(self):
        """'on: "   "' is truthy so the current model_validator treats it as valid join key."""
        with pytest.raises(ValueError, match="either"):
            JoinDef(name="dim", source="c.s.t", on="   ")

    def test_whitespace_only_dimension_name_rejected(self):
        """StrippedStr strips before min_length — '   ' becomes '' and fails."""
        with pytest.raises(pydantic.ValidationError):
            DimensionDef(name="   ", expr="col1")

    def test_whitespace_only_measure_expr_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            MeasureDef(name="M1", expr="   ")

    def test_leading_trailing_whitespace_stripped(self):
        """StrippedStr strips whitespace — ' Revenue ' becomes 'Revenue'."""
        d = DimensionDef(name="  Revenue  ", expr="  col1  ")
        assert d.name == "Revenue"
        assert d.expr == "col1"


class TestMaterializationConstraints:
    def test_empty_materialized_views_rejected(self):
        with pytest.raises(pydantic.ValidationError):
            MaterializationConfig(schedule="every 6 hours", materialized_views=[])

    @pytest.mark.parametrize("mv_type", ["aggregated", "unaggregated"])
    def test_valid_materialized_view_types(self, mv_type):
        mv = MaterializedViewDef(name="test", type=mv_type)
        assert mv.type == mv_type

    @pytest.mark.parametrize("mv_type", ["full", "partial", "incremental", ""])
    def test_invalid_materialized_view_types_rejected(self, mv_type):
        with pytest.raises(pydantic.ValidationError):
            MaterializedViewDef(name="test", type=mv_type)


class TestDeployResult:
    def test_success_result(self):
        r = DeployResult(
            yaml_file="test.yaml",
            view_fqn="cat.sch.v",
            status="success",
            sql="CREATE ...",
        )
        assert r.error is None

    def test_failed_result(self):
        r = DeployResult(
            yaml_file="test.yaml",
            view_fqn="cat.sch.v",
            status="failed",
            sql="CREATE ...",
            error="boom",
        )
        assert r.error == "boom"
