import pydantic
import pytest

from pandahub.lib.load_spec import ALL, Columns, LoadSpec, exclude, include, resolve_projection


def test_default_spec_loads_everything():
    spec = LoadSpec()
    assert spec.loads_table("line")
    assert spec.loads_table("res_line")
    assert spec.columns_for("line") == ALL
    assert resolve_projection(spec, "line") is None


@pytest.mark.parametrize(
    ("spec", "table", "expected"),
    [
        (LoadSpec(tables=frozenset({"line"})), "line", True),
        (LoadSpec(tables=frozenset({"line"})), "bus", False),
        (LoadSpec(skip_tables=frozenset({"res_*"})), "res_line", False),
        (LoadSpec(skip_tables=frozenset({"res_*"})), "line", True),
        (LoadSpec(results=False), "res_line", False),
        (LoadSpec(results=False), "line", True),
        # skip_tables applies after the allowlist
        (LoadSpec(tables=frozenset({"line", "planning"}), skip_tables=frozenset({"plan*"})), "planning", False),
    ],
)
def test_loads_table(spec, table, expected):
    assert spec.loads_table(table) is expected


def test_columns_for_falls_back_to_default():
    spec = LoadSpec(default_columns=include("name"), columns={"ext_grid": ALL})
    assert spec.columns_for("ext_grid") == ALL
    assert spec.columns_for("line") == include("name")


def test_exclude_without_names_is_all():
    assert exclude() == ALL


@pytest.mark.parametrize(
    ("a", "b", "expected"),
    [
        (ALL, include("x"), ALL),
        (exclude("x"), ALL, ALL),
        (include("x"), include("y"), include("x", "y")),
        (exclude("x", "y"), exclude("y", "z"), exclude("y")),
        (exclude("x", "y"), include("x"), exclude("y")),
        (include("x", "y"), exclude("x", "y"), ALL),
    ],
)
def test_merge_columns(a, b, expected):
    merged = LoadSpec(default_columns=a).merge(LoadSpec(default_columns=b))
    assert merged.default_columns == expected
    # merging is symmetric
    assert LoadSpec(default_columns=b).merge(LoadSpec(default_columns=a)).default_columns == expected


def test_merge_tables_and_results():
    a = LoadSpec(tables=frozenset({"line"}), skip_tables=frozenset({"a*", "b*"}), results=False)
    b = LoadSpec(tables=frozenset({"bus"}), skip_tables=frozenset({"b*"}), results=True)
    merged = a.merge(b)
    assert merged.tables == {"line", "bus"}
    assert merged.skip_tables == {"b*"}
    assert merged.results is True
    assert a.merge(LoadSpec()).tables is None


def test_merge_per_table_columns_uses_defaults_of_the_other_spec():
    a = LoadSpec(default_columns=include("name"), columns={"line": include("length_km")})
    b = LoadSpec(default_columns=include("geo"))
    merged = a.merge(b)
    assert merged.columns_for("line") == include("length_km", "geo")
    assert merged.columns_for("bus") == include("name", "geo")


def test_resolve_include_adds_index_and_required_columns():
    spec = LoadSpec(default_columns=include("name"))
    assert resolve_projection(spec, "line", required=["from_bus", "to_bus"]) == [
        "from_bus",
        "index",
        "name",
        "net_id",
        "to_bus",
    ]


def test_resolve_exclude_never_drops_index_or_required_columns():
    spec = LoadSpec(default_columns=exclude("geo", "index", "net_id", "from_bus"))
    assert resolve_projection(spec, "line", required=["from_bus"]) == {"geo": 0}
    assert resolve_projection(LoadSpec(default_columns=exclude("index")), "line") is None


def test_resolve_paired_columns_together():
    pair = ["q_max_characteristic", "q_min_characteristic"]
    assert resolve_projection(LoadSpec(default_columns=include("q_max_characteristic")), "gen") == [
        "index",
        "net_id",
        *pair,
    ]
    assert resolve_projection(LoadSpec(default_columns=exclude("q_min_characteristic")), "gen") == dict.fromkeys(
        pair, 0
    )
    # a required column keeps its partner as well
    spec = LoadSpec(default_columns=exclude(*pair))
    assert resolve_projection(spec, "gen", required=["q_max_characteristic"]) is None


def test_with_columns_returns_a_new_spec():
    spec = LoadSpec(default_columns=include("name"))
    changed = spec.with_columns(edge=ALL)
    assert changed.columns_for("edge") == ALL
    assert spec.columns == {}


def test_with_skip_tables_adds_patterns_and_returns_a_new_spec():
    spec = LoadSpec(tables=frozenset({"line", "area"}), skip_tables=frozenset({"res_*"}))
    changed = spec.with_skip_tables("area", "planning*")
    assert changed.skip_tables == {"res_*", "area", "planning*"}
    assert not changed.loads_table("area")
    assert changed.loads_table("line")
    assert changed.tables == spec.tables
    assert spec.skip_tables == {"res_*"}


@pytest.mark.parametrize(
    ("selection", "expected"),
    [
        (include("name"), include("name", "bus")),
        (exclude("bus", "geo"), exclude("geo")),
        (exclude("bus"), ALL),
        (ALL, ALL),
    ],
)
def test_with_required(selection, expected):
    spec = LoadSpec(columns={"load": selection}, results=False)
    required = spec.with_required("load", "bus")
    assert required.columns_for("load") == expected
    assert required.results is False
    assert spec.columns_for("load") == selection


def test_with_required_starts_from_the_default_columns():
    spec = LoadSpec(default_columns=include("name"))
    required = spec.with_required("bus", "substation")
    assert required.columns_for("bus") == include("name", "substation")
    assert required.columns_for("line") == include("name")


def _loads(projection: list[str] | dict[str, int] | None, column: str) -> bool:
    """Return whether a projection of ``resolve_projection`` loads a column."""
    if projection is None:
        return True
    return column in projection if isinstance(projection, list) else column not in projection


def test_with_required_survives_merge():
    required = LoadSpec(default_columns=include("name")).with_required("bus", "substation")
    for other in (
        LoadSpec(default_columns=include("geo")),
        LoadSpec(default_columns=exclude("substation")),
        LoadSpec(columns={"bus": exclude("substation", "geo")}),
    ):
        assert _loads(resolve_projection(required.merge(other), "bus"), "substation")
        assert _loads(resolve_projection(other.merge(required), "bus"), "substation")


def test_spec_is_immutable():
    spec = LoadSpec()
    with pytest.raises(pydantic.ValidationError):
        spec.results = False
    with pytest.raises(pydantic.ValidationError):
        Columns().mode = "include"


def test_from_options():
    assert LoadSpec.from_options() == LoadSpec()
    spec = LoadSpec.from_options(include_results=False, only_tables=["line", "bus"])
    assert spec.tables == {"line", "bus"}
    assert spec.results is False
