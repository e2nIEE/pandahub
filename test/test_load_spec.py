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
    ("base", "need", "expected"),
    [
        (ALL, include("x"), ALL),
        (include("x"), include("y"), include("x", "y")),
        (include("x"), ALL, ALL),
        (exclude("x", "y"), include("x"), exclude("y")),
        (exclude("x"), include("x"), ALL),
    ],
)
def test_needs_add_to_the_base_selection(base, need, expected):
    spec = LoadSpec(default_columns=base).require({"line": need})
    assert spec.columns_for("line") == expected
    # other tables keep the base
    assert spec.columns_for("bus") == base


def test_needs_are_united():
    spec = (
        LoadSpec(default_columns=include())
        .require({"bus": include("a"), "line": include("x")}, tables={"bus"})
        .require({"bus": include("b"), "line": ALL}, tables={"line"})
    )
    assert spec.columns_for("bus") == include("a", "b")
    assert spec.columns_for("line") == ALL
    assert spec.needed_tables == {"bus", "line"}


def test_column_needs_dont_load_tables():
    spec = LoadSpec(tables=frozenset({"bus"})).require({"load": include("bus")})
    assert not spec.loads_table("load")


def test_needed_tables_beat_every_table_rule():
    spec = LoadSpec(
        tables=frozenset({"bus"}),
        skip_tables=frozenset({"connection_*", "res_*"}),
        results=False,
    ).require(tables={"connection_request", "res_bus", "load"})
    assert all(spec.loads_table(t) for t in ("bus", "connection_request", "res_bus", "load"))
    assert not spec.loads_table("line")
    assert not spec.loads_table("res_line")


def test_needs_cant_exclude():
    with pytest.raises(ValueError, match="can't exclude"):
        LoadSpec().require({"bus": exclude("geo")})
    with pytest.raises(pydantic.ValidationError, match="can't exclude"):
        LoadSpec(needs={"bus": exclude("geo")})


def test_require_returns_a_new_spec():
    spec = LoadSpec(results=False)
    required = spec.require({"bus": include("name")}, tables={"bus"})
    assert required.results is False
    assert spec.needs == {}
    assert spec.needed_tables == frozenset()


def test_without_tables_splits_off_tables_but_keeps_their_columns():
    spec = LoadSpec(default_columns=include("name")).require({"area": include("type")}, tables={"area"})
    split = spec.without_tables("area")
    assert not split.loads_table("area")
    assert spec.loads_table("area")
    assert split.columns_for("area") == spec.columns_for("area") == include("name", "type")


def test_resolve_include_adds_index_columns():
    spec = LoadSpec(default_columns=include("name")).require({"line": include("from_bus", "to_bus")})
    assert resolve_projection(spec, "line") == [
        "from_bus",
        "index",
        "name",
        "net_id",
        "to_bus",
    ]


def test_resolve_exclude_never_drops_index_or_needed_columns():
    spec = LoadSpec(default_columns=exclude("geo", "index", "net_id", "from_bus")).require(
        {"line": include("from_bus")}
    )
    assert resolve_projection(spec, "line") == {"geo": 0}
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
    # a needed column keeps its partner as well
    spec = LoadSpec(default_columns=exclude(*pair)).require({"gen": include("q_max_characteristic")})
    assert resolve_projection(spec, "gen") is None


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
