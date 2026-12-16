import pandapipes as pps
import pandapipes.networks as nw_pps
import pandapower as pp
import pandapower.networks as nw_pp
import pandas as pd
import pytest
from pandapipes.toolbox import nets_equal

from pandahub import ALL, LoadSpec, PandaHubError, TopologySchema, exclude, include, merge_into_net, shares_index_with
from pandahub.lib.PandaHub import _merge_queries


def test_additional_res_tables(ph):
    ph.set_active_project("pytest")

    # reset project aka delete everything
    db = ph._get_project_database()
    for cname in db.list_collection_names():
        db.drop_collection(cname)

    net1 = pp.create_empty_network()
    net1["res_test"] = pd.DataFrame(data={"col1": [1, 2], "col2": [3, 4]})
    ph.write_network_to_db(net1, "test")
    net2 = ph.get_network_by_name("test")

    assert "res_test" in net2
    assert net1.res_test.shape == (2, 2)


def test_network_io(ph):
    ph.set_active_project("pytest")
    # reset project aka delete everything
    db = ph._get_project_database()
    for cname in db.list_collection_names():
        db.drop_collection(cname)

    net1 = nw_pp.mv_oberrhein()
    name1 = "oberrhein_network"
    # for some unknown reason the format of mv_oberrhein does not match the latest pandapower format
    # net1.gen.rename(columns={"qmax_mvar": "max_q_mvar", "qmin_mvar": "min_q_mvar"}, inplace=True)
    # del net1.shunt["scaling"]
    # del net1.impedance["r_pu"]
    # del net1.impedance["x_pu"]
    # del net1.dcline["cost_per_mw"]

    net2 = nw_pp.simple_four_bus_system()
    pp.create_bus(net2, vn_kv=20, index=10)  # check non-consecutive indices
    name2 = "simple_network"

    # we check storing two different networks consecutively to ensure the nets are properly separated
    for net, name in [(net1, name1), (net2, name2)]:
        if ph.network_with_name_exists(name):
            ph.delete_network_by_name(name)

        assert not ph.network_with_name_exists(name)

        ph.write_network_to_db(net, name)
        assert ph.network_with_name_exists(name)

        net_loaded = ph.get_network_by_name(name)

        pp.runpp(net)
        pp.runpp(net_loaded)

        # This will fail if the net contains 'None' values. Since they get casted to NaN which by definition
        # doesn't compare to itself
        # assert pp.nets_equal(net, net_loaded, check_dtype=False)

        net3 = ph.get_network_by_name(name, only_tables=["bus"])
        assert len(net3.bus) == len(net.bus)
        assert len(net3.line) == 0
        assert len(net3.load) == 0

    # delete first network
    ph.delete_network_by_name(name1)
    assert not ph.network_with_name_exists(name1)

    # check that second network is still in database
    assert ph.network_with_name_exists(name2)
    net2_loaded = ph.get_network_by_name(name2)
    pp.runpp(net2_loaded)
    assert pp.nets_equal(net2, net2_loaded, check_only_results=True)


def test_load_subnetwork(ph):
    ph.set_active_project("pytest")
    name = "oberrhein_network"

    if not ph.network_with_name_exists(name):
        net = nw_pp.mv_oberrhein()
        ph.write_network_to_db(net, name)

    subnet = ph.get_subnet_by_name(name, node_filter={"vn_kv": 110})
    expected_sizes = [("bus", 4), ("line", 0), ("trafo", 2), ("ext_grid", 2)]

    for element, size in expected_sizes:
        assert len(subnet[element]) == size
        assert len(subnet["res_" + element]) == size

    subnet = ph.get_subnet_by_name(name, node_filter={"vn_kv": 110}, include_results=False)
    for element, size in expected_sizes:
        assert len(subnet[element]) == size
        assert len(subnet["res_" + element]) == 0

    subnet = ph.get_subnet_by_name(name, node_filter={"vn_kv": 110}, add_edge_branches=False)
    expected_sizes = [("bus", 2), ("line", 0), ("trafo", 0), ("ext_grid", 2)]

    for element, size in expected_sizes:
        assert len(subnet[element]) == size
        assert len(subnet["res_" + element]) == size


def test_access_and_set_single_values(ph):
    ph.set_active_project("pytest")
    name = "oberrhein_network"

    net = nw_pp.mv_oberrhein()
    if not ph.network_with_name_exists(name):
        ph.write_network_to_db(net, name)

    element = "sgen"
    parameter = "p_mw"
    index = 4
    p_mw_new = 0.1

    value = ph.get_net_value_from_db(name, element, index, parameter)
    assert value == net[element][parameter].at[index]

    ph.set_net_value_in_db(name, element, index, parameter, p_mw_new)
    value = ph.get_net_value_from_db(name, element, index, parameter)
    assert value == p_mw_new

    ph.delete_element(name, element, index)
    with pytest.raises(PandaHubError):
        ph.get_net_value_from_db(name, element, index, parameter)
    net = ph.get_network_by_name(name)
    assert index not in net[element].index


def test_pandapipes(ph):
    ph.set_active_project("pytest")
    net = nw_pps.gas_versatility()
    ph.write_network_to_db(net, "versatility")
    net2 = ph.get_network_by_name("versatility", convert=False)
    pps.pipeflow(net)
    pps.pipeflow(net2)
    assert nets_equal(net, net2, check_only_results=True)


def test_get_set_single_value(ph):
    ph.set_active_project("pytest")
    net = nw_pp.mv_oberrhein()
    ph.write_network_to_db(net, "oberrhein")
    val = ph.get_net_value_from_db("oberrhein", "load", 0, "p_mw")
    assert val == net.load.at[0, "p_mw"]
    ph.set_net_value_in_db("oberrhein", "load", 0, "p_mw", 0.5)
    val = ph.get_net_value_from_db("oberrhein", "load", 0, "p_mw")
    assert val == 0.5


if __name__ == "__main__":
    from pandahub import PandaHub

    ph = PandaHub()
    ph.create_project("pytest")
    net = nw_pps.gas_versatility()
    ph.write_network_to_db(net, "versatility")
    net2 = ph.get_network_by_name("versatility")
    pps.pipeflow(net)
    pps.pipeflow(net2)
    # test_network_io(ph)
    # 0 / 0
    # project_name = "pytest"

    # if ph.project_exists(project_name):
    #     ph.set_active_project(project_name)
    #     ph.delete_project(i_know_this_action_is_final=True)

    # ph.create_project(project_name)
    # ph.set_active_project("pytest")
    # net = ph.get_net_from_db("oberrhein_network")
    # name = "oberrhein_network"

    # net = nw.mv_oberrhein()
    # if not ph.network_with_name_exists(name):
    #     ph.write_network_to_db(net, name)

    # element = "sgen"
    # parameter = "p_mw"
    # index = 4
    # p_mw_new = 0.1

    # value = ph.get_net_value_from_db(name, element, index, parameter)
    # assert value == net[element][parameter].at[index]

    # ph.set_net_value_in_db(name, element, index, parameter, p_mw_new)
    # value = ph.get_net_value_from_db(name, element, index, parameter)
    # assert value == p_mw_new

    # ph.delete_net_element(name, element, index)
    # with pytest.raises(PandaHubError):
    #     ph.get_net_value_from_db(name, element, index, parameter)
    # net = ph.get_net_from_db(name)
    # assert index not in net[element].index


def test_add_element_from_collection_columns(ph):
    ph.set_active_project("pytest")
    name = "projection_network"
    if not ph.network_with_name_exists(name):
        net = pp.create_empty_network()
        pp.create_buses(net, 2, vn_kv=0.4, name=["a", "b"])
        net.bus["big"] = [{"values": [1, 2]}, {"values": [3]}]
        ph.write_network_to_db(net, name)
    db = ph._get_project_database()
    net_id = ph._get_net_id_from_name(name, db)

    def load(**kwargs):
        net = pp.create_empty_network()
        ph._add_element_from_collection(net, db, "bus", net_id, **kwargs)
        return net.bus

    columns = ["name"]
    bus = load(columns=columns)
    assert sorted(bus.columns) == ["name"]
    assert bus.index.tolist() == [0, 1]
    # the caller's list stays unchanged
    assert columns == ["name"]

    bus = load(exclude_columns=["big", "index"])
    assert "big" not in bus.columns
    assert {"name", "vn_kv"} <= set(bus.columns)
    assert bus.index.tolist() == [0, 1]

    with pytest.raises(ValueError, match="can't be combined"):
        load(columns=["name"], exclude_columns=["big"])


def test_get_network_passes_dtypes_to_every_table(ph, monkeypatch):
    """get_network reads the metadata once and hands its dtypes to every table load."""
    ph.set_active_project("pytest")
    name = "dtypes_network"
    if not ph.network_with_name_exists(name):
        ph.write_network_to_db(nw_pp.simple_four_bus_system(), name)

    received = []
    original = ph._add_element_from_collection

    def spy(*args, **kwargs):
        received.append(kwargs.get("dtypes"))
        return original(*args, **kwargs)

    monkeypatch.setattr(ph, "_add_element_from_collection", spy)
    net = ph.get_network_by_name(name)

    assert len(net.bus) == 4
    assert received
    assert all(dtypes is not None and "bus" in dtypes for dtypes in received)


@pytest.mark.parametrize(
    ("table_name", "element", "expected"),
    [
        ("res_bus", "bus", True),
        ("res_bus_3ph", "bus", True),
        ("res_line_est", "line", True),
        ("res_trafo3w_sc", "trafo3w", True),
        ("pipe_geodata", "pipe", True),
        # other elements with their own index that only share the name prefix
        ("res_trafo3w", "trafo", False),
        ("res_trafo3w_sc", "trafo", False),
        ("bus_dc", "bus", False),
        ("res_bus_dc", "bus", False),
        ("line_dc", "line", False),
        # the collection name still carries the net_ prefix
        ("net_res_bus", "bus", False),
    ],
)
def test_shares_index_with(table_name, element, expected):
    """Only result and geodata tables of exactly this element share its index."""
    assert shares_index_with(table_name, element) is expected


@pytest.mark.parametrize(
    "kwargs",
    [
        {},
        {"columns": ["name"]},
        {"exclude_columns": ["big"]},
        {"filter": {"name": "b"}},
    ],
)
def test_load_table_matches_add_element_from_collection(ph, kwargs):
    """The old loader is a wrapper around load_table and returns the same table."""
    ph.set_active_project("pytest")
    name = "projection_network"
    if not ph.network_with_name_exists(name):
        net = pp.create_empty_network()
        pp.create_buses(net, 2, vn_kv=0.4, name=["a", "b"])
        net.bus["big"] = [{"values": [1, 2]}, {"values": [3]}]
        ph.write_network_to_db(net, name)
    db = ph._get_project_database()
    net_id = ph._get_net_id_from_name(name, db)

    net = pp.create_empty_network()
    ph._add_element_from_collection(net, db, "bus", net_id, **kwargs)

    projection = None
    if "columns" in kwargs:
        projection = kwargs["columns"]
    elif "exclude_columns" in kwargs:
        projection = dict.fromkeys(kwargs["exclude_columns"], 0)
    df = ph.load_table(net_id, "bus", filter=kwargs.get("filter"), projection=projection, geo_mode="string")

    pd.testing.assert_frame_equal(df, net.bus, check_dtype=False)
    assert ph.load_table(net_id, "bus", filter={"name": "missing"}) is None


def test_add_element_from_collection_reads_no_metadata_without_rows(ph):
    """Without dtypes, the metadata is only read once rows were found."""
    ph.set_active_project("pytest")
    db = ph._get_project_database()
    net = pp.create_empty_network()
    # no _networks document exists for this id
    ph._add_element_from_collection(net, db, "bus", 987654)
    assert net.bus.empty


def test_merge_queries_keeps_both_or_conditions_and_inputs():
    base = {"net_id": 1, "$or": [{"variant": None}]}
    extra = {"$or": [{"index": 1}, {"index": 2}], "name": "a"}
    merged = _merge_queries(base, extra)
    assert merged == {
        "net_id": 1,
        "name": "a",
        "$and": [{"$or": [{"variant": None}]}, {"$or": [{"index": 1}, {"index": 2}]}],
    }
    assert "$or" in base
    assert "$or" in extra
    assert _merge_queries(base, None) == base
    assert _merge_queries({"net_id": 1}, {"name": "a"}) == {"net_id": 1, "name": "a"}


def test_merge_into_net_keeps_existing_rows():
    net = pp.create_empty_network()
    merge_into_net(net, "bus", pd.DataFrame({"name": ["a", "b"]}, index=[0, 1]))
    merge_into_net(net, "bus", pd.DataFrame({"name": ["changed", "c"]}, index=[1, 2]))
    assert net.bus["name"].to_dict() == {0: "a", 1: "b", 2: "c"}


@pytest.fixture
def load_spec_net_id(ph):
    """Id of a small network stored with results."""
    ph.set_active_project("pytest")
    name = "load_spec_network"
    if not ph.network_with_name_exists(name):
        net = nw_pp.simple_four_bus_system()
        pp.runpp(net)
        ph.write_network_to_db(net, name)
    return ph._get_net_id_from_name(name, ph._get_project_database())


def test_get_network_default_spec_matches_options(ph, load_spec_net_id):
    """Without restrictions, a spec loads the same as the old options."""
    old = ph.get_network(load_spec_net_id)
    new = ph.get_network(load_spec_net_id, load_spec=LoadSpec())
    for table in ("bus", "line", "load", "res_bus"):
        assert len(old[table]) > 0
        pd.testing.assert_frame_equal(new[table], old[table])

    old = ph.get_network(load_spec_net_id, include_results=False, only_tables=["bus", "res_bus"])
    new = ph.get_network(load_spec_net_id, load_spec=LoadSpec(results=False, tables=frozenset({"bus", "res_bus"})))
    for table in ("bus", "line", "res_bus"):
        pd.testing.assert_frame_equal(new[table], old[table])
    assert len(new.bus) > 0
    assert new.line.empty
    assert new.res_bus.empty


def test_get_network_load_spec_tables(ph, load_spec_net_id):
    net = ph.get_network(load_spec_net_id, load_spec=LoadSpec(tables=frozenset({"bus", "line"})))
    assert len(net.bus) == 4
    assert len(net.line) > 0
    assert net.load.empty
    assert net.res_bus.empty

    net = ph.get_network(load_spec_net_id, load_spec=LoadSpec(skip_tables=frozenset({"res_*", "load"})))
    assert len(net.bus) == 4
    assert net.load.empty
    assert net.res_bus.empty


def test_get_network_load_spec_columns(ph, load_spec_net_id):
    spec = LoadSpec(default_columns=include("name"), columns={"line": ALL, "trafo": exclude("vn_hv_kv")})
    net = ph.get_network(load_spec_net_id, load_spec=spec, convert=False)
    assert list(net.bus.columns) == ["name"]
    assert len(net.bus) == 4
    full = ph.get_network(load_spec_net_id, convert=False)
    assert set(net.line.columns) == set(full.line.columns)
    assert "vn_hv_kv" not in net.trafo.columns
    assert "vn_lv_kv" in net.trafo.columns

    by_name = ph.get_network_by_name("load_spec_network", load_spec=spec, convert=False)
    assert list(by_name.bus.columns) == ["name"]


def test_get_network_works_with_overrides_using_old_signatures(ph, load_spec_net_id, monkeypatch):
    """Subclasses overriding the loaders without load_spec / exclude_columns keep working."""
    original_loader = ph._add_element_from_collection
    original_get = ph._get_net_from_db_by_id

    def old_loader(
        net,
        db,
        element_type,
        net_id,
        filter=None,  # noqa: A002
        include_results=True,
        only_tables=None,
        geo_mode="string",
        variant=None,
        dtypes=None,
        columns=None,
    ):
        original_loader(
            net,
            db,
            element_type,
            net_id,
            filter=filter,
            include_results=include_results,
            only_tables=only_tables,
            geo_mode=geo_mode,
            variant=variant,
            dtypes=dtypes,
            columns=columns,
        )

    def old_get(net_id, include_results=True, only_tables=None, convert=True, geo_mode="string", variant=None):
        return original_get(net_id, include_results, only_tables, convert=convert, geo_mode=geo_mode, variant=variant)

    monkeypatch.setattr(ph, "_add_element_from_collection", old_loader)
    monkeypatch.setattr(ph, "_get_net_from_db_by_id", old_get)
    net = ph.get_network(load_spec_net_id, include_results=False)
    assert len(net.bus) == 4
    assert net.res_bus.empty


def test_get_network_rejects_spec_with_old_options(ph, load_spec_net_id):
    with pytest.raises(ValueError, match="not both"):
        ph.get_network(load_spec_net_id, only_tables=["bus"], load_spec=LoadSpec())
    with pytest.raises(ValueError, match="not both"):
        ph.get_network(load_spec_net_id, include_results=False, load_spec=LoadSpec())


def test_get_network_by_name_forwards_options(ph, load_spec_net_id):
    spec = LoadSpec(tables=frozenset({"bus"}))
    by_name = ph.get_network_by_name("load_spec_network", load_spec=spec, geo_mode="dict")
    by_id = ph.get_network(load_spec_net_id, load_spec=spec, geo_mode="dict")
    pd.testing.assert_frame_equal(by_name.bus, by_id.bus)
    assert by_name.line.empty


def test_get_subnet_by_name_forwards_all_options(ph, load_spec_net_id):
    # return_edge_branch_nodes wasn't a parameter of get_subnet_by_name before
    subnet, outside = ph.get_subnet_by_name(
        "load_spec_network", node_filter={"index": 0}, return_edge_branch_nodes=True
    )
    expected, expected_outside = ph.get_subnet(
        load_spec_net_id, node_filter={"index": 0}, return_edge_branch_nodes=True
    )
    pd.testing.assert_frame_equal(subnet.bus, expected.bus)
    assert outside == expected_outside


def test_by_name_returns_none_for_unknown_name(ph, load_spec_net_id):  # noqa: ARG001
    assert ph.get_network_by_name("no_such_network") is None
    assert ph.get_subnet_by_name("no_such_network", node_filter={}) is None


def test_by_name_positional_options_are_deprecated(ph, load_spec_net_id):  # noqa: ARG001
    with pytest.warns(DeprecationWarning, match="positionally"):
        net = ph.get_network_by_name("load_spec_network", False, ["bus"])  # noqa: FBT003 - tests the old positional call
    assert len(net.bus) == 4
    assert net.line.empty
    assert net.res_bus.empty

    with pytest.warns(DeprecationWarning, match="positionally"):
        subnet = ph.get_subnet_by_name("load_spec_network", {"index": 0}, False)  # noqa: FBT003 - tests the old positional call
    assert 0 in subnet.bus.index
    assert subnet.res_bus.empty

    with pytest.raises(TypeError, match="at most 6 options"):
        ph.get_subnet_by_name("load_spec_network", *range(7))


def test_load_into_net_merges_rows(ph, load_spec_net_id):
    net = pp.create_empty_network()
    ph.load_into_net(net, "bus", load_spec_net_id, filter={"index": 0}, projection=["name"])
    ph.load_into_net(net, "bus", load_spec_net_id, filter={"index": {"$in": [0, 1]}}, projection=["name", "vn_kv"])
    assert list(net.bus.index) == [0, 1]
    assert pd.isna(net.bus.at[0, "vn_kv"])  # the row loaded first is kept
    assert net.bus.at[1, "vn_kv"] > 0
    ph.load_into_net(net, "line", load_spec_net_id, filter={"index": -1})
    assert net.line.empty


def test_add_element_from_collection_loads_through_load_into_net(ph, load_spec_net_id, monkeypatch):
    calls = []
    original = ph.load_into_net

    def recording(net, table, net_id, **kwargs):
        calls.append((table, kwargs["projection"]))
        original(net, table, net_id, **kwargs)

    monkeypatch.setattr(ph, "load_into_net", recording)
    net = pp.create_empty_network()
    db = ph._get_project_database()
    ph._add_element_from_collection(net, db, "bus", load_spec_net_id, columns=["name"])
    assert calls == [("bus", ["name"])]
    assert len(net.bus) == 4


@pytest.mark.filterwarnings("ignore:topology_tables:DeprecationWarning")
def test_topology_tables_power(ph, load_spec_net_id):
    tables = ph.topology_tables(load_spec_net_id)
    assert {"bus", "line", "trafo", "trafo3w", "switch", "load", "sgen", "ext_grid"} <= tables
    assert not tables & {"res_bus", "std_types", "area"}


@pytest.mark.filterwarnings("ignore:topology_tables:DeprecationWarning")
def test_topology_tables_pipes(ph):
    ph.set_active_project("pytest")
    name = "topology_pipes"
    if not ph.network_with_name_exists(name):
        ph.write_network_to_db(nw_pps.gas_versatility(), name, sector="gas")
    tables = ph.topology_tables(ph._get_net_id_from_name(name, ph._get_project_database()))
    assert {"junction", "pipe", "valve", "sink", "source", "ext_grid"} <= tables
    assert "bus" not in tables


def test_topology_tables_is_deprecated(ph, load_spec_net_id):
    with pytest.warns(DeprecationWarning, match=r"topology_schema\(sector\)"):
        assert ph.topology_tables(load_spec_net_id) == ph.topology_schema("power").tables


@pytest.mark.filterwarnings("ignore:topology_tables:DeprecationWarning")
def test_topology_tables_and_get_subnet_use_the_overridable_schema(ph, oberrhein_net_id, monkeypatch):
    schema = ph.topology_schema("power")
    without_sgen = TopologySchema(schema.node, schema.branches, tuple(e for e in schema.node_elements if e != "sgen"))
    monkeypatch.setattr(ph, "topology_schema", lambda sector: without_sgen)  # noqa: ARG005
    assert "sgen" not in ph.topology_tables(oberrhein_net_id)
    assert "load" in ph.topology_tables(oberrhein_net_id)
    # sgen is no node element any more: loaded as one of the other tables, unfiltered
    subnet = ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES)
    assert len(subnet.sgen) == len(ph.get_network(oberrhein_net_id).sgen)
    assert not subnet.sgen.bus.isin(subnet.bus.index).all()


@pytest.mark.filterwarnings("ignore:topology_tables:DeprecationWarning")
@pytest.mark.parametrize("load", ["get_network", "get_subnet", "topology_tables"])
def test_missing_network_raises_not_found(ph, load_spec_net_id, load):  # noqa: ARG001
    with pytest.raises(PandaHubError, match="Network 999999 not found") as error:
        getattr(ph, load)(999999)
    assert error.value.status_code == 404


@pytest.fixture
def oberrhein_net_id(ph):
    """Id of mv_oberrhein with results."""
    ph.set_active_project("pytest")
    name = "oberrhein_subnet_spec"
    if not ph.network_with_name_exists(name):
        net = nw_pp.mv_oberrhein()
        pp.runpp(net)
        ph.write_network_to_db(net, name)
    return ph._get_net_id_from_name(name, ph._get_project_database())


HV_NODES = {"vn_kv": 110}


def test_get_subnet_load_spec_tables(ph, oberrhein_net_id):
    """Nodes, branches and switches are always loaded; node elements follow the spec."""
    spec = LoadSpec(tables=frozenset({"sgen", "res_bus"}))
    subnet = ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES, load_spec=spec)
    full = ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES)

    for table in ("bus", "trafo", "switch", "sgen", "res_bus"):
        pd.testing.assert_frame_equal(subnet[table], full[table], obj=table)
    assert not full.ext_grid.empty
    assert subnet.ext_grid.empty
    assert subnet.res_trafo.empty


def test_get_subnet_load_spec_columns(ph, oberrhein_net_id):
    """The spec's columns apply to every table, the columns get_subnet reads are kept."""
    mv_nodes = {"vn_kv": 20}
    spec = LoadSpec(default_columns=include("name"), columns={"res_bus": ALL})
    subnet = ph.get_subnet(oberrhein_net_id, node_filter=mv_nodes, load_spec=spec)

    for table in ("bus", "line", "trafo", "switch", "load", "res_bus"):
        assert not subnet[table].empty, table
    assert set(subnet.bus.columns) == {"name"}
    assert set(subnet.line.columns) == {"name", "from_bus", "to_bus"}
    assert set(subnet.trafo.columns) == {"name", "hv_bus", "lv_bus"}
    assert set(subnet.switch.columns) == {"name", "bus", "element", "et"}
    assert set(subnet.load.columns) == {"name", "bus"}
    assert "vm_pu" in subnet.res_bus.columns
    assert len(subnet.bus) == len(ph.get_subnet(oberrhein_net_id, node_filter=mv_nodes).bus)


def test_get_subnet_applies_the_callers_needs(ph, oberrhein_net_id):
    """A needed table is loaded despite the base's tables, needed columns despite its selection."""
    mv_nodes = {"vn_kv": 20}
    spec = LoadSpec(tables=frozenset(), default_columns=include("name")).require(
        {"load": include("p_mw"), "line": include("length_km")}, tables={"load"}
    )
    subnet = ph.get_subnet(oberrhein_net_id, node_filter=mv_nodes, load_spec=spec)

    assert set(subnet.load.columns) == {"name", "bus", "p_mw"}
    assert set(subnet.line.columns) == {"name", "from_bus", "to_bus", "length_km"}
    # not needed, not in the base's tables
    assert subnet.sgen.empty
    assert not ph.get_subnet(oberrhein_net_id, node_filter=mv_nodes).sgen.empty


def test_get_subnet_additional_edge_filters_is_deprecated(ph, oberrhein_net_id):
    with pytest.warns(DeprecationWarning, match="additional_edge_filters"):
        ph.get_subnet(
            oberrhein_net_id,
            node_filter=HV_NODES,
            additional_edge_filters={"impedance": (("from_bus", "to_bus"), True, None, None)},
        )


def test_get_subnet_rejects_spec_with_old_options(ph, oberrhein_net_id):
    with pytest.raises(ValueError, match="not both"):
        ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES, include_results=False, load_spec=LoadSpec())
    with pytest.raises(ValueError, match="not both"):
        ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES, ignore_elements=["area"], load_spec=LoadSpec())


def test_get_subnet_ignore_elements_keeps_node_elements(ph, oberrhein_net_id):
    """As before, ignore_elements doesn't apply to node elements."""
    subnet = ph.get_subnet(oberrhein_net_id, node_filter=HV_NODES, ignore_elements=["ext_grid", "std_types"])
    assert not subnet.ext_grid.empty


def test_get_network_loads_the_node_columns(ph, oberrhein_net_id):
    """get_network loads the node columns and the switch type like get_subnet, also with an include spec."""
    spec = LoadSpec(tables=frozenset({"bus", "line", "switch", "load"}), default_columns=include("name"))
    net = ph.get_network(oberrhein_net_id, load_spec=spec)
    subnet = ph.get_subnet(oberrhein_net_id, node_filter={}, load_spec=spec)
    assert {"from_bus", "to_bus", "name"} <= set(net.line.columns)
    assert {"bus", "element", "et", "name"} <= set(net.switch.columns)
    assert {"bus", "name"} <= set(net.load.columns)
    for table in ("bus", "line", "switch", "load"):
        assert set(net[table].columns) == set(subnet[table].columns), table

