import pandapipes as pps
import pandapipes.networks as nw_pps
import pytest
from pandapipes.component_models import ExtGrid, Junction, Pipe, PressureControlComponent, Sink, Valve
from pandapipes.component_models.abstract_models import BranchComponent

from pandahub import (
    POWER_TOPOLOGY,
    VALVE_SWITCH,
    SwitchSchema,
    TopologySchema,
    pipe_topology,
    public_pipe_components,
    set_component_list,
)
from pandahub.lib.topology import merge_components, stored_components_in_use
from test.custom_components import CustomPressControl, CustomSink, CustomTwoLoopBranch

# --- pure functions ---------------------------------------------------------


def test_power_topology():
    assert POWER_TOPOLOGY.node == "bus"
    assert list(POWER_TOPOLOGY.branches) == ["line", "trafo", "trafo3w", "switch"]
    assert POWER_TOPOLOGY.node_columns("trafo3w") == ("hv_bus", "lv_bus", "mv_bus")
    assert POWER_TOPOLOGY.node_columns("load") == ("bus",)
    assert POWER_TOPOLOGY.node_columns("bus") == ()
    assert POWER_TOPOLOGY.tables >= {"bus", "line", "switch", "load", "sgen", "ext_grid", "storage"}
    assert "impedance" not in POWER_TOPOLOGY.tables


def test_schema_is_immutable():
    with pytest.raises(TypeError):
        POWER_TOPOLOGY.branches["impedance"] = ("from_bus", "to_bus")


def test_power_switch_schema():
    switch = POWER_TOPOLOGY.switch
    assert switch.table == "switch"
    assert switch.table in POWER_TOPOLOGY.branches
    assert (switch.node_column, switch.node_type, switch.conducting_column) == ("bus", "b", "closed")
    assert dict(switch.branch_types) == {"l": "line", "t": "trafo", "t3": "trafo3w"}
    assert set(switch.branch_types.values()) <= set(POWER_TOPOLOGY.branches)
    with pytest.raises(TypeError):
        switch.branch_types["i"] = "impedance"


def test_valve_switch_schema():
    schema = pipe_topology(public_pipe_components())
    assert schema.switch == VALVE_SWITCH
    assert (VALVE_SWITCH.table, VALVE_SWITCH.node_column, VALVE_SWITCH.node_type) == ("valve", "junction", "ju")
    assert dict(VALVE_SWITCH.branch_types) == {"pi": "pipe"}
    # True conducts, as for power switches
    assert VALVE_SWITCH.conducting_column == "opened"


def test_switch_follows_the_valve_component():
    assert pipe_topology([Junction, Pipe, Sink]).switch is None
    assert pipe_topology([Junction, Pipe, Sink]).with_components([Valve]).switch == VALVE_SWITCH
    # kept when other components are added
    assert pipe_topology(public_pipe_components()).with_components([CustomSink]).switch == VALVE_SWITCH
    # a switch already set wins
    other = SwitchSchema("valve", "junction", "j2j", {"pi": "pipe"}, "opened")
    assert TopologySchema("junction", {}, switch=other).with_components([Valve]).switch == other


def test_public_pipe_components_are_those_of_an_empty_network():
    assert list(public_pipe_components()) == pps.create_empty_network().component_list


def test_pipe_topology_of_the_public_components():
    schema = pipe_topology(public_pipe_components())
    assert schema.node == "junction"
    assert schema.branches["pipe"] == ("from_junction", "to_junction")
    assert schema.branches["valve"] == ("junction", "element")
    assert set(schema.node_elements) == {"sink", "source", "ext_grid", "mass_storage"}
    assert "junction" not in schema.branches
    assert "junction" in schema.tables
    # every branch component and no other one is a branch, in the components' order
    branch_tables = [c.table_name() for c in public_pipe_components() if issubclass(c, pps.BranchComponent)]
    assert list(schema.branches) == branch_tables


def test_with_components_replaces_and_adds_tables():
    schema = pipe_topology([Junction, Pipe, Sink]).with_components([CustomSink, Valve])
    assert set(schema.node_elements) == {"sink", "custom_sink"}
    assert list(schema.branches) == ["pipe", "valve"]
    moved = TopologySchema("junction", {"x": ("a", "b")}, ("y",)).with_components([])
    assert moved == TopologySchema("junction", {"x": ("a", "b")}, ("y",))


@pytest.mark.skipif(
    not hasattr(BranchComponent, "from_to_node_col_tuples"), reason="pandapipes < 0.19 has no multi-pair branches"
)
def test_with_components_takes_all_node_columns_of_a_multi_pair_branch():
    # from_to_node_cols raises for a branch with several (from, to) pairs
    with pytest.raises(ValueError, match="more than two junctions"):
        CustomTwoLoopBranch.from_to_node_cols()
    schema = pipe_topology([Junction, Pipe, CustomTwoLoopBranch])
    assert schema.branches["custom_two_loop_branch"] == (
        "from_junction_a",
        "to_junction_a",
        "from_junction_b",
        "to_junction_b",
    )
    # single-pair branches are unchanged
    assert schema.branches["pipe"] == ("from_junction", "to_junction")


def test_merge_components_by_table():
    merged = merge_components([Junction, PressureControlComponent, Sink], [CustomPressControl, CustomSink])
    assert merged == [Junction, CustomPressControl, Sink, CustomSink]


def test_stored_components_in_use():
    # same class or a subclass provided for the table: the provided one wins
    assert stored_components_in_use([Junction, CustomPressControl], [Junction, PressureControlComponent]) == []
    # stored subclass of the provided class, or a table not provided: the stored one is in use
    assert stored_components_in_use([PressureControlComponent], [CustomPressControl, CustomSink]) == [
        CustomPressControl,
        CustomSink,
    ]


def test_set_component_list_only_lists_present_tables():
    net = pps.create_empty_network()
    set_component_list(net, [Junction, Pipe, CustomSink, ExtGrid])
    assert net.component_list == [Junction, Pipe, ExtGrid]
    set_component_list(net, [Junction, CustomSink], create_tables=[CustomSink])
    assert net.component_list == [Junction, CustomSink]
    assert net.custom_sink.empty


# --- PandaHub -------------------------------------------------------------------


def test_topology_schema(ph):
    assert ph.topology_schema("power") is POWER_TOPOLOGY
    assert ph.topology_schema("gas") == pipe_topology(public_pipe_components())


def _write(ph, name, net, sector="gas"):
    ph.set_active_project("pytest")
    if not ph.network_with_name_exists(name):
        ph.write_network_to_db(net, name, sector=sector)
    return ph._get_net_id_from_name(name, ph._get_project_database())


@pytest.fixture
def gas_net_id(ph):
    return _write(ph, "topology_gas", nw_pps.gas_versatility())


@pytest.fixture
def custom_table_net_id(ph):
    """Gas network with a custom_sink table, stored component_list without CustomSink."""
    net = nw_pps.gas_versatility()
    net["custom_sink"] = net.sink.copy()
    return _write(ph, "topology_custom_table", net)


@pytest.fixture
def stored_custom_net_id(ph):
    """Gas network whose stored component_list contains CustomSink."""
    net = nw_pps.gas_versatility()
    pps.add_new_component(net, CustomSink)
    net["custom_sink"] = net.sink.copy()
    return _write(ph, "topology_stored_custom", net)


def _some_junctions(ph, net_id):
    junctions = ph.get_network(net_id).junction.index
    return {"index": {"$in": [int(j) for j in junctions[: len(junctions) // 3]]}}


def test_component_list_unchanged_for_public_components(ph, gas_net_id):
    written = nw_pps.gas_versatility().component_list
    assert ph.get_network(gas_net_id).component_list == written
    assert ph.get_subnet(gas_net_id, node_filter={}).component_list == written


def test_pipe_components_override(ph, custom_table_net_id, monkeypatch):
    components = merge_components(public_pipe_components(), [CustomPressControl, CustomSink])
    monkeypatch.setattr(ph, "pipe_components", lambda sector: components)  # noqa: ARG005

    assert "custom_sink" in ph.topology_schema("gas").node_elements
    node_filter = _some_junctions(ph, custom_table_net_id)
    subnet = ph.get_subnet(custom_table_net_id, node_filter=node_filter)
    full = ph.get_network(custom_table_net_id)
    # a node element now: only the rows at the subnet's junctions
    assert 0 < len(subnet.custom_sink) < len(full.custom_sink)
    assert subnet.custom_sink.junction.isin(subnet.junction.index).all()
    for net in (subnet, full):
        # the override's subclass replaces the stored public class
        assert CustomPressControl in net.component_list
        assert PressureControlComponent not in net.component_list
        assert CustomSink in net.component_list


def test_components_without_rows_get_their_empty_table(ph, gas_net_id, monkeypatch):
    """A component of the sector without rows gets its empty table and is listed."""
    components = merge_components(public_pipe_components(), [CustomSink])
    monkeypatch.setattr(ph, "pipe_components", lambda sector: components)  # noqa: ARG005

    subnet = ph.get_subnet(gas_net_id, node_filter=_some_junctions(ph, gas_net_id))
    full = ph.get_network(gas_net_id)
    for net in (subnet, full):
        assert net.custom_sink.empty
        assert list(net.custom_sink.columns) == list(pps.create_empty_network().sink.columns)
        assert CustomSink in net.component_list
        assert set(net.component_list) == set(components)

    # a network loaded with the empty table can be written again
    ph.write_network_to_db(full, "gas_net_with_empty_custom_table", sector="gas", overwrite=True)
    reloaded = ph.get_network(ph._get_net_id_from_name("gas_net_with_empty_custom_table", ph._get_project_database()))
    assert reloaded.custom_sink.empty


def test_without_override_a_custom_table_is_no_topology(ph, custom_table_net_id):
    subnet = ph.get_subnet(custom_table_net_id, node_filter=_some_junctions(ph, custom_table_net_id))
    full = ph.get_network(custom_table_net_id)
    # loaded as one of the other tables: all rows, no component
    assert len(subnet.custom_sink) == len(full.custom_sink)
    assert CustomSink not in subnet.component_list


def test_stored_component_still_works_with_a_warning(ph, stored_custom_net_id, monkeypatch):
    monkeypatch.setattr("pandahub.lib.PandaHub._warned_components", set())
    with pytest.warns(DeprecationWarning, match="CustomSink"):
        full = ph.get_network(stored_custom_net_id)
    assert CustomSink in full.component_list

    subnet = ph.get_subnet(stored_custom_net_id, node_filter=_some_junctions(ph, stored_custom_net_id))
    assert CustomSink in subnet.component_list
    assert 0 < len(subnet.custom_sink) < len(full.custom_sink)

    with pytest.warns(DeprecationWarning, match="topology_tables"):
        assert "custom_sink" in ph.topology_tables(stored_custom_net_id)


def test_no_warning_once_the_override_provides_the_component(ph, stored_custom_net_id, monkeypatch, recwarn):
    monkeypatch.setattr("pandahub.lib.PandaHub._warned_components", set())
    components = merge_components(public_pipe_components(), [CustomSink])
    monkeypatch.setattr(ph, "pipe_components", lambda sector: components)  # noqa: ARG005
    assert CustomSink in ph.get_network(stored_custom_net_id).component_list
    assert not [w for w in recwarn if "CustomSink" in str(w.message)]
