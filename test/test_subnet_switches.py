"""Switching elements in subnets: power switches and pandapipes valves.

Valves are switch-like (``junction``, ``element``, ``et``): for ``et == "ju"`` the
``element`` is a junction, for ``et == "pi"`` it is a pipe. A subnet must follow
node-to-node valves to their other junction and load pipe valves with their pipe,
never treat a pipe index as a junction index.
"""

import pandapipes as pps
import pandapower as pp
import pandapower.networks as nw_pp
import pandas as pd
import pytest

from pandahub import POWER_TOPOLOGY, PandaHub
from pandahub.lib.PandaHub import (
    branch_switch_filter,
    filter_switch_for_element,
    get_nodes_from_switch,
    get_nodes_from_switches,
    node_switch_filter,
    switch_filter,
)

SUBNET_NODES = {"index": {"$in": [0, 1]}}
ALL_NODES = {"index": {"$exists": True}}


@pytest.fixture
def valve_net_id(ph: PandaHub) -> int:
    """Id of a gas net with valves inside, at the border of and outside the subnet.

    The subnet is junctions 0 and 1 with pipe 0 between them.

    - Valve 0 (``pi``) sits at junction 2 on pipe 1 (junctions 2 and 3), outside of
      the subnet; its ``element`` 1 equals junction 1 of the subnet.
    - Valve 1 (``pi``) sits at junction 1 on pipe 0, inside the subnet.
    - Valve 2 (``ju``) connects junction 1 to junction 4, outside of the subnet.
    """
    ph.set_active_project("pytest")
    name = "subnet_valve_net"
    if not ph.network_with_name_exists(name):
        net = pps.create_empty_network(fluid="lgas")
        for index in range(5):
            pps.create_junction(net, pn_bar=1.0, tfluid_k=283.15, index=index)
        pps.create_pipe_from_parameters(net, 0, 1, length_km=0.1, diameter_m=0.1, index=0)
        pps.create_pipe_from_parameters(net, 2, 3, length_km=0.1, diameter_m=0.1, index=1)
        pps.create_valve(net, junction=2, element=1, et="pi", inner_diameter_mm=100, index=0)
        pps.create_valve(net, junction=1, element=0, et="pi", inner_diameter_mm=100, index=1)
        pps.create_valve(net, junction=1, element=4, et="ju", inner_diameter_mm=100, index=2)
        ph.write_network_to_db(net, name, sector="gas")
    return ph._get_net_id_from_name(name, ph._get_project_database())


def test_pipe_valve_element_is_no_junction(ph: PandaHub, valve_net_id: int) -> None:
    """A pipe valve outside the subnet stays out, and its pipe index loads no junction."""
    subnet = ph.get_subnet(valve_net_id, node_filter=SUBNET_NODES)

    assert 0 not in subnet.valve.index
    assert 2 not in subnet.junction.index
    assert sorted(subnet.pipe.index) == [0]


def test_valves_of_the_subnet(ph: PandaHub, valve_net_id: int) -> None:
    """Pipe valves come with their pipe, node-to-node valves bring their other junction."""
    subnet = ph.get_subnet(valve_net_id, node_filter=SUBNET_NODES)

    assert sorted(subnet.valve.index) == [1, 2]
    assert sorted(subnet.junction.index) == [0, 1, 4]


@pytest.fixture
def oberrhein_with_results_id(ph: PandaHub) -> int:
    """Id of mv_oberrhein with results."""
    ph.set_active_project("pytest")
    name = "subnet_switches_oberrhein"
    if not ph.network_with_name_exists(name):
        net = nw_pp.mv_oberrhein()
        pp.runpp(net)
        ph.write_network_to_db(net, name)
    return ph._get_net_id_from_name(name, ph._get_project_database())


def _assert_same_tables(full: dict, filtered: dict) -> None:
    """Assert that two networks have the same tables with the same rows."""
    tables = {key for key, value in filtered.items() if isinstance(value, pd.DataFrame)}
    assert tables == {key for key, value in full.items() if isinstance(value, pd.DataFrame)}
    for table in sorted(tables):
        pd.testing.assert_frame_equal(full[table].sort_index(), filtered[table].sort_index(), obj=table)


@pytest.mark.parametrize("add_edge_branches", [False, True])
@pytest.mark.parametrize("net_fixture", ["oberrhein_with_results_id", "valve_net_id"])
def test_full_net_matches_node_filtered_load(
    ph: PandaHub, request: pytest.FixtureRequest, net_fixture: str, *, add_edge_branches: bool
) -> None:
    """Full-net mode returns what the node-filtered path returns for all nodes."""
    net_id = request.getfixturevalue(net_fixture)
    kwargs = {"add_edge_branches": add_edge_branches, "geo_mode": "dict"}

    full = ph.get_subnet(net_id, node_filter={}, **kwargs)
    filtered = ph.get_subnet(net_id, node_filter=ALL_NODES, **kwargs)

    _assert_same_tables(full, filtered)


def _delete_branch(ph: PandaHub, net_id: int, table: str, index: int) -> None:
    """Delete a branch from the database, leaving the switches at its ends."""
    collection = ph._get_project_database()[f"net_{table}"]
    assert collection.delete_one({"net_id": net_id, "index": index}).deleted_count == 1


@pytest.fixture
def dangling_switch_net_id(ph: PandaHub) -> int:
    """Id of mv_oberrhein without line 0, whose switches (an open and a closed one) are kept."""
    ph.set_active_project("pytest")
    name = "subnet_dangling_switches"
    net = nw_pp.mv_oberrhein()
    line = int(net.line.index[0])
    for closed in (True, False):
        pp.create_switch(net, bus=net.line.at[line, "from_bus"], element=line, et="l", closed=closed)
    if not ph.network_with_name_exists(name):
        ph.write_network_to_db(net, name)
        _delete_branch(ph, ph._get_net_id_from_name(name, ph._get_project_database()), "line", line)
    return ph._get_net_id_from_name(name, ph._get_project_database())


@pytest.fixture
def dangling_valve_net_id(ph: PandaHub) -> int:
    """Id of the valve net without pipe 1, at which a closed and an open valve are kept."""
    ph.set_active_project("pytest")
    name = "subnet_dangling_valves"
    if not ph.network_with_name_exists(name):
        net = pps.create_empty_network(fluid="lgas")
        for index in range(4):
            pps.create_junction(net, pn_bar=1.0, tfluid_k=283.15, index=index)
        pps.create_pipe_from_parameters(net, 0, 1, length_km=0.1, diameter_m=0.1, index=0)
        pps.create_pipe_from_parameters(net, 2, 3, length_km=0.1, diameter_m=0.1, index=1)
        pps.create_valve(net, junction=2, element=1, et="pi", inner_diameter_mm=100, opened=False, index=0)
        pps.create_valve(net, junction=3, element=1, et="pi", inner_diameter_mm=100, opened=True, index=1)
        pps.create_valve(net, junction=1, element=0, et="pi", inner_diameter_mm=100, index=2)
        ph.write_network_to_db(net, name, sector="gas")
        _delete_branch(ph, ph._get_net_id_from_name(name, ph._get_project_database()), "pipe", 1)
    return ph._get_net_id_from_name(name, ph._get_project_database())


def test_full_net_drops_power_switches_without_line(ph: PandaHub, dangling_switch_net_id: int) -> None:
    """Open and closed switches of a missing line are dropped, as in the node-filtered path."""
    full = ph.get_subnet(dangling_switch_net_id, node_filter={})
    filtered = ph.get_subnet(dangling_switch_net_id, node_filter=ALL_NODES)

    line_switches = full.switch[full.switch.et == "l"]
    assert line_switches.element.isin(full.line.index).all()
    _assert_same_tables(full, filtered)


def test_full_net_drops_valves_without_pipe(ph: PandaHub, dangling_valve_net_id: int) -> None:
    """Closed and open valves of a missing pipe are dropped, the others stay."""
    full = ph.get_subnet(dangling_valve_net_id, node_filter={})
    filtered = ph.get_subnet(dangling_valve_net_id, node_filter=ALL_NODES)

    assert sorted(full.valve.index) == [2]
    _assert_same_tables(full, filtered)


def test_power_switch_functions_are_deprecated() -> None:
    """The power-only switch functions warn and return the same as the generic ones."""
    switch = POWER_TOPOLOGY.switch
    net = nw_pp.mv_oberrhein()
    with pytest.warns(DeprecationWarning, match="switch_filter"):
        assert switch_filter({"bus": 1}) == node_switch_filter(switch, {"bus": 1})
    with pytest.warns(DeprecationWarning, match="filter_switch_for_element"):
        assert filter_switch_for_element(net) == branch_switch_filter(switch, net)
    with pytest.warns(DeprecationWarning, match="get_nodes_from_switch"):
        old = get_nodes_from_switch(net, "switch", ())
    new = get_nodes_from_switches(switch, net, "switch", ())
    assert [list(nodes) for nodes in old] == [list(nodes) for nodes in new]
