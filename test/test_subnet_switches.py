"""Switching elements in subnets: power switches and pandapipes valves.

Valves are switch-like (``junction``, ``element``, ``et``): for ``et == "ju"`` the
``element`` is a junction, for ``et == "pi"`` it is a pipe. A subnet must follow
node-to-node valves to their other junction and load pipe valves with their pipe,
never treat a pipe index as a junction index.
"""

import pandapipes as pps
import pytest

from pandahub import PandaHub

SUBNET_NODES = {"index": {"$in": [0, 1]}}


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
