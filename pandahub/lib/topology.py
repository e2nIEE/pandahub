"""Topology of a network: the tables a subnet is built from, per sector.

``TopologySchema`` describes which table holds the nodes, which tables are branches
(with the columns that hold their nodes) and which are node elements. It only
depends on the sector, so it is the same for a full network and any subnet.

Power has a fixed schema. Pipe networks derive theirs from the pandapipes component
classes (``pipe_topology``): branch components become branches, node element
components become node elements.

``SwitchSchema`` describes the switching elements of a sector (power switches,
pandapipes valves): they sit at a node and connect it either to another node or to
the end of a branch, depending on their type column.
"""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from functools import cache
from itertools import chain
from types import MappingProxyType
from typing import TYPE_CHECKING

import pandapipes as pps
from pandapipes.component_models import Valve
from pandapipes.component_models.abstract_models import BranchComponent, Component, NodeElementComponent

if TYPE_CHECKING:
    from pandahub.lib.PandaHub import PandaNet

ComponentClass = type[Component]


@dataclass(frozen=True)
class SwitchSchema:
    """Switching elements of a sector: power switches, pandapipes valves.

    A switch sits at the node in ``node_column``. Its ``element`` is another node if
    its type (``type_column``) is ``node_type``, otherwise the index of a branch, whose
    table follows from the type (``branch_types``).

    Attributes
    ----------
    table : str
        Table of the switches, e.g. ``"switch"``.
    node_column : str
        Column of the node the switch sits at, e.g. ``"bus"``.
    node_type : str
        Type of switches between two nodes, e.g. ``"b"``.
    branch_types : Mapping[str, str]
        Types of switches at a branch end and the branch table they refer to, e.g.
        ``{"l": "line"}``.
    conducting_column : str
        Column that is True if the switch conducts, e.g. ``"closed"``.
    element_column : str
        Column of the other node or the branch, ``"element"`` by default.
    type_column : str
        Column of the type, ``"et"`` by default.
    """

    table: str
    node_column: str
    node_type: str
    branch_types: Mapping[str, str]
    conducting_column: str
    element_column: str = "element"
    type_column: str = "et"

    def __post_init__(self) -> None:
        """Freeze ``branch_types`` so a schema can be shared, e.g. as a constant."""
        object.__setattr__(self, "branch_types", MappingProxyType(dict(self.branch_types)))


@dataclass(frozen=True)
class TopologySchema:
    """Node, branch and node element tables of a sector.

    Attributes
    ----------
    node : str
        Table of the nodes, e.g. ``"bus"``.
    branches : Mapping[str, tuple[str, ...]]
        Branch tables (incl. switches), in load order, with the columns holding
        their nodes, e.g. ``{"line": ("from_bus", "to_bus")}``.
    node_elements : tuple[str, ...]
        Tables of elements connected to one node by the ``node`` column.
    switch : SwitchSchema | None
        The switching elements, also listed in ``branches``; None if the sector has
        none.
    """

    node: str
    branches: Mapping[str, tuple[str, ...]]
    node_elements: tuple[str, ...] = ()
    switch: SwitchSchema | None = None

    def __post_init__(self) -> None:
        """Freeze ``branches`` so a schema can be shared, e.g. as a constant."""
        object.__setattr__(self, "branches", MappingProxyType(dict(self.branches)))
        object.__setattr__(self, "node_elements", tuple(self.node_elements))

    @property
    def tables(self) -> frozenset[str]:
        """frozenset[str]: Node, branch and node element tables."""
        return frozenset({self.node, *self.branches, *self.node_elements})

    def node_columns(self, table: str) -> tuple[str, ...]:
        """Return the columns of a table that hold node indices.

        Parameters
        ----------
        table : str
            Table name.

        Returns
        -------
        tuple[str, ...]
            The branch's node columns, ``(node,)`` for a node element, otherwise empty.
        """
        if table in self.branches:
            return self.branches[table]
        return (self.node,) if table in self.node_elements else ()

    def with_components(self, components: Iterable[ComponentClass]) -> "TopologySchema":
        """Return a copy in which pandapipes components define their tables.

        A component replaces the entry of its table (or adds one): a branch component
        becomes a branch with its node columns (``branch_node_columns``), a node element
        component a node element. Other components leave the schema unchanged. A
        pandapipes ``Valve`` (or a subclass) also becomes the ``switch``
        (``VALVE_SWITCH``), as long as no other switch is set.

        Parameters
        ----------
        components : Iterable[type[Component]]
            Component classes.

        Returns
        -------
        TopologySchema
            New schema; this one is unchanged.
        """
        branches = dict(self.branches)
        node_elements = list(self.node_elements)
        switch = self.switch
        for component in components:
            table = component.table_name()
            if issubclass(component, Valve) and switch is None:
                switch = VALVE_SWITCH
            if issubclass(component, BranchComponent):
                branches[table] = branch_node_columns(component)
                if table in node_elements:
                    node_elements.remove(table)
            elif issubclass(component, NodeElementComponent):
                branches.pop(table, None)
                if table not in node_elements:
                    node_elements.append(table)
        return TopologySchema(self.node, branches, tuple(node_elements), switch)


def branch_node_columns(component: type[BranchComponent]) -> tuple[str, ...]:
    """Return the node columns of a branch component.

    pandapipes >= 0.19 lists the (from, to) columns of each edge of a component in
    ``from_to_node_col_tuples``, also for components connecting more than two
    junctions (e.g. a heat transformer between a primary and a secondary loop), for
    which ``from_to_node_cols`` raises. Older versions only have ``from_to_node_cols``.

    Parameters
    ----------
    component : type[BranchComponent]
        Branch component class.

    Returns
    -------
    tuple[str, ...]
        The node columns of all edges, each once, in the order of the edges.
    """
    if hasattr(component, "from_to_node_col_tuples"):
        return tuple(dict.fromkeys(chain.from_iterable(component.from_to_node_col_tuples())))
    return tuple(component.from_to_node_cols())


VALVE_SWITCH = SwitchSchema(
    table="valve",
    node_column="junction",
    node_type="ju",
    branch_types={"pi": "pipe"},
    conducting_column="opened",
)
"""Switch schema of pandapipes valves."""

POWER_TOPOLOGY = TopologySchema(
    node="bus",
    branches={
        "line": ("from_bus", "to_bus"),
        "trafo": ("hv_bus", "lv_bus"),
        "trafo3w": ("hv_bus", "lv_bus", "mv_bus"),
        "switch": ("bus", "element"),
    },
    node_elements=(
        "load",
        "asymmetric_load",
        "sgen",
        "asymmetric_sgen",
        "gen",
        "ext_grid",
        "shunt",
        "xward",
        "ward",
        "motor",
        "storage",
    ),
    switch=SwitchSchema(
        table="switch",
        node_column="bus",
        node_type="b",
        branch_types={"l": "line", "t": "trafo", "t3": "trafo3w"},
        conducting_column="closed",
    ),
)
"""Topology of power networks."""


def pipe_topology(components: Iterable[ComponentClass]) -> TopologySchema:
    """Return the topology of a pipe network made of the given components.

    Parameters
    ----------
    components : Iterable[type[Component]]
        pandapipes component classes of the network.

    Returns
    -------
    TopologySchema
        Junctions as nodes, the branch and node element components as branches and
        node elements.
    """
    return TopologySchema(node="junction", branches={}).with_components(components)


@cache
def public_pipe_components() -> tuple[ComponentClass, ...]:
    """Return the components pandapipes registers in an empty network.

    Returns
    -------
    tuple[type[Component], ...]
        The component classes of ``pps.create_empty_network()``, in its order.
    """
    return tuple(pps.create_empty_network().component_list)


def merge_components(components: Iterable[ComponentClass], overrides: Iterable[ComponentClass]) -> list[ComponentClass]:
    """Combine two component lists by table name, ``overrides`` winning.

    Combining by class would keep two classes for one table when a subclass replaces a
    component (e.g. a custom pressure control for ``press_control``), and pandapipes
    would then model the table twice.

    Parameters
    ----------
    components : Iterable[type[Component]]
        Base components.
    overrides : Iterable[type[Component]]
        Components replacing those of ``components`` with the same table.

    Returns
    -------
    list[type[Component]]
        ``components`` in their order, each replaced by the override of its table, then
        the overrides of tables ``components`` doesn't have.
    """
    by_table = {component.table_name(): component for component in overrides}
    merged = [by_table.pop(c.table_name(), c) for c in components]
    return merged + list(by_table.values())


def stored_components_in_use(
    provided: Iterable[ComponentClass], stored: Iterable[ComponentClass]
) -> list[ComponentClass]:
    """Return the stored components that still define their table.

    A component stored with a network is in use unless the provided components have a
    subclass of it (or the class itself) for the same table: the more specific class
    wins. So a stored custom component keeps working without an override, and an
    override can still replace a stored public component by a subclass.

    Parameters
    ----------
    provided : Iterable[type[Component]]
        Components of ``PandaHub.pipe_components``.
    stored : Iterable[type[Component]]
        Components of the ``component_list`` stored with the network.

    Returns
    -------
    list[type[Component]]
        The stored components in use, in their order.
    """
    by_table = {component.table_name(): component for component in provided}
    return [c for c in stored if not issubclass(by_table.get(c.table_name(), object), c)]


def set_component_list(
    net: "PandaNet", components: Sequence[ComponentClass], create_tables: Iterable[ComponentClass] = ()
) -> None:
    """Set a pipe network's ``component_list`` to the components whose table is in it.

    Parameters
    ----------
    net : PandaNet
        Loaded pandapipes network, changed in place.
    components : Sequence[type[Component]]
        Components of the network's sector, in calculation order.
    create_tables : Iterable[type[Component]], optional
        Components whose table is created empty if the network lacks it, so they are
        always listed.
    """
    for component in create_tables:
        if component.table_name() not in net:
            # creates the empty table (and geodata table) with the component's dtypes
            pps.add_new_component(net, component)
    net["component_list"] = [c for c in components if c.table_name() in net]
