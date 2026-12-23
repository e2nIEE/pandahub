"""Custom pandapipes components for the topology tests.

In their own module, so a ``component_list`` stored with a network can import them.
"""

from pandapipes.component_models import PressureControlComponent, Sink
from pandapipes.component_models.abstract_models import BranchComponent


class CustomSink(Sink):
    """Sink with its own table: a node element pandapipes doesn't know."""

    @classmethod
    def table_name(cls) -> str:
        """Return the table name."""
        return "custom_sink"


class CustomPressControl(PressureControlComponent):
    """Replaces the public pressure control: same table, more specific class."""


class CustomTwoLoopBranch(BranchComponent):
    """Branch with two edges, like a heat transformer: four junction columns."""

    @classmethod
    def table_name(cls) -> str:
        """Return the table name."""
        return "custom_two_loop_branch"

    @classmethod
    def from_to_node_col_tuples(cls) -> tuple[tuple[str, str], ...]:
        """Return the (from, to) junction columns of both loops."""
        return (("from_junction_a", "to_junction_a"), ("from_junction_b", "to_junction_b"))
