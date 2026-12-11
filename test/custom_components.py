"""Custom pandapipes components for the topology tests.

In their own module, so a ``component_list`` stored with a network can import them.
"""

from pandapipes.component_models import PressureControlComponent, Sink


class CustomSink(Sink):
    """Sink with its own table: a node element pandapipes doesn't know."""

    @classmethod
    def table_name(cls) -> str:
        """Return the table name."""
        return "custom_sink"


class CustomPressControl(PressureControlComponent):
    """Replaces the public pressure control: same table, more specific class."""
