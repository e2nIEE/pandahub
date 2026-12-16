"""Describe which tables and columns a network load reads from the database.

A ``LoadSpec`` answers two questions per table: is it loaded, and with which
columns? Loaders resolve it per table with ``LoadSpec.loads_table`` and
``resolve_projection``.

A spec has a base (what the caller wants) and needs (what the participants of a
load read: the loader itself, and code working on the loaded net). A load reads
the base plus the needs: needs are only ever added, so whenever the base and a
need disagree, the need wins.
"""

from collections.abc import Iterable, Mapping
from fnmatch import fnmatchcase
from typing import Literal

from pydantic import BaseModel, ConfigDict, field_validator

# always loaded: pandahub needs them to build the DataFrame
INDEX_COLUMNS = frozenset({"index", "net_id"})
# deserialized together, so they are only loaded together
PAIRED_COLUMNS = (frozenset({"q_max_characteristic", "q_min_characteristic"}),)


class Columns(BaseModel):
    """Column selection of one table: all columns, or literal names to include or to exclude.

    Use the constant ``ALL`` and the factories ``include`` / ``exclude`` instead of
    instantiating this class directly.
    """

    model_config = ConfigDict(frozen=True)

    mode: Literal["all", "include", "exclude"] = "all"
    names: frozenset[str] = frozenset()


ALL = Columns()


def include(*names: str) -> Columns:
    """Return a selection that loads only the given columns (plus required ones).

    Parameters
    ----------
    *names : str
        Column names; columns missing in the database are ignored.

    Returns
    -------
    Columns
        Include selection.
    """
    return Columns(mode="include", names=frozenset(names))


def exclude(*names: str) -> Columns:
    """Return a selection that loads all columns except the given ones.

    Parameters
    ----------
    *names : str
        Column names; columns missing in the database are ignored.

    Returns
    -------
    Columns
        Exclude selection, or ``ALL`` if no names are given.
    """
    return Columns(mode="exclude", names=frozenset(names)) if names else ALL


def _union_columns(a: Columns, b: Columns) -> Columns:
    """Return a selection loading every column that ``a`` or ``b`` loads."""
    if a.mode == "all" or b.mode == "all":
        return ALL
    if a.mode == b.mode == "include":
        return include(*(a.names | b.names))
    if a.mode == b.mode == "exclude":
        return exclude(*(a.names & b.names))
    included, excluded = (a, b) if a.mode == "include" else (b, a)
    return exclude(*(excluded.names - included.names))


def _with_partners(selection: Columns) -> Columns:
    """Return an include selection with the partners of its paired columns added."""
    names = set(selection.names)
    for pair in PAIRED_COLUMNS:
        if names & pair:
            names |= pair
    return include(*names) if selection.mode == "include" else selection


class LoadSpec(BaseModel):
    """Which tables a network load reads, and which columns of each table.

    Rows (filters, variants) are not part of the spec. The fields ``tables`` to
    ``columns`` are the base, what the caller wants; ``needed_tables`` and
    ``needs`` are the needs of the load's participants, added with ``require``.
    A load reads the base plus the needs: a needed table is loaded whatever the
    table rules say, a needed column whatever the table's selection says.

    Attributes
    ----------
    tables : frozenset[str] | None
        Tables to load, by element name (e.g. ``"line"``, ``"res_bus"``). ``None``
        loads all tables.
    skip_tables : frozenset[str]
        ``fnmatch`` patterns of tables not to load, applied after ``tables``.
    results : bool
        Whether result tables (``res_*``) are loaded.
    default_columns : Columns
        Column selection of tables not listed in ``columns``.
    columns : Mapping[str, Columns]
        Column selection per table.
    needed_tables : frozenset[str]
        Tables loaded whatever ``tables``, ``skip_tables`` and ``results`` say.
    needs : Mapping[str, Columns]
        Columns loaded whatever the table's selection says, if the table is
        loaded; ``include`` or ``ALL`` per table, never ``exclude``. They don't load
        a table by themselves (see ``needed_tables``).
    """

    model_config = ConfigDict(frozen=True)

    tables: frozenset[str] | None = None
    skip_tables: frozenset[str] = frozenset()
    results: bool = True
    default_columns: Columns = ALL
    columns: Mapping[str, Columns] = {}
    needed_tables: frozenset[str] = frozenset()
    needs: Mapping[str, Columns] = {}

    @field_validator("needs")
    @classmethod
    def _needs_only_add(cls, needs: Mapping[str, Columns]) -> Mapping[str, Columns]:
        """Reject ``exclude`` selections as needs: needs only add columns."""
        excluded = sorted(table for table, columns in needs.items() if columns.mode == "exclude")
        if excluded:
            msg = f"needs can't exclude columns (tables {excluded}); exclusions belong to the base"
            raise ValueError(msg)
        return needs

    def loads_table(self, table: str) -> bool:
        """Return whether a table is loaded.

        Parameters
        ----------
        table : str
            Element name of the table, e.g. ``"line"``.

        Returns
        -------
        bool
            True if the table is in ``needed_tables`` or passes ``results``,
            ``tables`` and ``skip_tables``.
        """
        if table in self.needed_tables:
            return True
        if not self.results and table.startswith("res_"):
            return False
        if self.tables is not None and table not in self.tables:
            return False
        return not any(fnmatchcase(table, pattern) for pattern in self.skip_tables)

    def columns_for(self, table: str) -> Columns:
        """Return the column selection of a table.

        Parameters
        ----------
        table : str
            Element name of the table.

        Returns
        -------
        Columns
            The entry in ``columns``, otherwise ``default_columns``, plus the
            table's ``needs``.
        """
        base = self.columns.get(table, self.default_columns)
        need = self.needs.get(table)
        return base if need is None else _union_columns(base, need)

    def with_columns(self, **per_table: Columns) -> "LoadSpec":
        """Return a copy with the column selection of some tables replaced.

        Parameters
        ----------
        **per_table : Columns
            Column selection per table name.

        Returns
        -------
        LoadSpec
            New spec; this one is unchanged.
        """
        return self.model_copy(update={"columns": {**self.columns, **per_table}})

    def with_skip_tables(self, *patterns: str) -> "LoadSpec":
        """Return a copy that also skips the given tables.

        Parameters
        ----------
        *patterns : str
            Table names or ``fnmatch`` patterns, added to ``skip_tables``.

        Returns
        -------
        LoadSpec
            New spec; this one is unchanged.
        """
        return self.model_copy(update={"skip_tables": self.skip_tables | frozenset(patterns)})

    def require(
        self,
        needs: Mapping[str, Columns] | None = None,
        tables: Iterable[str] = (),
    ) -> "LoadSpec":
        """Return a copy with more needs: the only way needs are combined.

        Needs of several participants are united per table (``ALL`` wins, includes
        are united); the base is unchanged, so its exclusions still apply to the
        columns nobody needs. A needed paired column (``PAIRED_COLUMNS``) brings its
        partner.

        Parameters
        ----------
        needs : Mapping[str, Columns] | None, optional
            Columns read per table if the table is loaded; ``include`` or ``ALL``.
        tables : Iterable[str], optional
            Tables read, loaded whatever the base says.

        Returns
        -------
        LoadSpec
            New spec; this one is unchanged.

        Raises
        ------
        ValueError
            If a need is an ``exclude`` selection.
        """
        merged = dict(self.needs)
        for table, columns in (needs or {}).items():
            if columns.mode == "exclude":
                msg = f"needs can't exclude columns ({table}); exclusions belong to the base"
                raise ValueError(msg)
            need = _with_partners(columns)
            merged[table] = _union_columns(merged[table], need) if table in merged else need
        return self.model_copy(update={"needs": merged, "needed_tables": self.needed_tables | frozenset(tables)})

    def without_tables(self, *tables: str) -> "LoadSpec":
        """Return a copy that doesn't load some tables, also if they are needed.

        For splitting one load into several queries with the same column
        selections, e.g. tables whose rows are selected by another query. Their
        column selections (``columns_for``) stay as they are.

        Parameters
        ----------
        *tables : str
            Element names of the tables.

        Returns
        -------
        LoadSpec
            New spec; this one is unchanged.
        """
        return self.model_copy(
            update={
                "needed_tables": self.needed_tables - frozenset(tables),
                "skip_tables": self.skip_tables | frozenset(tables),
            }
        )

    @classmethod
    def from_options(cls, include_results: bool = True, only_tables: Iterable[str] | None = None) -> "LoadSpec":
        """Translate the ``include_results`` / ``only_tables`` options of ``get_network``.

        Parameters
        ----------
        include_results : bool, optional
            Whether result tables are loaded, by default True.
        only_tables : Iterable[str] | None, optional
            Tables to load, all if None.

        Returns
        -------
        LoadSpec
            Spec loading all columns of the selected tables.
        """
        return cls(results=include_results, tables=None if only_tables is None else frozenset(only_tables))


def resolve_projection(spec: LoadSpec, table: str) -> list[str] | dict[str, int] | None:
    """Return the MongoDB projection of one table.

    Columns a load needs whatever the base says go into the spec as needs
    (``LoadSpec.require``).

    Parameters
    ----------
    spec : LoadSpec
        Load spec.
    table : str
        Element name of the table.

    Returns
    -------
    list[str] | dict[str, int] | None
        Sorted list of columns to load (include), ``{column: 0}`` of columns to
        leave out (exclude), or None to load all columns. ``index`` and ``net_id``
        are always loaded; paired columns (``PAIRED_COLUMNS``) are included or
        excluded together.
    """
    selection = spec.columns_for(table)
    if selection.mode == "all":
        return None
    names = set(selection.names)
    for pair in PAIRED_COLUMNS:
        if names & pair:
            names |= pair
    if selection.mode == "include":
        return sorted(names | INDEX_COLUMNS)
    return dict.fromkeys(sorted(names - INDEX_COLUMNS), 0) or None
