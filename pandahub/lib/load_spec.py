"""Describe which tables and columns a network load reads from the database.

A ``LoadSpec`` answers two questions per table: is it loaded, and with which
columns? Loaders resolve it per table with ``LoadSpec.loads_table`` and
``resolve_projection``.
"""

from collections.abc import Iterable, Mapping
from fnmatch import fnmatchcase
from typing import Literal

from pydantic import BaseModel, ConfigDict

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


def _merge_columns(a: Columns, b: Columns) -> Columns:
    """Return a selection loading every column that ``a`` or ``b`` loads."""
    if a.mode == "all" or b.mode == "all":
        return ALL
    if a.mode == b.mode == "include":
        return include(*(a.names | b.names))
    if a.mode == b.mode == "exclude":
        return exclude(*(a.names & b.names))
    included, excluded = (a, b) if a.mode == "include" else (b, a)
    return exclude(*(excluded.names - included.names))


def _require_columns(selection: Columns, names: Iterable[str]) -> Columns:
    """Return a selection like ``selection`` that also loads ``names``."""
    if selection.mode == "include":
        return include(*(selection.names | frozenset(names)))
    if selection.mode == "exclude":
        return exclude(*(selection.names - frozenset(names)))
    return ALL


class LoadSpec(BaseModel):
    """Which tables a network load reads, and which columns of each table.

    Rows (filters, variants) are not part of the spec. Loaders that always need
    some tables (e.g. the topology of a subnet) load them regardless of the table
    rules, but still apply the column selection.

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
    """

    model_config = ConfigDict(frozen=True)

    tables: frozenset[str] | None = None
    skip_tables: frozenset[str] = frozenset()
    results: bool = True
    default_columns: Columns = ALL
    columns: Mapping[str, Columns] = {}

    def loads_table(self, table: str) -> bool:
        """Return whether a table is loaded.

        Parameters
        ----------
        table : str
            Element name of the table, e.g. ``"line"``.

        Returns
        -------
        bool
            True if the table passes ``results``, ``tables`` and ``skip_tables``.
        """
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
            The entry in ``columns``, otherwise ``default_columns``.
        """
        return self.columns.get(table, self.default_columns)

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

    def with_required(self, table: str, *columns: str) -> "LoadSpec":
        """Return a copy in which a table loads the given columns, whatever its selection.

        An include selection gets the columns, an exclude selection no longer leaves
        them out, ``ALL`` stays. Whether the table is loaded at all doesn't change.
        Like any column selection, the result survives ``merge``.

        Parameters
        ----------
        table : str
            Element name of the table.
        *columns : str
            Columns the table must load.

        Returns
        -------
        LoadSpec
            New spec; this one is unchanged.
        """
        return self.with_columns(**{table: _require_columns(self.columns_for(table), columns)})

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

    def merge(self, other: "LoadSpec") -> "LoadSpec":
        """Return a spec loading everything that this spec or ``other`` loads.

        Parameters
        ----------
        other : LoadSpec
            Spec to combine with.

        Returns
        -------
        LoadSpec
            Union of the allowed tables, intersection of ``skip_tables``, results if
            either loads them, and per table the union of the loaded columns.
        """
        tables = None if self.tables is None or other.tables is None else self.tables | other.tables
        return LoadSpec(
            tables=tables,
            skip_tables=self.skip_tables & other.skip_tables,
            results=self.results or other.results,
            default_columns=_merge_columns(self.default_columns, other.default_columns),
            columns={
                table: _merge_columns(self.columns_for(table), other.columns_for(table))
                for table in self.columns.keys() | other.columns.keys()
            },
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


def resolve_projection(spec: LoadSpec, table: str, required: Iterable[str] = ()) -> list[str] | dict[str, int] | None:
    """Return the MongoDB projection of one table.

    Parameters
    ----------
    spec : LoadSpec
        Load spec.
    table : str
        Element name of the table.
    required : Iterable[str], optional
        Columns the caller needs whatever the spec says, e.g. the node columns of a
        branch table. ``index`` and ``net_id`` are always loaded.

    Returns
    -------
    list[str] | dict[str, int] | None
        Sorted list of columns to load (include), ``{column: 0}`` of columns to
        leave out (exclude), or None to load all columns. Paired columns
        (``PAIRED_COLUMNS``) are included or excluded together.
    """
    selection = spec.columns_for(table)
    if selection.mode == "all":
        return None
    keep = set(INDEX_COLUMNS | frozenset(required))
    names = set(selection.names)
    for pair in PAIRED_COLUMNS:
        if names & pair:
            names |= pair
        if keep & pair:
            keep |= pair
    if selection.mode == "include":
        return sorted(names | keep)
    return dict.fromkeys(sorted(names - keep), 0) or None
