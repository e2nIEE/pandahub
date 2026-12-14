# Loading parts of a network: LoadSpec

By default, `PandaHub.get_network` and `PandaHub.get_subnet` load every table of a network with all its columns. A
`LoadSpec` restricts which tables are loaded and which columns of each table, so less data is read from MongoDB and
decoded.

A `LoadSpec` only selects tables and columns. Which rows are loaded is not part of it: that is up to the `variant`
argument (see [VARIANTS.md](VARIANTS.md)), `get_subnet` and the `filter` of `load_table`.

```python
from pandahub import ALL, LoadSpec, PandaHub, exclude, include

ph = PandaHub()
ph.set_active_project("MV Oberrhein Example")

# bus and line only, without results; the bus table only with its name
spec = LoadSpec(
    tables=frozenset({"bus", "line"}),
    results=False,
    columns={"bus": include("name")},
)
net = ph.get_network(net_id=0, load_spec=spec)
```

## Selecting tables

| Field         | Default     | Meaning                                                                                  |
|---------------|-------------|------------------------------------------------------------------------------------------|
| `tables`      | `None`      | Tables to load, by element name (`"line"`, `"res_bus"`, ...). `None` loads all tables.    |
| `skip_tables` | `frozenset()` | [`fnmatch`](https://docs.python.org/3/library/fnmatch.html) patterns of tables not to load, e.g. `"res_*"`. Applied after `tables`. |
| `results`     | `True`      | Whether result tables (`res_*`) are loaded.                                              |

A table is loaded if it passes all three. `spec.loads_table("line")` tells whether a spec loads a table.

## Selecting columns

Each table gets exactly one column selection:

| Selection           | Loads                                        |
|---------------------|----------------------------------------------|
| `ALL`               | all columns (default)                        |
| `include("a", "b")` | only these columns                           |
| `exclude("a", "b")` | all columns except these                     |

`default_columns` applies to every table that isn't listed in `columns`:

```python
# only names, except for the lines, which are loaded in full, and trafos without their geodata
spec = LoadSpec(
    default_columns=include("name"),
    columns={"line": ALL, "trafo": exclude("geo")},
)
```

Things to know:

- **Column names are literal, not patterns.** Names that a table doesn't have are ignored.
- **`include` loads nothing else, `exclude` loads every field that isn't listed**
- **Some columns are always loaded:** `index` and `net_id`, which pandahub needs to build the DataFrame.
  `q_max_characteristic` and `q_min_characteristic` are deserialized together, so they are always included or
  excluded together. `get_network` and `get_subnet` also always load the node columns of branches and node elements
  (e.g. `from_bus` / `to_bus`, `bus`) and the type of the switches (`et`).
- **Left-out columns are simply missing from the DataFrame.** `df["col"]` raises a `KeyError`, and checks like
  `if "col" in df.columns` silently take the other branch. Make sure the code using the net doesn't need them.

## Combining and changing specs

Specs are immutable. To derive one, use:

- `spec.with_columns(line=ALL)`: a copy with the column selection of some tables replaced.
- `spec.with_skip_tables("area", "planning*")`: a copy that also skips these tables (names or `fnmatch` patterns).
- `spec.with_required("bus", "substation")`: a copy in which a table loads these columns whatever its selection says
  (an include gets them, an exclude no longer leaves them out). For columns the code using a net always needs; unlike
  passing them as `required` to `resolve_projection`, they are part of the spec and survive `merge`.
- `spec.merge(other)`: a spec that loads everything either of the two loads. Useful when two consumers of the same
  net each describe what they need. Tables: union of `tables`, intersection of `skip_tables`, results if either
  loads them. Columns per table: `ALL` wins; two includes are united; two excludes keep only the names both
  exclude; include + exclude keeps the exclude, minus the names the include needs.

```python
power_flow = LoadSpec(default_columns=exclude("geo", "substation_geo"))
map_view = LoadSpec(tables=frozenset({"bus", "line"}), default_columns=include("geo", "name"))
both = power_flow.merge(map_view)
# all tables (power_flow loads all), all columns except substation_geo (map_view needs geo)
```

## Loading single tables

`PandaHub.load_table` loads one table and returns it as a DataFrame (or `None` if no rows match). It doesn't decide
whether a table should be loaded; combine it with `LoadSpec.loads_table` and `resolve_projection`:

```python
from pandahub import resolve_projection

spec = LoadSpec(default_columns=include("name", "length_km"))
projection = resolve_projection(spec, "line", required=["from_bus", "to_bus"])
# ['from_bus', 'index', 'length_km', 'name', 'net_id', 'to_bus']
line = ph.load_table(0, "line", filter={"in_service": True}, projection=projection)
```

- `resolve_projection` returns the MongoDB projection for one table: a list of columns to load (include), a
  `{column: 0}` dict of columns to leave out (exclude), or `None` for all columns. `required` lists columns the
  caller needs whatever the spec says, e.g. the node columns of a branch table.
- `dtypes` (the `dtypes` of the network metadata, all tables) is optional. Pass it when loading several tables;
  without it, `load_table` reads it from the network metadata for each table that has rows.
- `load_table` returns geo columns as dicts by default (`geo_mode="dict"`), unlike `get_network` (`"string"`).
- `load_into_net(net, "line", 0, filter=..., projection=...)` loads a table and adds its rows to a net, keeping the
  rows that are already there (`load_table` + `merge_into_net`). Subclasses can override it to post-process every
  table added to a net: `get_network`, `get_subnet` and `_add_element_from_collection` all load through it.

## Subnets

`get_subnet(net_id, node_filter=..., load_spec=spec)` applies a spec the same way as `get_network`, with one
exception: the tables that make up the subnet are always loaded.

- **Tables:** nodes, branches and switches are always loaded, whatever `tables`, `skip_tables` and `results` say.
  Node elements (loads, generators, ...) and all other tables follow the spec. So a spec whose `tables` lists only
  `{"area"}` loads a subnet without loads or generators.
- **Columns:** the spec's selection applies to every table. The columns `get_subnet` reads itself are always loaded:
  the node columns of branches and node elements (e.g. `from_bus` / `to_bus`, `bus`) and `et` of the switches, as
  with `get_network`.
- **Same tables for `get_network`:** `ph.topology_schema(sector).tables` returns the node, branch and node element
  tables of a sector (see [Topology](#topology)). Add them to `tables` to load the same tables with `get_network` as
  with `get_subnet`:

```python
plannings = frozenset({"planning", "connection_request"})
spec = LoadSpec(tables=ph.topology_schema("power").tables | plannings, default_columns=include("name", "geo"))
subnet = ph.get_subnet(0, node_filter={"vn_kv": 20}, load_spec=spec)
net = ph.get_network(0, load_spec=spec)
```

Both load the same columns, too: `get_network` also adds the node columns, so `net.line` and `subnet.line` both have
`from_bus` / `to_bus` besides `name` and `geo`.

**`node_filter={}`** loads the complete network (full-net mode): branches, switches, node elements and the tables sharing
their index are queried without `$in` lists of all loaded indices, which exceed MongoDB's 16 MB command limit for large
networks. It returns the same as a node filter selecting all nodes, except that elements referring to missing nodes are
loaded too. In both, a switch at a branch end is only loaded with its branch.

## Topology

`TopologySchema` describes which tables make up the topology of a sector: the node table, the branch tables (incl.
switches) with the columns holding their nodes, and the node element tables. It only depends on the sector, so it is the
same for a full network and any subnet, and needs no database access.

```python
schema = ph.topology_schema("gas")
schema.node                    # "junction"
schema.branches["pipe"]        # ("from_junction", "to_junction")
schema.node_columns("sink")    # ("junction",)
schema.tables                  # node, branch and node element tables
```

- **Power:** `POWER_TOPOLOGY`, fixed.
- **Pipe sectors:** derived from the pandapipes component classes of `ph.pipe_components(sector)`: branch components
  become branches (`from_to_node_cols`), node element components node elements. By default these are the components
  pandapipes registers in an empty network (`public_pipe_components()`).
- `get_subnet` takes its tables from the schema. `get_network` / `get_subnet` create the empty table of every component of
  the sector that has no rows (with the component's dtypes) and set the `component_list` of a loaded pipe network to
  all of them.

**Custom components:** override `pipe_components` in a `PandaHub` subclass. Return the complete list: a subclass with
the same table name replaces the public component (e.g. a custom pressure control for `press_control`), a component
with its own table adds it to the topology. Tables that aren't pandapipes components are added by overriding
`topology_schema` (e.g. `super().topology_schema(sector)` plus a branch, via `TopologySchema(node, branches,
node_elements)`).

**Stored `component_list` (transition):** networks written by `write_network_to_db` store their `component_list` in the
metadata. Until 0.6.0 it is still written and read: a stored component defines its table unless `pipe_components`
provides a subclass of it for the same table, and a stored component the hook doesn't provide raises a
`DeprecationWarning`. From 0.6.0 the stored list is ignored; override `pipe_components` for custom components.
`topology_tables(net_id)` is deprecated, use `topology_schema(sector).tables`.

## Relation to the older options

- `get_network(include_results=..., only_tables=...)` still works: the options are translated into a `LoadSpec`
  (`LoadSpec.from_options`). They can't be combined with `load_spec`.
- `_add_element_from_collection` still works with `columns` / `exclude_columns`; it is now a wrapper around
  `load_into_net`. New code should use `load_table` / `load_into_net`.
- `get_subnet(include_results=..., ignore_elements=...)` still works: the options are translated into a `LoadSpec`.
  As before, `ignore_elements` doesn't apply to node elements. They can't be combined with `load_spec`.
