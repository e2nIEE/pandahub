# Change Log

## 0.5.26
🛠 Improvements
* pipe topologies support pandapipes branch components with several (from, to) junction pairs (pandapipes >= 0.19); their node columns are all included

## 0.5.25
🛠 Improvements
* `LoadSpec` gets needs: `needed_tables` (tables loaded whatever `tables`, `skip_tables` and `results` say) and `needs` (columns loaded whatever a table's selection says, if the table is loaded; `include` or `ALL`, never `exclude`). A load reads the spec's base plus the needs; when they disagree, the need wins. `spec.require(needs, tables=...)` adds needs (united per table, a needed paired column brings its partner), `spec.without_tables(...)` drops tables from a load, also needed ones, keeping their column selections (to split a load into several queries). See [LOADSPEC.md](LOADSPEC.md#needs)
* `get_network` / `get_subnet` declare the columns they read themselves (node columns, switch `et` / `element`) and the subnet's tables as needs of the spec; no change in what they load

⚠️ Breaking changes (the `LoadSpec` API isn't stable yet, so without a deprecation release)
* removed `LoadSpec.with_required`: use `spec.require({table: include(*columns)})`
* removed `LoadSpec.merge`: describe what each consumer reads as needs (`require`); `merge` also dropped the skipped tables when one spec listed `tables`
* removed the `required` parameter of `resolve_projection`: put the columns into the spec with `require`

⚠️ Deprecations
* `get_subnet(additional_edge_filters=...)` (also through `get_subnet_by_name`): add the table to the sector's topology (`topology_schema` / `pipe_components`) and pass it in `add_edge_branches`; removed in 0.6.0

## 0.5.24
🛠 Improvements
* add `SwitchSchema` and `TopologySchema.switch`: the switching elements of a sector as data (table, the node they sit at, the type of node-to-node switches, the branch table per type, the conducting column). Set in `POWER_TOPOLOGY`; pipe topologies get `VALVE_SWITCH` when a pandapipes `Valve` is among the components
* `get_subnet` handles switches through `TopologySchema.switch`, the same way for power switches and pandapipes valves: node-to-node switches are loaded with the subnet's nodes and bring their other node, switches at a branch end are loaded with their branch. New module functions `node_switch_filter`, `branch_switch_filter`, `get_nodes_from_switches` and `keep_switches_with_branch` take a `SwitchSchema`
* full-net mode: `get_subnet(node_filter={})` loads the complete network without `$in` lists of all loaded indices, which exceed MongoDB's 16 MB command limit for large networks; branches, switches, node elements and the tables sharing their index (e.g. `res_bus`) are queried without them, see [LOADSPEC.md](LOADSPEC.md#subnets)
* add `LoadSpec.with_required(table, *columns)`: a copy in which a table loads these columns whatever its selection says; unlike `required` of `resolve_projection`, it is part of the spec and survives `merge`

⚠️ Behaviour changes
* `get_subnet(node_filter={})` (full-net mode, see above) also loads elements referring to missing nodes, and keeps switches at a branch end only if their branch is loaded. Otherwise it returns the same as a node filter selecting all nodes
* `get_network` loads the node columns of branches and node elements and the switch type (`et`) with every spec, like `get_subnet`, so the same spec loads the same columns with both. Changes the result only for specs including columns (`include`)
* pipe networks loaded with `get_network` / `get_subnet` have the (empty) table of every component of the sector, also of components from a `pipe_components` override whose table pandapipes' empty network lacks, and the `component_list` lists all of them; before, such a table was missing if it had no rows. No change for the public pandapipes components, whose tables are in every empty network

⚠️ Deprecations
* the power-only module functions `switch_filter`, `filter_switch_for_element` and `get_nodes_from_switch`: use `node_switch_filter`, `branch_switch_filter` and `get_nodes_from_switches` with `POWER_TOPOLOGY.switch`

🐛 Bug Fixes
* pipe subnets: valves at a pipe (`et == "pi"`) were matched by their `element` (a pipe index) against the subnet's junction indices, and that pipe index was then loaded as a junction. Now only node-to-node valves (`et == "ju"`) are matched against the junctions; pipe valves are loaded with their pipe

## 0.5.23
🛠 Improvements
* add `LoadSpec.with_skip_tables` to derive a spec that also skips some tables
* add `TopologySchema` and `PandaHub.topology_schema(sector)`: the node, branch and node element tables of a sector, without database access or an empty network; `get_subnet` takes its tables from it, see [LOADSPEC.md](LOADSPEC.md#topology)
* add the hook `PandaHub.pipe_components(sector)`: the pandapipes components of pipe networks (default: those of an empty pandapipes network); override it for custom components. The pipe topology and the `component_list` of loaded networks follow it
* `get_network` / `get_subnet` set the `component_list` of pipe networks to the components whose table is in the network; a stored `component_list` keeps its order

⚠️ Deprecations
* `topology_tables(net_id)`: use `topology_schema(sector).tables`
* the `component_list` stored in the network metadata: still written and read, but a stored component the hook doesn't provide raises a `DeprecationWarning`; it will be ignored from 0.6.0
* the module functions `get_subnet_filter_data_power` / `get_subnet_filter_data_pipe`

🐛 Bug Fixes
* pipe networks without a stored `component_list` (e.g. after removing it from the metadata) had an empty topology in `get_subnet`: no branches, no node elements
* the stored `component_list` was decoded by cutting off its first 11 characters, also when it had no `serialized_` prefix

## 0.5.22
🛠 Improvements
* `get_subnet` takes a `load_spec`: nodes, branches and switches are always loaded, node elements and all other tables follow the spec; the spec's columns apply to every table, the columns `get_subnet` reads itself are always loaded. `include_results` / `ignore_elements` still work and are converted into one, see [LOADSPEC.md](LOADSPEC.md#subnets)
* add `load_into_net` (load a table and add its rows to a net) and `topology_tables` (the node, branch and node element tables of a network)
* `get_network`, `get_subnet` and `_add_element_from_collection` load every table through `load_into_net`; subclasses overriding `_add_element_from_collection` to post-process tables should override `load_into_net` instead
* `get_subnet` takes the sector's tables from the overridable `_get_subnet_filter_data`; a network without `sector` in its metadata is treated as power, as in `get_network`
* `get_network_by_name` / `get_subnet_by_name` forward all keyword arguments to `get_network` / `get_subnet` (`get_subnet_by_name` lacked `line_filter`, `ignore_elements`, `additional_edge_filters` and `return_edge_branch_nodes`); passing their options positionally is deprecated

🐛 Bug Fixes
* an unknown network id raises `PandaHubError` (404) instead of a `TypeError` / `AttributeError`
* `get_net_from_db_by_id` returned `None` instead of the network
* `get_subnet` shows its signature and docstring again (the `bus_filter` decorator hid them); `bus_filter` now raises a `DeprecationWarning` instead of printing a notice

🏗 Chore
* remove `load_networks_meta` (never worked) and a shadowed duplicate of `_get_net_collections`

## 0.5.21
🛠 Improvements
* add `LoadSpec` to select which tables and columns of a network are loaded, see [LOADSPEC.md](LOADSPEC.md)
* `get_network` / `get_network_by_name` take a `load_spec`; `include_results` / `only_tables` still work and are converted into one
* add `load_table` to load a single table (filter, projection, dtypes, geo conversion) as a DataFrame; `_add_element_from_collection` is now a wrapper around it
* add `resolve_projection`, `merge_into_net` and `shares_index_with`
* `get_network` reads the network metadata once instead of once per table

🐛 Bug Fixes
* `get_subnet` now filters result tables (`res_*`) by the indices of the subnet's elements; before, the prefix never matched and they were loaded in full

## 0.5.20
🛠 Improvements
* add `exclude_columns` to `_add_element_from_collection`, to load all stored properties except the given ones
* `_add_element_from_collection` no longer mutates a passed in `columns` argument (previously, it added`"index` and `net_id`)

🏗 Chore
* ruff format, fix linter errors in https://github.com/e2nIEE/pandahub/pull/152

## 0.5.19
🛠 Improvements
* add column projection (`columns`) to `_add_element_from_collection` in https://github.com/e2nIEE/pandahub/pull/151

🏗 Chore
* raise the minimal python version to 3.10, test the latest python version in the github build action, update uv lock in https://github.com/e2nIEE/pandahub/pull/150

## 0.5.18
🐛 Bug Fixes
* set not_in_var to the correct default value on variant change in https://github.com/e2nIEE/pandahub/pull/147

## 0.5.17
🐛 Bug Fixes
* Fix writing empty list to metadata collection in https://github.com/e2nIEE/pandahub/pull/146

## 0.5.16
🛠 Improvements
* ignore case when looking up users by email in https://github.com/e2nIEE/pandahub/pull/143
* instantiate global mongo client on first use in https://github.com/e2nIEE/pandahub/pull/144

## 0.5.15
🐛 Bug Fixes
* fix wrong return in get_timeseries_metadata_from_timeseries_collection by @jthurner in https://github.com/e2nIEE/pandahub/pull/142

## 0.5.14
🛠 Improvements
* allow ignoring the user lock when activating a project

## 0.5.13
🐛 Bug Fixes
* don't try to write empty timeseries to mongodb
* include upper end of the timestamp range in timeseries query
* replace timeseries document with the same _id

## 0.5.12
🐛 Bug Fixes
* fix ph.delete_project when using project ids of type ObjectID by @jthurner in https://github.com/e2nIEE/pandahub/pull/134

## 0.5.11
🐛 Bug Fixes
* use `timestamp_range` in function `get_timeseries_from_db` by @dreissland in https://github.com/e2nIEE/pandahub/pull/130
🛠 Improvements
* delete project if last user is removed by @jthurner in https://github.com/e2nIEE/pandahub/pull/131

## 0.5.10
🐛 Bug Fixes
* fix _collection_name_of_element and _element_name_of_collection for elements without net_ prefix (https://github.com/e2nIEE/pandahub/pull/127)
* add missing mongodb indexes for variant collection (https://github.com/e2nIEE/pandahub/pull/128)

## 0.5.9
🛠 Improvements
* Introduce metadata-collections for timeseries collections to enable fast querying of metadata values (https://github.com/e2nIEE/pandahub/pull/124)

## 0.5.8
🐛 Bug Fixes
* remove unnecessary dependencies from base package (https://github.com/e2nIEE/pandahub/pull/123)

## 0.5.7
🐛 Bug Fixes
* respect timeseries range when querying timeseries collections (https://github.com/e2nIEE/pandahub/pull/122)

## 0.5.6
🛠 Improvements
* allow to define line_filter in get_subnet (https://github.com/e2nIEE/pandahub/pull/119)

## 0.5.5
🐛 Bug Fixes
* default project["permissions"] to None in get_projects instead of omitting it (https://github.com/e2nIEE/pandahub/pull/117)

## 0.5.4

🛠 Improvements
* simplify project locking (https://github.com/e2nIEE/pandahub/pull/114)
* improve ph.get_project (https://github.com/e2nIEE/pandahub/pull/113)
* add ph.get_project_names (https://github.com/e2nIEE/pandahub/pull/115)

## 0.5.3

🛠 Improvements
* add type aliases for pandapower / pandapipes networks (https://github.com/e2nIEE/pandahub/pull/112)

## 0.5.2

🛠 Improvements
* split mongodb indexes by pandapower / pandapipes elements (https://github.com/e2nIEE/pandahub/pull/110)

## 0.5.1

🐛 Bug Fixes
* global db client: do not connect to server in the background by @jthurner in https://github.com/e2nIEE/pandahub/pull/107
* allow activating locked project if not held by other user by @jthurner in https://github.com/e2nIEE/pandahub/pull/108

## 0.5.0

🛠 Improvements
* make api-dependencies optional, refactor settings, switch to uv + hatch (https://github.com/e2nIEE/pandahub/pull/101)

🐛 Bug Fixes
* server_is_available crashing (https://github.com/e2nIEE/pandahub/pull/103)
* add mongodb indexes for missing elements (https://github.com/e2nIEE/pandahub/pull/102)

🏗 Chore
* remove user verification and password reset (https://github.com/e2nIEE/pandahub/pull/99)

## [0.4.0]
    - IMPROVED: pandapower 3.0 support

## [0.3.13]
    - FIXED: fetching integer index on empty collection
    - IMPROVED: context manager for mongo client /database / collection
    - IMPROVED: project locking returns True if user already holds a lock on the project

## [0.3.11]

    -  IMPROVED: add lib.database_toolbox.get_mongo_client function

## [0.3.10]

    -  BREAKING: changed signatures of create_variant function and route

## [0.3.9]

    -  BREAKING: inserting multiple networks with the same name does not represent an error anymore, networks are only unique by their net_id (_id field of the collection)
    -  BREAKING: passing net_id as str will not remap to the project name internally but look up on the _id field
    -  IMPROVED: fix race condition when calling write_network_to_db without net_id

## [0.3.8]

    -  BREAKING: specifying variant as list will raise an error instead of a deprecation warning

## [0.3.7]

    -  FIXED: changes introduced in 0.3.6 removed all dependencies from the project
    -  IMPROVED: allow $or and $and in timeseries metadata query

## [0.3.6]
    ! yanked, see 0.3.7

    -  IMPROVED consider realm when activating project by name
    -  IMPROVED housekeeping: clean up project layout, Docker, settings and remove PandaHubClient
    -  IMPROVED access of correct collection in get_net_ids
    -  IMPROVED cleaner project version upgrades (early exit, log spam)

## [0.3.5]

    - Fixed version and repaired pyproject.toml

## [0.2.4]

    - BREAKING drops index argument from create_variant() function

## [0.2.3]- 2022-08-04

    - ADDED version property in project data
    - ADDED method to migrate projects to latest version
    - ADDED option to disable registration
    - ADDED option to use a separate mongodb instance as global database
    - ADDED geo mode to handle geojson columns
    - ADDED tutorials
    - IMPROVED collections for element tables now start with 'net_'
    - IMPROVED project IDs now can be any name
    - IMPROVED compatibility with python < 3.9
    - IMPROVED project settings API
    - IMPROVED timeseries handling

## [0.2.2]- 2022-04-27

   - IMPROVED object support in network dataframes
   - IMPROVED None and 'empty' handling for project metadata
   - FIXED data types not saved for empty networks
   - FIXED element defaults not added during element creation

## [0.2.1]- 2022-04-22

   - FIXED superuser flag not respected when activating project

## [0.2.0]- 2022-04-17

   - ADDED Python 3.7 support
   - ADDED getting/setting project settings and metadata
   - ADDED full database access for superusers
   - ADDED element handling to API and client

## [0.1.3]- 2022-03-31

   - FIXED wrong API routes

## [0.1.2]- 2022-03-29

   - FIXED PyPi links
   - ADDED shields and description

## [0.1.0]- 2022-03-29

   - Initial release

