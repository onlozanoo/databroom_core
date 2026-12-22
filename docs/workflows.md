# Workflows

A **workflow** is a graph of data operations over several datasets, kept in one JSON file. It is not the
[pipeline file](pipelines.md): a pipeline is the linear list of steps of one dataset, and it stays as it is.

```python
from databroom import workflow

flow = workflow.load_workflow("monthly.json")   # checked; a newer format is refused and left untouched
flow.nodes, flow.edges, flow.parameters         # copies of its parts
workflow.save_workflow(flow, "monthly.json")    # written apart, then moved into place
```

## The file

```json
{
  "format": "databroom-workflow",
  "version": 1,
  "id": "wf_3f2a9c1b7d40",
  "name": "Monthly consolidation",
  "definition": {
    "parameters": [{"id": "min_balance", "type": "float", "default": 1000.0}],
    "nodes": [
      {"id": "n_loans", "kind": "source", "config": {"source": "loans"}},
      {"id": "n_output", "kind": "output", "config": {"name": "filtered"}}
    ],
    "edges": [
      {"id": "e_1", "from": {"node": "n_loans", "port": "dataset"}, "to": {"node": "n_output", "port": "input"}}
    ]
  },
  "execution": {"mode": "hybrid", "error_policy": "fail_fast", "engine": "auto", "cache_policy": "auto"},
  "presentation": {
    "positions": {"n_loans": {"x": 0, "y": 0}, "n_output": {"x": 0, "y": 160}},
    "groups": [],
    "annotations": [],
    "viewport": {"x": 0, "y": 0, "zoom": 1}
  },
  "export_preferences": {"order_mode": "automatic", "preferred_order": []},
  "metadata": {"description": ""}
}
```

| Key | Content |
|---|---|
| `format`, `version` | `databroom-workflow`, `1` |
| `id`, `name` | the workflow's stable id and its name, not empty |
| `definition` | what runs: `nodes` and `edges` (required) and `parameters` |
| `execution` | `mode` (`manual`, `hybrid`, `reactive`), `error_policy` (`fail_fast`), `engine` (`inherit`, `auto`, `pandas`, `polars`), `cache_policy` (`auto`) |
| `presentation` | how it is drawn: the position of each node, groups, annotations and the viewport. It changes no result |
| `export_preferences` | the order in which code is written for it |
| `metadata` | a description |

- Ids of nodes, edges and parameters are unique; labels and positions can change without breaking a connection.
- A parameter has a fixed `type` (`float`, `integer`, `string`, `bool`, `date` as `YYYY-MM-DD`). Its `default` is never
  converted: `"1000"` is not a `float`. A whole number is a valid `float`. `null` needs `"nullable": true`.
- Sections other than `definition` are optional, and reading and writing a file changes nothing in it: unknown keys are
  kept. The file holds no data, credentials, permissions or run state.
- The JSON Schema is `databroom.workflow.workflow_schema()`; the checks in Python also cover unique ids and parameter
  types.

## Nodes and ports

| Node `kind` | `config` | Inputs | Output |
|---|---|---|---|
| `source` | `source`: the name of the input data | none | `dataset` |
| `operation` | `operation`, `args`, `kwargs`: a transformation of the catalog | `input` | `result` |
| `combine` | the same, with `concat` or `join` | `left`, `right` (join); `inputs` (concat) | `result` |
| `validation` | the same, with `validate` or `reconcile` | `input` and one `ref:<alias>` per referential check; `left`, `right` (reconcile) | `result` |
| `subpipeline` | `pipeline`: a [pipeline document](pipelines.md), kept inside the node | `input` and one `ref:<alias>` per dataset it needs | `result` |
| `output` | `name`: the name of the result | `input` | none |

- An operation is the catalog's, with the parameters it has everywhere else. A parameter that names another dataset is
  not written in `config`: it comes from a connection (`left`, `right`, `inputs`, `ref:<alias>`). `output=` is not used:
  the result of a node is its port. Own functions and macros are not nodes yet.
- A subpipeline asks for a `ref:<alias>` for every dataset its steps read, unless an earlier step makes it or the
  document pins a file for it (a `datasets` entry with `sha256`).
- Every output can feed several connections. An input takes one, except a variadic one (`concat`), which takes two or
  more, each with its own `order`: the position of the nodes on the canvas means nothing.
- Port types: `dataset` and the scalar types `float`, `integer`, `string`, `bool`, `date`. An `integer` can go where a
  `float` is taken; nothing else is converted. `bindings` are refused (`unsupported_capability`) until parameters can
  be bound.

```python
workflow.describe_nodes()          # node kinds; operations with their ports, engines and translations
workflow.port_types()              # [{"name": "float", "accepts": ["float", "integer"]}, ...]
workflow.node_ports(node)          # the ports of a configured node (some depend on its config)
```

## Checking and order

```python
problems = workflow.check_graph(flow)     # every problem, each with code, node_id and edge_id; [] can run
workflow.validate_graph(flow)             # raises the first one
workflow.plan_nodes(flow)                 # node ids in the order they run
workflow.plan_nodes(flow, scope="until", targets=["n_join"])
workflow.descendants(flow, ["n_filter"])  # what depends on a node
```

- A file can be saved while its graph still has problems; it cannot run.
- `plan_nodes` scopes: `all`; `until` and `selection` (the targets and what they need); `branch` (the targets,
  everything that depends on them and what all of that needs). The order is topological and ties go by node id, so it
  does not depend on how the file lists the nodes.
- `check_graph(flow, node_ids=plan)` checks only what is going to run, so an unfinished branch does not stop another.
- Columns and values are checked when a node runs, not here.

## Errors

`workflow.WorkflowError` is a `ValueError` with a `code` and, when it is about one of them, its `node_id` and
`edge_id`:

| Where | Codes |
|---|---|
| Reading the file | `invalid_format`, `unsupported_version` (a newer format), `duplicate_id`, `incompatible_type` (a parameter's default) |
| Nodes | `unsupported_node`, `unsupported_capability`, `unknown_operation`, `invalid_config` |
| Connections | `unknown_node`, `unknown_port`, `incompatible_type`, `port_in_use`, `missing_input`, `ambiguous_order`, `cycle` |
| Planning | `invalid_request` |
