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

## Errors

`workflow.WorkflowError` is a `ValueError` with a `code` and, when it is about one node, its `node_id`:
`invalid_format`, `unsupported_version` (a newer format), `duplicate_id`, `incompatible_type`.
