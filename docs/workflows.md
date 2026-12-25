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
  "execution": {"mode": "hybrid", "error_policy": "fail_fast", "engine": "inherit", "cache_policy": "auto",
                "limits": {"memory_mb": 1024, "parallel": 2}},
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
| `execution` | `mode` (`manual`, `hybrid`, `reactive`: when an interface runs it while it is edited; `run_workflow` runs it when it is called), `error_policy` (`fail_fast` or `fail_branch`: [when a node fails](#when-a-node-fails)), `engine` (`inherit`, `auto`, `pandas`, `polars`), `cache_policy` (`auto`, `memory`, `disk`, `off`: [where results may be kept](#cache)), `limits` (`memory_mb`, `disk_mb`, `parallel`: [what a run may use](#limits)) |
| `presentation` | how it is drawn: the position of each node, [groups and annotations](#groups-and-annotations) and the viewport. It changes no result |
| `export_preferences` | the order in which [its code](#the-order-of-the-script) is written |
| `metadata` | a description |

- Ids of nodes, edges and parameters are unique; labels and positions can change without breaking a connection.
- A [parameter](#parameters) has a fixed `type` (`float`, `integer`, `string`, `bool`, `date` as `YYYY-MM-DD`). Its
  `default` is never converted: `"1000"` is not a `float`. A whole number is a valid `float`. `null` needs
  `"nullable": true`.
- Sections other than `definition` are optional, and reading and writing a file changes nothing in it: unknown keys are
  kept. The file holds no data, credentials, permissions or run state.
- The JSON Schema is `databroom.workflow.workflow_schema()`; the checks in Python also cover unique ids and parameter
  types.

## Groups and annotations

What a canvas draws besides the nodes. It computes nothing: it creates no connection and is not part of
`semantic_digest`.

| In `presentation` | Each item | Keys |
|---|---|---|
| `groups` | a frame around nodes and annotations | `id`; `label`, `color`, `collapsed`, `position`, `size`, `nodes`, `annotations` (ids of its members) |
| `annotations` | a sticky note, a block of Markdown or the comment of a node | `id`, `type` (`note`, `markdown`, `comment`); `text`, `color`, `position`, `size`, `node` (of a comment) |

- Positions are `{"x", "y"}` on the canvas, those of the members of a group too; sizes are `{"width", "height"}`
  above 0.
- A color is a name (`gray`, `blue`, `green`, `amber`, `red`, `violet`): each theme draws its own.
- A member or a commented node that is not in the workflow is ignored. Another `type` of annotation is kept.

## Nodes and ports

| Node `kind` | `config` | Inputs | Output |
|---|---|---|---|
| `source` | `source`: the name of the input data | none | `dataset` |
| `operation` | `operation`, `args`, `kwargs`: a transformation of the catalog | `input` | `result` |
| `combine` | the same, with `concat` or `join` | `left`, `right` (join); `inputs` (concat) | `result` |
| `validation` | the same, with `validate` or `reconcile` | `input` and one `ref:<alias>` per referential check; `left`, `right` (reconcile) | `result` |
| `custom` | `operation` (`custom_function` or `macro`), `kwargs`: one of [your own operations](custom-operations.md), carried whole | `input` | `result` |
| `subpipeline` | `pipeline`: a [pipeline document](pipelines.md), kept inside the node | `input` and one `ref:<alias>` per dataset it needs | `result` |
| `value` | `measure`, `column`, `type`: [one value](#values-of-other-nodes) taken out of a table | `input` | `value` |
| `if` | `condition`: [which branch runs](#choosing-a-branch) | `input` | `true`, `false` |
| `switch` | `mode` (`value` or `conditions`) and `cases` | `input` | one `case:<id>` per case, `other` |
| `select` | `optional`, `expected_columns`: [the branch that ran](#bringing-branches-together) | `inputs`, two or more | `result` |
| `assert` | `checks`: [rules the table has to meet](#rules-a-table-has-to-meet) | `input` and one `ref:<alias>` per referential rule | `data`, `report` |
| `for_each` | `over`, `variable`, `body`: [a graph that runs once for each group, value or table](#repeating-part-of-a-workflow) | `input` (`inputs` over tables) and one `table:<name>` per table that is the same in every round | one `out:<node id>` per thing it gives, `summary` |
| `loop_input` | `input` (`round` or `table:<name>`): the data of the round. Only inside a loop | none | `dataset` |
| `collection` | `name`, `as`, `type`: [a value of each round](#collections). Only inside a loop | none | none |
| `show` | `text`, `rows`: [something to read in the record of the run](#showing-something) | `input`, optional | none |
| `output` | `name`: the name of the result | `input` | none |

- An operation is the catalog's, with the parameters it has everywhere else. A parameter that names another dataset is
  not written in `config`: it comes from a connection (`left`, `right`, `inputs`, `ref:<alias>`). `output=` is not used:
  the result of a node is its port.
- A `custom` node carries the whole definition (`kwargs`: `name`, `source`, `params` of a function, or `definition`,
  `params` of a macro). Checking it reads the code and never runs it.
- A node can have a `label`; like positions, it is not part of what the workflow computes.
- A node can have a `snapshot`: the file with the table it gives [instead of computing it](#snapshots).
- Every output can feed several connections. An input takes one, except a variadic one (`concat`), which takes two or
  more, each with its own `order`: the position of the nodes on the canvas means nothing.
- Port types: `dataset`, the scalar types `float`, `integer`, `string`, `bool`, `date`, and the
  [collections](#collections) of them, `list<string>` or `dict<string,float>`. An `integer` can go where a `float` is
  taken; nothing else is converted. A scalar or a collection does not go through a connection: the node that uses it
  says so in its [`bindings`](#bindings).

```python
workflow.describe_nodes()          # node kinds; operations with their ports, configurable params, engines and translations
workflow.port_types()              # [{"name": "float", "accepts": ["float", "integer"]}, ...]
workflow.node_ports(node)          # the ports of a configured node (some depend on its config)
workflow.node_bindings(node)       # what it can take from somewhere else: its parameters, with types, and names
```

An operation's `params` are the ones its node is configured with: the parameters that name other datasets come from
connections, and `output` is the node's `result` port. Their types and texts are in the operation registry.

## Parameters

A parameter is a value of a fixed type with a name: nodes use it, and a run can change it without changing the workflow.

```json
{"id": "min_balance", "type": "float", "default": 1000, "min": 0, "description": "Smaller loans are left out"}
```

| Key | What it says |
|---|---|
| `id`, `type` | its name and its type, which does not change with its value |
| `default` | the value it has when nobody gives another |
| `nullable` | it can be `null`, and is when no one gives it a value |
| `required` | with `nullable`: someone has to say that it is `null` |
| `min`, `max` | limits, both included, of a `float`, an `integer` or a `date` |
| `choices` | the only values it can have (not for `bool`) |
| `locked` | a run cannot change it |
| `description` | what it is for |

```python
result = workflow.run_workflow(flow, inputs=inputs, parameters={"min_balance": 5000},
                               project_parameters=[{"id": "min_balance", "type": "float", "default": 2000}],
                               global_parameters=[{"id": "cutoff", "type": "date", "default": "2026-12-31"}])
result.parameters          # [{"id": "min_balance", "type": "float", "value": 5000, "level": "run"}, …]
result.nodes["n"].values   # {"low": 5000}: the values the bindings of each node gave it
```

```bash
databroom workflow run monthly.json --param min_balance=5000 --param cutoff=2026-12-31
databroom workflow run monthly.json --params-file december.json      # {"min_balance": 5000, "cutoff": "2026-12-31"}
```

The value is the nearest one there is: the one of the run, the `default` of the workflow, the one of the project and
the one of the computer (`"global"`). The last two are lists of declarations that whoever runs the workflow gives, and
are only read.

- The workflow declares every parameter it uses. One that only the project has does not exist for it
  (`unknown_parameter`): declare it without a `default` to take its value from outside.
- The declaration of the workflow is the rule for the value, wherever it comes from: it has to be of its type
  (`incompatible_type`) and within its limits (`invalid_value`). It is never converted.
- When a node that is going to run uses one without a value, nothing runs (`missing_parameter`).
- `parameter_values(flow, …)` says what each one is worth, or why it cannot be used, and `resolve_parameters(flow, …)`
  gives the workflow with the values in its nodes: what a run with them computes. They take the same arguments.
- Changing a value makes old only the nodes that use it and what depends on them.
- Values are written in the workflow and in the record of each run: a password is not a parameter.

### Bindings

`bindings` says which values of a node come from somewhere else, by where they go:

```json
{"id": "n", "kind": "operation",
 "config": {"operation": "filter_rows", "kwargs": {"where": "balance > low and balance < high"}},
 "bindings": {"low": {"parameter": "min_balance"}, "high": {"expression": "min_balance * 10"}}}
```

| From | What it is |
|---|---|
| `{"value": 1000}` | a constant. A date says its type: `{"value": "2026-12-31", "type": "date"}` |
| `{"parameter": "min_balance"}` | a parameter of the workflow |
| `{"node": "n_max"}` | the [value another node gives](#values-of-other-nodes). With `"port": "out:<node id>"`, a [collection](#collections) that a loop gives |
| `{"measure": "sum", "column": "balance", "type": "float"}` | a measure of the table that the node itself gets, with the measures of a `value` node. Only for `if`, `switch`, `assert` and `show` |
| `{"expression": "min_balance * 1.1"}` | an [expression](operations.md#expression-language) whose names are parameters; it has no columns nor values of nodes |

It goes to one of two places:

- **A parameter of the operation** that holds one value: a number, a text, a column, an option, true or false. Also a
  field of a function or a macro. One that holds several takes a [collection](#collections). It is left out of `kwargs`: a value and a binding for the same thing are a problem
  (`invalid_config`).
- **A name in the expressions of the node**: in a condition, in the formulas of `derive`, in the rules of `case_when`
  and `validate`, in any `{"expr": …}`, and in all of those of the steps of a subpipeline. There, that name is the value
  and not a column. `` `low` `` and `col("low")` are always the column. In the structured form of a condition, names are
  only read inside `{"expr": …}`.

A value is always a value. A text goes into an expression as a text between quotes, whatever it says, so it cannot
change what the expression does; a whole condition or a formula cannot come from a binding.

- An `integer` can go where a `float` is taken, and nothing else changes of type. A `date` goes into expressions, and
  where the operation makes a formula of the value. When an expression gives a number without decimals, it can be an
  `integer`.
- A binding that nothing uses is a problem (`invalid_config`), and so is one of a source, a `value` node or an output.
- A name says nothing by itself: a parameter is used only where a binding says so.
- A node with bindings cannot be put in a subpipeline (`bound_values`).

### Values of other nodes

A `value` node takes one value out of a table, for others to use:

```json
{"id": "n_max", "kind": "value", "config": {"measure": "max", "column": "balance", "type": "float"}}
```

- `measure`: `only` (the one of a table with one row), `min`, `max`, `sum`, `mean`, `median`, `std`, `var`, `first`,
  `last`, `count` (those that are not missing), `nunique` or `size` (how many rows there are, without a `column`).
- The value has to be of its `type`. When it is not, or there is none (an empty table), the node fails and what uses it
  does not run.
- The node that uses it depends on it as on any other: it goes after it, it is old when it changes, and they can make a
  `cycle`. It is not in `edges`: only the binding says it.
- `result.nodes["n_max"].value` is the value, and `result.data("n_max")` the table of one row that holds it. In a
  preview it comes from the first rows, so what uses it is `approximate` too.
- It can be [frozen](#snapshots). It has no `fallback`: no table can take the place of a value.

## Choosing a branch

An `if` or a `switch` looks at the whole table, gives it as it is through one of its outputs, and what is connected to
the others does not run. It never splits the rows: for that, use two filters.

```json
{"id": "enough", "kind": "if", "config": {"condition": "n_rows > 0 and total > low"},
 "bindings": {"n_rows": {"measure": "size", "type": "integer"},
              "total": {"measure": "sum", "column": "balance", "type": "float"},
              "low": {"parameter": "min_total"}}}
```

- A condition is an [expression](operations.md#expression-language) whose names are all in `bindings`: it has no columns.
- An `if` has the outputs `true` and `false`. A `switch` has one per case, `case:<id>`, and `other`:

```json
{"id": "by_segment", "kind": "switch",
 "config": {"mode": "value", "cases": [{"id": "c1", "label": "Companies", "values": ["SME", "Corporate"]},
                                       {"id": "c2", "values": ["Retail"]}]},
 "bindings": {"value": {"parameter": "segment"}}}
```

```json
{"id": "by_size", "kind": "switch",
 "config": {"mode": "conditions", "cases": [{"id": "c1", "label": "Large", "condition": "n_rows > 100000"},
                                            {"id": "c2", "label": "Medium", "condition": "n_rows > 1000"}]},
 "bindings": {"n_rows": {"measure": "size", "type": "integer"}}}
```

| `mode` | How it chooses | What it refuses |
|---|---|---|
| `value` | The case that has the value of the binding `value`, compared as it is: a text, an integer, a date, true or false | A decimal number (use conditions), a value in two cases, values of another type |
| `conditions` | The first case, in their order, whose condition is met. The others that are met too are in `decision["also"]` | Two cases with the same condition |

- When no case is met, it is `other`. An output can be left without connections in an `if`, and the workflow ends there.
  In a `switch`, the node fails when it has to go through `other` and nothing is connected to it, and says the value.
- **What is missing is not false.** When a value that the condition needs is missing (the maximum of an empty table) the
  node fails. `is_null(x)` and `coalesce(x, y)` say what to do then.
- `result.nodes["by_size"].decision` is `{"port": "case:c1", "also": ["case:c2"]}`, and `.values` what it looked at.
- `graph_notices(flow)` lists what can be a mistake without being one: `choices_without_case`, for the `choices` of a
  parameter that no case of a `switch` has (in its `values`).
- They have no engine, no `on_error` and no `snapshot`. What follows the output that was chosen is not computed again
  when only the condition changes.

### What is left out

A node that lacks something it needs because a decision chose another output is `skipped`, and so is what only feeds
nodes that are skipped: it is not computed. It is not a failure: it does not stop the run, is not tried again and uses no
`fallback`.

- `result.nodes[…].omitted_by` says which decision it was and what it chose: `{"node": "enough", "port": "false"}`.
- An output that is skipped is in `result.skipped_outputs` and is not published: a file that was there stays as it was.
  The command line says so.
- Files that only a skipped source needs do not have to be there.
- Decisions run before what only their branches need. That is part of the order that `plan_nodes` gives.
- A preview (`mode="preview"`) that is asked for one node of a branch that is not chosen runs it as if it were, to work on
  it, and its `omitted_by` says that a full run would not. A preview decides with the first rows: when the condition
  measures the table, the node has the warning `decided_on_sample`.

### Bringing branches together

A `select` gives the table of the only one of its inputs that ran:

```json
{"id": "either", "kind": "select",
 "config": {"optional": false, "expected_columns": [{"name": "loan_id", "type": "integer"}, {"name": "fee", "type": "float"}]}}
```

- When several ran, it fails and says which ones: it never chooses. When none did, it fails, or it is `skipped` with
  `"optional": true`. It is skipped too when the decision of its branches was in a branch left out.
- A branch that failed is not one that was left out: the `select` is `blocked`.
- `result.nodes["either"].branches` is `{"used": ["retail"], "missing": ["companies"]}`.

A `concat` with `"allow_skipped": true` in its `config`, beside `kwargs`, joins the tables of the branches that ran.
Without it, it is skipped when one is missing. With none, it is skipped.

`expected_columns`, in a `select` or in such a `concat`, are the columns the result has whichever branch ran, first and in
that order; any other goes after them. One that is not there is added with all its values missing. One of another type
makes the node fail, because nothing is converted. The types are those of the rule `dtype`: `numeric`, `integer`,
`float`, `text`, `boolean`, `datetime`, `category`.

## Rules a table has to meet

An `assert` stops the workflow when its table does not meet a rule that matters, and gives it as it is when it does:

```json
{"id": "ready", "kind": "assert",
 "config": {"checks": [
   {"type": "table", "name": "It has rows", "expr": "n_rows > 0", "severity": "critical"},
   {"type": "unique", "columns": ["loan_id"]},
   {"type": "not_null", "column": "balance", "limits": {"warning": 1, "critical": 5}},
   {"type": "in_set", "column": "segment", "values": ["Retail", "SME"], "limits": {"info": 0}}]},
 "bindings": {"n_rows": {"measure": "size", "type": "integer"}}}
```

- The rules are those of [`validate`](operations.md), with `limits` in place of `max_failed_pct`: the percentage of rows
  that may fail before each severity. Without `limits`, it is `{"critical": 0}`.
- A rule of the type `table` is a condition about the whole table, as that of an `if`, and says its `severity`
  (`critical` without it).
- The names in `bindings` can also be used in the rules about rows, as in `validate`.

| Severity | What it does |
|---|---|
| `info` | It is only written down |
| `warning` | The run goes on, and `result.warnings` says it |
| `critical` | The node fails (`checks_failed`), and what comes after follows [its rule](#when-a-node-fails) |

- All the rules are checked, also after one that stops the node. `result.nodes["ready"].checks` has what each one gave:
  `check` (its position), `name`, `type`, `columns`, `limits`, `passed`, `severity`, `n_rows`, `n_failed`, `pct_failed`,
  `reason` and `values`.
- A rule that cannot be checked, because a column is not there or is of another type, is **not met**, at the most serious
  of its limits, and `reason` says why.
- On an empty table no row fails, so only a rule about the table can stop it: the first one of the example.
- `result.failing_rows("ready", 2, limit=100)` gives the rows that do not meet the rule in that position.
- The output `report` is a table with one row per rule. It can go to an output, to be published, or to any other node.
  When the node fails nothing comes out of it, but `result.data("ready", port="report")` still gives it.
- It cannot be tried again (it would say the same) nor go on with the table it refused (`"fallback": "input"`).
  `"fallback": "connection"` uses the other table connected to it.
- In a preview the rules look at the first rows. One that would stop a full run is the warning `checks_failed`, and the
  table goes on, so that the rest can be worked on.
- When only the rules change, nothing that was made from the table is computed again.

## Repeating part of a workflow

A `for_each` has a graph of its own inside, its `body`, and runs it once for each group of rows, value or table. What
its rounds give comes out together:

```json
{"id": "by_segment", "kind": "for_each",
 "config": {"over": {"kind": "groups", "column": "segment", "type": "string"}, "variable": "segment",
            "tables": ["rates"], "max_rounds": 100, "on_round_error": "stop",
            "body": {
  "nodes": [
    {"id": "rows", "kind": "loop_input", "config": {}},
    {"id": "rates", "kind": "loop_input", "config": {"input": "table:rates"}},
    {"id": "due", "kind": "combine", "config": {"operation": "join", "kwargs": {"on": ["product"]}}},
    {"id": "all", "kind": "output", "config": {"name": "Due", "round_column": "segment"}}],
  "edges": [
    {"id": "e1", "from": {"node": "rows", "port": "dataset"}, "to": {"node": "due", "port": "left"}},
    {"id": "e2", "from": {"node": "rates", "port": "dataset"}, "to": {"node": "due", "port": "right"}},
    {"id": "e3", "from": {"node": "due", "port": "result"}, "to": {"node": "all", "port": "input"}}]}}}
```

| `over` | The rounds |
|---|---|
| `{"kind": "groups", "column", "type"}` | One for each different value of a column, with its rows, in the order they appear. The missing ones are a group too, whose value is `null` |
| `{"kind": "values", "type", "values"}` | One for each value of a list, with the whole table |
| `{"kind": "tables", "names"?}` | One for each table connected to `inputs`, in the `order` of its connection. Its value is the name of its source or the id of its node; `names` gives another (`{"<node id>:<port>": name}`) |

- `variable` is the name that the value of the round has inside, as one more parameter:
  `"bindings": {"who": {"parameter": "segment"}}`. The parameters of the workflow are there too. It is of the `type` of
  the column or of the values, and nothing is converted: a column with something else makes the loop fail.
- All the data comes in through the connections of the loop: `input`, or `inputs`, and one `table:<name>` for each of
  `tables`, which are the same in every round. Inside, a `loop_input` gives each of them.
- `max_rounds` (100 without it, up to 10,000): when there would be more, nothing starts and the message says how many.
- Inside go all the other nodes, your own functions and pipelines with the permissions they need anywhere. There are no
  sources (`wrong_place`), no frozen nodes, and **no loop inside a loop** (`nested_loop`): put one after the other, or go
  over a column that joins both.

### What a loop gives

- Each `output` of its body, as the port `out:<node id>`. `shape` says how the tables of the rounds go together:

| `shape` | The table |
|---|---|
| `rows` (without it) | The rows of all the rounds, one after the other in their order. `round_column` is the name of a column with the value of the round. `align` is that of `concat`: `strict` needs the same columns in all, `union` adds the ones missing |
| `columns` | A column for each round, called as its value, with what it has in the column `value` for each different `keys`. Without `keys`, each round gives a table of one row |

- Each `collection` of its body, also as `out:<node id>`: [a value of each round](#collections).
- `summary`: a table with a row for each round: `round`, `value`, `status`, `message`, `shown` and `rows_<name>` for
  each output. It is always there.

The order never depends on which round ends first. A body without an output, a collection or a `show` is a problem
(`nothing_given`). When a [decision](#choosing-a-branch) inside leaves an output out in some rounds, it has the others;
if it does in all of them, that output gives nothing and what follows it is [left out](#what-is-left-out); when no output
gives anything, the loop fails.

What the nodes of a loop warn of is a warning of the loop, once for each node and code, with the `node` and its `rounds`:
how many (`count`) and the first `values`.

A table without rows has no groups: the loop gives its outputs without rows, with the columns that its nodes give without
data. If one of them cannot work without data, the loop fails and says which.

### How the rounds go

- `result.nodes["by_segment"].rounds` has `total`, the `values`, what became of those that `ran` (`number`, `value`,
  `status`, `message`, `node`, `checks`, `rows`, `shown`) and the outputs that gave nothing (`left_out`); `.outputs` what came out
  by each port. `on_round=` is called with the id of the loop, how many rounds are done and how many there are.
- With `"on_round_error": "stop"` (without it), a round that fails stops the loop, and the message says which round and
  which node. With `"continue"` the others go on: the loop gives what they gave, the run is `partial`, and its outputs
  are written only with `allow_partial`. A node that fails takes its whole round with it. When all fail, so does the
  loop. A loop has no `on_error`; its nodes have theirs.
- Rounds share the [limits](#limits) of the run: as many nodes at once as `parallel` says, in all the rounds together.
- Each round is kept in the [cache](#cache) on its own: when the rows of a group change, only its round is computed again.
- A loop works in one [engine](#engines), which is the one of its nodes unless they set another.
- A preview runs a single round: the first one, or that of `loop_rounds={"by_segment": "Retail"}`.
- A loop can be [frozen](#snapshots) when it gives a single table and nothing uses its `summary`. Its nodes cannot.

```python
result.data("by_segment", port="Due")                       # by the name of the output, or by its port
result.data("by_segment", port="Due", round_number=2)       # only the rows of a round
result.round_tables("by_segment", "Due")                    # {"Retail": table, "SME": table}; form="list" or "tuple"

inside = workflow.run_round(flow, "by_segment", inputs=inputs, loop_rounds={"by_segment": "SME"})
inside.nodes["due"].rows, inside.data("due"), inside.loop   # the nodes inside, in one round
workflow.run_round(flow, "by_segment", inputs=inputs, targets=["due"])   # up to there: the rest can be unfinished
workflow.loop_body(flow, "by_segment")                      # what is inside, as a workflow to look at
```

### Collections

A `collection` takes one value in each round, and the loop gives all of them together:

```json
{"id": "tops", "kind": "collection", "config": {"name": "Tops", "as": "dict", "type": "float"},
 "bindings": {"value": {"node": "n_max", "port": "value"}}}
```

`as` is `list`, `tuple`, `set` (without repeated values, in the order they came) or `dict` (the value of the round and
the one it gave). `type` is that of the values. `result.collection("by_segment", "Tops")` is the real `list`, `tuple`,
`set` or `dict`; in the record of the run it says what it is: `{"as": "dict", "key_type": "string", "type": "float",
"items": [["Retail", 300.0], ["SME", 500.0]]}`.

Another node takes it with `{"node": "by_segment", "port": "out:tops"}`:

| Collection | Where it goes |
|---|---|
| `list`, `tuple`, `set` | A name used with `in` (`segment in known`; a missing value is never in it), a parameter that lists columns, `dtypes`, `edges` and `labels`, and a list of a function of yours |
| `dict` | The mapping of `replace_values`, `rename_columns` and `cast_types`, and a dictionary of a function of yours |

It does not go into a decision nor into the rules of an `assert`.

## Showing something

A `show` says something in the record of the run, as a `print`:

```json
{"id": "note", "kind": "show",
 "config": {"text": "{segment}: {n:,} loans, {total:,.2f} in all", "rows": 5},
 "bindings": {"segment": {"parameter": "segment"}, "n": {"measure": "size", "type": "integer"},
              "total": {"measure": "sum", "column": "balance", "type": "float"}}}
```

- `text` has the value of each name between braces, all of them in `bindings`. `:,`, `:.2f`, `:,.1f` and `:.0%` say how a
  number is written; `{{` is a brace. `rows` (up to 50) are the first rows of its table. It needs one or the other.
- `result.nodes["note"].shown` is `{"text", "table"}`, and the command line writes it. In a loop it is said in each
  round (`rounds["ran"][0]["shown"]`), and a loop whose body only shows something is valid.
- It gives nothing to other nodes, and has no engine, no `on_error` and no `snapshot`.

## Subpipelines

A `subpipeline` node holds a copy of a linear pipeline: changing the file it came from changes nothing in the node.

- It asks for a `ref:<alias>` for every dataset its steps read, unless an earlier step makes it or the document pins a
  snapshot for it (a `datasets` entry with `path` and `sha256`). Other entries of `datasets` are not read: the dataset
  has to be connected.
- A pinned snapshot's relative path counts from the folder of the workflow file, and its digest is checked. A missing
  file stops the run before it starts (`unresolved_source`).
- Pipelines have no step that runs another pipeline or a workflow, so subpipelines cannot nest or call themselves.
- To know which file it came from, or to follow it, make it from a [component](#components).

```python
flow, node_id = workflow.collapse_to_subpipeline(flow, ["n_filter", "n_join", "n_total"], label="Totals")
```

makes one node of a chain of `operation`, `combine`, `validation`, `custom` and `subpipeline` nodes, each feeding the
main input of the next (`input`, `left`, or the first of `inputs`), where only the result of the last one is used
outside. The comments of the nodes become the one of the new node. What the chain read from other connections becomes
`ref:<alias>` inputs, named after their sources. Anything else is refused: `not_linear`, `mixed_engines` when some of
the nodes have an engine of their own that is not that of the others, `own_error_rule` when one says what to do when
it fails, or `conflicting_datasets` when two different
datasets would get the same name.

## Components

A pipeline, a function or a macro that is kept to be used again is a *component*. A `subpipeline` or `custom` node made
from one says so in `component`, and how it follows it:

```json
{"id": "clean", "kind": "subpipeline", "config": {"pipeline": {"format": "databroom-pipeline", "version": 2, "steps": []}},
 "component": {"id": "pl_4c1f…", "mode": "pinned", "digest": "9c…", "name": "Clean customers"}}
```

| | The node carries | When the original changes |
|---|---|---|
| no `component` | a copy of its own | nothing: nobody knows where it came from |
| `"mode": "pinned"` | that version, checked with `digest` (`component_changed` when it is another) | nothing, until another version is chosen |
| `"mode": "live"` | nothing of it; `digest`, optional, is the last version that was reviewed | it uses the new one |

```python
version = workflow.read_component("clean_customers.json")       # a pipeline or a macro (.json), or a function (.py)
flow = workflow.use_component(flow, "clean", version, component_id="pl_4c1f", name="Clean customers")
flow = workflow.use_component(flow, "clean", version, component_id="pl_4c1f", mode="live")
flow = workflow.use_component(flow, "clean", version)           # an independent copy

result = workflow.run_workflow(flow, inputs=inputs, components={"pl_4c1f": version})     # the latest one
result.nodes["clean"].component      # {"id": "pl_4c1f", "name": "Clean customers", "mode": "live", "digest": "9c…"}
```

```bash
databroom workflow run monthly.json -i loans=loans.csv --component pl_4c1f=clean_customers.json -o out_totals=totals.csv
```

- A pinned node needs nothing but the workflow file to give the same again. A live one is not run without its latest
  version (`unresolved_component`): an old one is never used in its place. Every run says which version each node used,
  so the one of a live node can be pinned later to have that result again.
- A version is told by its content (`component_digest`): the steps with their comments and the `sha256` of the data
  they carry, the text of a function, the document of a macro. Where its files are is not part of it. The digest says
  that the content is that version, not that it can be trusted: the code of a function still needs
  [permission](#running).
- `use_component` changes only what comes from the component. The name of the node, its engine, its rules, the values of
  its fields that are still there and **all its connections** stay: a version that asks for another dataset, or no
  longer for a connected one, is `missing_input` or `unknown_port` in `check_graph`, and the node does not run until it
  is corrected. A live node whose latest version lost a field that has a value is `invalid_config`.
- `resolve_components(flow, components)` gives the workflow with its live nodes pinned at those versions: what a run
  computes, to check it (`check_graph`), or to send it to someone who does not have the components.
- `compare_components(before, after)` says what changes between two versions: steps, data they carry, datasets they ask
  for, fields and lines of code.
- A frozen node does not need its component. A live one cannot be put in a subpipeline (`live_component`).
- A component carries all it uses and no step runs another one, so none can be made from itself.

## Checking and order

```python
problems = workflow.check_graph(flow)     # every problem, each with code, node_id and edge_id; [] can run
workflow.validate_graph(flow)             # raises the first one
workflow.plan_nodes(flow)                 # node ids in the order they run
workflow.plan_nodes(flow, scope="until", targets=["n_join"])
workflow.descendants(flow, ["n_filter"])  # what depends on a node
```

- A file can be saved while its graph still has problems; it cannot run.
- That a source has no data or a parameter no value is not a problem of the graph: it is said when it runs.
- The connections of a node whose `config` is still wrong (an operation without its parameters) are checked too,
  on the ports its operation has whatever they are.
- `plan_nodes` scopes: `all`; `until` and `selection` (the targets and what they need); `branch` (the targets,
  everything that depends on them and what all of that needs). The order is topological and ties go by node id, so it
  does not depend on how the file lists the nodes.
- `check_graph(flow, node_ids=plan)` checks only what is going to run, so an unfinished branch does not stop another.
- Columns and values are checked when a node runs, not here.

## Running

```bash
databroom workflow run monthly.json --input loans=loans.csv --input clients=clients.csv \
    --output out_totals=totals.parquet
```

```python
result = workflow.run_workflow(flow, inputs={"loans": "loans.csv", "clients": clients_dataframe},
                               base_dir="folder/of/the/file")
result.status                        # "success", "partial", "failed" or "cancelled"
result.nodes["joined"].rows          # status, rows, columns, engine, seconds, message of every node
result.data("joined", limit=100)     # a copy of its rows
workflow.publish_outputs(result, {"out_totals": "totals.parquet"}, overwrite=False)
```

- A graph that needs a node of a kind this version cannot run is refused (`unsupported_capability`) before anything
  runs.
- `scope` and `targets` are those of `plan_nodes`: only what they need is checked, resolved and computed.
- Each node runs after those it depends on, and two that do not depend on each other can run at the same time
  ([limits](#limits)). The first one that fails stops the run, unless the workflow says
  [something else](#when-a-node-fails). `cancel=` (a function) gives the run up before the next node, or the next step of a source.
- `keep="results"` holds only the outputs, the `targets`, the ends of the branches and what a node that failed was
  given; every other table is let go when the last node that uses it is done. By default (`"all"`) the result holds them
  all. `result.kept("joined")` says where the rows of a node are (`"result"`, `"memory"`, `"disk"` or `None`), and
  `result.data` raises `not_kept` when they are nowhere: run up to that node to have them again.

### The data of a source

A source takes the input with its node id or, else, with its `config.source` name; without one, its
`config.definition`. An input no source has is refused, and a source that cannot be found stops the run before it
starts (`unresolved_source`). Each one is a table (pandas or polars), a file path, a snapshot or a definition:

```json
{"path": "loans.csv", "read_options": {"sep": ";"}, "sha256": "…",
 "steps": [{"function": "filter_rows", "kwargs": {"where": "balance > 0"}}],
 "datasets": {"clients": {"path": "clients.csv"}}}
```

`steps` is the history the file goes through, as in a [pipeline](pipelines.md), and `datasets` the files those steps
read. A file, table or snapshot given for a node with a definition goes through that history too, as when you run a
pipeline on new data; a definition given as input replaces both. A relative path in the document counts from the folder
of the workflow file (`base_dir`).

`"state"` in the node's `config` says how much of the history is applied:

| `state` | What the source gives |
|---|---|
| `"current"`, or nothing | The data after the whole history |
| `"original"` | The file without its history |
| `{"step": "st_4"}` | The data after the step with that `id`. The steps after it, and what only they read, do not count; a change in one before it does |

A step that is not in the history stops the run before it starts (`unresolved_source`): the data of another moment is
never given in its place. Pickle files are not read from a workflow. A history that
uses your own functions runs them only when your code [allows it](custom-operations.md)
(`databroom workflow run --trust-code`).

Your own Python functions run under the same rule wherever they are: in a source's history, a `custom` node or a
subpipeline. A node that runs one is never taken from the cache, nor is anything made from it, so a permission is asked
again every time. A macro has no code and needs none.

### Engines

Each node works in the engine set closest to it:

1. the node: `"engine"` in its `config`;
2. for a source, the dataset it reads: `"engine"` in its definition;
3. the workflow: `execution.engine`, or the `engine=` of the run (`--engine`), which takes its place;
4. `default_engine=`: the setting of whoever runs it (in Databroom GUI, the project's and then the general one).

`inherit`, or nothing, means the next one; when nothing sets it, it is `auto`. An output gives the table it gets.

- `pandas`, `polars`: the node works in that engine and its inputs are converted to it.
- `auto`: a file is opened [as everywhere in Databroom](public-api.md), a table in memory stays as it is, and any other
  node works in the engine of its first input (`left`, the first of `inputs`, `input`): the others are converted to
  it. Data never changes engine because of its size or to go faster.

`result.nodes[…].engine` is the engine a node worked in and `conversions` the inputs that were converted for it
(`{"port", "node", "from", "to", "rows"}`; for a table given to a source, `node` is `None`). The command line lists
them. The rows are the same in both engines; the types have each engine's names. `resolve_engines(flow)` gives the
setting of every node and where it comes from without running anything. A step made for one engine inside a node (a
function of yours) still converts the table before and after itself, and that is not listed.

### When a node fails

`execution.error_policy`, or `error_policy=` / `--error-policy` in its place, says what happens to the rest:

- `fail_fast` (by default): the run stops. What depends on the node is `blocked`, the rest `not_run`, and the run is
  `failed`, without outputs. A node that was running at the same time stops before its next step (`not_run`) or, if it
  has no more, ends as usual.
- `fail_branch`: what depends on the node is `blocked` and everything else goes on. The run is `partial` when at least
  one branch got to its end (`outputs` has the ones that finished) and `failed` when none did.

A node can also have its own rule, which comes first:

```json
{"id": "n_loans", "kind": "source", "config": {"source": "loans"},
 "on_error": {"retries": 3, "wait_seconds": 10, "fallback": "connection"}}
```

| Key | What it does |
|---|---|
| `retries` | Try again up to that many times (0 to 10), only after an error that may go away: a file in use, a disk or a network that does not answer (any `OSError`). An error of the data is never tried again: it would be the same |
| `wait_seconds` | How long it waits before each one (0 to 300; 1 when it is not there). The run can be cancelled meanwhile |
| `safe_to_repeat` | `true`: your own code can run more than once. A node that runs a function of yours needs it to have `retries` (`invalid_config` without it), because the function may have sent or written something before failing; any error of the function is then tried again |
| `fallback` | What takes the place of its result when it fails: `"input"`, its main input as it came (the step is passed over; not for a source), or `"connection"`, the table connected to its additional port `fallback` |

- A file that is not there is refused before running (`unresolved_source`), unless its node has a rule or the run goes on
  with the other branches: then it is that node which fails, and can be tried again or replaced.
- The node of a `fallback` connection runs before, whether it is needed or not, and its own failure is one like any
  other: with `fail_fast` it stops the run; with `fail_branch` the node that has it as its fallback goes on, and only
  fails if it needed it. A fallback is for the node's own failure, not for one before it.
- A failure is never hidden: `result.nodes[…].failures` lists each one (`message`, `type`, `seconds`), also when the node
  worked in the end, and `fallback` says what was used (`{"kind", "node"}`). The command line says both.
- A fallback is never kept in the cache as the result of the node, and changing it makes the node and what follows
  old, like any change of what is computed. `retries` changes nothing of that.
- Outputs have no rule, nor have `if`, `switch` and `select`; an `assert` can only have a `fallback` of the kind
  `"connection"`. A node with a rule cannot be put in a subpipeline (`own_error_rule`).
- A node that a decision [left out](#what-is-left-out) is `skipped`, and not a failure.

### The record of a run

`result.to_dict()` is what was done, as JSON and without data: the `digest` of the workflow, when it started and how
long it took, `mode`, `scope`, `engine`, `error_policy`, the `sources` (path, size and date of each file, number of steps
of its history and, in a run with a cache, a `digest` of all its content), every node with its failures and the
version of its [component](#components), and
`artifacts`, the files `publish_outputs` wrote. `databroom workflow run … --report run.json` writes it, also when the run
fails.

### Preview and full runs

`mode="preview"` reads only the first `sample_rows` rows of each source (1000 by default). Every node made from a
source that has more is marked `sample`. When every operation on the way works on each row by itself, those rows are
the ones a full run gives; when one looks at other rows (a join, an aggregation, a ranking, duplicates, your own code)
the node is also marked `approximate`: its result can differ a lot from the real one. A preview is never published.

`progress=` is called with the id of a node and `"running"`, and then its status, to show how a run goes.

### Cache

```python
cache = workflow.MemoryCache(max_bytes=512 * 1024 * 1024)
workflow.run_workflow(flow, inputs=inputs, cache=cache)
```

A node is identified by its configuration, the engine it works in and everything its inputs are made of, down to the contents of the files:
after a change, only the nodes that depend on it are computed again. A source whose history runs your own
functions or macros, and a node that runs a function, are computed every time. Positions, notes and names change nothing
(`semantic_digest(flow)`). `node_digests(flow)` gives that identity node by node, without the contents of the files:
after an edit, the nodes whose digest changed are those whose results are old. A table given in memory has no identity, so nothing made from it is kept.

A result that no longer fits leaves the memory, but it is not old: what is known of it (rows, columns, engine) stays,
and nothing is computed again unless something needs its rows. Then only that part is: from the closest results that are
there. The first to go is what takes the least time to have again for the memory it uses; what is not used any more goes
too, in the end ([measured](benchmarks.md#limits)). Tables that share columns count them once. The cache also makes room
when the computer has less than 1 GB free. `cache.shrink()` applies a lower `max_bytes` at once.

With a `DiskCache`, results are kept as Parquet files too, for another session or for when they left the memory:

```python
cache = workflow.MemoryCache(disk=workflow.DiskCache("folder/of/yours", max_bytes=2 * 1024 ** 3))
```

`execution.cache_policy`, or `cache` in a node, which comes first, says where a result may be:

| Policy | Where |
|---|---|
| `auto` | In memory; on disk too when having it again would take 2 seconds or more, and at least three times what writing it takes |
| `memory` | Never on disk. If it was there, the next run deletes it |
| `disk` | Always on disk too |
| `off` | Nowhere: the node is computed every time, and so is what comes from it. For what does not depend only on its inputs |

- A table comes back from the disk exactly as it was, or it is not written: Parquet changes some pandas types (dates in
  seconds, columns that mix types, numbers kept as objects), and those are computed again. Previews, and what your own
  functions give, are never on disk. There is no pickle.
- Another version of Databroom, pandas, polars or pyarrow does not use what this one wrote. A damaged file counts as if
  it was not there. When there is no room, the least recently used go first; other files in the folder are not touched.
- The folder holds copies of your data: keep it where the data may be, and use only folders you trust, or give
  `DiskCache(…, secret=…)` a key that only you have: what it did not sign is deleted. `cache.disk.clear()`
  empties it, and it can be deleted at any time.
- It is only for speed. To keep a table as it is now, [freeze its node](#snapshots): a snapshot is never deleted to
  make room.

`databroom workflow run … --cache-dir FOLDER` uses one between commands (`--memory-mb`, `--disk-mb`: its limits).

### Snapshots

Connections are live: when a source, an operation or a parameter changes, what depends on it is old, and only that. To
keep a table as it is now, whatever changes before it, freeze its node:

```python
result = workflow.run_workflow(flow, inputs=inputs, base_dir="flows")
snapshot = workflow.take_snapshot(result, "joined", "flows/snapshots", base_dir="flows")
flow = workflow.set_snapshot(flow, "joined", snapshot)      # None: live again
workflow.snapshot_states(flow, inputs=inputs, base_dir="flows")
# {"joined": SnapshotState(outdated=False, missing=False)}
```

The node gets a `snapshot`, and gives the table of that file instead of computing it:

```json
{"id": "joined", "kind": "combine", "config": {"operation": "join", "kwargs": {"on": ["client_id"]}},
 "snapshot": {"path": "snapshots/3f….parquet", "file_type": "parquet", "sha256": "3f…", "rows": 3, "columns": 4,
              "engine": "pandas", "taken_at": "2026-12-23T19:40:02.120+00:00",
              "origin": {"fingerprint": "9a…", "run_id": "run_…"}}}
```

- Any node but an output, an `if`, a `switch`, an `assert`, a `show` or a loop with
  [several results](#how-the-rounds-go) can have one. Its configuration and its connections stay, to go back to them, and
  are still checked, but it depends on nothing: what only feeds a frozen node is not run, its files do not have to be there, and
  an input given to a frozen source is refused.
- The file is checked with its `sha256` each time: one that is not there (`snapshot_missing`) or is another one is
  never used. `path` counts from the folder of the workflow file, so the two can be moved together.
- `result.nodes["joined"].snapshot` says that it was used (`path`, `sha256`, `taken_at`), and so do the command line and
  the record of the run. A preview reads its first rows, as of any source.
- It is read in the engine it was taken in, unless the node or the workflow set another. It is a Parquet file: a pandas
  table can come back with other types (dates in seconds come back in milliseconds).
- It is taken from a full run where nothing failed on the way to the node, while the files it read are the same
  (`fallback_used`, `changed`). `on_error` does nothing while the node is frozen, and a frozen node cannot be put in a
  subpipeline (`frozen_node`).
- To freeze a node at a table you already have in a file, write its `snapshot` yourself;
  `node_fingerprint(flow, "joined", inputs=…)` gives what goes in `origin.fingerprint`, if that table is what the node
  gives now. Without it, whether the snapshot is outdated cannot be told.

`snapshot_states` compares the *fingerprint* kept in the snapshot with that of what the node would give now: what it and
the nodes before it do, and the content of every file they read. `outdated` is `True` when they differ. Names, notes,
engines, disabled steps and rules for failures do not count. It is `None` when it cannot be told: the data comes from a
table in memory, was not given or is not there. An outdated snapshot is still used: it is there not to follow its
origin. Freezing a node, or making it live again, makes what follows it old, because it gets its data from somewhere
else.

### Limits

`execution.limits`, or `limits=` / `--parallel`, `--memory-mb` and `--disk-mb` in its place, each on its own:

| Key | What it is | Without it |
|---|---|---|
| `memory_mb` | Memory for results kept between runs (`0`: none) | The size of the cache (512 MB) |
| `disk_mb` | Disk for them (`0`: it is neither used nor changed) | The size of the disk cache (2 GB) |
| `parallel` | How many nodes run at once (1 to 16) | 2 |

- They are what a run plans with, not a wall: an operation takes the memory it needs. When the computer is short of it, a
  second node waits for the first instead of starting.
- The result is the same whatever they are, and so is the order of `result.nodes`. How much is gained depends on the
  operations: [some figures](benchmarks.md#workflows).
- Nodes with your own functions never run at the same time as each other, and keep the order of the workflow. Two
  nodes may run in other threads than the one that called `run_workflow`: `cancel=` and `progress=` are called from
  them, one call at a time.
- `interrupt=` (a function) is called when a failure stops the run while other nodes are running, to cut short something
  of yours they wait for.

### Publishing

`publish_outputs` writes outputs of a successful full run, or with `allow_partial=True` (`--allow-partial`) those a
`partial` one did finish, as CSV, Excel, JSON or Parquet (the extension decides). An output that a decision
[left out](#what-is-left-out) is not written, and it is not an error to ask for it.
It never replaces a file the run read, asks for `overwrite` to replace any other, and writes every file apart before
moving it into place: a failure or a cancellation leaves what was there. Several files are not one transaction:
`partial_publish` says in `published` which were written. The command line ends with an error code whenever something
failed, also when `--allow-partial` made it write the rest.

To use a result as data somewhere else, and know later whether it is old, keep it with where it came from:

```python
kept = workflow.publish_table(result, "out_totals", "data")   # an output or any other node
# {"path": "…/data/7c….parquet", "sha256": "7c…", "rows": 2, "columns": 2, "engine": "pandas", …,
#  "origin": {"fingerprint": "51…", "run_id": "run_…"}}
now = workflow.node_fingerprint(flow, "out_totals", inputs=inputs, base_dir="flows", live=False)
old = None if now is None else now != kept["origin"]["fingerprint"]
```

It is a Parquet file named by its content, from the same runs that `publish_outputs` accepts. The fingerprint is that of
[snapshots](#snapshots), but of what the node gives as it is: with `live=False` a frozen node counts as its snapshot, and
an output as what reaches it. `origin.fingerprint` is `None` when nobody could tell later whether the table is old:
something else took the place of a node that failed, or a file it comes from changed after the run. The workflow does not
change, and running it again does not change the file.

## The code of a workflow

```bash
databroom workflow code monthly.json -i loans=loans.csv -i clients=clients.csv --lang pandas -o monthly.py
databroom workflow code monthly.json -i loans=loans.csv -i clients=clients.csv --lang r -o monthly.ipynb   # a notebook
```

```python
code = workflow.workflow_code(flow, "pandas", inputs={"loans": "loans.csv", "clients": "clients.csv"})
code.code                    # the script
code.notebook()              # the text of an .ipynb file, with a cell for each node, branch or loop
code.spans                   # the lines each node wrote: CodeSpan(node="large", first=61, last=63, inside=None)
code.notes, code.problems    # what the script does in another way, and what the language cannot do
code.notes[0].code           # each note is a text, with a code and its values to say it in other words
```

The script has the nodes one after the other, and each output of a node is a variable called as its node, its source or
its output. A node is called as its `label`, if it has one, or as `names={"n_1": "Large loans"}` says; else, as its id
(`code.names`). The [parameters](#parameters) are at the top, with the value they have now. A decision is an `if`, with the
nodes of each branch inside, and a loop is a loop. What comes from the data (a `value` node, a measure, a collection) is
computed by the script, not written with the number it gives today. Each operation is written as in the code of
[a pipeline](pipelines.md), and the script gives the same tables as `run_workflow`.

| | `python` (Databroom) | `pandas` | `polars` | `r` | `sql` (SQL Server) |
|---|---|---|---|---|---|
| Sources, operations, `combine`, `validate`, subpipelines, macros, outputs | yes | yes | yes | [what R can do](coverage.md) | [what T-SQL can do](coverage.md) |
| `value` nodes, parameters and bindings | yes | yes | yes | yes | yes |
| `if`, `switch`, `select`, `show` | yes | yes | yes | yes | no |
| `assert`, loops, collections, `on_error.fallback` | yes | yes | yes | no | no |
| Your own Python functions | yes | yes | yes | no | no |

- **The data.** Databroom's own script needs none. The others depend on the columns and the types of every table, so
  all the nodes are computed once, with the whole data, also those of the branches that are not taken now. A script is
  good for other data with the same columns and types. The functions of the user run for it only when your code
  [allows it](custom-operations.md) (`--trust-code`). `cancel`, a function that is called before each node, gives it up
  when it says `True` (`cancelled`).
- **A part.** `scope` and `targets` (`--scope`, `--target`) are those of `plan_nodes`: the code of a node has that of
  all it depends on.
- **What a language cannot do** is never written as something else: `UntranslatableWorkflowError` (code
  `untranslatable`) has all the nodes and the reasons in `problems`; when the language has nothing for what a node does,
  the problem also has a `code`: `loop`, `decision`, `branches`, `join_branches`, `expected_columns`, `rules`, `text`,
  `alternative`, `function` or `loop_summary`. With `strict=False` (`--allow-partial-code`) the script is written with an
  error in the place of each of those nodes, so it stops there.
- **What it does in another way** is in `notes` and at the top of the script: it does not try again a node that fails,
  nor goes on with the other branches; a frozen node is read from its snapshot; a table with no file is read from a
  Parquet file with its name; all of it works in one engine; a loop over an empty table stops; and a few parameters of
  an operation are written with the value they have now.
- **SQL Server** reads tables, not files: `sql_tables={"loans": "[dbo].[Loans]"}` (`--sql-table loans=[dbo].[Loans]`)
  says which ones; else, one called as the source. Its tables have no order: `sql_order_column` (`--sql-order-column`)
  is the column that has it, which operations such as `keep="first"` need to give the same rows. There is no notebook
  for it.
- The files the script reads are written with their whole path, and the lines that save each output are there, as a
  comment.

### The order of the script

It says nothing of how the workflow runs, and it changes neither its results nor its [cache](#cache). It is kept in the
file, in `export_preferences`:

| `order_mode` | Order of the nodes |
|---|---|
| `"automatic"` | always the same for the same graph, with the nodes of a branch together |
| `"assisted"` | the automatic one, but where several nodes could go, those of `preferred_order` go before |
| `"manual"` | the whole order is `preferred_order` |

```python
order = workflow.export_order(flow)
order.nodes       # ("n_clients", "n_loans", "large", "joined", "out_totals")
order.choices     # {"n_clients": ("n_loans",)}: where another node could go, and which ones
order.needs       # {"large": ("n_loans",), ...}: the nodes that each one has to go after
flow = workflow.with_export_order(flow, "assisted", ["n_loans"])     # another workflow, with that preference
```

- `with_export_order` refuses (`invalid_order`) a node that is not in the workflow, and a manual order that lacks a node
  or puts one before something it depends on.
- When the graph changes later, the preference is put right each time it is used, and never makes a wrong script:
  `added` are the new nodes a manual order does not have, `removed` those that are not there any more, and `moved` those
  that had to wait for something they depend on. `changed` says whether there was any.
- The nodes inside a loop go in the automatic order.

## Bundles

A **bundle** (`.broomflow`) is a workflow in one file, to send it or to keep it. It has the workflow with the pipelines,
macros and functions of its nodes, each at its exact version, and only when you ask for it the data:

```bash
databroom workflow bundle monthly.json -o monthly.broomflow                      # the workflow alone
databroom workflow bundle monthly.json -o monthly.broomflow --data --snapshots -i loans=loans.csv
databroom workflow inspect monthly.broomflow        # what it has, what it needs and the code it carries
databroom workflow extract monthly.broomflow may/   # to a new folder; then: databroom workflow run may/workflow.json
```

```python
workflow.workflow_files(flow, base_dir="flows")     # the files that could go in it, with their size
sent = workflow.bundle_workflow(flow, "monthly.broomflow", base_dir="flows", data=True, snapshots=True)
sent.requires                                       # what it does not have, such as a file that was not there

got = workflow.read_bundle("monthly.broomflow")     # nothing is written, run or installed
got.files, got.requires, got.functions, got.missing_packages()
workflow.bundled_workflow(got)                      # the workflow, to look at it
workflow.extract_bundle("monthly.broomflow", "may") # every file is checked; may/workflow.json is ready to run
```

| | What it is | Goes in it |
|---|---|---|
| `workflow` | the workflow, with what its nodes carry | always |
| `data` | the files that its sources and their histories read | with `data=True` |
| `snapshot` | the snapshots of frozen nodes, and those that pipelines and histories carry | with `snapshots=True` |

- **What is left out** is in `requires`: `data` and `snapshot` with the place in the bundle where the `file` would be (put
  it there once the bundle is taken out, or give another one with `inputs`), a live `component` whose version was not
  given in `components`, and a `parameter` without a value. The folders of your computer are not written.
- **Never in one:** permissions to run code, caches, environments, and pickle files, which run code when they are read.
  Look at what the workflow itself says before you send it: the values of its parameters, its notes and the code of its
  functions go with it.
- `packages` lists what its functions import, with the versions they were used with. Nothing is installed:
  `missing_packages()` says which ones are not here.

**A bundle that comes from somewhere else** is not trusted. Opening it runs nothing, and its functions still need
[permission](custom-operations.md) (`--trust-code`). It is refused whole, and nothing is left on the disk, when:

- a name leads out of the folder, is hidden, is one that Windows keeps for itself or is the same as another one, or
  something in it is not a plain file (`unsafe_bundle`);
- it has a file that its manifest does not list, or would unpack to far more than it takes (`unsafe_bundle`);
- its workflow reads a file that is not in its folder, such as `C:\…` or `\\server\…` (`unsafe_bundle`);
- a file is missing, or is not the one that was listed, by its SHA-256 (`invalid_bundle`);
- it is of a newer format (`unsupported_version`).

It is taken out only to a new or empty folder. The SHA-256 says that it is as it was written, not who wrote it.

### The file

It is a ZIP with a `manifest.json` that lists every other file:

```json
{"format": "databroom-bundle", "version": 1, "kind": "workflow", "name": "Monthly", "created_at": "2026-12-25T16:40:00.000+00:00",
 "written_by": {"databroom": "1.0.2"}, "main": "workflow.json",
 "files": [{"path": "workflow.json", "role": "workflow", "bytes": 5120, "sha256": "5a…"},
           {"path": "data/loans.csv", "role": "data", "bytes": 81920, "sha256": "c1…"}],
 "requires": [{"kind": "data", "name": "clients", "file": "data/clients.csv", "nodes": ["n_clients"]}],
 "functions": [{"name": "clean_phone", "sha256": "77…"}],
 "python": "3.11.9", "packages": [{"name": "scikit-learn", "module": "sklearn", "version": "1.5.0"}]}
```

`write_bundle` writes one of any other `kind` (Databroom GUI has one for whole projects), with the same checks when it is
read.

## Errors

`workflow.WorkflowError` is a `ValueError` with a `code` and, when it is about one of them, its `node_id` and
`edge_id`. When it is about something inside a loop, `node_id` is the loop, `inside` that node and `inside_edge` that
connection:

| Where | Codes |
|---|---|
| Reading the file | `invalid_format`, `unsupported_version` (a newer format), `duplicate_id`, `incompatible_type` and `invalid_value` (a parameter's default) |
| Nodes | `unsupported_node`, `unsupported_capability`, `unknown_operation`, `invalid_config`, `unresolved_component`, `component_changed`, `wrong_place`, `nested_loop` |
| Components | `invalid_component`, `invalid_request`, `unknown_node` |
| Parameters and bindings | `unknown_parameter`, `missing_parameter`, `locked_parameter`, `incompatible_type`, `invalid_value`, `invalid_config`, `unknown_node`, `unknown_port` |
| Connections | `unknown_node`, `unknown_port`, `incompatible_type`, `port_in_use`, `missing_input`, `ambiguous_order`, `cycle`, `nothing_given` (a loop with nothing inside that gives or shows something) |
| Collapsing into a subpipeline | `not_linear`, `mixed_engines`, `own_error_rule`, `frozen_node`, `live_component`, `bound_values`, `conflicting_datasets`, `invalid_request` and the codes of nodes and connections |
| Planning and running | `invalid_request`, `unsupported_capability`, `unresolved_source`, `snapshot_missing`, `no_data`, `not_kept`; a node that fails is `execution_failed` in the result, or `checks_failed` when its table does not meet a critical rule. `run_round`: also `no_rounds`, `unknown_round`, `inputs_failed`, `cancelled` |
| Taking a snapshot | `invalid_request`, `no_data`, `not_kept`, `fallback_used`, `changed`, `snapshot_failed` |
| Writing its code | `untranslatable` (its `problems` are the nodes and the reasons), `invalid_order`, `cancelled` and the codes of planning |
| Bundles | `not_a_bundle`, `unsafe_bundle`, `invalid_bundle`, `unsupported_version`, `file_exists`, `invalid_target`, `protected_path`, `changed` (a snapshot is not the one that was recorded), `invalid_request`, `cancelled` |
| Publishing | `not_publishable`, `unknown_output`, `invalid_target`, `protected_path`, `file_exists`, `cancelled`, `write_failed`, `partial_publish`; `publish_table`: `not_publishable`, `no_data`, `not_kept`, `snapshot_failed` |
