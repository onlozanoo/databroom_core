"""What the code of a workflow needs to know of its data: the columns that go into each step, and what each step found
out when it ran (:class:`Facts`).

It is not a run. Everything is computed in one engine, one node after the other, and on every branch: a script has all
of them written, whichever the data chooses. Where different tables can get to a node (those of several branches, those
of the rounds of a loop) there is a fact for each one whose columns are different, so that who writes the code can tell
whether one text is good for all of them.
"""

import itertools
from dataclasses import dataclass, field, replace
from typing import Any, Callable, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

import pandas as pd

from databroom.core import engine as eng
from databroom.core import pipeline_io, registry
from databroom.core.broom import Broom
from databroom.core.execution import _apply_at, register_datasets
from databroom.core.expr import free_names
from databroom.core.ops import validation
from databroom.core.ops._common import column_category
from databroom.workflow import checks, collected, loops, rounds
from databroom.workflow.bindings import ASSERT, COLLECTED, change_checks, with_values
from databroom.workflow.branches import EXPECTED, SELECT, joins_branches, with_expected
from databroom.workflow.collected import COLLECTION
from databroom.workflow.decisions import DECISION_KINDS, constants, decide
from databroom.workflow.executor import _body, _join_present, _started
from databroom.workflow.graph import incoming, plan_nodes
from databroom.workflow.loops import LOOP_INPUT, OUT, ROUND, TABLE
from databroom.workflow.model import FOR_EACH, WorkflowDefinition, WorkflowError
from databroom.workflow.parameters import ParameterValue, _value_of, target_types
from databroom.workflow.registry import FALLBACK, ONLY, VALUE, ports_of
from databroom.workflow.show import SHOW
from databroom.workflow.sources import Source, load_source
from databroom.workflow.values import measure, take_value, value_table

MAX_TABLES = 4   # different tables that are looked at in a place where any of several can get to
MAX_FACTS = 32   # different facts that are kept of the same node
MAIN, RULES, MEASURE = "main", "rules", "measure:"  # the parts of a node that run operations
Path = Tuple[Optional[str], str]  # the loop a node is in, and the node
Values = Dict[str, Tuple[Optional[str], Any]]  # what a value goes into -> its type and the value, as JSON has it
Step = Dict[str, Any]
Schema = Tuple[List[str], List[str], List[str]]  # the columns of a table, their types and which ones are of text
_SCHEMA = ("columns_before", "dtypes_before", "columns_after", "dtypes_after", "resolved")


@dataclass
class Fact:
    """What happened once in a node. ``records``: the history of each part that ran operations; ``values``: those that
    were given to it; ``given``: the columns and types of what it gives, by output; ``read``: what is in its files, by
    their name (``""``: the one of a source)."""

    records: Dict[str, List[Dict[str, Any]]] = field(default_factory=dict)
    values: Values = field(default_factory=dict)
    given: Dict[str, Tuple[List[str], List[str]]] = field(default_factory=dict)
    read: Dict[str, Schema] = field(default_factory=dict)

    def shape(self) -> str:
        """The same for two facts that the code cannot tell apart, but for the values."""
        parts = {name: [[record.get(key) if key != "resolved" else _found_out(record.get(key)) for key in _SCHEMA]
                        for record in records] for name, records in self.records.items()}
        return repr((parts, self.given, {name: value is None for name, (_, value) in self.values.items()}))


def _found_out(resolved: Any) -> Any:
    """What a step found out, without how many rows there were nor what it was asked."""
    if not isinstance(resolved, Mapping):
        return resolved
    if "records" in resolved:  # a macro: what each of its steps found out
        return [[record.get(key) if key != "resolved" else _found_out(record.get(key)) for key in _SCHEMA]
                for record in resolved["records"]]
    return {key: value for key, value in resolved.items() if key != "rows"}


class Facts:
    """What is known of each node (:class:`Fact`, by :data:`Path`), why nothing is of the others (``unknown``) and the
    values that came out of the data (``values``). ``titles``: what the reasons call the nodes, when it is not by their
    id."""

    def __init__(self, titles: Optional[Mapping[Path, str]] = None) -> None:
        self.titles = titles or {}
        self.found: Dict[Path, List[Fact]] = {}
        self.unknown: Dict[Path, str] = {}
        self.values: Dict[Tuple[Optional[str], str, str], Any] = {}
        self._shapes: Dict[Path, Set[str]] = {}

    def of(self, path: Path) -> List[Fact]:
        return self.found.get(path, [])

    def title(self, inside: Optional[str], node_id: str) -> str:
        return self.titles.get((inside, node_id), node_id)

    def columns(self) -> Set[str]:
        """The names of all the columns there are in some place."""
        found: Set[str] = set()
        for fact in itertools.chain.from_iterable(self.found.values()):
            found.update(*(names for names, _ in fact.given.values()), *(item[0] for item in fact.read.values()))
            for record in itertools.chain.from_iterable(fact.records.values()):
                found.update(record.get("columns_before") or (), record.get("columns_after") or ())
        return found

    def add(self, path: Path, fact: Fact) -> None:
        shapes = self._shapes.setdefault(path, set())
        shape = fact.shape()
        if shape not in shapes and len(shapes) < MAX_FACTS:
            shapes.add(shape)
            self.found.setdefault(path, []).append(fact)


# ---------------------------------------------------------------------------
# The steps of a node
# ---------------------------------------------------------------------------

def steps_of(node: Mapping[str, Any], aliases: Sequence[str] = ()) -> List[Step]:
    """The operations that a node runs, as steps of a pipeline. ``aliases``: the names of the tables that an operation
    works with besides the first one."""
    config = node["config"]
    if node["kind"] == "subpipeline":
        return [{"function": step["function"], "args": step["args"], "kwargs": step["kwargs"],
                 **({"comment": step["comment"]} if step.get("comment") else {})}
                for step in pipeline_io.migrate(config["pipeline"])["steps"] if step.get("enabled", True) is not False]
    spec = registry.get(config["operation"])
    params = dict(spec.bind(config.get("args") or [], config.get("kwargs") or {}))
    datasets = spec.dataset_params()
    if datasets and aliases:
        params[datasets[0].name] = list(aliases) if datasets[0].kind == "datasets" else aliases[0]
    return [{"function": spec.name, "args": [], "kwargs": params}]


def measuring_step(source: Mapping[str, Any]) -> Step:
    """The operation that gives a table with a measure of another."""
    column = source.get("column")
    return {"function": "aggregate", "args": [], "kwargs": {"aggs": [
        {"func": source["measure"], "alias": VALUE, **({} if column is None else {"column": column})}]}}


def is_direct(source: Mapping[str, Any]) -> bool:
    """Whether a measure is told without any operation."""
    return source["measure"] in (ONLY, "size")


def rows_rules(node: Mapping[str, Any]) -> List[Dict[str, Any]]:
    """The rules of an ``assert`` that look at rows, each about one thing, with a ``name`` of its own; ``called``: the
    name that the report gives it."""
    found: List[Dict[str, Any]] = []
    for check in node["config"]["checks"]:
        if check["type"] == checks.TABLE:
            continue
        own = check["type"] in validation.PER_COLUMN
        columns = check.get("columns", check.get("column")) if own else None
        for column in columns if isinstance(columns, list) else [columns]:
            called = check.get("name") or f"{check['type']}_{column if own else 1}"
            names, name, number = {rule["name"] for rule in found}, called, 2
            while name in names:
                name, number = f"{called}_{number}", number + 1
            rest = {key: value for key, value in check.items() if key not in ("columns", "column") or not own}
            found.append({**rest, **({"column": column} if own else {}), "name": name, "called": called})
    return found


def rules_step(node: Mapping[str, Any], values: Mapping[str, Tuple[Optional[str], Any]]) -> Optional[Step]:
    """The operation that tells how many rows do not meet each rule of an ``assert``; ``None`` when all its rules are
    about the whole table. ``values``: those of the names in the rules."""
    rules = [checks._given_in(rule, node, values) for rule in rows_rules(node)]
    if not rules:
        return None
    return {"function": "validate", "args": [], "kwargs": {"mode": "summary", "checks": [
        {key: value for key, value in rule.items() if key not in ("limits", "called")} for rule in rules]}}


def names_in_rows(node: Mapping[str, Any]) -> Set[str]:
    """The names of the values that the rules of an ``assert`` about rows use."""
    found: Set[str] = set()

    def collect(text: str) -> str:
        found.update(free_names(text))
        return text

    change_checks([check for check in node["config"]["checks"] if check["type"] != checks.TABLE], collect)
    return found & set(node.get("bindings") or {})


def alias_of(port: str, number: int) -> str:
    """The name that the operation of a node gives to the table ``number`` it gets, from 1."""
    return port[len("ref:"):] if port.startswith("ref:") else f"_input{number}"


def ran(broom: Broom, steps: Sequence[Step]) -> Broom:
    for index in range(len(steps)):
        _apply_at(broom, steps, index, False)
    return broom


# ---------------------------------------------------------------------------
# Going through a workflow
# ---------------------------------------------------------------------------

def schema_of(table: Any) -> Tuple[List[str], List[str]]:
    return [str(name) for name in eng.columns(table)], [str(dtype) for dtype in table.dtypes]


_IN_OBJECTS = {"boolean": "boolean", "date": "datetime64[ns]"}  # what pandas may have as objects of Python


def _read_schema(table: Any) -> Schema:
    names, dtypes = schema_of(table)
    kinds = [column_category(table, name) for name in names]
    return (names, [_IN_OBJECTS.get(pd.api.types.infer_dtype(table[name]), dtype) if kind == "mixed" else dtype
                    for name, dtype, kind in zip(names, dtypes, kinds)],
            [name for name, kind in zip(names, kinds) if kind == "text"])


def _datasets_of(broom: Broom, aliases: Iterable[str]) -> Dict[str, Schema]:
    return {alias: _read_schema(broom.pipeline.datasets.get(alias)) for alias in aliases}


def _different(tables: Sequence[Any]) -> List[Any]:
    """One table for each set of columns and types."""
    found: Dict[str, Any] = {}
    for table in tables:
        found.setdefault(repr(schema_of(table)), table)
    return list(found.values())[:MAX_TABLES]


def static_values(node: Mapping[str, Any], known: Mapping[str, ParameterValue]) -> Values:
    """The values of a node that do not come from the data."""
    found: Values = {}
    for target, source in (node.get("bindings") or {}).items():
        if "node" not in source and "measure" not in source:
            types = target_types(node, target)
            if types is not None:
                found[target] = _value_of(node, target, source, types, known)
    return found


class _Unknown(Exception):
    """Something that a node needs is not known."""


class _GivenUp(Exception):
    """Whoever asked does not want it any more."""


class _Walk:
    """A workflow, or a round of a loop, gone through once."""

    def __init__(self, facts: Facts, engine: str, workflow: WorkflowDefinition, plan: Sequence[str],
                 known: Mapping[str, ParameterValue], sources: Mapping[str, Source],
                 pinned: Mapping[str, Mapping[str, Any]], inside: Optional[str] = None,
                 entering: Optional[Mapping[str, List[Any]]] = None, cancel: Optional[Callable[[], bool]] = None):
        self.facts, self.engine, self.workflow, self.plan = facts, engine, workflow, plan
        self.known, self.sources, self.pinned, self.inside = known, sources, pinned, inside
        self.entering, self.cancel = entering or {}, cancel
        self.nodes = {node["id"]: node for node in workflow.nodes}
        self.edges = incoming(workflow)
        self.tables: Dict[Tuple[str, str], List[Any]] = {}  # the first one is the one that the data chooses
        self.values: Dict[Tuple[str, str], Any] = {}
        self.happens: Set[Tuple[str, str]] = set()  # the outputs through which something comes, with this data
        self._left: Dict[str, int] = {}
        for node_id in plan:
            for origin in self._origins(node_id):
                self._left[origin] = self._left.get(origin, 0) + 1

    def _origins(self, node_id: str) -> Set[str]:
        node = self.nodes[node_id]
        if "snapshot" in node:
            return set()
        found = {edge["from"]["node"] for edges in self.edges[node_id].values() for edge in edges}
        return found | {source["node"] for source in (node.get("bindings") or {}).values() if "node" in source}

    def run(self, keep: Sequence[str] = ()) -> None:
        """Go through every node. The tables of those that are not in ``keep`` are let go when nobody needs them."""
        for node_id in self.plan:
            self._go_on()
            try:
                self._node(self.nodes[node_id])
            except _GivenUp:
                raise
            except _Unknown as exc:
                self.facts.unknown.setdefault((self.inside, node_id), str(exc))
            except Exception as exc:  # engines, operations and the user's functions raise many types
                self.facts.unknown.setdefault((self.inside, node_id), str(exc) or type(exc).__name__)
            for origin in self._origins(node_id):
                self._left[origin] -= 1
                if not self._left[origin] and origin not in keep:
                    for place in [place for place in self.tables if place[0] == origin]:
                        del self.tables[place]
        self._go_on()

    def _go_on(self) -> None:
        if self.cancel is not None and self.cancel():
            raise _GivenUp

    # -- what gets to a node -------------------------------------------------------------------------
    def _edges(self, node: Mapping[str, Any]) -> List[Tuple[str, Dict[str, Any]]]:
        return [(port.name, edge) for port in ports_of(dict(node))[0] if port.name != FALLBACK
                for edge in self.edges[node["id"]].get(port.name, [])]

    def _from(self, edge: Mapping[str, Any]) -> List[Any]:
        place = edge["from"]["node"], edge["from"]["port"]
        found = self.tables.get(place)
        if not found:
            raise _Unknown(f"the table of '{self.facts.title(self.inside, place[0])}' that it gets is not known: "
                           + self.facts.unknown.get((self.inside, place[0]), "nothing comes out of there"))
        return found

    def _values(self, node: Mapping[str, Any]) -> Values:
        found = static_values(node, self.known)
        for target, source in (node.get("bindings") or {}).items():
            if "node" in source:
                place = source["node"], source.get("port", VALUE)
                if place not in self.values:
                    raise _Unknown(f"the value of '{self.facts.title(self.inside, place[0])}' is not known: "
                                   + self.facts.unknown.get((self.inside, place[0]), "nothing comes out of there"))
                found[target] = self.values[place]
        return found

    def _arrives(self, node: Mapping[str, Any]) -> bool:
        """Whether a node runs with this data."""
        tables = [(edge["from"]["node"], edge["from"]["port"]) in self.happens for _, edge in self._edges(node)]
        bound = [(source["node"], source.get("port", VALUE)) in self.happens
                 for source in (node.get("bindings") or {}).values() if "node" in source]
        return all(bound) and (any(tables) if joins_branches(node) and tables else all(tables))

    def _give(self, node: Mapping[str, Any], port: str, tables: Sequence[Any], happens: bool) -> None:
        self.tables[node["id"], port] = _different(tables)
        if happens:
            self.happens.add((node["id"], port))

    # -- the nodes -----------------------------------------------------------------------------------
    def _node(self, node: Dict[str, Any]) -> None:
        kind, path = node["kind"], (self.inside, node["id"])
        if "snapshot" in node:
            self._frozen(node)
            return
        if kind == LOOP_INPUT:
            self._give(node, ports_of(node)[1][0].name, self.entering[node["config"].get("input", ROUND)], True)
            return
        runs, given = self._arrives(node), ports_of(node)[1]
        if kind == SELECT or joins_branches(node):
            self._joined(node, runs, given[0].name)
            return
        if kind == FOR_EACH:
            self._loop(node, runs)
            return
        if kind == "source":
            table, fact = self._read(self.sources[node["id"]])
            fact.given[given[0].name] = schema_of(table)
            self.facts.add(path, fact)
            self._give(node, given[0].name, [table], True)
            return
        values = self._values(node)
        edges = self._edges(node)
        ready = with_values(node, values)
        combinations = itertools.islice(itertools.product(*(self._from(edge) for _, edge in edges)), MAX_TABLES)
        results: Dict[str, List[Any]] = {}
        wrong: Optional[Exception] = None
        for tables in combinations:
            fact = Fact(values=values)
            try:
                for port, table in self._one(ready, [port for port, _ in edges], tables, fact).items():
                    results.setdefault(port, []).append(table)
                    fact.given[port] = schema_of(table)
            except Exception as exc:  # with the table of another branch it may be right
                wrong = wrong or exc
                continue
            self.facts.add(path, fact)
        if self.facts.of(path) == [] and wrong is not None:
            raise wrong
        if kind in DECISION_KINDS:
            chosen = self._chosen(ready, edges[0][1])
            for port in given:
                self._give(node, port.name, results["input"], runs and port.name == chosen)
            return
        for port_name, found in results.items():
            self._give(node, port_name, found, runs)

    def _one(self, node: Dict[str, Any], ports: List[str], tables: Sequence[Any], fact: Fact) -> Dict[str, Any]:
        """What a node gives for some tables, by its output, and what is found out on the way."""
        kind, node_id = node["kind"], node["id"]
        for name, source in (node.get("bindings") or {}).items():
            if "measure" in source and not is_direct(source):
                fact.records[MEASURE + name] = self._measured(tables[0], source)
        if kind in DECISION_KINDS:
            return {"input": tables[0]}
        if kind == "output":
            return {"": tables[0]}
        if kind == SHOW:
            return {}
        if kind == COLLECTION:
            self._remember(node_id, VALUE, (node["config"]["type"], constants(node)[COLLECTED][1]))
            return {}
        if kind == VALUE:
            if not is_direct(node["config"]):
                fact.records[MAIN] = self._measured(tables[0], node["config"])
            value = take_value(tables[0], node["config"])
            self._remember(node_id, VALUE, (node["config"]["type"], value))
            return {VALUE: value_table(value, node["config"]["type"], self.engine)}
        if kind == ASSERT:
            return self._checked(node, ports, tables, fact)
        inputs = [(port, table, False) for port, table in zip(ports, tables)]
        broom, aliases, _ = _started(inputs)
        if kind == "subpipeline":
            register_datasets(broom, self.pinned.get(node_id, {}))
            fact.read = _datasets_of(broom, self.pinned.get(node_id, {}))
        fact.records[MAIN] = ran(broom, steps_of(node, aliases)).get_history()
        table = broom.get_df()
        return {ports_of(node)[1][0].name: with_expected(table, node["config"][EXPECTED])
                if joins_branches(node) and node["config"].get(EXPECTED) else table}

    def _remember(self, node_id: str, port: str, value: Tuple[Optional[str], Any]) -> None:
        """The value a node gives: the one of the first table, which is the one of the data."""
        self.values.setdefault((node_id, port), value)
        self.happens.add((node_id, port))
        self.facts.values.setdefault((self.inside, node_id, port), value)

    @staticmethod
    def _measured(table: Any, source: Mapping[str, Any]) -> List[Dict[str, Any]]:
        return ran(Broom(eng.copy_df(table)), [measuring_step(source)]).get_history()

    def _checked(self, node: Dict[str, Any], ports: List[str], tables: Sequence[Any], fact: Fact) -> Dict[str, Any]:
        others = {port[len("ref:"):]: table for port, table in zip(ports[1:], tables[1:])}
        bindings = node.get("bindings") or {}
        for name in sorted(names_in_rows(node)):
            if "measure" in bindings[name]:
                fact.values = {**fact.values, name: (bindings[name]["type"], measure(tables[0], bindings[name]))}
        step = rules_step(node, {**constants(node), **fact.values})
        if step is not None:
            broom = register_datasets(Broom(eng.copy_df(tables[0])), others)
            fact.records[RULES] = ran(broom, [step]).get_history()
        results = checks.run_checks(tables[0], node, constants(node), lambda name: (
            bindings[name]["type"], measure(tables[0], bindings[name])), others)
        return {checks.DATA: tables[0], checks.REPORT: checks.report_table(results, self.engine)}

    def _chosen(self, node: Dict[str, Any], edge: Mapping[str, Any]) -> Optional[str]:
        values = constants(node)
        try:
            for name, source in (node.get("bindings") or {}).items():
                if "measure" in source:
                    values[name] = source["type"], measure(self._from(edge)[0], source)
            return str(decide(node, values)["port"])
        except Exception:  # a run would stop here
            return None

    def _read(self, source: Source) -> Tuple[Any, Fact]:
        source.check_files()
        table, _ = load_source(replace(source, steps=[]), self.engine, None)
        fact = Fact(read={"": _read_schema(table)})
        if source.steps:
            broom = register_datasets(Broom(table), source.datasets)
            fact.read.update(_datasets_of(broom, source.datasets))
            steps = [step for step in source.steps if step.get("enabled", True) is not False]
            fact.records[MAIN] = ran(broom, steps).get_history()
            table = broom.get_df()
        return table, fact

    def _frozen(self, node: Dict[str, Any]) -> None:
        table, fact = self._read(self.sources[node["id"]])
        given = [port.name for port in ports_of(node)[1]]
        fact.given[given[0]] = schema_of(table)
        if node["kind"] == VALUE:
            self._remember(node["id"], VALUE, (node["config"]["type"], take_value(
                table, {"measure": ONLY, "column": VALUE, "type": node["config"]["type"]})))
        self.facts.add((self.inside, node["id"]), fact)
        for port in given:
            self._give(node, port, [table], True)

    def _joined(self, node: Dict[str, Any], runs: bool, port: str) -> None:
        """A node that goes on without the branches left out: with the ones that ran, and then with the others."""
        edges, values = self._edges(node), self._values(node)
        ready, results, wrong = with_values(node, values), [], None
        places = [place for place, (_, edge) in enumerate(edges)
                  if (edge["from"]["node"], edge["from"]["port"]) in self.happens]
        ways = [places] if places and (node["kind"] != SELECT or len(places) == 1) else []
        ways += [[place] for place in range(len(edges))] if node["kind"] == SELECT else [list(range(len(edges)))]
        for way in ways:
            try:
                options = [self._from(edges[place][1]) for place in way]
                for tables in itertools.islice(itertools.product(*options), MAX_TABLES):
                    table = tables[0]
                    if node["kind"] != SELECT:
                        table = _join_present(ready, [("inputs", item, False) for item in tables], way)[0]
                    if node["config"].get(EXPECTED):
                        table = with_expected(table, node["config"][EXPECTED])
                    results.append(table)
            except Exception as exc:
                wrong = wrong or exc
        if not results:
            raise wrong or _Unknown("none of its tables is known")
        self.facts.add((self.inside, node["id"]), Fact(values=values, given={port: schema_of(results[0])}))
        self._give(node, port, results, runs)

    # -- loops ---------------------------------------------------------------------------------------
    def _loop(self, node: Dict[str, Any], runs: bool) -> None:
        config, types = node["config"], loops.given_types(node)
        edges = self._edges(node)
        each = [self._from(edge)[0] for port, edge in edges if not port.startswith(TABLE)]
        every = {port: self._from(edge) for port, edge in edges if port.startswith(TABLE)}
        names = loops.table_names(node, self.nodes, [edge for port, edge in edges if not port.startswith(TABLE)]
                                  ) if loops.is_loop_over_tables(node) else []
        there = rounds.find_rounds(config["over"], each, names)
        if not there.values:
            raise _Unknown("the table it goes over is empty, and without rounds what is inside cannot be told")
        problem = rounds.too_many(config, len(there.values))
        if problem is not None:
            raise _Unknown(problem)
        flow = loops.body_of(self.workflow, node)
        body = _body(self.workflow, node, {})
        goes_on = config.get("on_round_error", loops.STOP) == loops.CONTINUE
        outputs = loops.outputs_inside(node)
        given: Dict[str, List[Tuple[Any, Any]]] = {OUT + inner["id"]: [] for inner in outputs}
        for number, value in enumerate(there.values):
            known = {**self.known, config["variable"]: ParameterValue(config["variable"], loops.variable_type(node),
                                                                      value, "run")}
            walk = _Walk(self.facts, self.engine, flow, body.plan, known, {}, self.pinned, node["id"],
                         {ROUND: [there.table(number)], **every}, self.cancel)
            before = dict(self.facts.unknown)
            walk.run([inner["id"] for inner in outputs])
            failed = [path for path in self.facts.unknown if path not in before and path[0] == node["id"]
                      and walk.reached(path[1])]
            if failed and not goes_on:
                raise _Unknown(f"'{self.facts.title(*failed[0])}' fails in the round {number + 1}: "
                               f"{self.facts.unknown[failed[0]]}")
            if failed:
                continue
            for inner in outputs:
                place = inner["id"], VALUE if inner["kind"] == COLLECTION else ""
                if place not in walk.happens:
                    continue
                given[OUT + inner["id"]].append((value, walk.values[place][1] if inner["kind"] == COLLECTION
                                                 else walk.tables[place][0]))
        for inner in outputs:
            port, own = OUT + inner["id"], given[OUT + inner["id"]]
            if not own:
                continue
            if inner["kind"] == COLLECTION:
                self._remember(node["id"], port, (types[port], collected.gathered(
                    inner["config"], loops.variable_type(node), own)))
            else:
                self._give(node, port, [rounds.together(inner["config"], config["over"], loops.variable_type(node),
                                                        own)], runs)

    def reached(self, node_id: str) -> bool:
        """Whether a node would run with this data."""
        try:
            return self._arrives(self.nodes[node_id])
        except Exception:
            return False


def facts_of(workflow: WorkflowDefinition, plan: Sequence[str], engine: str, known: Sequence[ParameterValue],
             sources: Mapping[str, Source], pinned: Mapping[str, Mapping[str, Any]],
             keep: Sequence[str] = (), look: Optional[Callable[["_Walk"], None]] = None,
             cancel: Optional[Callable[[], bool]] = None, titles: Optional[Mapping[Path, str]] = None) -> Facts:
    """Go through the nodes of ``plan``, each after those it depends on, and say what is known of them.

    ``sources`` and ``pinned``: where the data is, as a run has it. ``keep`` and ``look``: for the tests, the nodes
    whose tables are kept and who looks at them. ``cancel``: called before each node; ``True``: it is given up
    (``cancelled``). ``titles``: what to call the nodes in the reasons."""
    facts = Facts(titles)
    walk = _Walk(facts, engine, workflow, plan, {item.id: item for item in known}, sources, pinned, cancel=cancel)
    try:
        walk.run(keep)
    except _GivenUp:
        raise WorkflowError("cancelled", "It was cancelled before all the nodes were computed") from None
    if look is not None:
        look(walk)
    return facts


__all__ = ["Fact", "Facts", "facts_of", "plan_nodes"]
