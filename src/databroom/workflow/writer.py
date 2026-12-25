"""The code of the nodes of a workflow, one after the other, in the language of a target.

Each output of a node has a variable of its own, so that a table can go to several nodes and come from any of them. The
nodes of a branch go inside its ``if``, and those of a loop inside its ``for``. What a target cannot say as the workflow
does it is not written in another way: the node is one of the ``problems``.
"""

import copy
from dataclasses import dataclass, field
from typing import Any, Callable, Dict, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core import custom, macros, registry
from databroom.core.expr import free_names, parse_expression
from databroom.core.ops import cleaning, validation
from databroom.generators.base import READ_OPTIONS, _source_type
from databroom.generators.emitters import Unsupported, UntranslatableStepError, comment_text
from databroom.workflow import checks, loops
from databroom.workflow.bindings import ASSERT, COLLECTED, change_checks, with_values
from databroom.workflow.blocks import Condition, Conditions, Needs
from databroom.workflow.branches import EXPECTED, SELECT, joins_branches
from databroom.workflow.collected import COLLECTION, DICT, SET, TUPLE, collection_type
from databroom.workflow.decisions import DATUM, DECISION_KINDS, IF, OTHER, case_port, constants
from databroom.workflow.graph import incoming, plan_nodes
from databroom.workflow.loops import LOOP_INPUT, OUT, ROUND, SUMMARY, TABLE
from databroom.workflow.model import FOR_EACH, WorkflowDefinition
from databroom.workflow.order import export_order
from databroom.workflow.parameters import ParameterValue, target_types
from databroom.workflow.registry import FALLBACK, ONLY, VALUE, ports_of
from databroom.workflow.scalars import may_give_nothing
from databroom.workflow.show import SHOW, _pieces
from databroom.workflow.sources import Source
from databroom.workflow.trace import (MAIN, MEASURE, RULES, Fact, Facts, Schema, Step, alias_of, measuring_step,
                                      rows_rules, rules_step, static_values, steps_of)
from databroom.workflow.tree import Block, Names, Note, Tree, in_text
from databroom.workflow.variables import Fixed, Variable, stand_in, with_names

MakeSteps = Callable[[Mapping[str, Tuple[Optional[str], Any]]], List[Step]]
Titles = Mapping[Tuple[Optional[str], str], str]  # the loop a node is in, and the node -> what the script calls it


def titles_of(workflow: WorkflowDefinition, names: Optional[Mapping[str, str]] = None) -> Titles:
    """What the script calls each node: what ``names`` says for its id, its label or, without them, its id. No two nodes
    of the same graph are called the same."""
    found: Dict[Tuple[Optional[str], str], str] = {}
    graphs: List[Tuple[Optional[str], Sequence[Mapping[str, Any]]]] = [(None, workflow.nodes)]
    graphs += [(node["id"], (node["config"].get("body") or {}).get("nodes") or ()) for node in workflow.nodes
               if node["kind"] == FOR_EACH]
    for inside, nodes in graphs:
        used, given = set(), {}
        for node in nodes:
            title = " ".join(str((names or {}).get(node["id"]) or node.get("label") or "").split())
            if title:
                given[node["id"]] = title
            else:
                used.add(node["id"])
                found[inside, node["id"]] = node["id"]
        for node_id, title in given.items():
            called, number = title, 2
            while called in used:
                called, number = f"{title} {number}", number + 1
            used.add(called)
            found[inside, node_id] = called
    return found


@dataclass(frozen=True)
class Problem:
    """A node that the target cannot say as the workflow does it, and why. ``inside``: the loop it is in."""

    node: str
    reason: str
    inside: Optional[str] = None
    #: What of the node the language has not, for who says it in other words; None: only ``reason`` says it
    code: Optional[str] = None

    def __str__(self) -> str:
        where = f"'{self.node}' (inside '{self.inside}')" if self.inside else f"'{self.node}'"
        return f"{where}: {self.reason}"


class NotInLanguage(Unsupported):
    """The language has nothing for what a node does, whatever the data is. ``code``: what that is."""

    def __init__(self, reason: str, code: str):
        super().__init__(reason)
        self.code = code


@dataclass
class Given:
    """One of the results of a script: the ``name`` of an output, its variable and what has to be so for it to be
    there."""

    name: str
    code: str
    conditions: Conditions


@dataclass
class _Scope:
    """A workflow, or the inside of a loop, while it is written."""

    workflow: WorkflowDefinition
    plan: Tuple[str, ...]
    needs: Needs
    inside: Optional[str] = None
    round: Optional[Tuple[str, Variable]] = None  # the value of the round: its name in the workflow, and in the code
    tables: Dict[Tuple[str, str], str] = field(default_factory=dict)
    values: Dict[Tuple[str, str], Variable] = field(default_factory=dict)

    def __post_init__(self) -> None:
        self.nodes = {node["id"]: node for node in self.workflow.nodes}
        self.edges = incoming(self.workflow)
        self.used = {(edge["from"]["node"], edge["from"]["port"]) for node_id in self.plan
                     if "snapshot" not in self.nodes[node_id]
                     for edges in self.edges[node_id].values() for edge in edges}

    def into(self, node: Mapping[str, Any]) -> List[Tuple[str, Dict[str, Any]]]:
        """``(port, connection)`` of each table that a node gets, in their order."""
        return [(port.name, edge) for port in ports_of(dict(node))[0] if port.name != FALLBACK
                for edge in self.edges[node["id"]].get(port.name, [])]


def refreshed(had: Mapping[str, Any], step: Step) -> Dict[str, Any]:
    """The record of a step that ran, as if its parameters had been those of ``step``: the same ones with other values
    in them."""
    function, kwargs = step["function"], step["kwargs"]
    record = {**had, **step}
    resolved = had.get("resolved") or {}
    if function == "validate" and "plans" in resolved:
        record["resolved"] = {**resolved, "plans": validation.replanned(resolved["plans"], kwargs["checks"])}
    if function == "replace_values" and "pairs" in resolved:
        record["resolved"] = cleaning.repaired(resolved, had["kwargs"]["mapping"], kwargs["mapping"])
    if function == macros.OPERATION and "records" in resolved:
        inner = macros.read_macro(kwargs["definition"]).expand(kwargs.get("params"))
        record["resolved"] = {**resolved, "records": [
            refreshed(own, {"function": name, "args": [], "kwargs": params})
            for own, (name, params) in zip(resolved["records"], inner)]}
    return record


class Writer:
    """Writes a workflow with a target.

    ``facts``: what is known of its data (``None`` for a target that does not need it); ``sources`` and ``pinned``:
    where the data is; ``known``: the parameters; ``titles``: what it calls each node (:func:`titles_of`)."""

    def __init__(self, target: Any, names: Names, facts: Optional[Facts], sources: Mapping[str, Source],
                 pinned: Mapping[str, Mapping[str, Any]], known: Sequence[ParameterValue], titles: Titles):
        self.target, self.names, self.facts, self.titles = target, names, facts, titles
        self.sources, self.pinned = sources, pinned
        self.known = {item.id: item for item in known}
        self.tree = Tree()
        self.problems: List[Problem] = []
        self.notes: List[Note] = []
        self.parameters: Dict[str, Variable] = {}
        self.results: List[Given] = []
        self.variables: Dict[str, Dict[str, str]] = {}  # the variable of each output of a node: node -> output -> name
        self._decisions: Dict[Tuple[Optional[str], str], str] = {}
        self._called: Dict[Tuple[Optional[str], str, str], str] = {}  # what a switch calls each of its outputs

    def note(self, text: str, code: str, **values: str) -> None:
        if text not in self.notes:
            self.notes.append(Note(text, code, **values))

    def _as(self, scope: _Scope, node: Mapping[str, Any]) -> str:
        return self.titles[scope.inside, node["id"]]

    # -- going through it ------------------------------------------------------------------------------
    def write(self, workflow: WorkflowDefinition, order: Sequence[str], targets: Sequence[str] = ()) -> None:
        scope = _Scope(workflow, tuple(order), Needs(workflow, order, targets))
        for node_id in order:
            self._node(scope, scope.nodes[node_id])
        for (node_id, port), name in [*scope.tables.items(),
                                      *((place, item.name) for place, item in scope.values.items())]:
            if scope.nodes[node_id]["kind"] not in DECISION_KINDS:
                self.variables.setdefault(node_id, {})[port] = name
        self._ends(scope)
        self.tree.finish()

    def _ends(self, scope: _Scope) -> None:
        """What the script gives: its outputs, or the tables that nobody uses when there are none."""
        found = [(node["config"]["name"], (node_id, "input")) for node_id in scope.plan
                 for node in [scope.nodes[node_id]] if node["kind"] == "output"]
        if not found:
            ends = [place for place in scope.tables if place not in scope.used and place[1] != checks.REPORT
                    and scope.nodes[place[0]]["kind"] not in (*DECISION_KINDS, SHOW)]
            several = {node_id for number, (node_id, _) in enumerate(ends) if node_id in {
                item for item, _ in ends[:number]}}
            found = []
            for node_id, port in ends:
                name = self.titles[None, node_id]
                inner = port.removeprefix(OUT)
                found.append((f"{name} {self.titles.get((node_id, inner), inner)}" if node_id in several else name,
                              (node_id, port)))
        for name, place in found:
            if place in scope.tables:
                needed = scope.needs.of(place[0]) if place[1] == "input" else scope.needs.through(*place)
                self.results.append(Given(name, scope.tables[place], needed if self.target.branches else ()))
                self.tree.uses(scope.tables[place], ())

    def _conditions(self, conditions: Conditions) -> Conditions:
        return conditions if self.target.branches else ()

    def _test(self, scope: _Scope) -> Callable[[Condition], str]:
        def test(condition: Condition) -> str:
            if condition.there:
                place = condition.node, condition.port
                name = scope.tables.get(place) or scope.values[place].name
                return str(self.target.there(name))
            return str(self.target.chose(self._decisions[scope.inside, condition.node],
                                         self._port(scope, condition.node, condition.port)))

        return test

    def _port(self, scope: _Scope, node_id: str, port: str) -> Any:
        if scope.nodes[node_id]["kind"] == IF:
            return port == "true"
        return self._called.get((scope.inside, node_id, port), port)

    def _add(self, scope: _Scope, node: Mapping[str, Any], lines: Sequence[str], makes: Sequence[str] = (),
             conditions: Optional[Conditions] = None, close: bool = False) -> None:
        needed = scope.needs.of(node["id"]) if conditions is None else conditions
        self.tree.add(self._conditions(needed), self._test(scope), lines, (scope.inside, node["id"]), makes, close)

    def _node(self, scope: _Scope, node: Dict[str, Any]) -> None:
        try:
            self._written(scope, node)
        except (Unsupported, UntranslatableStepError) as exc:
            self._refused(scope, node, getattr(exc, "reason", str(exc)), getattr(exc, "code", None))

    def _refused(self, scope: _Scope, node: Mapping[str, Any], reason: str, code: Optional[str] = None) -> None:
        self.problems.append(Problem(node["id"], reason, scope.inside, code))
        title, makes = self._as(scope, node), []
        said = Problem(title, reason, scope.inside and self.titles[None, scope.inside])
        for port in ports_of(dict(node))[1] or []:
            place = node["id"], port.name
            if port.type == "dataset":
                makes.append(scope.tables.setdefault(place, self.names.new(title)))
            else:
                variable = scope.values.setdefault(place, Variable(self.names.new(title), port.type))
                makes.append(variable.name)
        if node["kind"] in DECISION_KINDS:
            makes.append(self._decisions.setdefault((scope.inside, node["id"]), self.names.new(title)))
        self._add(scope, node, [self._heading(scope, node), self.target.refuse(f"databroom: {said}")], makes)

    def _heading(self, scope: _Scope, node: Mapping[str, Any]) -> str:
        config, what, title = node["config"], node["kind"], self._as(scope, node)
        if "snapshot" in node:
            what = "a table that was saved"
        elif node["kind"] in ("operation", "combine", "validation"):
            what = config["operation"]
        elif node["kind"] == "custom":
            what = (config.get("kwargs") or {}).get("name") or "macro " + str(
                ((config.get("kwargs") or {}).get("definition") or {}).get("name", ""))
        elif node["kind"] == "subpipeline":
            what = "a pipeline"
        elif node["kind"] == FOR_EACH:
            what = "a loop"
        elif node["kind"] == VALUE:
            what = f"{config['measure']}{' of ' + config['column'] if config.get('column') else ''}"
        elif node["kind"] == "output":
            what = "output"
        return " ".join(f"{self.target.comment} {title}{'' if what == title else f': {what}'}".split())

    def _comments(self, scope: _Scope, node: Mapping[str, Any]) -> List[str]:
        """What somebody wrote next to the node."""
        lines = []
        for item in scope.workflow.document.get("presentation", {}).get("annotations", []):
            text = comment_text({"comment": item.get("text")}) if item.get("node") == node["id"] else None
            lines += [f"{self.target.comment} {line}".rstrip() for line in (text or "").split("\n") if text]
        return lines

    def _begin(self, scope: _Scope, node: Mapping[str, Any]) -> List[str]:
        return [self._heading(scope, node), *self._comments(scope, node)]

    def _table(self, scope: _Scope, edge: Mapping[str, Any]) -> str:
        place = edge["from"]["node"], edge["from"]["port"]
        if place not in scope.tables:
            raise Unsupported(f"it uses '{place[1]}' of '{self.titles[scope.inside, place[0]]}', which is not a table "
                              "of the script")
        return scope.tables[place]

    def _new_table(self, scope: _Scope, node: Mapping[str, Any], port: str, hint: str) -> str:
        name = self.names.new(hint)
        scope.tables[node["id"], port] = name
        return name

    # -- values ----------------------------------------------------------------------------------------
    def _parameter(self, scope: _Scope, name: str) -> Variable:
        if scope.round is not None and scope.round[0] == name:
            return scope.round[1]
        if name not in self.known:
            raise Unsupported(f"the workflow has no parameter '{name}'")
        if name not in self.parameters:
            item = self.known[name]
            self.parameters[name] = Variable(self.names.new(name), item.type, may_lack=item.value is None)
        return self.parameters[name]

    def _measure(self, scope: _Scope, node: Mapping[str, Any], name: str, source: Mapping[str, Any],
                 table: str) -> Tuple[List[str], Variable]:
        """The lines that take a measure of a table, and its variable."""
        variable = Variable(self.names.new(name), source["type"], from_data=True)
        return self._measured(scope, node, MEASURE + name, source, table, variable.name), variable

    def _measured(self, scope: _Scope, node: Mapping[str, Any], part: str, source: Mapping[str, Any], table: str,
                  name: str) -> List[str]:
        if source["measure"] == "size":
            return list(self.target.take_size(name, table, source["type"]))
        if source["measure"] == ONLY:
            return list(self.target.take(name, table, source["column"], source["type"]))
        found = self.names.new(f"{self._as(scope, node)}_found")
        text = self._steps(scope, node, part, lambda values: [measuring_step(source)], table, {}, found, {})
        inline = self.target.inline(text, found)
        if inline is not None:
            return list(self.target.take(name, inline, VALUE, source["type"]))
        return [text, *self.target.take(name, found, VALUE, source["type"])]

    def _expression(self, scope: _Scope, node: Mapping[str, Any], target: str, text: str) -> Tuple[List[str], Variable]:
        """The lines that compute an expression made of parameters, and its variable."""
        used = {name: self._parameter(scope, name) for name in sorted(free_names(text))}
        types = target_types(node, target) or ()
        whole = "integer" in types and "float" not in types
        own = {fact.values[target][0] for fact in self._facts(scope, node) or () if target in fact.values}
        kind = next(iter(own)) if len(own) == 1 else "integer" if whole else types[0] if len(types) == 1 else "float"
        found = self.target.scalar(parse_expression(text), {name: item.name for name, item in used.items()},
                                   {name: item.kind for name, item in used.items()},
                                   {name for name, item in used.items() if item.may_lack}, whole)
        lines = self._needed(found.needed, used)
        name = self.names.new(target)
        lines.append(self.target.assign(name, found.code, kind or "float"))
        if self.target.gives_nothing and may_give_nothing(parse_expression(text)):
            lines += self.target.fail_without(name, f"{text!r} gives no value")
        return lines, Variable(
            name, kind or "float", from_data=scope.round is not None and scope.round[0] in used)

    def _needed(self, needed: Sequence[str], used: Mapping[str, Variable]) -> List[str]:
        """Stop when one of the values that an expression needs is missing."""
        return [line for name in needed for line in self.target.fail_without(
            used[name].name, f"'{name}' has no value")]

    def _bound(self, scope: _Scope, node: Mapping[str, Any], table: Optional[str] = None) -> Tuple[
            List[str], Dict[str, Variable]]:
        """``(the lines that go before the node, the variable of each value it is given)``. Without those that are
        written in the node itself, which are not variables."""
        lines: List[str] = []
        found: Dict[str, Variable] = {}
        for target, source in (node.get("bindings") or {}).items():
            if "parameter" in source:
                found[target] = self._parameter(scope, source["parameter"])
            elif "node" in source:
                place = source["node"], source.get("port", VALUE)
                if place not in scope.values:
                    raise Unsupported(f"it uses the value of '{place[0]}', which is not in the script")
                found[target] = scope.values[place]
            elif "expression" in source:
                own, found[target] = self._expression(scope, node, target, source["expression"])
                lines += own
            elif "measure" in source:
                if table is None:
                    raise Unsupported(f"'{target}' is a measure of a table that it does not get")
                own, found[target] = self._measure(scope, node, target, source, table)
                lines += own
        return lines, found

    # -- operations ------------------------------------------------------------------------------------
    def _facts(self, scope: _Scope, node: Mapping[str, Any]) -> Optional[List[Fact]]:
        """What is known of a node, or ``None`` when the target does not need it."""
        if self.facts is None:
            return None
        path = scope.inside, node["id"]
        found = self.facts.of(path)
        if not found:
            reason = self.facts.unknown.get(path)
            raise Unsupported(f"what it does with this data is not known: {reason}" if reason
                              else "with this data nothing gets to it, and its code depends on the columns it gets")
        return found

    def _steps(self, scope: _Scope, node: Mapping[str, Any], part: str, make: MakeSteps, src: str,
               tables: Mapping[str, str], dst: str, variables: Mapping[str, Variable]) -> str:
        """The code of the operations of a node, from the table ``src`` into ``dst``: the same one for all the tables
        that can get there."""
        facts = self._facts(scope, node)
        node_values = static_values(node, self._for_values(scope))
        texts: List[str] = []
        used = dict(variables)
        for fact in facts if facts is not None else [None]:
            values = {**node_values, **(fact.values if fact is not None else {})}

            def emit(given: Mapping[str, Tuple[Optional[str], Any]], state: Any = None) -> str:
                steps = make(given)
                records = [refreshed(fact.records[part][place] if fact is not None and place < len(
                    fact.records.get(part, ())) else {}, step) for place, step in enumerate(steps)]
                return str(self.target.operation(records, tables, src, dst,
                                                 state if state is not None else copy.deepcopy(self.target.state)))

            text, used, lacking = self._with_variables(scope, node, emit, used, values, fact is not None)
            texts.append("\n".join([*(line for target in lacking for line in self.target.fail_without(
                used[target].name, f"'{self._as(scope, node)}': '{target}' has no value")), text]))
            if fact is None or fact is (facts or [None])[0]:
                emit(self._complete(used, values), self.target.state)  # what it needs of the rest of the script
        if len(set(texts)) > 1:
            raise Unsupported("the tables that can get to it do not have the same columns or types, and its code would "
                              "be another for each one")
        return str(self.target.tidy(texts[0]))

    def _for_values(self, scope: _Scope) -> Dict[str, ParameterValue]:
        """The parameters, with the value of a round standing for any of them."""
        if scope.round is None:
            return self.known
        name, variable = scope.round
        return {**self.known, name: ParameterValue(name, variable.kind, stand_in(variable.kind, 90), "run")}

    @staticmethod
    def _complete(variables: Mapping[str, Variable], values: Mapping[str, Any]) -> Dict[str, Any]:
        """The values, with one of the same type for those that are not known."""
        return {**{target: (item.kind, stand_in(item.kind, 70 + number) if item.kind != "bool" else True)
                   for number, (target, item) in enumerate(variables.items())}, **values}

    def _with_variables(self, scope: _Scope, node: Mapping[str, Any], emit: Callable[..., str],
                        variables: Mapping[str, Variable], values: Mapping[str, Any],
                        known: bool) -> Tuple[str, Dict[str, Variable], List[str]]:
        """The code with the names of the values that can be variables in it, which ones they are, and those it cannot
        do without. A parameter that cannot is written with its value; what comes from the data cannot be, because it
        may change."""
        given, code = self._complete(variables, values), self.target.code
        lacking: List[str] = []
        try:
            return with_names(code, emit, variables, given, known, lacking), dict(variables), lacking
        except Fixed as exc:
            if not variables:
                raise Unsupported(str(exc)) from None
        good = {}
        for target, variable in variables.items():
            try:
                with_names(code, emit, {target: variable}, given, known)
                good[target] = variable
            except Fixed as exc:
                if variable.from_data:
                    raise Unsupported(f"'{target}' takes a value that comes from the data, and in this language "
                                      f"{exc}") from None
                self.note(f"'{self._as(scope, node)}': '{target}' is written with the value it has now, and does not "
                          "change with the parameter", "value_now", node=node["id"], target=target)
        lacking = []
        try:
            return with_names(code, emit, good, given, known, lacking), good, lacking
        except Fixed as exc:
            raise Unsupported(str(exc)) from None

    def _operation(self, scope: _Scope, node: Dict[str, Any]) -> None:
        edges = scope.into(node)
        lines, variables = self._bound(scope, node)
        src = self._table(scope, edges[0][1])
        others, unnamed = {}, []
        for port, edge in edges[1:]:
            alias = alias_of(port, len(unnamed) + 1)
            if not port.startswith("ref:"):
                unnamed.append(alias)
            others[alias] = self._table(scope, edge)
        for alias, source in self.pinned.get(node["id"], {}).items():
            others[alias] = self.names.new(alias)
            lines += self.target.source(source, others[alias], self._schema(scope, node, alias), alias)
            self._read_notes(alias, source)
        port = ports_of(node)[1][0].name
        name = self.names.new(self._as(scope, node))

        def make(values: Mapping[str, Any]) -> List[Step]:
            return steps_of(with_values(node, values), unnamed)

        if node["kind"] == "custom" and node["config"]["operation"] == custom.OPERATION \
                and not self.target.own_functions:
            raise NotInLanguage("it is a function of the user, written in Python", "function")
        text = self._steps(scope, node, MAIN, make, src, others, name, variables)
        scope.tables[node["id"], port] = name
        self._try(scope, node, [*lines, text], name)

    def _try(self, scope: _Scope, node: Mapping[str, Any], lines: Sequence[str], name: str) -> None:
        """The lines of a node that makes a table, and what goes on in its place when it fails."""
        rule = node.get("on_error") or {}
        if rule.get("retries"):
            self._no_retry(scope, node)
        fallback = rule.get("fallback")
        if fallback:
            if not self.target.alternatives:
                raise NotInLanguage(f"it has an alternative for when it fails, and {self.target.scripts} have none",
                                    "alternative")
            edges = scope.edges[node["id"]].get(FALLBACK, []) if fallback == "connection" else [scope.into(node)[0][1]]
            origin, port = edges[0]["from"]["node"], edges[0]["from"]["port"]
            other = self._table(scope, edges[0])
            may_not = [item for item in self._conditions(scope.needs.through(origin, port))
                       if item not in scope.needs.of(node["id"])]
            lines = self.target.instead(lines, self._as(scope, node), name, other, bool(may_not))
        self._add(scope, node, [*self._begin(scope, node), *lines], [name])

    def _no_retry(self, scope: _Scope, node: Mapping[str, Any]) -> None:
        self.note(f"'{self._as(scope, node)}': the script does not try again when it fails", "no_retry",
                  node=node["id"])

    # -- each kind of node -----------------------------------------------------------------------------
    def _written(self, scope: _Scope, node: Dict[str, Any]) -> None:
        kind = node["kind"]
        if "snapshot" in node:
            self._frozen(scope, node)
        elif kind == "source":
            self._source(scope, node)
        elif kind == "output":
            self._output(scope, node)
        elif kind == VALUE:
            self._value(scope, node)
        elif kind == LOOP_INPUT:
            pass  # its table is there already
        elif kind in DECISION_KINDS:
            self._decision(scope, node)
        elif joins_branches(node):
            self._joined(scope, node)
        elif kind == ASSERT:
            self._assert(scope, node)
        elif kind == SHOW:
            self._show(scope, node)
        elif kind == COLLECTION:
            self._collection(scope, node)
        elif kind == FOR_EACH:
            self._loop(scope, node)
        else:
            self._operation(scope, node)

    def _read_notes(self, name: str, source: Mapping[str, Any]) -> None:
        if self.target.language == "tsql":
            return  # it does not read the file
        given = {key for key, value in (source.get("read_options") or {}).items() if value not in (None, "")}
        left = sorted(given - {*READ_OPTIONS, "delimiter", "separator"})
        if left:
            self.note(f"'{name}': the script does not repeat these options for reading the file: {', '.join(left)}",
                      "read_options", source=name, options=", ".join(left))
        by_name = _source_type({"path": source["path"]})
        if self.target.language in ("pandas", "polars") and source.get("file_type") not in (None, by_name):
            self.note(f"'{name}': the file is a {source['file_type']}, and the script reads it as its extension says",
                      "file_type", source=name, type=str(source["file_type"]))

    def _described(self, node_id: str, name: str) -> Dict[str, Any]:
        source = self.sources[node_id]
        if source.path is None and self.target.language == "tsql":
            return {}
        if source.path is None:
            self.note(f"'{name}': there is no file with its data. The script reads it from '{name}.parquet': save it "
                      "there, or change the name of the file", "no_file", source=name, file=f"{name}.parquet")
            return {"path": f"{name}.parquet", "file_type": "parquet"}
        found = {"path": source.path, "file_type": source.file_type, "read_options": source.read_options}
        self._read_notes(name, found)
        return found

    def _schema(self, scope: _Scope, node: Mapping[str, Any], alias: str = "") -> Optional[Schema]:
        """What a source reads, before the steps it goes through, or another of the files of a node."""
        facts = self._facts(scope, node)
        return None if facts is None else facts[0].read[alias]

    def _source(self, scope: _Scope, node: Dict[str, Any]) -> None:
        source, title = self.sources[node["id"]], self._as(scope, node)
        called = node["config"]["source"] if title == node["id"] else title  # nobody gave it another name
        name = self.names.new(called)
        lines = list(self.target.source(self._described(node["id"], called), name, self._schema(scope, node), called))
        steps = [step for step in source.steps if step.get("enabled", True) is not False]
        if steps:
            others = {}
            for alias, other in source.datasets.items():
                others[alias] = self.names.new(alias)
                lines += self.target.source(other, others[alias], self._schema(scope, node, alias), alias)
                self._read_notes(alias, other)
            read = name
            name = self.names.new(called)
            lines = [line.replace(name, read) for line in lines]
            lines.append(self._steps(scope, node, MAIN, lambda values: [
                {"function": step["function"], "args": list(step.get("args") or []),
                 "kwargs": dict(step.get("kwargs") or {}),
                 **({"comment": step["comment"]} if step.get("comment") else {})} for step in steps],
                read, others, name, {}))
        scope.tables[node["id"], ports_of(node)[1][0].name] = name
        self._try(scope, node, lines, name)

    def _frozen(self, scope: _Scope, node: Dict[str, Any]) -> None:
        title = self._as(scope, node)
        name = self.names.new(title)
        lines = list(self.target.source(self._described(node["id"], title), name, self._schema(scope, node), title))
        for port in ports_of(node)[1]:
            scope.tables[node["id"], port.name] = name
        makes = [name]
        if node["kind"] == VALUE:
            value = Variable(self.names.new(f"{title}_value"), node["config"]["type"], from_data=True)
            scope.values[node["id"], VALUE] = value
            lines += self.target.take(value.name, name, VALUE, value.kind)
            makes.append(value.name)
        self.note(f"'{title}': it is frozen, so the script reads the table that was saved", "frozen",
                  node=node["id"])
        self._add(scope, node, [*self._begin(scope, node), *lines], makes)

    def _output(self, scope: _Scope, node: Dict[str, Any]) -> None:
        edge = scope.into(node)[0][1]
        table = self._table(scope, edge)
        if scope.inside is not None:
            self._given(scope, node, table)
            return
        if not self.target.names_outputs:
            scope.tables[node["id"], "input"] = table
            return
        name = self.names.new(node["config"]["name"])
        scope.tables[node["id"], "input"] = name
        self._add(scope, node, [*self._begin(scope, node), self.target.assign(name, table)], [name])

    def _value(self, scope: _Scope, node: Dict[str, Any]) -> None:
        table = self._table(scope, scope.into(node)[0][1])
        value = Variable(self.names.new(self._as(scope, node)), node["config"]["type"], from_data=True)
        lines = self._measured(scope, node, MAIN, node["config"], table, value.name)
        scope.values[node["id"], VALUE] = value
        if (node.get("on_error") or {}).get("retries"):
            self._no_retry(scope, node)
        self._add(scope, node, [*self._begin(scope, node), *lines], [value.name])

    # -- decisions -------------------------------------------------------------------------------------
    def _condition(self, node: Mapping[str, Any], text: str, variables: Mapping[str, Variable]) -> Tuple[List[str],
                                                                                                         str]:
        """``(the lines before it, the code)`` of a condition made of values."""
        written = {name: value for name, value in constants(node).items() if name not in variables}
        used = {name: variables[name] for name in free_names(text) & set(variables)}
        lacking = {name for name, item in used.items() if item.may_lack}
        lacking |= {name for name, (_, value) in written.items() if value is None}
        code = self.target.scalar(
            parse_expression(text), {**{name: item.name for name, item in used.items()},
                                     **{name: self.target.literal(value, kind)
                                        for name, (kind, value) in written.items()}},
            {**{name: item.kind for name, item in used.items()},
             **{name: kind or "" for name, (kind, _) in written.items()}}, lacking, False)
        if any(name in written for name in code.needed):
            raise Unsupported("its condition needs a value that is missing")
        return self._needed(code.needed, used), code.code

    def _decision(self, scope: _Scope, node: Dict[str, Any]) -> None:
        if not self.target.branches:
            raise NotInLanguage(f"it chooses between branches, and {self.target.scripts} have none", "decision")
        node_id, config = node["id"], node["config"]
        edge = scope.into(node)[0][1]
        table = self._table(scope, edge)
        lines, variables = self._bound(scope, node, table)
        chosen = self.names.new(self._as(scope, node))
        self._decisions[scope.inside, node_id] = chosen
        if node["kind"] == IF:
            before, code = self._condition(node, config["condition"], variables)
            lines += [*before, self.target.assign(chosen, code)]
        else:
            lines += self._cases(scope, node, variables, chosen)
        for port in ports_of(node)[1]:
            scope.tables[node_id, port.name] = table
        self._add(scope, node, [*self._begin(scope, node), *lines], [chosen])

    def _cases(self, scope: _Scope, node: Mapping[str, Any], variables: Mapping[str, Variable],
               chosen: str) -> List[str]:
        node_id, config = node["id"], node["config"]
        labels = [case.get("label") or case["id"] for case in config["cases"]]
        named = len(set(labels)) == len(labels) and OTHER not in labels
        lines, tests = [], []
        for case, label in zip(config["cases"], labels):
            called = label if named else case["id"]
            self._called[scope.inside, node_id, case_port(case)] = called
            if config["mode"] == DATUM:
                continue
            before, code = self._condition(node, case["condition"], variables)
            if before and tests:
                raise Unsupported("a case that is not the first one needs a value that may be missing")
            lines += before
            tests.append((code, called))
        if config["mode"] == DATUM:
            source = variables.get(DATUM)
            kind, value = constants(node).get(DATUM, (None, None)) if source is None else (source.kind, None)
            code = source.name if source is not None else self.target.literal(value, kind)
            if source is not None and source.may_lack:
                lines += self.target.fail_without(code, "There is no value to compare with those of the cases")
            tests = [(self.target.one_of(code, case["values"], kind or ""),
                      self._called[scope.inside, node_id, case_port(case)]) for case in config["cases"]]
        connected = (node_id, OTHER) in scope.used or not any(place[0] == node_id for place in scope.used)
        return [*lines, *self.target.cases(chosen, tests, OTHER if connected else None,
                                           f"'{self._as(scope, node)}': no case is met, and nothing is connected to "
                                           "'other'")]

    def _branch(self, scope: _Scope, node: Mapping[str, Any], edge: Mapping[str, Any]) -> str:
        """The table of a branch where it may have not run: nothing then."""
        origin, port = edge["from"]["node"], edge["from"]["port"]
        table, own = self._table(scope, edge), scope.needs.of(node["id"])
        extra = [item for item in scope.needs.through(origin, port) if item not in own]
        if scope.nodes[origin]["kind"] not in (*DECISION_KINDS, ASSERT) or "snapshot" in scope.nodes[origin]:
            return table  # its variable has nothing when its branch did not run
        test = self.target.both.join(self._test(scope)(item) for item in extra)
        return str(self.target.when(test, table)) if test else table

    def _joined(self, scope: _Scope, node: Dict[str, Any]) -> None:
        """A node that goes on without the branches that did not run."""
        if not self.target.branches:
            raise NotInLanguage(f"it goes on with the branches that ran, and {self.target.scripts} have none",
                                "branches")
        config, maybe = node["config"], node["id"] in scope.needs.maybe
        lines, variables = self._bound(scope, node)
        tables = [self._branch(scope, node, edge) for _, edge in scope.into(node)]
        name = self.names.new(self._as(scope, node))
        if node["kind"] == SELECT:
            optional = {"optional": self.target.literal(True)} if maybe else {}
            code = self.target.call("chosen_branch", *tables, **optional)
        else:
            if not self.target.rules:
                raise NotInLanguage(f"it joins the branches that ran, which {self.target.scripts} do not do",
                                    "join_branches")
            params = dict(registry.get("concat").bind(config.get("args") or [], config.get("kwargs") or {}))
            given = {key: self.target.literal(value) for key, value in params.items()
                     if value is not None and key in ("how", "align", "source_column")}
            given.update({key: item.name for key, item in variables.items()})
            code = self.target.call("join_present", f"[{', '.join(tables)}]", **given)
        lines.append(self.target.assign(name, code))
        if config.get(EXPECTED):
            if not self.target.rules:
                raise NotInLanguage("it says which columns its result always has, which "
                                    f"{self.target.scripts} do not do",
                                    "expected_columns")
            expected = self.target.assign(name, self.target.call("with_expected", name, repr(config[EXPECTED])))
            lines += [f"if {self.target.there(name)}:", f"    {expected}"] if maybe else [expected]
        scope.tables[node["id"], ports_of(node)[1][0].name] = name
        self._add(scope, node, [*self._begin(scope, node), *lines], [name])

    # -- rules and texts -------------------------------------------------------------------------------
    def _assert(self, scope: _Scope, node: Dict[str, Any]) -> None:
        if not self.target.rules:
            raise NotInLanguage(f"it checks the rules of a table, which {self.target.scripts} do not do", "rules")
        node_id, edges, title = node["id"], scope.into(node), self._as(scope, node)
        src = self._table(scope, edges[0][1])
        others = {port[len("ref:"):]: self._table(scope, edge) for port, edge in edges[1:]}
        lines, variables = self._bound(scope, node, src)
        rows, found = rows_rules(node), "None"
        if rows:
            name = self.names.new(f"{title}_found")

            def make(values: Mapping[str, Any]) -> List[Step]:
                step = rules_step(node, {**constants(node), **values})
                return [step] if step is not None else []

            inside = {name for name in variables if any(name in self._names_in(rule) for rule in rows)}
            text = self._steps(scope, node, RULES, make, src, others, name,
                               {key: item for key, item in variables.items() if key in inside})
            inline = self.target.inline(text, name)
            if inline is None:
                lines.append(text)
            found = inline or name
        rules, rest = [], iter(rows)
        for number, check in enumerate(node["config"]["checks"], 1):
            if check["type"] == checks.TABLE:
                before, code = self._condition(node, check["expr"], variables)
                lines += before
                rules.append(f"{{'name': {check.get('name') or f'table_{number}'!r}, 'met': {code}, "
                             f"'severity': {check.get('severity', checks.CRITICAL)!r}}}")
                continue
            columns = check.get("columns") if check["type"] in validation.PER_COLUMN else None
            for _ in columns if isinstance(columns, list) else [None]:
                rule = next(rest)
                reason = ""
                if rule["type"] == "dtype":
                    kind = self.target.call("kind_of_column", src, repr(rule["column"]))
                    reason = f", 'reason': f\"The column is {{{kind}}}\""
                rules.append(f"{{'name': {rule['called']!r}, 'limits': {checks._limits(check)!r}{reason}}}")
        extra = {"table": src} if found == "None" and self.target.language == "broom" else {}
        code = self.target.call("check_rules", found, "[" + "".join(f"\n    {rule}," for rule in rules) + "\n]",
                                repr(title), **extra)
        rule = node.get("on_error") or {}
        reports = (node_id, checks.REPORT) in scope.used
        data, makes = src, []
        if reports:
            report = self._new_table(scope, node, checks.REPORT, f"{title}_report")
            code, makes = self.target.assign(report, code), [report]
        lines.append(code)
        if rule.get("fallback"):
            if reports:
                raise Unsupported("it has an alternative for when its rules are not met, and something uses its report")
            data = self.names.new(title)
            lines.append(self.target.assign(data, src))
        scope.tables[node_id, checks.DATA] = data
        if data != src:
            self._try(scope, node, lines, data)
        else:
            self._add(scope, node, [*self._begin(scope, node), *lines], makes)

    @staticmethod
    def _names_in(rule: Mapping[str, Any]) -> Set[str]:
        found: Set[str] = set()

        def collect(text: str) -> str:
            found.update(free_names(text))
            return text

        change_checks([rule], collect)
        return found

    def _show(self, scope: _Scope, node: Dict[str, Any]) -> None:
        if not self.target.branches:
            raise NotInLanguage(f"it says a text, which {self.target.scripts} do not do", "text")
        edges, config = scope.into(node), node["config"]
        table = self._table(scope, edges[0][1]) if edges else None
        lines, variables = self._bound(scope, node, table)
        written = {name: value for name, value in constants(node).items() if name not in variables}
        if config.get("text"):
            pieces = []
            for text, name, form in _pieces(config["text"]):
                if name is None:
                    pieces.append((text, None, "", "", False))
                elif name in written:
                    kind, value = written[name]
                    said = float(value) if kind == "float" and value is not None and not form else value
                    pieces.append((text + self._said(said, form), None, "", "", False))
                else:
                    own = variables[name]
                    if form and own.may_lack:
                        raise Unsupported(f"'{name}' may have no value, and it is written as a number")
                    pieces.append((text, own.name, form, own.kind, own.may_lack or own.kind not in (
                        "integer", "float", "string", "date")))
            lines.append(self.target.show(pieces))
        if config.get("rows") and table is not None:
            lines.append(self.target.show_rows(table, config["rows"]))
        self._add(scope, node, [*self._begin(scope, node), *lines])

    @staticmethod
    def _said(value: Any, form: str) -> str:
        from databroom.workflow.show import said

        number = isinstance(value, (int, float)) and not isinstance(value, bool)
        return format(value, form) if form and number else said(value)

    # -- loops -----------------------------------------------------------------------------------------
    def _loop(self, scope: _Scope, node: Dict[str, Any]) -> None:
        if not self.target.loops:
            raise NotInLanguage(f"it is a loop, and {self.target.scripts} have none", "loop")
        node_id, config, over = node["id"], node["config"], node["config"]["over"]
        if (node_id, SUMMARY) in scope.used:
            raise NotInLanguage("something uses the summary of its rounds, which the script does not make",
                                "loop_summary")
        self._facts(scope, node) if self.facts is not None and (None, node_id) in self.facts.unknown else None
        edges = scope.into(node)
        each = [edge for port, edge in edges if not port.startswith(TABLE)]
        every = {port: self._table(scope, edge) for port, edge in edges if port.startswith(TABLE)}
        kind, most = loops.variable_type(node), config.get("max_rounds", loops.DEFAULT_ROUNDS)
        variable = Variable(self.names.new(config["variable"]), kind, may_lack=over["kind"] == loops.GROUPS,
                            from_data=True)
        table = self._table(scope, each[0])
        if over["kind"] == loops.GROUPS:
            rows = self.names.new(f"{config['variable']}_rows")
            groups = self.target.call("each_group", table, repr(over["column"]), repr(kind), repr(most))
            self.note(f"'{self._as(scope, node)}': the script stops when the table it goes over is empty",
                      "empty_loop", node=node_id)
            opening = f"for {variable.name}, {rows} in {groups}"
        elif loops.is_loop_over_tables(node):
            rows = self.names.new(f"{config['variable']}_table")
            named = zip(loops.table_names(node, scope.nodes, each), (self._table(scope, edge) for edge in each))
            opening = f"for {variable.name}, {rows} in {{{', '.join(f'{name!r}: {code}' for name, code in named)}}}" \
                      ".items()"
        else:
            rows = table
            values = ", ".join(self.target.literal(value, kind) for value in over["values"])
            opening = f"for {variable.name} in [{values}]"
        flow = loops.body_of(scope.workflow, node)
        giving = tuple(inner["id"] for inner in flow.nodes if inner["kind"] in loops.GIVING_KINDS)
        order = export_order(flow, scope="until", targets=giving).nodes if giving else plan_nodes(flow)
        body = _Scope(flow, tuple(order), Needs(flow, order, giving), node_id, (config["variable"], variable))
        for inner in flow.nodes:
            if inner["kind"] == LOOP_INPUT:
                name = inner["config"].get("input", ROUND)
                body.tables[inner["id"], ports_of(inner)[1][0].name] = rows if name == ROUND else every[name]
        self._rounds(scope, node, body, opening, most, order)

    def _rounds(self, scope: _Scope, node: Dict[str, Any], body: _Scope, opening: str, most: int,
                order: Sequence[str]) -> None:
        node_id, config = node["id"], node["config"]
        outputs = [inner for inner in loops.outputs_inside(node) if inner["id"] in order]
        goes_on = config.get("on_round_error", loops.STOP) == loops.CONTINUE
        over = config["over"]
        total = len(over["values"]) if over["kind"] == loops.VALUES else len(scope.into(node))
        if over["kind"] != loops.GROUPS and total > most:
            raise Unsupported(f"it would take {total} rounds, and its limit is {most}")
        lines, makes = self._begin(scope, node), []
        self._lists: Dict[str, str] = {}
        for inner in outputs:
            name = self._lists[inner["id"]] = self.names.new(
                f"{inner['config']['name']}_rounds" if inner["kind"] == "output" else inner["config"]["name"])
            empty = "{}" if inner["config"].get("as") == DICT else "[]"
            lines.append(self.target.assign(name, empty))
            makes.append(name)
        done = self.names.new("rounds_done") if goes_on else None
        if done is not None:
            lines.append(self.target.assign(done, "0"))
            makes.append(done)
        self._add(scope, node, lines, makes)
        test, path = self._test(scope), (scope.inside, node_id)
        self.tree.enter(self._conditions(scope.needs.of(node_id)), test, [Block(opening)], path)
        self._later: Optional[List[Tuple[Dict[str, Any], str]]] = [] if goes_on else None
        if goes_on:
            self.tree.enter((), test, [Block("try")], path)
        for inner_id in order:
            self._node(body, body.nodes[inner_id])
        if done is not None:
            self.tree.leave()
            value = body.round[1].name if body.round else ""
            self.tree.add((), test, ["except Exception as exc:",
                                     f'    print(f"{in_text(self._as(scope, node))}: the round {{{value}!r}} '
                                     'failed: {exc}")',
                                     "    continue"], path, close=True)
            self.tree.add((), test, [f"{done} += 1"], path)
            for inner, line in self._later or []:
                self._add(body, inner, [line])
        self.tree.leave()
        self._after(scope, node, outputs, done)

    def _given(self, scope: _Scope, inner: Dict[str, Any], code: str) -> None:
        """What a round gives, kept with that of the others."""
        assert scope.round is not None
        name, value = self._lists[inner["id"]], scope.round[1].name
        if inner["kind"] == "output":
            line = f"{name}.append(({value}, {code}))"
        else:
            line = f"{name}[{value}] = {code}" if inner["config"]["as"] == DICT else f"{name}.append({code})"
        if self._later is not None:
            self._later.append((inner, line))
        else:
            self._add(scope, inner, [*self._begin(scope, inner), line])

    def _collection(self, scope: _Scope, node: Dict[str, Any]) -> None:
        lines, variables = self._bound(scope, node)
        kind = node["config"]["type"]
        if COLLECTED in variables:
            code = variables[COLLECTED].name
            code = f"float({code})" if kind == "float" and variables[COLLECTED].kind == "integer" else code
        else:
            code = self.target.literal(constants(node)[COLLECTED][1], kind)
        if lines:
            self._add(scope, node, lines)
        self._given(scope, node, code)

    def _after(self, scope: _Scope, node: Dict[str, Any], outputs: Sequence[Dict[str, Any]],
               done: Optional[str]) -> None:
        """What the rounds of a loop gave, together."""
        node_id, config = node["id"], node["config"]
        lines, makes = [], []
        if done is not None:
            title = self._as(scope, node)
            lines += [f"if not {done}:", f"    raise ValueError({f'None of the rounds of {title!r} worked'!r})"]
        nothing = scope.needs._empty.get(node_id, set())
        for inner in outputs:
            own, port, given = inner["config"], OUT + inner["id"], self._lists[inner["id"]]
            if inner["kind"] == COLLECTION:
                as_set = "list(dict.fromkeys({}))" if (node_id, port) in self._read_by_nodes(scope) else "set({})"
                code = as_set.format(given) if own["as"] == SET else f"tuple({given})" if own["as"] == TUPLE else given
                code = f"{code} or None" if port in nothing else code
                form = own["as"] if own["as"] in (DICT, TUPLE) else "list"
                scope.values[node_id, port] = Variable(
                    given, collection_type(own, loops.variable_type(node)), form,
                    may_lack=self._may_lack(node, inner), from_data=True)
                if code != given:
                    lines.append(self.target.assign(given, code))
                continue
            name = self._new_table(scope, node, port, own["name"])
            if own.get("shape", loops.ROWS) == loops.COLUMNS:
                code = self.target.call("rounds_side_by_side", given, repr(own["value"]), repr(own.get("keys", [])))
            else:
                extra = {}
                if own.get("round_column"):
                    extra = {"column": repr(own["round_column"]), "kind": repr(loops.variable_type(node))}
                    if config["over"].get("column"):
                        extra["grouped_by"] = repr(config["over"]["column"])
                code = self.target.call("stack_rounds", given, repr(own.get("align", "strict")), **extra)
            lines.append(self.target.assign(name, f"{code} if {given} else None" if port in nothing else code))
            makes.append(name)
        if lines:
            self._add(scope, node, lines, makes)

    @staticmethod
    def _read_by_nodes(scope: _Scope) -> Set[Tuple[str, str]]:
        """The values that go into other nodes, where a set would have no order."""
        return {(source["node"], source.get("port", VALUE)) for node_id in scope.plan
                for source in (scope.nodes[node_id].get("bindings") or {}).values() if "node" in source}

    @staticmethod
    def _may_lack(node: Mapping[str, Any], inner: Mapping[str, Any]) -> bool:
        """Whether one of the values of a collection, or of its keys, may be missing."""
        source = (inner.get("bindings") or {}).get(COLLECTED) or {}
        groups = node["config"]["over"]["kind"] == loops.GROUPS
        return "node" not in source or groups and inner["config"]["as"] == DICT


__all__ = ["Given", "Problem", "Writer"]
