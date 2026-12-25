"""The code of a workflow in R, with the tidyverse.

A table is a tibble, a value is a vector of one and what a branch did not make is ``NULL``. The operations are those of
the R scripts of a pipeline (``generators/emitters/r.py``). What they cannot say as Databroom does it is refused, and so
are the loops, the rules of an ``assert`` and the functions of the user.
"""

import re
from typing import Any, Dict, Iterable, List, Mapping, Optional, Sequence, Set, Tuple

from databroom.core.expr.nodes import Node
from databroom.generators.base import _R_ENCODINGS, _R_PICKLE, _R_READERS, _r_reader, _read_options, _source_type
from databroom.generators.emitters import EmitState, Unsupported, comment_lines, get_emitter, lower, steps_from_history
from databroom.generators.emitters import r as emitted
from databroom.workflow.scalars import Scalar, r_scalar
from databroom.workflow.tree import Names
from databroom.workflow.variables import R

_WIDTH = 110
_KEPT = {"if", "else", "repeat", "while", "function", "for", "next", "break", "TRUE", "FALSE", "NULL", "Inf", "NaN",
         "NA", "in", "T", "F", "c", "df", "n", "pi", "letters", "LETTERS", "datasets"}

HELPERS = {
    "db_missing": 'db_missing <- c("", "#N/A", "#N/A N/A", "#NA", "-1.#IND", "-1.#QNAN", "-NaN", "-nan", "1.#IND", '
                  '"1.#QNAN",\n                "<NA>", "N/A", "NA", "NULL", "NaN", "None", "n/a", "nan", "null")',
    "db_read": '''# A delimited file: the columns in text are read as they are, the others are numbers or TRUE and FALSE
db_read <- function(path, text = character(), delim = ",", encoding = "UTF-8") {
  x <- read_delim(path, delim = delim, na = db_missing, trim_ws = FALSE, show_col_types = FALSE,
                  col_types = cols(.default = col_character()), locale = locale(encoding = encoding))
  for (name in setdiff(names(x), text)) {
    v <- str_trim(x[[name]])
    if (any(!is.na(v)) && all(v[!is.na(v)] %in% c("True", "False", "TRUE", "FALSE", "true", "false"))) {
      x[[name]] <- toupper(v) == "TRUE"
      next
    }
    number <- suppressWarnings(as.numeric(v))
    if (any(is.na(number) & !is.na(v))) stop(sprintf("%s: the column '%s' has values that are not numbers", path, name))
    x[[name]] <- number
  }
  x
}''',
    "db_only_value": '''# The value of the only row of a table
db_only_value <- function(x, column, kind) {
  if (nrow(x) != 1) stop(sprintf("The table has %d rows, and there is an only value in a table of one", nrow(x)))
  value <- x[[column]]
  if (is.na(value)) stop(sprintf("There is no value in '%s': the table is empty, or all of it is missing", column))
  ok <- switch(kind, string = is.character(value), bool = is.logical(value), float = is.numeric(value),
               integer = is.numeric(value) && value == floor(value),
               date = inherits(value, c("Date", "POSIXct")) && format(value, "%H%M%S") == "000000")
  if (!ok) stop(sprintf("The value of '%s' is not of the type %s", column, kind))
  if (kind == "date") as.POSIXct(format(value, "%Y-%m-%d"), tz = "UTC") else value
}''',
    "db_chosen_branch": '''# The table of the only branch that ran; the others are NULL
db_chosen_branch <- function(..., optional = FALSE) {
  there <- Filter(Negate(is.null), list(...))
  if (length(there) > 1) stop(sprintf("%d branches ran at once, and only one can go on", length(there)))
  if (length(there) == 0 && !optional) stop("None of the branches ran")
  if (length(there)) there[[1]] else NULL
}''',
    "db_written": '''# A value as a text: a decimal number always has decimals, and thousands may have a mark
db_written <- function(x, kind = "", digits = NULL, mark = "", percent = FALSE) {
  if (is.na(x)) return("null")
  if (is.logical(x)) return(if (x) "true" else "false")
  if (inherits(x, "POSIXct")) return(format(x, "%Y-%m-%d"))
  if (!is.numeric(x)) return(as.character(x))
  if (percent) x <- x * 100
  if (is.null(digits)) {
    digits <- 0
    while (digits < 17 && as.numeric(formatC(x, format = "f", digits = digits)) != x) digits <- digits + 1
    if (kind == "float") digits <- max(digits, 1)
  }
  paste0(formatC(x, format = "f", digits = digits, big.mark = mark), if (percent) "%" else "")
}''',
}
_NEEDS = {"db_read": ("db_missing",)}


class RTarget:
    """What each thing that a workflow does is in R."""

    code = R
    language = "r"
    template = "workflow/r.j2"
    comment = "#"
    scripts = "the R scripts"
    branches = names_outputs = True
    loops = rules = alternatives = own_functions = False
    gives_nothing = True
    nothing = "{} <- NULL"
    fold = staticmethod(str)
    both = " && "
    engine = "pandas"  # the one its data is looked at in

    def __init__(self, names: Names):
        self.names = names
        self.state = EmitState(language="R")
        self.called: Dict[str, None] = {}
        self.columns: Set[str] = set()  # those of the tables: inside a verb they go before the variables
        self._outputs: Dict[Tuple[str, str], str] = {}
        self._kinds: Set[str] = set()

    # -- small things ----------------------------------------------------------------------------------
    @staticmethod
    def literal(value: Any, kind: Optional[str] = None) -> str:
        """A value as JSON has it, of a type, as code."""
        if kind == "date" and value is not None:
            return f'as.POSIXct("{value}", tz = "UTC")'
        return emitted.literal(float(value) if kind == "float" and value is not None else value)

    def scalar(self, node: Node, names: Mapping[str, str], types: Mapping[str, str], may_lack: Set[str],
               whole: bool) -> Scalar:
        found = r_scalar(node, names, types, may_lack)
        for helper in found.helpers:
            self.state.need(helper)
        return Scalar(f"as.integer({found.code})", found.needed) if whole else found

    @staticmethod
    def assign(name: str, code: str, kind: Optional[str] = None) -> str:
        return f"{name} <- {code}"

    def call(self, function: str, *args: str, **kwargs: str) -> str:
        """A call to one of the functions that the script carries."""
        name = f"db_{function}"
        for needed in (*_NEEDS.get(name, ()), name):
            self.called.setdefault(needed)
        return f"{name}({', '.join([*args, *(f'{key} = {value}' for key, value in kwargs.items())])})"

    @staticmethod
    def refuse(message: str) -> str:
        return f"stop({emitted.string(message)})"

    @staticmethod
    def fail_without(name: str, message: str) -> List[str]:
        return [f"if (is.na({name})) stop({emitted.string(message)})"]

    def take(self, name: str, table: str, column: str, kind: str) -> List[str]:
        return [self.assign(name, self.call("only_value", table, emitted.string(column), emitted.string(kind)))]

    @staticmethod
    def take_size(name: str, table: str, kind: str) -> List[str]:
        return [f"{name} <- as.numeric(nrow({table}))" if kind == "float" else f"{name} <- nrow({table})"]

    # -- conditions ------------------------------------------------------------------------------------
    @staticmethod
    def there(name: str) -> str:
        return f"!is.null({name})"

    @staticmethod
    def chose(name: str, port: Any) -> str:
        return name if port is True else f"!{name}" if port is False else f"{name} == {emitted.string(port)}"

    @staticmethod
    def when(test: str, code: str) -> str:
        return f"if ({test}) {code} else NULL"

    @staticmethod
    def cases(name: str, tests: Sequence[Tuple[str, str]], other: Optional[str], message: str) -> List[str]:
        lines = []
        for number, (test, called) in enumerate(tests):
            lines += [f"{'} else if' if number else 'if'} ({test}) {{", f"  {name} <- {emitted.string(called)}"]
        last = f"stop({emitted.string(message)})" if other is None else f"{name} <- {emitted.string(other)}"
        return [*lines, "} else {", f"  {last}", "}"]

    @classmethod
    def one_of(cls, name: str, values: Sequence[Any], kind: str) -> str:
        items = [cls.literal(value, kind) for value in values]
        return f"{name} == {items[0]}" if len(items) == 1 else f"{name} %in% c({', '.join(items)})"

    @staticmethod
    def guarded(test: str, lines: Sequence[str]) -> List[str]:
        return [f"if ({test}) {{", *(f"  {line}" for line in lines), "}"]

    # -- data ------------------------------------------------------------------------------------------
    def source(self, source: Mapping[str, Any], name: str, schema: Any = None, called: str = "") -> List[str]:
        """The lines that read a file. ``schema``: its columns, their types and which ones are text."""
        kind, options = _source_type(dict(source)), _read_options(dict(source))
        if kind == "pickle":
            raise Unsupported(_R_PICKLE)
        self._kinds.add(kind)
        columns, dtypes, text = schema or ([], [], [])
        if kind != "csv":
            dates = [column for column, dtype in zip(columns, dtypes) if dtype.startswith("datetime")]
            code = _r_reader(dict(source))
            if dates and kind == "json":
                code += f' %>%\n  mutate(across(all_of({emitted.strings(dates)}), ~ as.POSIXct(.x, tz = "UTC")))'
            return [f"{name} <- {code}"]
        given = {}
        if text:
            given["text"] = emitted.strings(text)
        if "sep" in options:
            given["delim"] = emitted.string(options["sep"])
        if options.get("encoding"):
            key = str(options["encoding"]).lower().replace("-", "").replace("_", "")
            given["encoding"] = emitted.string(_R_ENCODINGS.get(key, options["encoding"]))
        return [self.assign(name, self.call("read", emitted.string(str(source["path"])), **given))]

    # -- operations ------------------------------------------------------------------------------------
    def operation(self, records: Sequence[Dict[str, Any]], tables: Mapping[str, str], src: str, dst: str,
                  state: EmitState) -> str:
        """The steps of ``records`` on the table ``src``, into ``dst``. ``tables``: the others they use, by the name
        they have for them."""
        steps = steps_from_history([dict(record) for record in records])
        state.tables = dict(tables)
        many, pieces, named = len(records) > 1, [], {}
        module = get_emitter(self.language)
        for step in lower(steps):
            try:
                piece = module.emitter.emit(step, state)
            except Unsupported as exc:
                raise Unsupported((f"step {step.index}, {step.shown}: " if many else "") + exc.reason) from None
            if step.output:
                into = self._outputs.setdefault((dst, step.output), "") or self.names.new(step.output)
                self._outputs[dst, step.output] = state.tables[step.output] = into
                named[f"datasets[[{emitted.string(step.output)}]]"] = into
            pieces.append((step, piece))
        verbs = self._verbs(pieces, many)
        if verbs is not None:
            last = max((place for place, verb in enumerate(verbs) if not verb.startswith("#")), default=-1)
            return "\n".join([f"{dst} <- {src}{' %>%' if last >= 0 else ''}", *(
                f"  {verb}{' %>%' if place < last and not verb.startswith('#') else ''}"
                for place, verb in enumerate(verbs))])
        code = emitted.assemble(pieces, state)
        for text, into in named.items():
            code = code.replace(f"{text} <-", f"{into} <<-").replace(text, into)
        body = "\n".join(f"  {line}" if line else "" for line in f"df <- {src}\n\n{code}\n\ndf".split("\n"))
        return f"{dst} <- local({{\n{body}\n}})"

    @staticmethod
    def _verbs(pieces: Sequence[Tuple[Any, Any]], many: bool) -> Optional[List[str]]:
        """The verbs of all the steps, one after the other, or ``None`` when some of it is not a verb."""
        found: List[str] = []
        before = 0
        for step, piece in pieces:
            own = [item for item in (piece if isinstance(piece, list) else [piece]) if item is not None]
            if step.output or any(not isinstance(item, str) or re.search(r"\bdf\b", item) for item in own):
                return None
            if own and step.index != before:
                found += [f"# {step.index}. {step.heading}"] if many else []
                found += comment_lines(step)
                before = step.index
            found += own
        return found

    @staticmethod
    def tidy(text: str) -> str:
        """The code of a node with a single short verb in one line."""
        lines = text.split("\n")
        whole = " ".join(line.strip() for line in lines)
        fits = len(lines) == 2 and lines[0].endswith(" %>%") and len(whole.replace("_databroom_name_", "")) <= _WIDTH
        return whole if fits else text

    @staticmethod
    def inline(text: str, dst: str) -> Optional[str]:
        return None

    # -- the whole script ------------------------------------------------------------------------------
    def finish(self, body: str) -> Dict[str, Any]:
        """What the template needs, and the names that a variable cannot have."""
        given = emitted.context(self.state)
        helpers = [*(HELPERS[name] for name in HELPERS if name in self.called), *given["r_helpers"]]
        readers = [package for kind, package in _R_READERS.items() if kind in self._kinds]
        called = set(re.findall(r"^(\w+) <-", "\n".join(helpers), flags=re.MULTILINE))
        return {"body": body, "taken": {*_KEPT, *self.columns, *called}, "helpers": helpers,
                "libraries": self.state.libraries, "readers": readers}

    def show(self, pieces: Iterable[Tuple[str, Optional[str], str, str, bool]]) -> str:
        """Say a text: ``(what is written, the code of the value after it, how it is written, its type, …)``."""
        texts = []
        for written, code, form, kind, _ in pieces:
            if written:
                texts.append(emitted.string(written))
            if code is not None:
                given = {"digits": form.strip(",.f%")} if "." in form else {"kind": emitted.string(kind)}
                if form.startswith(","):
                    given["mark"] = emitted.string(",")
                if form.endswith("%"):
                    given["percent"] = "TRUE"
                texts.append(self.call("written", code, **given))
        return f"cat({', '.join([*texts, emitted.string(chr(10))])}, sep = \"\")"

    @staticmethod
    def show_rows(table: str, rows: int) -> str:
        return f"print(head({table}, {rows}))"

    @staticmethod
    def called_as(mark: str) -> str:
        return mark

    @staticmethod
    def result(title: str, table: str) -> List[str]:
        return [f"cat({emitted.string(title + ':')}, nrow({table}), \"rows x\", ncol({table}), \"columns\\n\")",
                f"print(head({table}))"]

    @staticmethod
    def saving(table: str, file: str) -> str:
        return f"# write_csv({table}, {emitted.string(file + '.csv')})"


__all__ = ["RTarget"]
