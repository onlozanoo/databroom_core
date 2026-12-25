"""Collections: the values that the rounds of a loop give, gathered so that other nodes can use them.

A ``collection`` node, inside a loop, takes one value in each round (``bindings.value``), and the loop gives all of
them together, in the order of the rounds::

    {"kind": "collection", "config": {"name": "large", "as": "list", "type": "string"},
     "bindings": {"value": {"node": "v", "port": "value"}}}

``as``: ``list``, ``tuple``, ``set`` (without repeated values) or ``dict`` (the value of the round -> the one it gave).
As JSON, a collection says what it is: ``{"as": "set", "type": "string", "items": ["a", "b"]}``, and a dictionary, whose
keys may not be texts, ``{"as": "dict", "key_type": "string", "type": "float", "items": [["a", 1.5]]}``. In Python it is
the real thing (:func:`as_python`).

Other nodes take one through a binding: a list, a tuple or a set where several columns or values go and in the names
used with ``in``; a dictionary where a mapping goes.
"""

import datetime
from typing import Any, Dict, List, Mapping, Optional, Sequence, Tuple

from databroom.workflow.model import PARAMETER_TYPES, is_of_type

COLLECTION = "collection"
LIST, TUPLE, SET, DICT = "list", "tuple", "set", "dict"
FORMS = (LIST, TUPLE, SET, DICT)


def list_of(kind: str) -> str:
    """The type of a list, a tuple or a set of values: where they go, they are the same."""
    return f"list<{kind}>"


def dict_of(key: str, kind: str) -> str:
    return f"dict<{key},{kind}>"


LIST_TYPES = tuple(list_of(kind) for kind in PARAMETER_TYPES)
DICT_TYPES = tuple(dict_of(key, kind) for key in PARAMETER_TYPES for kind in PARAMETER_TYPES)


def item_type(kind: str) -> str:
    """The type of the values of a type of collection."""
    return kind[:-1].partition("<")[2].rpartition(",")[2]


def accepted_from(kind: str) -> Tuple[str, ...]:
    """The other types of collection that fit where ``kind`` goes: a whole number is a valid decimal one."""
    if kind == list_of("float"):
        return (list_of("integer"),)
    key, _, value = kind[:-1].partition("<")[2].partition(",")
    return (dict_of(key, "integer"),) if kind.startswith("dict<") and value == "float" else ()


def collection_problem(config: Mapping[str, Any]) -> Optional[str]:
    """What is wrong with the configuration of a ``collection``, if anything is."""
    if config.get("as") not in FORMS:
        return f"'as' is one of {', '.join(FORMS)}"
    if config.get("type") not in PARAMETER_TYPES:
        return f"'type' is one of {', '.join(PARAMETER_TYPES)}"
    return None


def collection_type(config: Mapping[str, Any], key_type: str) -> str:
    """The type of what a ``collection`` gives, in a loop whose rounds have values of ``key_type``."""
    return dict_of(key_type, config["type"]) if config["as"] == DICT else list_of(config["type"])


def gathered(config: Mapping[str, Any], key_type: str, given: Sequence[Tuple[Any, Any]]) -> Dict[str, Any]:
    """The collection of ``(value of the round, value it gave)``, in the order of the rounds."""
    items: List[Any] = [value for _, value in given]
    if config["as"] == SET:
        items = list(dict.fromkeys(items))
    if config["as"] == DICT:
        return {"as": DICT, "key_type": key_type, "type": config["type"],
                "items": [[key, value] for key, value in given]}
    return {"as": config["as"], "type": config["type"], "items": items}


def sample_of(kind: str, samples: Mapping[str, Any]) -> Any:
    """A value of a type of collection, to check what it goes into before the real one is known."""
    one = samples[item_type(kind)]
    if kind.startswith("dict<"):
        key = kind.partition("<")[2].partition(",")[0]
        return {"as": DICT, "key_type": key, "type": item_type(kind), "items": [[samples[key], one]]}
    return {"as": LIST, "type": item_type(kind), "items": [one]}


def _own(kind: str, value: Any) -> Any:
    if value is None:
        return None
    if kind == "date":
        return datetime.date.fromisoformat(value)
    return float(value) if kind == "float" else value


def as_python(collection: Mapping[str, Any]) -> Any:
    """The ``list``, ``tuple``, ``set`` or ``dict`` that a collection is, with its dates as dates."""
    kind = collection["type"]
    if collection["as"] == DICT:
        return {_own(collection["key_type"], key): _own(kind, value) for key, value in collection["items"]}
    return {LIST: list, TUPLE: tuple, SET: set}[collection["as"]](_own(kind, value) for value in collection["items"])


def value_problem(kind: str, value: Any) -> Optional[str]:
    """Why a value cannot go in a collection of values of ``kind``."""
    return None if value is None or is_of_type(value, kind) else f"the value {value!r} is not of the type {kind}"
