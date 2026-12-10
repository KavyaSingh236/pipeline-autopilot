"""Bounded record-edit vocabulary shared by the agents and the pipeline environment."""
import json
from collections import Counter
from copy import deepcopy


def canonical(rows):
    return Counter(json.dumps(r, sort_keys=True, allow_nan=False) for r in rows)


def apply_edits(rows, edits, *, max_rows=48, max_bytes=50000, max_edits=24):
    """Apply set/delete_field/delete_row/append edits.

    Indices refer to the input snapshot, not intermediate positions. Fields
    starting with an underscore are provenance metadata and can never be edited.
    """
    if not isinstance(edits, list) or not 1 <= len(edits) <= max_edits:
        raise ValueError(f"Expected 1-{max_edits} edits")
    out = deepcopy(rows)
    deleted, appended = set(), []
    for e in edits:
        if not isinstance(e, dict):
            raise ValueError("Invalid edit")
        op = e.get("op")
        if op == "append":
            row = e.get("row")
            if not isinstance(row, dict) or len(row) > 16 or any(str(k).startswith("_") for k in row):
                raise ValueError("Invalid row")
            if any(v is not None and type(v) not in (str, int, float, bool) for v in row.values()):
                raise ValueError("Only scalar values allowed")
            appended.append(deepcopy(row))
            continue
        i = e.get("index")
        if type(i) is not int or not 0 <= i < len(rows) or i in deleted:
            raise ValueError("Invalid index")
        if op == "delete_row":
            deleted.add(i)
        elif op in ("set", "delete_field"):
            field = e.get("field")
            if not isinstance(field, str) or not 1 <= len(field) <= 80 or field.startswith("_"):
                raise ValueError("Invalid field")
            if op == "set":
                value = e.get("value")
                if value is not None and type(value) not in (str, int, float, bool):
                    raise ValueError("Only scalar values allowed")
                out[i][field] = value
            else:
                out[i].pop(field, None)
        else:
            raise ValueError("Unsupported operation")
    result = [r for i, r in enumerate(out) if i not in deleted] + appended
    if len(result) > max_rows or len(json.dumps(result, allow_nan=False, default=str)) > max_bytes:
        raise ValueError("Edit result exceeds size limit")
    return result


def edit_signature(edits):
    return tuple(sorted((str(e.get("op")), str(e.get("field", "")), str(type(e.get("value")).__name__)) for e in edits if isinstance(e, dict)))
