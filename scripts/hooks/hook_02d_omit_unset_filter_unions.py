"""Hook 02d — omit unset filter-property unions (and filters left empty) on the wire.

Hook 02b makes a filter-property union decoded from ``{}`` an *unset* wrapper,
which marshals to ``null`` on its own. A parent struct holds the union through a
pointer, so ``ToMap``'s ``!IsNil`` guard keeps the key and the request carries
``"name": null``: the spec does not mark these schemas nullable, and every other
SDK omits the key (orchestration-cluster-api-go#167).

This hook:

* adds ``isUnsetOnWire`` to every ``*FilterProperty`` union (true when no
  branch is set);
* adds ``isUnsetOnWire`` to every struct holding such a union field (true when
  its ``ToMap`` is empty), so a ``filter`` whose properties are all unset is
  dropped as well, as the other SDKs do;
* adds the ``isUnsetOnWire`` helper to ``utils.go`` and guards the ``ToMap`` key of every
  optional pointer field of those types with it. ``IsNil`` and the ``Has``/``Get`` accessors keep their
  semantics.

The standalone union still marshals to ``null`` (hook 02b); only the parent
key is omitted.
"""
from __future__ import annotations

import re
from pathlib import Path

_HELPER = """
// wireUnsetter is implemented by values that carry no data on the wire (an
// unset filter-property union, or a filter whose properties are all unset).
type wireUnsetter interface {
\tisUnsetOnWire() bool
}

// isUnsetOnWire reports whether v should be omitted from a request body
// (orchestration-cluster-api-go#167).
func isUnsetOnWire(v interface{}) bool {
\tu, ok := v.(wireUnsetter)
\treturn ok && u.isUnsetOnWire()
}
"""

_UNION_METHOD = """
// isUnsetOnWire reports whether no branch is set, so a parent omits the key
// instead of sending `null` (orchestration-cluster-api-go#167).
func (obj *%s) isUnsetOnWire() bool {
\treturn obj == nil || obj.GetActualInstance() == nil
}
"""

_STRUCT_METHOD = """
// isUnsetOnWire reports whether every property is unset, so a parent omits
// the key (orchestration-cluster-api-go#167).
func (o *%s) isUnsetOnWire() bool {
\tif o == nil {
\t\treturn true
\t}
\tm, err := o.ToMap()
\treturn err == nil && len(m) == 0
}
"""

_TOMAP = re.compile(r"(func \(o \w+\) ToMap\(\) \(map\[string\]interface\{\}, error\) \{\n)(.*?)(\n\}\n)", re.S)
_GUARD = re.compile(r"if !IsNil\(o\.(\w+)\) \{")
_FIELD = re.compile(r"^\t\w+ \*(\w+FilterProperty) `json:", re.M)
_ANY_FIELD = re.compile(r"^\t(\w+) \*(\w+) `json:", re.M)
_STRUCT = re.compile(r"^type (\w+) struct \{", re.M)


def _snake(name: str) -> str:
    return re.sub(r"(?<!^)(?=[A-Z])", "_", name).lower()


def run(ctx) -> None:
    client_dir: Path = ctx["client_dir"]
    unions = {
        u["name"]
        for u in ctx["metadata"].get("unions", [])
        if u.get("name", "").endswith("FilterProperty")
    }
    if not unions:
        raise RuntimeError("spec metadata lists no *FilterProperty unions; refusing to patch nothing")

    utils = client_dir / "utils.go"
    text = utils.read_text(encoding="utf-8")
    if "func isUnsetOnWire(" not in text:
        utils.write_text(text + _HELPER, encoding="utf-8")

    for name in sorted(unions):
        path = client_dir / f"model_{_snake(name)}.go"
        text = path.read_text(encoding="utf-8")
        if "isUnsetOnWire" not in text:
            path.write_text(text + _UNION_METHOD % name, encoding="utf-8")

    # Pass 1: structs holding a union field become omittable too.
    files = {p: p.read_text(encoding="utf-8") for p in sorted(client_dir.glob("model_*.go"))}
    omittable = set(unions)
    parents = 0
    for path, text in files.items():
        if any(f in unions for f in _FIELD.findall(text)):
            structs = [s for s in _STRUCT.findall(text) if not s.startswith("Nullable")]
            if len(structs) != 1:
                raise RuntimeError(f"expected one struct in {path.name}, found {structs}")
            omittable.add(structs[0])
            if "isUnsetOnWire() bool" not in text:
                files[path] = text + _STRUCT_METHOD % structs[0]
            parents += 1
    if parents == 0:
        raise RuntimeError("found no struct holding a filter-property union; refusing to patch nothing")

    # Pass 2: guard the ToMap keys of omittable-typed pointer fields only.
    guarded = 0
    for path, text in files.items():
        types = dict(_ANY_FIELD.findall(text))

        def guard_field(m: re.Match) -> str:
            nonlocal guarded
            if types.get(m.group(1)) not in omittable:
                return m.group(0)
            guarded += 1
            return f"if !IsNil(o.{m.group(1)}) && !isUnsetOnWire(o.{m.group(1)}) {{"

        def guard(m: re.Match) -> str:
            return m.group(1) + _GUARD.sub(guard_field, m.group(2)) + m.group(3)

        new_text = _TOMAP.sub(guard, text)
        if new_text != path.read_text(encoding="utf-8"):
            path.write_text(new_text, encoding="utf-8")
    print(f"    {parents} filter structs omit when empty; guarded {guarded} ToMap keys")
