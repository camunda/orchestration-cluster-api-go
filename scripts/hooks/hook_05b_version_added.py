"""Hook 05b — tolerate response fields added after the operation that returns them.

The spec records when each property appeared: a schema may carry
``x-properties-added-in-version`` entries (``{propertyName, addedInVersion |
addedInVersionOverride}``), and each operation its own ``x-added-in-version``. The oldest
server that has an operation omits every property added after it, and the generated
presence check (``no value given for required property ...``) then fails the whole call.

For every model a response reaches, this hook takes the oldest operation that returns it
and, for each listed property dated after that operation:

* drops the required-presence check, so a response without it decodes;
* for a non-pointer, non-``Nullable`` field (which would otherwise read as its zero
  value, e.g. ``isAnonymous`` as ``false``), records its absence in an unexported
  bitmask: ``Has<Field>()`` reports it, ``Get<Field>Ok()`` returns ``false``,
  ``Set<Field>`` clears it, and ``ToMap``/``MarshalJSON`` leave the property out rather
  than invent a value. A nonzero value written to the field directly also counts as
  present;
* for a ``Nullable`` field, guards its ``ToMap`` entry with ``IsSet()``, so an omitted
  property re-marshals as omitted rather than as an explicit ``null``.

Required properties the spec does not date keep their checks. Request-only models are
untouched: the SDK builds those itself. Generation fails if a listed field is absent from
its generated model, so an upstream rename cannot silently drop the tolerance.

Hook 05's lists stay for fields the spec does not date (alpha servers, union-shaped
models).
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

EXTENSION = "x-properties-added-in-version"
_VAR = re.compile(r"var\w+ := _(\w+)\{\}")


def _version(text: str) -> tuple[int, ...]:
    """The release ``(major, minor, patch)`` of ``text``. A prerelease or build suffix
    (``8.10.0-alpha3``, ``8.10.0+build.7``) is part of that release, not newer than it."""
    m = re.match(r"\s*v?(\d+)(?:\.(\d+))?(?:\.(\d+))?(?![\d.])", text)
    if not m:
        raise RuntimeError(f"hook_05b: unreadable version {text!r} in {EXTENSION}")
    return tuple(int(g or 0) for g in m.groups())


def _ref_name(ref: str) -> str:
    return ref.rsplit("/", 1)[-1]


def version_added(schemas: dict) -> dict[str, dict[str, str]]:
    """Schema name -> {wire name: added-in version}, including ``allOf`` parents."""

    def own(schema: dict) -> dict[str, str]:
        out = {}
        for entry in schema.get(EXTENSION) or []:
            if not isinstance(entry, dict) or not entry.get("propertyName"):
                raise RuntimeError(f"hook_05b: malformed {EXTENSION} entry {entry!r}")
            out[entry["propertyName"]] = str(
                entry.get("addedInVersion") or entry.get("addedInVersionOverride") or ""
            )
        return out

    def collect(schema: dict, seen: frozenset) -> dict[str, str]:
        out: dict[str, str] = {}
        for sub in schema.get("allOf") or []:
            if isinstance(sub, dict) and sub.get("$ref"):
                name = _ref_name(sub["$ref"])
                if name not in seen and isinstance(schemas.get(name), dict):
                    out.update(collect(schemas[name], seen | {name}))
            elif isinstance(sub, dict):
                out.update(collect(sub, seen))
        out.update(own(schema))
        return out

    result = {}
    for name, schema in schemas.items():
        if isinstance(schema, dict):
            props = collect(schema, frozenset({name}))
            if props:
                result[name] = props
    return result


def _op_floors(spec: dict) -> dict[str, tuple[int, ...]]:
    """Schema name -> the oldest ``x-added-in-version`` of the operations whose responses
    reach it. That operation's oldest server is the oldest one the schema is decoded from."""
    schemas = spec.get("components", {}).get("schemas", {})
    responses = spec.get("components", {}).get("responses", {})
    floors: dict[str, tuple[int, ...]] = {}
    for item in spec.get("paths", {}).values():
        for op in item.values():
            if not isinstance(op, dict) or "responses" not in op:
                continue
            added = op.get("x-added-in-version")
            version = _version(str(added)) if added else (0,)
            todo: set[str] = set()
            _refs(op["responses"], todo)
            seen: set[str] = set()
            stack = list(todo)
            while stack:
                name = stack.pop()
                if name in seen:
                    continue
                seen.add(name)
                node = schemas.get(name, responses.get(name))
                if node is not None:
                    nxt: set[str] = set()
                    _refs(node, nxt)
                    stack.extend(nxt)
            for name in seen:
                if name not in floors or version < floors[name]:
                    floors[name] = version
    # A refinement (allOf-extension) is decoded from the same output as its base.
    grew = True
    while grew:
        grew = False
        for name, node in schemas.items():
            if not isinstance(node, dict):
                continue
            bases = _bases(node)
            for base in bases:
                if base in floors and (name not in floors or floors[base] < floors[name]):
                    floors[name] = floors[base]
                    grew = True
    return floors


def _bases(node: dict) -> set[str]:
    """The schemas ``node`` inherits from: the ``$ref`` members of its ``allOf``, and of
    the ``allOf`` of its inline members. A reference under ``properties`` or ``items`` is a
    field type, not a base, so it never lowers the floor."""
    out: set[str] = set()
    for sub in node.get("allOf") or []:
        if not isinstance(sub, dict):
            continue
        if isinstance(sub.get("$ref"), str):
            out.add(_ref_name(sub["$ref"]))
        else:
            out |= _bases(sub)
    return out


def _refs(node, acc: set[str]) -> None:
    if isinstance(node, dict):
        for k, v in node.items():
            if k == "$ref" and isinstance(v, str):
                acc.add(_ref_name(v))
            else:
                _refs(v, acc)
    elif isinstance(node, list):
        for v in node:
            _refs(v, acc)


def tolerated(spec: dict, response_schemas: set[str]) -> dict[str, list[str]]:
    """Response schema -> wire names added after the oldest operation that returns it.

    A schema no dated operation reaches (a refinement only, say) tolerates every listed
    property: some older server omits each of them."""
    floors = _op_floors(spec)
    out = {}
    for name, props in version_added(spec.get("components", {}).get("schemas", {})).items():
        if name not in response_schemas:
            continue
        limit = floors.get(name, (0,))
        newer = sorted(p for p, v in props.items() if v and _version(v) > limit)
        if newer:
            out[name] = newer
    return out


def _response_schemas(spec: dict) -> set[str]:
    path = Path(__file__).with_name("hook_10_lenient_responses.py")
    loader = importlib.util.spec_from_file_location("hook_10_lenient_responses", path)
    mod = importlib.util.module_from_spec(loader)
    loader.loader.exec_module(mod)
    return mod.response_schemas(spec)


PRESENCE = "versionAddedAbsent"


def _field_decl(text: str, wire: str):
    """(Go name, Go type) of the struct field for ``wire``."""
    m = re.search(r'^\t(\w+) (\S+) `json:"' + re.escape(wire) + r'(?:,[^"]*)?"[^`]*`', text, re.MULTILINE)
    return (m.group(1), m.group(2)) if m else None


def _track_presence(model: str, text: str, fields: list[tuple[str, str]]) -> str:
    """Record which of ``fields`` (Go name, wire name) the decoded JSON lacked, so the
    caller can tell an absent property from its zero value, and leave them out of
    ``ToMap``/``MarshalJSON`` instead of inventing a value."""
    if len(fields) > 64:
        raise RuntimeError(f"hook_05b: {model} tracks {len(fields)} version-added fields, more than 64")
    # 1. The bitmask. An unexported integer keeps the struct comparable.
    struct = re.compile(r"^(type " + re.escape(model) + r" struct \{\n)", re.MULTILINE)
    text, n = struct.subn(
        r"\1\t// " + PRESENCE + " has bit i set when the decoded response lacked the i-th\n"
        "\t// property the spec dates after this operation (an older server omits it).\n"
        "\t" + PRESENCE + " uint64\n",
        text,
        count=1,
    )
    if n != 1:
        raise RuntimeError(f"hook_05b: no struct for {model}")
    # The absence bit only describes the decoded response: a nonzero value written to the
    # exported field afterwards is present, so it reads back and serialises.
    present = "versionAddedPresent"
    if f") {present}(" in text:
        raise RuntimeError(f"hook_05b: {model} already has {present}")
    text, n = re.subn(r"^import \(\n", 'import (\n\t"reflect"\n', text, count=1, flags=re.MULTILINE)
    if n != 1:
        raise RuntimeError(f"hook_05b: no import block in {model}")
    text += (
        f"\n// {present} reports whether a version-added field holds a value: the decoded\n"
        f"// response sent it, or it was set (directly or through its setter) since.\n"
        f"func (o *{model}) {present}(bit uint64, v any) bool {{\n"
        f"\treturn o.{PRESENCE}&bit == 0 || !reflect.ValueOf(v).IsZero()\n}}\n"
    )
    # 2. Decoding: mark the missing keys.
    assign = re.compile(r"^(\t\*o = " + re.escape(model) + r"\(var" + re.escape(model) + r"\)\n)", re.MULTILINE)
    marks = "".join(
        f'\tif _, ok := allProperties["{wire}"]; !ok {{\n\t\to.{PRESENCE} |= {1 << i}\n\t}}\n'
        for i, (_, wire) in enumerate(fields)
    )
    text, n = assign.subn(lambda m: m.group(1) + marks, text, count=1)
    if n != 1 or "allProperties := " not in text:
        raise RuntimeError(f"hook_05b: unexpected UnmarshalJSON shape in {model}")
    for i, (go, wire) in enumerate(fields):
        bit = 1 << i
        # 3. Has<Field>, GetOk reports absence, Set clears it.
        if re.search(r"\) Has" + go + r"\(\)", text):
            raise RuntimeError(f"hook_05b: {model} already has Has{go}")
        ok = re.compile(
            r"(func \(o \*" + re.escape(model) + r"\) Get" + go + r"Ok\(\) \([^)]*\) \{\n(?:.*\n)*?\treturn (&?o\." + go + r"), )true\n"
        )
        text, n = ok.subn(lambda m: m.group(1) + f"o.{present}({bit}, o.{go})\n", text, count=1)
        if n != 1:
            raise RuntimeError(f"hook_05b: unexpected Get{go}Ok in {model}")
        setter = re.compile(r"(func \(o \*" + re.escape(model) + r"\) Set" + go + r"\(v [^)]*\) \{\n(?:.*\n)*?)\}\n")
        has = (
            f"// Has{go} reports whether the server sent {wire}. A server older than the\n"
            f"// version that added it omits it, and Get{go} then returns the zero value.\n"
            f"func (o *{model}) Has{go}() bool {{\n\treturn o != nil && o.{present}({bit}, o.{go})\n}}\n\n"
        )
        text, n = setter.subn(lambda m: m.group(1) + f"\to.{PRESENCE} &^= {bit}\n}}\n\n" + has, text, count=1)
        if n != 1:
            raise RuntimeError(f"hook_05b: unexpected Set{go} in {model}")
        # 4. Encoding: leave an absent property out.
        put = re.compile(r'^\ttoSerialize\["' + re.escape(wire) + r'"\] = (.*)\n', re.MULTILINE)
        text, n = put.subn(
            lambda m: f"\tif o.{present}({bit}, o.{go}) {{\n\t\ttoSerialize[\"{wire}\"] = {m.group(1)}\n\t}}\n",
            text,
            count=1,
        )
        if n != 1:
            raise RuntimeError(f"hook_05b: unexpected ToMap entry for {wire} in {model}")
    return text


def _omit_unset_nullable(model: str, text: str, go: str, wire: str) -> str:
    """Leave a tolerated ``Nullable`` field out of ``ToMap`` when it was never set, so an
    omitted property re-marshals as omitted rather than as an explicit ``null``."""
    put = re.compile(r'^\ttoSerialize\["' + re.escape(wire) + r'"\] = (o\.' + re.escape(go) + r'\.Get\(\))\n', re.MULTILINE)
    text, n = put.subn(
        lambda m: f"\tif o.{go}.IsSet() {{\n\t\ttoSerialize[\"{wire}\"] = {m.group(1)}\n\t}}\n",
        text,
        count=1,
    )
    if n != 1 and not re.search(r'\tif o\.' + re.escape(go) + r'\.IsSet\(\) \{\n\t\ttoSerialize\["' + re.escape(wire) + '"\]', text):
        raise RuntimeError(f"hook_05b: unexpected ToMap entry for {wire} in {model}")
    return text


def run(ctx) -> None:
    spec = json.loads(Path(ctx["spec_path"]).read_text(encoding="utf-8"))
    wanted = tolerated(spec, _response_schemas(spec))
    models = {}
    for path in sorted(Path(ctx["client_dir"]).glob("model_*.go")):
        m = _VAR.search(path.read_text(encoding="utf-8"))
        if m:
            models[m.group(1)] = path
    relaxed = tracked = 0
    for name, fields in sorted(wanted.items()):
        path = models.get(name)
        if path is None:
            continue  # a schema the generator inlines (no model of its own)
        text = path.read_text(encoding="utf-8")
        track = []
        for field in fields:
            decl = _field_decl(text, field)
            if decl is None:
                raise RuntimeError(
                    f"hook_05b: {path.name} has no field {field!r}, which the spec lists in "
                    f"{EXTENSION}; the model or field was renamed"
                )
            line = re.compile(r'^[ \t]*"' + re.escape(field) + r'",[ \t]*\r?\n', re.MULTILINE)
            text, n = line.subn("", text)
            relaxed += n
            go, typ = decl
            # Optional (pointer) and Nullable fields already tell absence apart in memory.
            if typ.startswith("Nullable"):
                text = _omit_unset_nullable(name, text, go, field)
            elif not typ.startswith("*"):
                track.append((go, field))
        if track:
            text = _track_presence(name, text, track)
            tracked += len(track)
        path.write_text(text, encoding="utf-8")
    print(f"    relaxed {relaxed} required check(s) on version-added fields; tracked presence of {tracked}")
