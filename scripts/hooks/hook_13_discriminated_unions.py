"""Hook 13 — missing and unknown discriminators in ``oneOf`` wrappers (#239).

openapi-generator's discriminated ``UnmarshalJSON`` dispatches on the tag and,
when the tag is missing or matches no mapped value, falls through to
``return nil`` with every branch unset. The wrapper then claims success, skips the
member's required-field checks, and fails later in ``MarshalJSON``.

Two rules, both read from the bundled spec:

* **Defaulted tag.** When exactly one mapped member leaves the tag optional (the
  spec gives it a default, e.g. ``ProcessInstanceCreationRuntimeInstruction``
  defaults ``type`` to ``TERMINATE_PROCESS_INSTANCE``), a missing or ``null`` tag
  selects that member, as the server does.
* **Request-only unions are strict.** A union no response reaches (hook 10's
  reachability) errors on a tag it cannot dispatch. It only ever decodes client
  input, so failing early beats an unusable value. Response unions stay lenient:
  a newer server may send a variant this SDK does not know, which must not fail
  the whole call; that policy stays open in #239.
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

_MARKER = "// hook_13: "
_FUNC = re.compile(
    r"^func \(dst \*(?P<name>\w+)\) UnmarshalJSON\(data \[\]byte\) error \{\n(?P<body>.*?)^\}\n",
    re.MULTILINE | re.DOTALL,
)
_LOOKUP_ERR = (
    '\t\treturn fmt.Errorf("failed to unmarshal JSON into map for the discriminator lookup")\n'
    "\t}\n"
)


def _load_hook10():
    path = Path(__file__).with_name("hook_10_lenient_responses.py")
    spec = importlib.util.spec_from_file_location("hook_10_lenient_responses", path)
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


def _ref_name(ref: str) -> str:
    return ref.rsplit("/", 1)[-1]


def _requires(schemas: dict, name: str, prop: str, seen: frozenset = frozenset()) -> bool:
    node = schemas.get(name, {})
    if prop in node.get("required", []):
        return True
    for part in node.get("allOf", []) or []:
        if "$ref" in part:
            base = _ref_name(part["$ref"])
            if base not in seen and _requires(schemas, base, prop, seen | {name}):
                return True
        elif prop in part.get("required", []):
            return True
    return False


def unions(spec: dict) -> dict[str, tuple[str, str | None]]:
    """Map each discriminated oneOf schema to (tag, default tag value or None)."""
    schemas = spec.get("components", {}).get("schemas", {})
    out: dict[str, tuple[str, str | None]] = {}
    for name, node in schemas.items():
        if not isinstance(node, dict) or "oneOf" not in node:
            continue
        disc = node.get("discriminator")
        if not disc:
            continue
        tag = disc["propertyName"]
        # A one-member union is generated as the member itself: no wrapper.
        if len({_ref_name(r) for r in disc.get("mapping", {}).values()}) < 2:
            continue
        optional = sorted(
            value
            for value, ref in disc.get("mapping", {}).items()
            if not _requires(schemas, _ref_name(ref), tag)
        )
        out[name] = (tag, optional[0] if len(optional) == 1 else None)
    return out


def patch(text: str, name: str, tag: str, default: str | None, strict: bool) -> str:
    m = _FUNC.search(text)
    if not m or m.group("name") != name:
        raise RuntimeError(f"hook_13: no UnmarshalJSON for {name}")
    body = m.group("body")
    if _MARKER in body:
        return text
    if f'jsonDict["{tag}"] ==' not in body:
        raise RuntimeError(f"hook_13: {name} does not dispatch on {tag!r}")
    if default is not None:
        at = body.find(_LOOKUP_ERR)
        if at < 0:
            raise RuntimeError(f"hook_13: no discriminator lookup in {name}")
        at += len(_LOOKUP_ERR)
        body = body[:at] + (
            f"\t{_MARKER}the spec defaults {tag} to {default}, as the server does.\n"
            # JSON null decodes to a nil map, which must reach the error, not a panic.
            f'\tif jsonDict != nil && jsonDict["{tag}"] == nil {{\n'
            f'\t\tjsonDict["{tag}"] = "{default}"\n'
            "\t}\n"
        ) + body[at:]
    if strict:
        tail = "\n\treturn nil\n"
        if not body.endswith(tail):
            raise RuntimeError(f"hook_13: unexpected fall-through in {name}")
        body = body[: -len(tail)] + (
            f"\n\t{_MARKER}a request-only union fails on a tag it cannot dispatch.\n"
            f'\treturn fmt.Errorf("data failed to match schemas in oneOf({name}): '
            f'unknown or missing {tag} %v", jsonDict["{tag}"])\n'
        )
    elif default is None:
        return text
    return text[: m.start("body")] + body + text[m.end("body"):]


def run(ctx) -> None:
    spec = json.loads(Path(ctx["spec_path"]).read_text(encoding="utf-8"))
    responses = _load_hook10().response_schemas(spec)
    found = unions(spec)
    client_dir = Path(ctx["client_dir"])
    wrappers = {}
    for path in sorted(client_dir.glob("model_*.go")):
        text = path.read_text(encoding="utf-8")
        m = _FUNC.search(text)
        if m and m.group("name") in found:
            wrappers[m.group("name")] = (path, text)
    missing = sorted(set(found) - set(wrappers))
    if missing:
        raise RuntimeError(f"hook_13: no generated wrapper for {missing}")
    defaulted = strict = 0
    for name, (tag, default) in sorted(found.items()):
        path, text = wrappers[name]
        is_strict = name not in responses
        new = patch(text, name, tag, default, is_strict)
        if new != text:
            path.write_text(new, encoding="utf-8")
        defaulted += default is not None
        strict += is_strict
    print(
        f"    {len(found)} discriminated union(s): {defaulted} with a defaulted tag, "
        f"{strict} request-only and strict"
    )
