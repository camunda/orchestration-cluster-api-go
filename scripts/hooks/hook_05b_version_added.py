"""Hook 05b — tolerate response fields added after the oldest supported server.

The bundled spec tracks camunda ``main``, ahead of released servers, and records when
each property appeared: a schema may carry ``x-properties-added-in-version`` entries
(``{propertyName, addedInVersion | addedInVersionOverride}``). A required response field
added after ``OLDEST_SUPPORTED_SERVER`` is missing from that server's responses, and the
generated presence check (``no value given for required property ...``) then fails the
whole call. This hook drops that check for every such field of every model a response
reaches, with no hand-maintained list: an absent field decodes to its zero value, the
same as the spec's null or empty default for data that predates the field.

Fields added in ``OLDEST_SUPPORTED_SERVER`` itself or earlier stay required, since every
supported server sends them. Properties listed on ``allOf`` parents count for the schemas
that inherit them. Request-only models keep their checks: the SDK builds those itself.
Generation fails if a listed field is absent from its generated model, so an upstream
rename or a generator change cannot silently drop the tolerance.

Hook 05's lists stay for fields the spec does not date (alpha servers, union-shaped
models).
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

# The oldest Camunda server this branch's SDK must decode responses from. A stable
# branch sets its own.
OLDEST_SUPPORTED_SERVER = "8.10"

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


def tolerated(spec: dict, response_schemas: set[str], floor: str = OLDEST_SUPPORTED_SERVER) -> dict[str, list[str]]:
    """Response schema -> wire names added after ``floor``."""
    limit = _version(floor)
    out = {}
    for name, props in version_added(spec.get("components", {}).get("schemas", {})).items():
        if name not in response_schemas:
            continue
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


def run(ctx) -> None:
    spec = json.loads(Path(ctx["spec_path"]).read_text(encoding="utf-8"))
    wanted = tolerated(spec, _response_schemas(spec))
    models = {}
    for path in sorted(Path(ctx["client_dir"]).glob("model_*.go")):
        m = _VAR.search(path.read_text(encoding="utf-8"))
        if m:
            models[m.group(1)] = path
    relaxed = 0
    for name, fields in sorted(wanted.items()):
        path = models.get(name)
        if path is None:
            continue  # a schema the generator inlines (no model of its own)
        text = path.read_text(encoding="utf-8")
        for field in fields:
            if f'json:"{field}"' not in text and f'json:"{field},' not in text:
                raise RuntimeError(
                    f"hook_05b: {path.name} has no field {field!r}, which the spec lists as "
                    f"added after {OLDEST_SUPPORTED_SERVER}; the model or field was renamed"
                )
            line = re.compile(r'^[ \t]*"' + re.escape(field) + r'",[ \t]*\r?\n', re.MULTILINE)
            text, n = line.subn("", text)
            relaxed += n
        path.write_text(text, encoding="utf-8")
    print(f"    relaxed {relaxed} required check(s) on fields added after {OLDEST_SUPPORTED_SERVER}")
