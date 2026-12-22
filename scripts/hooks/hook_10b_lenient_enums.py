"""Hook 10b — forward-compatible enum decoding (issue #232).

openapi-generator's ``go`` enum template rejects any value outside the
allow-list in ``UnmarshalJSON``. When the server adds an enum value (which the
spec documents as forward compatible), decoding then fails for the *entire*
response that contains it.

For every enum reachable from an operation response (same reachability as hook
10), this hook rewrites ``UnmarshalJSON`` to keep an unknown string as-is
instead of returning an error. Callers can detect it with ``IsValid()``. The
``New<Enum>FromValue`` constructors keep validating, and request-only enums keep
strict decoding.
"""
from __future__ import annotations

import importlib.util
import json
import re
from pathlib import Path

_STRICT = re.compile(
    r"(?P<indent>[ \t]*)return fmt\.Errorf\(\"%\+v is not a valid (?P<name>\w+)\", value\)\n"
)
_ENUM = re.compile(r"func \(v \*(\w+)\) UnmarshalJSON\(src \[\]byte\) error \{\n\tvar value string\n")


def _response_schemas(spec: dict) -> set[str]:
    path = Path(__file__).resolve().parent / "hook_10_lenient_responses.py"
    s = importlib.util.spec_from_file_location("hook_10_lenient_responses", path)
    mod = importlib.util.module_from_spec(s)
    s.loader.exec_module(mod)  # type: ignore[union-attr]
    return mod.response_schemas(spec)


def relax(text: str, names: set[str]) -> str:
    m = _ENUM.search(text)
    if not m or m.group(1) not in names:
        return text

    def sub(mm: re.Match) -> str:
        if mm.group("name") != m.group(1):
            return mm.group(0)
        i = mm.group("indent")
        return (
            f"{i}// Forward compatibility: keep values added by a newer server\n"
            f"{i}// instead of failing the whole response. Use IsValid() to detect them.\n"
            f"{i}// JSON null is not a value of a bare enum: reject it (nullable fields\n"
            f"{i}// decode through their Nullable wrapper / pointer and never reach here).\n"
            f"{i}if string(src) == \"null\" {{\n"
            f"{i}\treturn fmt.Errorf(\"%+v is not a valid {m.group(1)}\", value)\n"
            f"{i}}}\n"
            f"{i}*v = enumTypeValue\n{i}return nil\n"
        )

    return _STRICT.sub(sub, text)


def run(ctx) -> None:
    spec = json.loads(Path(ctx["spec_path"]).read_text(encoding="utf-8"))
    names = _response_schemas(spec)
    changed = 0
    for path in sorted(Path(ctx["client_dir"]).glob("model_*.go")):
        text = path.read_text(encoding="utf-8")
        if "is not a valid" not in text:
            continue
        new = relax(text, names)
        if new != text:
            path.write_text(new, encoding="utf-8")
            changed += 1
    print(f"  relaxed enum decoding in {changed} response enums")
