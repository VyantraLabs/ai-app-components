"""Safe path evaluation, templating and response mapping for the declarative REST binding.

Why: manifests describe how to read a third party's JSON without code. Everything here is
data-driven and never evaluates strings as code. Path syntax: `a.b`, `a[*].b` (flatten a
list), `a[0]`, `["odd.key"]`. A spec may be `p1|p2` (first non-empty), `?path` (is present), `eq:path=text` (equals)
or `const:text`. Template filters: `{x|gq}` escapes for Google Drive `q`, `{x|kql}` removes
characters that could end a quoted Microsoft KQL phrase, `{x|bare}` strips cursor markers.
"""
from __future__ import annotations

import html
import re
from typing import Any
from urllib.parse import quote

from ...core.models import Citation, Passage
from ..contracts import AccessEntry, FileRef
from ..errors import InvalidArguments

_TOKEN = re.compile(r"""\.?(?P<key>[A-Za-z0-9_$@-]+)|\[(?P<star>\*)\]|\[(?P<idx>\d+)\]|\[(?P<q>"[^"]*"|'[^']*')\]""")
_PLACEHOLDER = re.compile(r"\{(\w+)(?:\|(\w+))?\}")
_CONTROL = re.compile(r"[\x00-\x1f\x7f]")
CURSOR_MORE = "more:"
CURSOR_DONE = "done:"


# ---------------------------------------------------------------- paths

def _tokens(path: str) -> list[tuple[str, Any]]:
    out: list[tuple[str, Any]] = []
    pos = 0
    path = path.strip()
    if path in ("", "$"):
        return out
    while pos < len(path):
        m = _TOKEN.match(path, pos)
        if not m or m.end() == pos:
            raise ValueError(f"bad path {path!r}")
        if m.group("key") is not None:
            out.append(("key", m.group("key")))
        elif m.group("star"):
            out.append(("star", None))
        elif m.group("idx") is not None:
            out.append(("idx", int(m.group("idx"))))
        else:
            out.append(("key", m.group("q")[1:-1]))
        pos = m.end()
    return out


def select(data: Any, path: str) -> list[Any]:
    nodes = [data]
    for kind, val in _tokens(path):
        nxt: list[Any] = []
        for n in nodes:
            if kind == "key":
                if isinstance(n, dict) and n.get(val) is not None:
                    nxt.append(n[val])
            elif kind == "star":
                if isinstance(n, list):
                    nxt.extend(n)
            elif isinstance(n, list) and val < len(n):
                nxt.append(n[val])
        nodes = nxt
    return nodes


def flatten_items(data: Any, path: str) -> list[Any]:
    out: list[Any] = []
    for n in select(data, path):
        out.extend(n) if isinstance(n, list) else out.append(n)
    return out


def value_of(data: Any, spec: Any) -> Any:
    """Evaluate a field spec against one item. Returns None when nothing is found."""
    if not isinstance(spec, str):
        return spec
    if spec.startswith("const:"):
        return spec[6:]
    if spec.startswith("?"):
        return any(n is not None for n in select(data, spec[1:]))
    if spec.startswith("eq:"):
        path, _, expected = spec[3:].partition("=")
        found = select(data, path)
        return bool(found) and str(found[0]) == expected
    for alt in spec.split("|"):
        found = select(data, alt)
        if found and found[0] is not False and found[0] != "":
            return found[0]
    return None


# ---------------------------------------------------------------- templates

def _escape_gq(text: str) -> str:
    return _CONTROL.sub(" ", text).replace("\\", "\\\\").replace("'", "\\'")


def _escape_kql(text: str) -> str:
    return _CONTROL.sub(" ", text).replace("\\", " ").replace('"', " ")


def _bare(text: str) -> str:
    for prefix in (CURSOR_MORE, CURSOR_DONE):
        if text.startswith(prefix):
            return text[len(prefix):]
    return text


_FILTERS = {None: lambda s: s, "gq": _escape_gq, "kql": _escape_kql, "bare": _bare}


def _stringify(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    return str(value)


def render(template: str, args: dict[str, Any]) -> str | None:
    """Fill {arg} and {arg|filter}. None if any referenced argument is missing."""
    missing = False

    def sub(m: re.Match[str]) -> str:
        nonlocal missing
        value = args.get(m.group(1))
        if value is None:
            missing = True
            return ""
        flt = _FILTERS.get(m.group(2))
        if flt is None:
            raise ValueError(f"unknown template filter {m.group(2)!r}")
        return flt(_stringify(value))

    out = _PLACEHOLDER.sub(sub, template)
    return None if missing else out


def render_path(template: str, args: dict[str, Any]) -> str:
    def sub(m: re.Match[str]) -> str:
        value = args.get(m.group(1))
        if value is None:
            raise InvalidArguments(f"missing path argument {m.group(1)!r}")
        text = _stringify(value)
        if not text or ".." in text or _CONTROL.search(text):
            raise InvalidArguments(f"argument {m.group(1)!r} is not usable in a path")
        return quote(text, safe="!")

    return _PLACEHOLDER.sub(sub, template)


def render_json(node: Any, args: dict[str, Any]) -> Any:
    """Render a JSON template. A string that is exactly "{arg}" keeps the argument's type.
    Keys whose placeholders cannot be filled are dropped."""
    if isinstance(node, str):
        m = _PLACEHOLDER.fullmatch(node)
        if m and m.group(2) is None:
            return args.get(m.group(1))
        return render(node, args)
    if isinstance(node, dict):
        out = {}
        for k, v in node.items():
            r = render_json(v, args)
            if r is not None:
                out[k] = r
        return out
    if isinstance(node, list):
        return [r for r in (render_json(v, args) for v in node) if r is not None]
    return node


# ---------------------------------------------------------------- response mapping

_FILE_FIELDS = ("item_id", "name", "media_type", "size", "web_url", "etag", "modified_at", "is_folder", "parent_id", "drive_id")
_TAGS = re.compile(r"<[^>]+>")


def _to_int(v: Any) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def file_ref(item: Any, spec: dict[str, Any]) -> FileRef | None:
    vals = {f: value_of(item, spec[f]) for f in _FILE_FIELDS if f in spec}
    if not vals.get("item_id"):
        return None
    for f in ("item_id", "parent_id", "drive_id"):
        if vals.get(f) is not None:
            vals[f] = str(vals[f])
    vals["name"] = str(vals.get("name") or "")
    vals["size"] = _to_int(vals.get("size"))
    vals["is_folder"] = bool(vals.get("is_folder"))
    return FileRef(**{k: v for k, v in vals.items() if v is not None or k == "size"})


def access_entry(item: Any, spec: dict[str, Any]) -> AccessEntry | None:
    ptype = value_of(item, spec.get("principal_type"))
    ptype = (spec.get("map") or {}).get("principal_type", {}).get(ptype, ptype)
    pid = value_of(item, spec.get("principal_id"))
    role = value_of(item, spec.get("role")) or "read"
    if ptype not in ("user", "group", "domain", "anyone") or not pid:
        return None
    return AccessEntry(principal_type=ptype, principal_id=str(pid), role=str(role))


def passages(items: list[Any], spec: dict[str, Any], connector: str) -> list[Passage]:
    out = []
    for rank, item in enumerate(items):
        text = value_of(item, spec.get("text"))
        title = value_of(item, spec.get("title"))
        if spec.get("strip_html") and isinstance(text, str):
            text = html.unescape(_TAGS.sub("", text)).strip()
        text = text or title
        if not text:
            continue
        doc_id = value_of(item, spec.get("id"))
        page = _to_int(value_of(item, spec.get("page"))) if spec.get("page") else None
        out.append(Passage(
            chunk_id=f"{connector}:{doc_id}" if doc_id else f"{connector}:hit{rank}",
            text=str(text),
            score=round(1.0 / (1 + rank), 6),
            citation=Citation(
                doc_id=str(doc_id or f"hit{rank}"), page=page, external_source=connector,
                heading_path=[str(title)] if title else [],
            ),
        ))
    return out


def next_cursor(data: Any, spec: Any) -> str | None:
    if spec is None:
        return None
    if isinstance(spec, dict):
        more = value_of(data, spec["more"]) if spec.get("more") else None
        if more:
            return CURSOR_MORE + str(more)
        final = value_of(data, spec["final"]) if spec.get("final") else None
        return CURSOR_DONE + str(final) if final else None
    v = value_of(data, spec)
    return str(v) if v else None
