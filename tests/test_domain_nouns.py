"""The portable package and its config stay free of one host's domain words."""
import re
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SCANNED = ("src/aiplane", "config")

FORBIDDEN = re.compile(r"agendas?|minutes|meetings?|boards?|slides?|presenters?")
WORD = re.compile(r"[A-Z]+(?![a-z])|[A-Z]?[a-z]+")
TIMEDELTA_KEYWORD = re.compile(r"(timedelta\([^)\n]*?)\bminutes=")

# Permanent: "slide" is a file-format block, "Slides" is a product name.
EXEMPT = {
    "src/aiplane/retrieval/parsing.py": {"slide", "slides"},
    "src/aiplane/core/models.py": {"slide", "slides"},
    "src/aiplane/connectors/plugins/google_workspace.py": {"slides"},
    "config/connectors/google_workspace.yaml": {"slides"},
    "config/connectors/google_workspace_app.yaml": {"slides"},
}

# Still dirty, by the task that cleans each file. Only ever shrinks.
PENDING = {
    **dict.fromkeys((
        "config/default.yaml",
        "src/aiplane/genflow/activities.py",
        "src/aiplane/genflow/api.py",
        "src/aiplane/genflow/fakes.py",
        "src/aiplane/genflow/policies.py",
        "src/aiplane/genflow/ports.py",
        "src/aiplane/genflow/types.py",
        "src/aiplane/genflow/workflows.py",
        "src/aiplane/retrieval/__init__.py",
        "src/aiplane/retrieval/outline.py",
        "src/aiplane/wiring.py",
    ), "T34"),
    **dict.fromkeys((
        "src/aiplane/agents/__init__.py",
        "src/aiplane/agents/live_insights.py",
        "src/aiplane/agents/models.py",
        "src/aiplane/agents/ports.py",
        "src/aiplane/agents/router.py",
        "src/aiplane/agents/runtime.py",
    ), "T35"),
    "src/aiplane/realtime/tokens.py": "T36",
}


def domain_words(text: str) -> set[str]:
    words = (w.lower() for w in WORD.findall(TIMEDELTA_KEYWORD.sub(r"\1", text)))
    return {w for w in words if FORBIDDEN.fullmatch(w)}


def dirty_files() -> dict[str, set[str]]:
    found = {}
    for top in SCANNED:
        for path in (ROOT / top).rglob("*"):
            if not path.is_file() or "__pycache__" in path.parts:
                continue
            try:
                text = path.read_text("utf-8")
            except UnicodeDecodeError:  # not a text file
                continue
            name = path.relative_to(ROOT).as_posix()
            if words := domain_words(text) - EXEMPT.get(name, set()):
                found[name] = words
    return found


def test_splitter():
    assert domain_words("MeetingState agenda_items SLIDES BOARDRoom") == {"meeting", "agenda", "slides", "board"}
    assert domain_words("keyboard dashboard onboard timedelta(minutes=5)") == set()


def test_no_domain_nouns_outside_the_allow_list():
    assert {f: sorted(w) for f, w in dirty_files().items() if f not in PENDING} == {}


def test_allow_list_only_names_files_that_are_still_dirty():
    assert sorted(PENDING.keys() - dirty_files().keys()) == []
