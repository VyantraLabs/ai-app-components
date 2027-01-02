"""The portable package and its config stay free of one host's domain words."""
import re
import subprocess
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


def test_no_domain_nouns():
    assert {f: sorted(w) for f, w in dirty_files().items()} == {}


# The original host's wording stays out of the whole tracked tree (this file holds the list, so it is skipped).
TREE_FORBIDDEN = re.compile(r"(?<![A-Za-z])(boards?|directors?|governance product|board pack)(?![A-Za-z])", re.IGNORECASE)
TREE_SKIPPED = {"GOVERNANCE.md", "tests/test_domain_nouns.py"}


def test_tracked_tree_has_no_original_host_wording():
    names = subprocess.run(["git", "ls-files", "-z"], cwd=ROOT, capture_output=True, check=True).stdout
    found = {}
    for name in names.decode().split("\0"):
        path = ROOT / name
        if not name or name in TREE_SKIPPED or not path.is_file():
            continue
        try:
            text = path.read_text("utf-8")
        except UnicodeDecodeError:  # binary
            continue
        if words := {m.group(1).lower() for m in TREE_FORBIDDEN.finditer(text)}:
            found[name] = sorted(words)
    assert not found, found
