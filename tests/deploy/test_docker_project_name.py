"""Every docker command in the repo stays inside the `aiplane` project: the machine runs other projects' containers."""
import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
SKIP = {".git", ".venv", "worktrees", "__pycache__", ".pytest_cache", ".ruff_cache"}
LABEL = r"--label[ =]com\.docker\.compose\.project=aiplane(?![\w-])"
FORBIDDEN = re.compile(r"--remove-orphans|docker\s+\w+\s+prune")
# The one place allowed to name the forbidden commands.
PROHIBITION = re.compile(r"^- Never run `--remove-orphans`.*$", re.MULTILINE)
# A command runs to the end of its line, code span or shell clause.
REST = r"[^`\n;|&]*"
COMPOSE = re.compile(
    r"docker(?:-| +)compose(?= +(?:-|(?:up|down|run|start|stop|restart|rm|create|build|pull|push|exec|kill|ps|logs|config|watch)\b))"
    + REST
)
PLAIN = re.compile(r"docker +(?:container +|buildx +)?(run|create|build) +" + REST)


def repo_files():
    for path in ROOT.rglob("*"):
        parts = path.relative_to(ROOT).parts
        if not path.is_file() or SKIP & set(parts) or path == Path(__file__).resolve():
            continue
        if parts[0] in {"tests", "deploy", "scripts"} or path.suffix in {".md", ".sh"}:
            yield path


def violations(text: str) -> list[str]:
    # Join continued lines, and read ["docker", "compose", "up"] as the command it is.
    text = re.sub(r"""["'],\s*["']""", " ", text.replace("\\\n", " "))
    found = FORBIDDEN.findall(text)
    for match in COMPOSE.finditer(text):
        if not re.search(r" (?:-p|--project-name)[ =]aiplane(?![\w-])", match[0]):
            found.append(match[0])
    for match in PLAIN.finditer(text):
        name = r" (?:-t|--tag)[ =]\"?aiplane-" if match[1] == "build" else r" --name[ =]\"?aiplane-"
        if not (re.search(LABEL, match[0]) and re.search(name, match[0])):
            found.append(match[0])
    return found


@pytest.mark.parametrize(
    "command",
    [
        "docker compose up -d",
        "docker-compose -f x.yml down",
        "docker compose -p other up",
        'run(["docker", "compose", "up"])',
        "docker run --rm redis",
        "docker run --name aiplane-x redis",
        "docker build -t aiplane-x .",
        "docker compose -p aiplane down --remove-orphans",
        "docker system prune -f",
        "docker volume prune",
        "docker container prune",
    ],
)
def test_unscoped_commands_are_caught(command):
    assert violations(command)


@pytest.mark.parametrize(
    "command",
    [
        "docker compose -p aiplane -f deploy/compose/docker-compose.yml up -d",
        'run(["docker", "compose", "-p", "aiplane", "up"])',
        "docker run --name aiplane-x \\\n  --label com.docker.compose.project=aiplane redis",
        "see docker-compose.yml, the Docker compose file",
    ],
)
def test_scoped_commands_and_prose_pass(command):
    assert violations(command) == []


def test_every_compose_file_names_the_project():
    files = [p for p in ROOT.rglob("*compose*.y*ml") if not SKIP & set(p.relative_to(ROOT).parts)]
    assert files
    assert [str(p) for p in files if yaml.safe_load(p.read_text()).get("name") != "aiplane"] == []


def test_every_docker_command_in_the_repo_is_scoped_to_the_project():
    bad = {}
    for path in repo_files():
        text = path.read_text(errors="ignore")
        if path == ROOT / "CLAUDE.md":
            text = PROHIBITION.sub("", text)
        if found := violations(text):
            bad[str(path.relative_to(ROOT))] = found
    assert bad == {}
