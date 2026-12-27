"""The parse child gives up what a hostile parser would use before it reads the document."""
import asyncio
import json
import mimetypes
import os
import pathlib
import shutil
import subprocess
import sys
import tempfile
import textwrap

import parse_doubles as doubles
import pytest
from ret_helpers import blob, make_pdf
from support import landlock

from aiplane.retrieval import ParseLimits, ParseSandboxUnavailable, isolated, sandbox
from aiplane.retrieval.isolated import check_sandbox, parse_isolated
from aiplane.retrieval.parsing import DoclingParser, MarkdownParser

linux = pytest.mark.skipif(sys.platform != "linux", reason="the sandbox is Linux only")
needs_landlock = pytest.mark.skipif(
    landlock.skip_without(sys.platform != "linux" or sandbox._landlock_abi() == 0), reason="this kernel has no Landlock"
)
STRICT = ParseLimits(slots=2)  # several children side by side require Landlock


def outcomes(tree) -> dict:
    return json.loads(tree.title)


@pytest.fixture
def no_token_env(monkeypatch):
    for name in sandbox._TOKEN_FILES:
        monkeypatch.delenv(name, raising=False)


# ------------------------------------------------------------ parsing still works

@linux
async def test_a_text_document_parses_under_the_sandbox():
    tree = await parse_isolated(MarkdownParser(), blob("# T\n\nhello"))
    assert tree.sections[0].text == "hello"


@linux
async def test_a_pdf_parses_under_the_sandbox():
    pytest.importorskip("docling")
    if "DOCLING_ARTIFACTS_PATH" not in os.environ:  # models would be downloaded, and the child has no network
        pytest.skip("needs the baked models of the parse image")
    tree = await parse_isolated(DoclingParser(), blob("", filename="a.pdf").model_copy(update={"data": make_pdf()}))
    assert tree.sections


# ------------------------------------------------------------ what a hostile parser cannot do

@linux
async def test_every_denied_call_is_refused_and_threads_still_run():
    result = outcomes(await parse_isolated(doubles.Hostile(), blob("x")))
    assert {name: result[name] for name in result if name not in ("kill_self", "thread")} == {
        "fork": "EPERM", "clone3": "ENOSYS", "setsid": "EPERM", "setpgid": "EPERM", "socket": "EPERM",
        "socketpair": "EPERM", "ptrace": "EPERM", "kill": "EPERM", "tgkill": "EPERM",
        "process_vm_readv": "EPERM", "io_uring_setup": "ENOSYS", "shmget": "EPERM", "keyctl": "EPERM",
        "unshare": "EPERM", "kill_group0": "EPERM", "kill_all": "EPERM", "kill_parent_group": "EPERM",
        "tkill": "EPERM", "pidfd_send_signal": "EPERM", "rt_tgsigqueueinfo": "EPERM",
        "fcntl_setown": "EPERM", "prlimit64": "EPERM", "setpriority": "EPERM",
    }
    assert result["thread"] == "ran" and result["kill_self"] == "allowed"


@linux
async def test_no_process_of_the_child_is_left():
    result = outcomes(await parse_isolated(doubles.Leaver(), blob("x")))
    assert not isolated._group_pids(result["pid"])


@linux
def test_a_thread_started_before_the_sandbox_is_filtered_too(tmp_path):
    script = textwrap.dedent("""
        import errno, os, sys, threading
        from aiplane.retrieval import sandbox
        ready, go, result = threading.Event(), threading.Event(), []
        def run():
            ready.set(); go.wait()
            try:
                os.kill(os.getppid(), 0); result.append("allowed")
            except OSError as exc:
                result.append(errno.errorcode[exc.errno])
        thread = threading.Thread(target=run); thread.start(); ready.wait()
        sandbox.install(sys.argv[1], landlock_required=False)
        go.set(); thread.join(); print(result[0])
    """)
    env = {**os.environ, "PYTHONPATH": os.pathsep.join(p for p in sys.path if p)}
    done = subprocess.run([sys.executable, "-c", script, str(tmp_path)], check=False, env=env, capture_output=True, text=True, timeout=60)
    assert done.stdout.strip() == "EPERM", done.stderr[-300:]


def test_an_unknown_call_name_is_a_failure_but_an_absent_one_is_skipped():
    class Lib:
        def seccomp_syscall_resolve_name(self, name):
            return {b"known": 7, b"absent": -10001}.get(name, -1)

    assert sandbox._syscall_number(Lib(), "known") == 7
    assert sandbox._syscall_number(Lib(), "absent") is None
    with pytest.raises(sandbox.SandboxUnavailable, match="too old"):
        sandbox._syscall_number(Lib(), "newer")


def test_landlock_reads_only_named_etc_files_and_the_hub_cache(monkeypatch):
    monkeypatch.setenv("HF_HOME", "/cache/hf")
    monkeypatch.setenv("XDG_CACHE_HOME", "/cache/xdg")
    roots = sandbox._read_roots()
    assert "/etc" not in roots and "/etc/passwd" in roots
    assert "/cache/hf/hub" in roots and "/cache/xdg/huggingface/hub" in roots
    assert "/cache/hf" not in roots and "/cache/xdg" not in roots


def test_landlock_reads_every_mime_types_file_python_reads():
    # mimetypes.init() opens each existing one without catching the error: docling failed with
    # PermissionError on the CI runner, which has /etc/mime.types, under Landlock
    assert set(mimetypes.knownfiles) <= set(sandbox._read_roots())


@linux
async def test_a_failed_group_clear_does_not_replace_the_error_in_flight(monkeypatch, caplog):
    async def fails(pgid, slots=1):
        raise ParseSandboxUnavailable("processes of a parse child could not be stopped")

    monkeypatch.setattr(isolated, "_clear_group", fails)
    with pytest.raises(isolated.ParseLimitExceeded):
        await parse_isolated(doubles.Raises("x"), blob("x"), ParseLimits(timeout_s=0.001))
    assert "could not be stopped" in caplog.text


@linux
async def test_with_several_slots_the_group_is_not_rescanned(monkeypatch):
    monkeypatch.setattr(isolated, "_group_pids", lambda pgid: pytest.fail("rescanned"))
    await isolated._clear_group(1, slots=2)


@linux
async def test_a_group_that_will_not_die_is_an_error(monkeypatch):
    child = await asyncio.create_subprocess_exec("sleep", "30", start_new_session=True)
    try:
        monkeypatch.setattr(isolated, "_kill_group", lambda pgid: None)
        with pytest.raises(ParseSandboxUnavailable, match="could not be stopped"):
            await isolated._clear_group(child.pid)
    finally:
        child.kill()
        await child.wait()


@linux
async def test_a_group_with_stragglers_is_killed_until_it_is_empty():
    child = await asyncio.create_subprocess_exec("sleep", "30", start_new_session=True)
    await isolated._clear_group(child.pid)
    assert await asyncio.wait_for(child.wait(), 5) < 0


# ------------------------------------------------------------ fail closed

@pytest.fixture
def install_fails(monkeypatch, tmp_path):
    """A sitecustomize the child imports first, which makes its sandbox install fail."""
    (tmp_path / "sitecustomize.py").write_text(textwrap.dedent("""
        from aiplane.retrieval import sandbox

        def fail(*args, **kwargs):
            raise sandbox.SandboxUnavailable("simulated failure")

        sandbox.install = fail
    """))
    monkeypatch.setattr(sys, "path", [str(tmp_path), *sys.path])
    monkeypatch.setattr(isolated, "_sandbox_mode", lambda limits: "on")


async def test_a_child_that_cannot_install_the_sandbox_never_gets_the_document(install_fails):
    with pytest.raises(ParseSandboxUnavailable, match="simulated failure") as error:
        await parse_isolated(doubles.Raises("NeverRuns"), blob("secret words"))
    assert "secret words" not in str(error.value)


async def test_an_unsandboxed_probe_says_no_layer_is_active(monkeypatch):
    monkeypatch.setattr(isolated, "_sandbox_mode", lambda limits: "off")
    assert await check_sandbox() == {"seccomp": False, "landlock": False, "landlock_required": False}


@linux
async def test_the_probe_reports_the_layers_without_reading_a_document(no_token_env, monkeypatch):
    monkeypatch.setattr(sandbox, "landlock_required", lambda slots: False)
    layers = await check_sandbox()
    assert layers["seccomp"] and layers["landlock"] == bool(sandbox._landlock_abi())


@linux
@pytest.mark.skipif(sys.platform == "linux" and sandbox._landlock_abi() > 0, reason="this kernel has Landlock")
@pytest.mark.parametrize("how", ["token", "slots"])
async def test_required_landlock_without_the_kernel_layer_fails_closed(no_token_env, monkeypatch, how):
    if os.path.exists("/var/run/secrets"):
        pytest.skip("a secrets mount already requires Landlock")
    limits = ParseLimits()
    if how == "token":
        monkeypatch.setenv("AWS_WEB_IDENTITY_TOKEN_FILE", "/nowhere")
    else:
        limits = STRICT
    with pytest.raises(ParseSandboxUnavailable, match="Landlock"):
        await parse_isolated(MarkdownParser(), blob("x"), limits)


@pytest.mark.parametrize("name", sandbox._TOKEN_FILES)
def test_a_mounted_credential_token_makes_landlock_required(no_token_env, monkeypatch, name):
    assert sandbox.landlock_required(1) == os.path.exists("/var/run/secrets")
    monkeypatch.setenv(name, "/run/token")
    assert sandbox.landlock_required(1)


def test_several_slots_make_landlock_required(no_token_env):
    assert sandbox.landlock_required(2)


async def test_without_linux_the_parse_runs_unsandboxed_with_one_warning(monkeypatch, caplog):
    monkeypatch.setattr(sys, "platform", "darwin")
    monkeypatch.setattr(isolated, "_warned_unsandboxed", False)
    assert isolated._sandbox_mode(ParseLimits()) == isolated._sandbox_mode(ParseLimits()) == "off"
    assert [r.levelname for r in caplog.records if "without a sandbox" in r.message] == ["WARNING"]


async def test_the_sandbox_failure_name_cannot_be_chosen_by_a_parser():
    assert "ParseSandboxUnavailable" in isolated._RESERVED_NAMES


# ------------------------------------------------------------ Landlock (UNVERIFIED: needs a kernel that has it)

@needs_landlock
async def test_a_credential_token_file_cannot_be_read(tmp_path):
    token = tmp_path / "token"
    token.write_text("secret")
    result = outcomes(await parse_isolated(doubles.FileProbe(str(token)), blob("x"), STRICT))
    assert result["file"] == "PermissionError"


@needs_landlock
async def test_another_childs_scratch_directory_cannot_be_read():
    sibling = tempfile.mkdtemp(prefix="parse-")
    try:
        pathlib.Path(sibling, "doc").write_text("other tenant")
        result = outcomes(await parse_isolated(doubles.FileProbe(os.path.join(sibling, "doc")), blob("x"), STRICT))
        assert result["file"] == "PermissionError"
    finally:
        shutil.rmtree(sibling)


@needs_landlock
async def test_the_shared_temporary_directory_cannot_be_written():
    path = f"/tmp/landlock-probe-{os.getpid()}"
    result = outcomes(await parse_isolated(doubles.FileProbe(path, write=True), blob("x"), STRICT))
    assert result["file"] == "PermissionError" and not os.path.exists(path)


@needs_landlock
async def test_the_scratch_directory_can_still_be_written():
    result = outcomes(await parse_isolated(doubles.FileProbe("scratch-file", write=True), blob("x"), STRICT))
    assert result["file"] == "allowed"


@pytest.mark.skipif(not landlock.REQUIRED, reason="AIPLANE_REQUIRE_LANDLOCK is not set")
def test_the_required_landlock_is_present():
    assert sys.platform == "linux" and sandbox._landlock_abi() > 0, "AIPLANE_REQUIRE_LANDLOCK=1 and this kernel has no Landlock"


@pytest.mark.parametrize("flag, no_landlock, skipped", [
    ("1", True, False), ("1", False, False), ("0", True, True), ("", True, True), ("0", False, False),
])
def test_the_require_flag_turns_the_landlock_skip_off(monkeypatch, flag, no_landlock, skipped):
    import importlib

    monkeypatch.setenv("AIPLANE_REQUIRE_LANDLOCK", flag)
    try:
        assert importlib.reload(landlock).skip_without(no_landlock) is skipped
    finally:
        monkeypatch.undo()
        importlib.reload(landlock)
