"""Run a parser in a child process with a wall-clock and a memory limit, the same for every format.

Why: a crafted file can make any parsing library loop or allocate without bound, and only killing
a process stops that. The parent sends the pickled parser and blob (trusted direction); the child
answers with JSON, never pickle, because it has been reading untrusted bytes. POSIX only.

On Linux the child first gives up what a hostile parser would use against the worker or its
siblings (see `sandbox`): other processes, new processes, sockets, and with Landlock the files
outside its own scratch directory. If a required layer cannot be installed it says so and the
parse fails with ParseSandboxUnavailable instead of running unprotected. Elsewhere there is no
sandbox: one warning is logged, and production workers refuse to start (`services.worker`).
"""
from __future__ import annotations

import asyncio
import ctypes
import json
import logging
import os
import pickle
import shutil
import signal
import sys
import tempfile
import weakref
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import dataclass

from aiplane.core.models import DocumentBlob, DocumentTree

from . import sandbox
from .parsing import ParseLimitExceeded, Parser

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ParseLimits:
    timeout_s: float = 180
    memory_bytes: int = 3 * 1024**3
    slots: int = 1  # children at a time in this process; each may use the whole memory limit


DEFAULT_LIMITS = ParseLimits()


class ParseSandboxUnavailable(Exception):
    """The child could not be sandboxed, so the document was not sent to it. Not a verdict on the
    document: retryable, unlike ParseLimitExceeded."""


class ParseFailed(Exception):
    """A parser failed. Raised as a subclass named after the parser's own error class, which is
    all that is passed on: library messages may quote the document."""


# shortcut: memory is sampled, so a child can overshoot by what it allocates in one interval.
_POLL_S = 0.05
# its own thread: a busy default executor must not delay the limits
_POLLER = ThreadPoolExecutor(1, thread_name_prefix="parse-memory")
_warned_unsandboxed = False
# a 50 MB markdown file serializes to 70 to 130 MB of tree
_MAX_REPLY_BYTES = 256 * 1024 * 1024
_MAX_NAME, _MAX_MESSAGE = 64, 200
# Temporal stops retrying on these class names, so the child may not choose them (a copy of
# genflow's list, which this component cannot import; a test keeps them in step)
_RESERVED_NAMES = frozenset({
    "NonRetryable", "SchemaValidationFailed", "ContextOverflow", "UnknownConfiguration",
    "TenantMismatch", "ParseLimitExceeded", "StagingKeyRefused", "ParseSandboxUnavailable",
})
# what the child needs to find Python, the locale and cached models; no tokens, URLs or proxies.
# HOME and TMPDIR are not passed on: each child gets its own.
_ENV = (
    "PATH", "LANG", "LANGUAGE", "LC_ALL", "LC_CTYPE", "XDG_CACHE_HOME",
    "HF_HOME", "HF_HUB_CACHE", "HUGGINGFACE_HUB_CACHE", "HF_XET_CACHE", "HF_HUB_OFFLINE",
    "TRANSFORMERS_OFFLINE", "TORCH_HOME", "DOCLING_CACHE_DIR", "DOCLING_ARTIFACTS_PATH",
    "DOCLING_DEVICE", "DOCLING_NUM_THREADS", "OMP_NUM_THREADS",
)

_slots: weakref.WeakKeyDictionary[asyncio.AbstractEventLoop, asyncio.Semaphore] = (
    weakref.WeakKeyDictionary()
)


async def parse_isolated(
    parser: Parser, blob: DocumentBlob, limits: ParseLimits = DEFAULT_LIMITS
) -> DocumentTree:
    """`parser.parse(blob)` in a child process. Raises ParseLimitExceeded or ParseFailed."""
    payload = await asyncio.to_thread(pickle.dumps, (parser, blob))
    # sized by the first caller: a process has one configured limit
    slot = _slots.setdefault(asyncio.get_running_loop(), asyncio.Semaphore(limits.slots))
    async with slot:  # the clock starts once there is a slot
        reply, code = await _run(payload, limits)
    tree = await asyncio.to_thread(_decode, reply, code, limits)
    return tree.model_copy(update={"tenant_id": blob.tenant_id, "doc_id": blob.doc_id})


def _make_undumpable() -> None:
    """Processes of the same user can otherwise read this one through /proc: the worker's secrets
    from a parse child, one tenant's document from another's. Called here rather than in each
    entrypoint, so no caller can forget."""
    if sys.platform == "linux":
        libc = ctypes.CDLL(None, use_errno=True)
        if libc.prctl(4, 0, 0, 0, 0) != 0:  # PR_SET_DUMPABLE
            raise OSError(ctypes.get_errno(), "cannot protect this process from other processes")


def _sandbox_mode(limits: ParseLimits) -> str:
    """"off" (not Linux), "on" (seccomp, Landlock when the kernel has it) or "strict" (Landlock too)."""
    global _warned_unsandboxed
    if sys.platform != "linux":
        if not _warned_unsandboxed:
            _warned_unsandboxed = True
            log.warning("parsing runs without a sandbox on %s", sys.platform)
        return "off"
    return "strict" if sandbox.landlock_required(limits.slots) else "on"


async def check_sandbox(limits: ParseLimits = DEFAULT_LIMITS) -> dict[str, bool]:
    """Install the sandbox in a probe child that reads no document. Returns which layers were active
    and whether Landlock is required; raises ParseSandboxUnavailable if a required layer is missing."""
    reply, _ = await _run(b"", limits, probe=True)
    try:
        if reply[:1] == b"P":
            return {key: bool(value) for key, value in json.loads(reply[1:]).items()}
    except (ValueError, AttributeError):
        pass
    raise ParseSandboxUnavailable("the sandbox probe gave no answer")


async def _run(payload: bytes, limits: ParseLimits, probe: bool = False) -> tuple[bytearray, int]:
    _make_undumpable()
    mode = _sandbox_mode(limits)
    scratch = tempfile.mkdtemp(prefix="parse-")
    try:
        return await _run_child(payload, limits, scratch, mode, probe)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        if os.path.exists(scratch):
            log.warning("a parse scratch directory could not be removed")


async def _run_child(
    payload: bytes, limits: ParseLimits, scratch: str, mode: str, probe: bool
) -> tuple[bytearray, int]:
    env = {name: os.environ[name] for name in _ENV if name in os.environ}
    env["HOME"] = env["TMPDIR"] = scratch
    if "DOCLING_ARTIFACTS_PATH" not in env:  # no baked models: keep finding the downloaded ones
        cache = env.get("XDG_CACHE_HOME") or os.path.expanduser("~/.cache")
        env.setdefault("HF_HOME", os.path.join(cache, "huggingface"))
    env["PYTHONPATH"] = os.pathsep.join(os.path.abspath(p) for p in sys.path if p)  # "" is the cwd
    env["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
    alarm_s = int(limits.timeout_s) + 5  # ends the child if this process is killed
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-P", "-m", __name__, str(alarm_s), mode, "probe" if probe else "parse",
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, env=env, start_new_session=True, cwd=scratch,
    )
    loop = asyncio.get_running_loop()
    deadline = loop.time() + limits.timeout_s
    exchange = asyncio.ensure_future(_exchange(process, payload))
    try:
        while not exchange.done():
            if process.returncode is not None:
                _kill_group(process.pid)  # grandchildren may still hold the result pipe
            elif await loop.run_in_executor(_POLLER, _group_memory, process.pid) > limits.memory_bytes:
                raise ParseLimitExceeded(f"parsing needed more than {limits.memory_bytes} bytes of memory")
            if loop.time() > deadline:
                raise _timed_out(limits)
            await asyncio.wait({exchange}, timeout=_POLL_S)
        reply = exchange.result()
    finally:
        inflight = sys.exc_info()[1]
        _kill_group(process.pid)
        exchange.cancel()
        # not process.wait(): it also waits for the pipe, which a process outside the group can hold
        while process.returncode is None:
            await asyncio.sleep(0.01)
        process._transport.close()  # type: ignore[attr-defined]
        if mode != "off":
            try:
                await asyncio.shield(_clear_group(process.pid, limits.slots))
            except ParseSandboxUnavailable:
                if inflight is None:
                    raise
                log.error("processes of a parse child could not be stopped")  # not masking the real error
    return reply, process.returncode  # read once reaped


async def _exchange(process: asyncio.subprocess.Process, payload: bytes) -> bytearray:
    """Send the request and read the reply, never holding more than the cap of it."""
    assert process.stdin is not None and process.stdout is not None
    # the document is sent only once the child says nothing else can read its input
    ready = await process.stdout.read(1)
    if ready == b"S":  # only our own fixed text follows, but it is cut short anyway
        reason = (await process.stdout.read(_MAX_MESSAGE)).decode("ascii", "replace")
        raise ParseSandboxUnavailable(f"the parse sandbox could not be installed: {reason}")
    if ready == b"R":
        with suppress(BrokenPipeError, ConnectionResetError):  # it died early; the reply says so
            process.stdin.write(payload)
            await process.stdin.drain()
    process.stdin.close()
    reply = bytearray(b"" if ready == b"R" else ready)  # a probe answers instead of asking
    while chunk := await process.stdout.read(1 << 20):
        reply += chunk
        if len(reply) > _MAX_REPLY_BYTES:
            raise ParseLimitExceeded(f"parse result is larger than {_MAX_REPLY_BYTES} bytes")
    return reply


def _timed_out(limits: ParseLimits) -> ParseLimitExceeded:
    return ParseLimitExceeded(f"parsing took longer than the wall-clock limit of {limits.timeout_s:g} s")


def _kill_group(pgid: int) -> None:
    with suppress(ProcessLookupError, PermissionError):
        os.killpg(pgid, signal.SIGKILL)


async def _clear_group(pgid: int, slots: int = 1) -> None:
    """Kill and rescan until no process of the group is left: a child that was taken over may have
    started others faster than one kill reaches them."""
    # with several slots the pid may already belong to a group of a later child, and seccomp stops
    # a child from growing its group, so the kill in the caller was enough
    if sys.platform != "linux" or slots > 1:
        return
    loop = asyncio.get_running_loop()
    for _ in range(5):
        if not await loop.run_in_executor(_POLLER, _group_pids, pgid):
            return
        _kill_group(pgid)
        await asyncio.sleep(0.02)
    if await loop.run_in_executor(_POLLER, _group_pids, pgid):
        log.error("processes of a parse child are still alive after being killed")
        raise ParseSandboxUnavailable("processes of a parse child could not be stopped")


def _group_pids(pgid: int) -> list[int]:
    found = []
    for entry in os.listdir("/proc"):
        if entry.isdigit():
            with suppress(OSError):  # it may have just exited
                with open(f"/proc/{entry}/stat", "rb") as stat:
                    state, _, group = stat.read().rpartition(b")")[2].split()[:3]
                if int(group) == pgid and state != b"Z":  # a zombie is dead, only not yet reaped
                    found.append(int(entry))
    return found


def _group_memory(pgid: int) -> int:
    """Bytes held by every process of the group, swapped or compressed pages included."""
    if sys.platform == "darwin":
        libproc = ctypes.CDLL("/usr/lib/libproc.dylib")
        pids = (ctypes.c_int * 1024)()
        listed = libproc.proc_listpids(2, pgid, pids, ctypes.sizeof(pids))  # PROC_PGRP_ONLY
        total = 0
        for pid in pids[: max(listed, 0) // ctypes.sizeof(ctypes.c_int)]:
            usage = (ctypes.c_uint64 * 12)()  # rusage_info_v0
            if libproc.proc_pid_rusage(pid, 0, usage) == 0:
                total += usage[9]  # ri_phys_footprint, byte 72
        return total
    if sys.platform == "linux":
        total = 0
        for entry in os.listdir("/proc"):
            if not entry.isdigit():
                continue
            with suppress(OSError):  # it may have just exited
                with open(f"/proc/{entry}/stat", "rb") as stat:
                    if int(stat.read().rpartition(b")")[2].split()[2]) != pgid:
                        continue
                with open(f"/proc/{entry}/status", "rb") as status:
                    total += sum(
                        int(line.split()[1]) * 1024
                        for line in status
                        if line.startswith((b"VmRSS:", b"VmSwap:"))
                    )
        return total
    raise NotImplementedError(f"parse memory limit is not implemented on {sys.platform}")


def _decode(reply: bytearray, code: int, limits: ParseLimits) -> DocumentTree:
    """Read what the child wrote: b"T" and a tree, or b"E" and an error."""
    failure = "ParserProcessDied"
    kind = bytes(reply[:1])
    del reply[:1]  # in place, so a large tree is not copied
    try:
        if kind == b"T":
            return DocumentTree.model_validate_json(reply)
        if kind == b"E":
            error = json.loads(reply)
            if error["limit"]:
                raise ParseLimitExceeded(str(error["message"])[:_MAX_MESSAGE])
            name = error["name"][:_MAX_NAME]
            failure = name if name.isidentifier() and name not in _RESERVED_NAMES else "ParserError"
    except ParseLimitExceeded:
        raise
    except (ValueError, KeyError, TypeError, AttributeError):
        failure = "InvalidParserOutput"  # the validation message would quote the document
    if code == -signal.SIGALRM:
        raise _timed_out(limits)
    raise type(failure, (ParseFailed,), {})(f"parser failed: {failure}") from None


# ---------------------------------------------------------------- child

def _error(name: str, *, limit: bool = False, message: str = "") -> bytes:
    return b"E" + json.dumps({"name": name, "limit": limit, "message": message}).encode()


def _child(alarm_s: int, mode: str, probe: bool) -> None:
    _make_undumpable()
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.alarm(alarm_s)
    out = os.fdopen(os.dup(1), "wb")
    os.dup2(os.open(os.devnull, os.O_WRONLY), 1)  # library prints must not reach the result
    layers = sandbox.Layers(seccomp=False, landlock=False)
    if mode != "off":
        try:  # the scratch directory is the working directory
            layers = sandbox.install(os.getcwd(), landlock_required=mode == "strict")
        except sandbox.SandboxUnavailable as exc:
            out.write(b"S" + str(exc).encode("ascii", "replace")[:_MAX_MESSAGE])
            out.flush()
            os._exit(0)
    if probe:
        out.write(b"P" + json.dumps({"seccomp": layers.seccomp, "landlock": layers.landlock,
                                     "landlock_required": mode == "strict"}).encode())
        out.flush()
        os._exit(0)
    out.write(b"R")  # ready for the document
    out.flush()
    try:
        parser, blob = pickle.load(sys.stdin.buffer)
        reply = b"T" + parser.parse(blob).model_dump_json().encode()
    except ParseLimitExceeded as exc:
        reply = _error(type(exc).__name__, limit=True, message=exc.message)  # our own fixed text
    except MemoryError:
        reply = _error("MemoryError", limit=True, message="parsing ran out of memory")
    except Exception as exc:  # noqa: BLE001 - only the class name leaves the child
        reply = _error(type(exc).__name__)
    out.write(reply)
    out.flush()
    os._exit(0)  # no library exit hooks can hold the process open


if __name__ == "__main__":
    _child(int(sys.argv[1]), sys.argv[2], sys.argv[3] == "probe")
