"""Run a parser in a child process with a wall-clock and a memory limit, the same for every format.

Why: a crafted file can make any parsing library loop or allocate without bound, and only killing
a process stops that. The parent sends the pickled parser and blob (trusted direction); the child
answers with JSON, never pickle, because it has been reading untrusted bytes. POSIX only.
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

from .parsing import ParseLimitExceeded, Parser

log = logging.getLogger(__name__)


@dataclass(frozen=True)
class ParseLimits:
    timeout_s: float = 180
    memory_bytes: int = 3 * 1024**3
    slots: int = 1  # children at a time in this process; each may use the whole memory limit


DEFAULT_LIMITS = ParseLimits()


class ParseFailed(Exception):
    """A parser failed. Raised as a subclass named after the parser's own error class, which is
    all that is passed on: library messages may quote the document."""


# shortcut: memory is sampled, so a child can overshoot by what it allocates in one interval.
_POLL_S = 0.05
# its own thread: a busy default executor must not delay the limits
_POLLER = ThreadPoolExecutor(1, thread_name_prefix="parse-memory")
# a 50 MB markdown file serializes to 70 to 130 MB of tree
_MAX_REPLY_BYTES = 256 * 1024 * 1024
_MAX_NAME, _MAX_MESSAGE = 64, 200
# Temporal stops retrying on these class names, so the child may not choose them (a copy of
# genflow's list, which this component cannot import; a test keeps them in step)
_RESERVED_NAMES = frozenset({
    "NonRetryable", "SchemaValidationFailed", "ContextOverflow", "UnknownConfiguration",
    "TenantMismatch", "ParseLimitExceeded",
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


async def _run(payload: bytes, limits: ParseLimits) -> tuple[bytearray, int]:
    _make_undumpable()
    # shortcut: all children are one user, so this keeps leftovers apart but does not stop a
    # hostile process that survived an earlier parse; that needs a user or container per child.
    scratch = tempfile.mkdtemp(prefix="parse-")
    try:
        return await _run_child(payload, limits, scratch)
    finally:
        shutil.rmtree(scratch, ignore_errors=True)
        if os.path.exists(scratch):
            log.warning("a parse scratch directory could not be removed")


async def _run_child(payload: bytes, limits: ParseLimits, scratch: str) -> tuple[bytearray, int]:
    env = {name: os.environ[name] for name in _ENV if name in os.environ}
    env["HOME"] = env["TMPDIR"] = scratch
    if "DOCLING_ARTIFACTS_PATH" not in env:  # no baked models: keep finding the downloaded ones
        cache = env.get("XDG_CACHE_HOME") or os.path.expanduser("~/.cache")
        env.setdefault("HF_HOME", os.path.join(cache, "huggingface"))
    env["PYTHONPATH"] = os.pathsep.join(os.path.abspath(p) for p in sys.path if p)  # "" is the cwd
    env["HF_HUB_DISABLE_IMPLICIT_TOKEN"] = "1"
    alarm_s = int(limits.timeout_s) + 5  # ends the child if this process is killed
    process = await asyncio.create_subprocess_exec(
        sys.executable, "-P", "-m", __name__, str(alarm_s),
        stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.DEVNULL, env=env, start_new_session=True,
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
        _kill_group(process.pid)
        exchange.cancel()
        # not process.wait(): it also waits for the pipe, which a process outside the group can hold
        while process.returncode is None:
            await asyncio.sleep(0.01)
        process._transport.close()  # type: ignore[attr-defined]
    return reply, process.returncode  # read once reaped


async def _exchange(process: asyncio.subprocess.Process, payload: bytes) -> bytearray:
    """Send the request and read the reply, never holding more than the cap of it."""
    assert process.stdin is not None and process.stdout is not None
    # the document is sent only once the child says nothing else can read its input
    if await process.stdout.read(1) == b"R":
        with suppress(BrokenPipeError, ConnectionResetError):  # it died early; the reply says so
            process.stdin.write(payload)
            await process.stdin.drain()
    process.stdin.close()
    reply = bytearray()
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


def _child(alarm_s: int) -> None:
    _make_undumpable()
    signal.signal(signal.SIGALRM, signal.SIG_DFL)
    signal.alarm(alarm_s)
    out = os.fdopen(os.dup(1), "wb")
    os.dup2(os.open(os.devnull, os.O_WRONLY), 1)  # library prints must not reach the result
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
    _child(int(sys.argv[1]))
