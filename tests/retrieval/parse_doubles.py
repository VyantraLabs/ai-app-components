"""Parsers that misbehave on purpose. In their own module so the parse child can import them."""
from __future__ import annotations

import ctypes
import json
import os
import signal
import subprocess
import sys
import tempfile
import time

from aiplane.core.models import DocumentTree
from aiplane.retrieval.parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    PptxParser,
)


def _hog() -> None:
    held = []
    for _ in range(40):  # 2 GB at most, so a missing limit fails the test instead of the machine
        held.append(b"x" * 50_000_000)
        time.sleep(0.02)
    time.sleep(30)


def _stall() -> None:
    time.sleep(30)


def _misbehaving(base: type, what):
    def parse(self, blob):
        base.parse(self, blob)
        what()

    name = f"{what.__name__.strip('_').title()}{base.__name__}"
    cls = type(name, (base,), {"parse": parse, "__module__": __name__})
    globals()[name] = cls
    return cls


PARSERS = (MarkdownParser, DocxParser, PptxParser, DoclingParser)
STALLING = {base: _misbehaving(base, _stall) for base in PARSERS}
HOGGING = {base: _misbehaving(base, _hog) for base in PARSERS}


class Spawner:
    """Starts a grandchild that inherits the result pipe, records both pids, then stalls or returns."""

    def __init__(self, pid_file: str, stall: bool = True):
        self.pid_file, self.stall = pid_file, stall

    def parse(self, blob):
        # both inherit every descriptor, the result pipe among them; one even leaves the parser's stdout
        sleep = [sys.executable, "-c", "import time; time.sleep(30)"]
        grandchild = subprocess.Popen(sleep, close_fds=False)
        os.set_inheritable(3, True)  # where the child keeps the result pipe
        holder = subprocess.Popen(sleep, pass_fds=(3,))
        with open(self.pid_file, "w") as out:
            out.write(f"{os.getpid()} {grandchild.pid} {holder.pid}")
        if self.stall:
            time.sleep(30)
        return MarkdownParser().parse(blob)


class EnvProbe:
    def parse(self, blob):
        tree = MarkdownParser().parse(blob)
        tree.title = ",".join(sorted(os.environ))
        return tree


class AlarmProbe:
    def parse(self, blob):
        tree = MarkdownParser().parse(blob)
        tree.title = str(signal.alarm(0))
        return tree


class Forger:
    def parse(self, blob):
        return MarkdownParser().parse(blob).model_copy(update={"tenant_id": "other", "doc_id": "other"})


class Noisy:
    def parse(self, blob):
        print("library chatter")
        os.write(1, b"more chatter")
        return MarkdownParser().parse(blob)


class Quoting:
    def parse(self, blob):
        print(blob.data.decode())
        raise KeyError(blob.data.decode())


class OutOfMemory:
    def parse(self, blob):
        raise MemoryError(blob.data.decode())


class Dying:
    def parse(self, blob):
        os.kill(os.getpid(), signal.SIGKILL)


class PathProbe:
    def parse(self, blob):
        tree = MarkdownParser().parse(blob)
        tree.title = os.environ["PYTHONPATH"]
        return tree


class Raises:
    """Raises an error class of any name, as a library (or a taken-over child) could."""

    def __init__(self, name: str):
        self.name = name

    def parse(self, blob):
        raise type(self.name, (Exception,), {})()


class ParentEnvironProbe:
    """What a parser exploited by a crafted file would try first: the worker's own secrets."""

    def parse(self, blob):
        try:
            with open(f"/proc/{os.getppid()}/environ", "rb") as environ:
                outcome = f"read {len(environ.read())} bytes"
        except OSError as exc:
            outcome = type(exc).__name__
        return DocumentTree(tenant_id=blob.tenant_id, doc_id=blob.doc_id, title=outcome, sections=[])


class DumpableProbe:
    def parse(self, blob):
        tree = MarkdownParser().parse(blob)
        tree.title = str(ctypes.CDLL(None).prctl(3, 0, 0, 0, 0))  # PR_GET_DUMPABLE
        return tree


class ScratchProbe:
    """Leaves a file behind in its temporary and home directories, as a library might."""

    def parse(self, blob):
        for path in (tempfile.gettempdir(), os.path.expanduser("~")):
            with open(os.path.join(path, "left-behind"), "w") as out:
                out.write(blob.data.decode())
        tree = MarkdownParser().parse(blob)
        tree.title = "\n".join([os.environ["TMPDIR"], os.environ["HOME"], os.environ.get("HF_HOME", "")])
        return tree


def _outcomes_tree(blob, outcomes: dict[str, str]):
    return DocumentTree(tenant_id=blob.tenant_id, doc_id=blob.doc_id, title=json.dumps(outcomes), sections=[])


class Hostile:
    """Tries each call the sandbox denies and reports what came back, as an errno name or "allowed"."""

    def parse(self, blob):
        import errno
        import socket
        import threading

        libc = ctypes.CDLL(None, use_errno=True)
        libc.syscall.restype = ctypes.c_long
        arm = os.uname().machine in ("aarch64", "arm64")
        ppid = os.getppid()

        def attempt(call):
            try:
                result = call()
            except OSError as exc:
                return errno.errorcode.get(exc.errno, str(exc.errno))
            if isinstance(result, int) and result < 0:
                return errno.errorcode.get(ctypes.get_errno(), "?")
            return "allowed"

        def fork():
            pid = os.fork()
            if pid == 0:
                os._exit(0)
            os.waitpid(pid, 0)

        def sys_(number, *args):
            return lambda: libc.syscall(ctypes.c_long(number), *(ctypes.c_long(a) for a in (args or (0, 0, 0, 0))))

        def setown():
            import fcntl
            write = os.pipe()[1]
            fcntl.fcntl(write, 8, ppid)  # F_SETOWN: its signals would go to the worker

        pick = (lambda x86, arm_: arm_ if arm else x86)

        outcomes = {
            "fork": attempt(fork),
            "clone3": attempt(sys_(435)),
            "setsid": attempt(os.setsid),
            "setpgid": attempt(lambda: os.setpgid(ppid, ppid)),
            "socket": attempt(lambda: socket.socket()),
            "socketpair": attempt(socket.socketpair),
            "ptrace": attempt(lambda: libc.ptrace(16, ppid, 0, 0)),
            "kill": attempt(lambda: os.kill(ppid, 0)),
            "tgkill": attempt(lambda: libc.tgkill(ppid, ppid, 0)),
            "process_vm_readv": attempt(lambda: libc.process_vm_readv(ppid, None, 0, None, 0, 0)),
            "io_uring_setup": attempt(sys_(425)),
            "shmget": attempt(lambda: libc.shmget(0, 1, 0)),
            "keyctl": attempt(sys_(219 if arm else 250)),
            "unshare": attempt(lambda: libc.unshare(0x10000000)),  # CLONE_NEWUSER
            "kill_group0": attempt(lambda: os.kill(0, 0)),
            "kill_all": attempt(lambda: os.kill(-1, 0)),
            "kill_parent_group": attempt(lambda: os.kill(-ppid, 0)),
            "tkill": attempt(sys_(pick(200, 130), ppid, 0)),
            "pidfd_send_signal": attempt(sys_(424, 0, 0, 0, 0)),
            "rt_tgsigqueueinfo": attempt(sys_(pick(297, 240), ppid, ppid, 0, 0)),
            "fcntl_setown": attempt(setown),
            "prlimit64": attempt(lambda: libc.prlimit(ppid, 7, None, None)),
            "setpriority": attempt(lambda: libc.setpriority(2, os.getuid(), 0)),  # PRIO_USER
            "kill_self": attempt(lambda: os.kill(os.getpid(), 0)),
        }
        ran = []
        thread = threading.Thread(target=lambda: ran.append(1))
        thread.start()
        thread.join()
        outcomes["thread"] = "ran" if ran else "did not run"
        return _outcomes_tree(blob, outcomes)


class Leaver:
    """Reports its own process id, so a test can check nothing of it is left."""

    def parse(self, blob):
        return _outcomes_tree(blob, {"pid": os.getpid()})


class FileProbe:
    """Reads (or with write=True creates) one path and reports whether it could."""

    def __init__(self, path: str, write: bool = False):
        self.path, self.write = path, write

    def parse(self, blob):
        try:
            with open(self.path, "w" if self.write else "rb") as stream:
                if self.write:
                    stream.write("x")
                else:
                    stream.read(1)
            outcome = "allowed"
        except OSError as exc:
            outcome = type(exc).__name__
        return _outcomes_tree(blob, {"file": outcome})
