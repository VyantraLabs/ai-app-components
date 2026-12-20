"""Parsers that misbehave on purpose. In their own module so the parse child can import them."""
from __future__ import annotations

import ctypes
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
