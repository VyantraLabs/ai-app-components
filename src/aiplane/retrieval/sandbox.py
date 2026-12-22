"""What a parse child gives up before it reads a document, so a parser taken over by a crafted file
cannot reach the worker, other children or the network. Linux only.

seccomp (required): no new processes (threads are fine), no new sessions or groups, no signals or
ptrace to any other process, no sockets, io_uring, keyrings or SysV/POSIX IPC, no namespaces. This
stops a hostile child from attacking its siblings or the worker and from leaving a process behind.
Landlock (optional, required where credential files are mounted or children run side by side): the
child may read only the interpreter, its libraries, model caches and /etc, and write only its scratch
directory, so it cannot read a token file or another child's scratch.
Not covered: Landlock network and signal scoping (ABI 4 and later). Under Landlock the child also
cannot read /sys or /proc beyond its own entry, which some libraries probe for CPU counts.
"""
from __future__ import annotations

import ctypes
import glob
import mimetypes
import os
import sys
from dataclasses import dataclass

# a worker holding a federated token or a mounted secret needs the file layer, and so does a pod
# running several children, which seccomp alone cannot keep from reading each other's scratch
_TOKEN_FILES = (
    "AZURE_FEDERATED_TOKEN_FILE", "AWS_WEB_IDENTITY_TOKEN_FILE", "AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE",
    "AIPLANE_SECRET_STORE_VAULT_TOKEN_FILE", "GOOGLE_APPLICATION_CREDENTIALS", "AWS_SHARED_CREDENTIALS_FILE",
)
_CACHE_ENV = (
    "DOCLING_ARTIFACTS_PATH", "DOCLING_CACHE_DIR", "HF_HOME", "HF_HUB_CACHE", "HUGGINGFACE_HUB_CACHE",
    "HF_XET_CACHE", "TORCH_HOME", "XDG_CACHE_HOME",
)


class SandboxUnavailable(Exception):
    """A layer could not be installed. The messages are fixed text, safe to pass to the parent."""


@dataclass(frozen=True)
class Layers:
    seccomp: bool
    landlock: bool


def landlock_required(slots: int) -> bool:
    return (
        any(os.environ.get(name) for name in _TOKEN_FILES) or os.path.exists("/var/run/secrets") or slots > 1
    )


def install(scratch: str, *, landlock_required: bool) -> Layers:
    """Install the layers on this process; raises SandboxUnavailable if a required one cannot be."""
    if sys.platform != "linux":
        raise SandboxUnavailable("the parse sandbox needs Linux")
    # first: landlock_restrict_self refuses without it, and a filter must not be loadable without it
    if ctypes.CDLL(None, use_errno=True).prctl(_PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
        raise SandboxUnavailable("no_new_privs could not be set")
    landlock = False
    if (abi := _landlock_abi()) > 0:
        try:
            _install_landlock(scratch, abi)
            landlock = True
        except OSError as exc:
            if landlock_required:
                raise SandboxUnavailable(f"Landlock could not be installed (errno {exc.errno})") from None
    elif landlock_required:
        raise SandboxUnavailable("Landlock is required and this kernel has none")
    _install_seccomp(os.getpid())
    return Layers(seccomp=True, landlock=landlock)


# ---------------------------------------------------------------- seccomp

_ALLOW = 0x7FFF0000
_EPERM, _ENOSYS = 1, 38
_CLONE_THREAD = 0x10000
_CMP_NE, _CMP_MASKED_EQ = 1, 7
_LOW32 = 0xFFFFFFFF  # an int argument: the upper register bits are ignored by the kernel
_ATTR_TSYNC = 4  # SCMP_FLTATR_CTL_TSYNC
_PR_SET_NO_NEW_PRIVS = 38


class _ArgCmp(ctypes.Structure):  # struct scmp_arg_cmp
    _fields_ = [("arg", ctypes.c_uint), ("op", ctypes.c_uint), ("datum_a", ctypes.c_uint64), ("datum_b", ctypes.c_uint64)]


_DENIED = (
    "fork", "vfork", "setsid", "setpgid", "ptrace", "process_vm_readv", "process_vm_writev", "pidfd_open",
    "pidfd_getfd", "pidfd_send_signal", "tkill", "socket", "socketpair", "keyctl", "add_key", "request_key",
    "shmget", "msgget", "semget", "mq_open", "unshare", "setns", "setpriority", "ioprio_set",
)
_SCHEDULING = ("sched_setaffinity", "sched_setscheduler", "sched_setparam", "sched_setattr")  # pid 0 is self
# commands that make another process the owner of this descriptor's signals
_FCNTL_OWNER = (8, 10, 15)  # F_SETOWN, F_SETSIG, F_SETOWN_EX
_IOCTL_OWNER = (0x8901, 0x8902)  # FIOSETOWN, SIOCSPGRP
# glibc retries a thread with clone when clone3 answers ENOSYS; io_uring has no safe subset
_UNIMPLEMENTED = ("clone3", "io_uring_setup", "io_uring_enter", "io_uring_register")
_SIGNALS = ("kill", "tgkill", "rt_sigqueueinfo", "rt_tgsigqueueinfo")  # first argument is a pid or tgid


def _syscall_number(lib, name: str) -> int | None:
    """None where this architecture legitimately lacks the call (libseccomp answers a pseudo number
    below -1). -1 is an unknown name, an old libseccomp: the filter would be missing a rule."""
    number = lib.seccomp_syscall_resolve_name(name.encode())
    if number == -1:
        raise SandboxUnavailable("libseccomp is too old to know every denied call")
    return None if number < 0 else number


def _install_seccomp(pid: int) -> None:
    try:
        lib = ctypes.CDLL("libseccomp.so.2", use_errno=True)
    except OSError:
        raise SandboxUnavailable("libseccomp.so.2 is missing") from None
    lib.seccomp_init.restype = ctypes.c_void_p
    lib.seccomp_init.argtypes = [ctypes.c_uint32]
    lib.seccomp_attr_set.argtypes = [ctypes.c_void_p, ctypes.c_int, ctypes.c_uint32]
    lib.seccomp_syscall_resolve_name.argtypes = [ctypes.c_char_p]
    lib.seccomp_rule_add_array.argtypes = [
        ctypes.c_void_p, ctypes.c_uint32, ctypes.c_int, ctypes.c_uint, ctypes.c_void_p,
    ]
    lib.seccomp_load.argtypes = [ctypes.c_void_p]
    lib.seccomp_release.argtypes = [ctypes.c_void_p]
    rules = [("clone", _EPERM, [_ArgCmp(0, _CMP_MASKED_EQ, _CLONE_THREAD, 0)])]  # a new process, not a thread
    rules += [(name, _EPERM, []) for name in _DENIED]
    rules += [(name, _ENOSYS, []) for name in _UNIMPLEMENTED]
    rules += [(name, _EPERM, [_ArgCmp(0, _CMP_NE, pid, 0)]) for name in _SIGNALS]
    rules += [(name, _EPERM, [_ArgCmp(0, _CMP_NE, 0, 0)]) for name in (*_SCHEDULING, "prlimit64")]
    rules += [("fcntl", _EPERM, [_ArgCmp(1, _CMP_MASKED_EQ, _LOW32, cmd)]) for cmd in _FCNTL_OWNER]
    rules += [("ioctl", _EPERM, [_ArgCmp(1, _CMP_MASKED_EQ, _LOW32, cmd)]) for cmd in _IOCTL_OWNER]
    context = lib.seccomp_init(_ALLOW)
    if not context:
        raise SandboxUnavailable("seccomp could not be initialised")
    try:
        failed = lib.seccomp_attr_set(context, _ATTR_TSYNC, 1) < 0  # threads started before this are covered
        for name, errno, compares in rules:
            number = _syscall_number(lib, name)
            if number is None:
                continue
            array = (_ArgCmp * len(compares))(*compares)
            failed |= lib.seccomp_rule_add_array(
                context, 0x00050000 | errno, number, len(compares), ctypes.addressof(array) if compares else None,
            ) < 0
        if failed or lib.seccomp_load(context) < 0:
            raise SandboxUnavailable("the seccomp filter could not be installed")
    finally:
        lib.seccomp_release(context)


# ---------------------------------------------------------------- Landlock
# UNVERIFIED: written to the kernel documentation, never run (the development kernels have no Landlock).
# Filesystem rules of ABI 1 to 3 only. Execution is not handled: seccomp already stops new processes.

_NR_CREATE, _NR_ADD_RULE, _NR_RESTRICT = 444, 445, 446  # the same on x86_64 and aarch64
_READ = 0b1100  # READ_FILE | READ_DIR
_WRITE_FILE, _TRUNCATE = 1 << 1, 1 << 14
_RULE_PATH_BENEATH = 1
_O_PATH = 0o10000000


class _PathBeneath(ctypes.Structure):
    _pack_ = 1
    _fields_ = [("allowed_access", ctypes.c_uint64), ("parent_fd", ctypes.c_int32)]


def _syscall(number: int, *args: object) -> int:
    libc = ctypes.CDLL(None, use_errno=True)
    libc.syscall.restype = ctypes.c_long
    return libc.syscall(ctypes.c_long(number), *args)


def _landlock_abi() -> int:
    """The Landlock ABI version, or 0 without Landlock."""
    if sys.platform != "linux":
        return 0
    return max(int(_syscall(_NR_CREATE, ctypes.c_void_p(None), ctypes.c_size_t(0), ctypes.c_uint32(1))), 0)


def _read_roots() -> list[str]:
    etc = ("ld.so.cache", "localtime", "ssl", "passwd", "group", "nsswitch.conf")
    roots = ["/usr", *glob.glob("/lib*"), "/opt", *(f"/etc/{n}" for n in etc), f"/proc/{os.getpid()}", "/dev/urandom"]
    roots += mimetypes.knownfiles  # init() opens each that exists and does not catch the error (docling)
    roots += [sys.prefix, sys.base_prefix, sys.exec_prefix, *(p for p in sys.path if p)]
    roots += [os.environ[name] for name in _CACHE_ENV if name in os.environ and name not in ("HF_HOME", "XDG_CACHE_HOME")]
    if "HF_HOME" in os.environ:  # the hub cache only, not the token beside it
        roots.append(os.path.join(os.environ["HF_HOME"], "hub"))
    if "XDG_CACHE_HOME" in os.environ:
        roots.append(os.path.join(os.environ["XDG_CACHE_HOME"], "huggingface", "hub"))
    return roots


def _install_landlock(scratch: str, abi: int) -> None:
    handled = 0x1FFE | (1 << 13 if abi >= 2 else 0) | (_TRUNCATE if abi >= 3 else 0)
    attribute = ctypes.c_uint64(handled)
    ruleset = int(_syscall(_NR_CREATE, ctypes.byref(attribute), ctypes.c_size_t(8), ctypes.c_uint32(0)))
    if ruleset < 0:
        raise OSError(ctypes.get_errno(), "landlock_create_ruleset")
    try:
        file_bits = _WRITE_FILE | 0b100 | _TRUNCATE  # all that applies to a file rather than a directory
        file_rights = file_bits & (handled | 0b100)
        rules = [(path, _READ) for path in _read_roots()]
        rules += [(scratch, handled), ("/dev/null", file_rights)]
        for path, access in rules:
            try:
                fd = os.open(path, _O_PATH | os.O_CLOEXEC)
            except OSError:
                continue  # not present in this image
            try:
                if not os.path.isdir(path):
                    access &= file_bits  # directory rights on a file are rejected
                rule = _PathBeneath(access & handled, fd)
                if _syscall(_NR_ADD_RULE, ctypes.c_int(ruleset), ctypes.c_uint(_RULE_PATH_BENEATH),
                            ctypes.byref(rule), ctypes.c_uint32(0)) != 0:
                    raise OSError(ctypes.get_errno(), "landlock_add_rule")
            finally:
                os.close(fd)
        if _syscall(_NR_RESTRICT, ctypes.c_int(ruleset), ctypes.c_uint32(0)) != 0:
            raise OSError(ctypes.get_errno(), "landlock_restrict_self")
    finally:
        os.close(ruleset)
