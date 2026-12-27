"""Every document is parsed in a child process with time and memory limits."""
import asyncio
import functools
import io
import itertools
import logging
import os
import platform
import re
import subprocess
import sys
import tempfile
import threading
import time
import zipfile
from concurrent.futures import ThreadPoolExecutor

import parse_doubles as doubles
import pytest
from ret_helpers import blob, make_docx, make_pptx, make_xlsx

from aiplane.core.adapters.memory import InMemoryPrincipalResolver
from aiplane.core.llm import FakeLLM
from aiplane.genflow.policies import NON_RETRYABLE_ERROR_TYPES
from aiplane.retrieval import (
    CachedEmbedder,
    InMemoryChunkStore,
    ParseFailed,
    ParseLimitExceeded,
    ParseLimits,
    RetrievalService,
    isolated,
)
from aiplane.retrieval.isolated import _group_memory, parse_isolated
from aiplane.retrieval.parsing import (
    DoclingParser,
    DocxParser,
    MarkdownParser,
    PptxParser,
)

MB = 1024 * 1024
KINDS = {MarkdownParser: "md", DocxParser: "docx", PptxParser: "pptx", DoclingParser: "docx"}
PACKAGES = {DocxParser: "docx", PptxParser: "pptx", DoclingParser: "docling"}
every_parser = pytest.mark.parametrize("base", doubles.PARSERS, ids=lambda p: p.__name__)


def document(data: bytes, filename: str):
    return blob("", filename=filename).model_copy(update={"data": data})


def sample(base):
    if base in PACKAGES:
        pytest.importorskip(PACKAGES[base])
    make = {"md": lambda: b"# T\n\nbody\n", "docx": make_docx, "pptx": lambda: make_pptx([{"title": "T"}])}
    return document(make[KINDS[base]](), f"a.{KINDS[base]}")


def alive(pid: int) -> bool:
    state = subprocess.run(["ps", "-o", "state=", "-p", str(pid)], capture_output=True, text=True, check=False)
    if state.returncode > 1:
        pytest.fail("ps failed")
    return state.stdout.strip()[:1] not in ("", "Z")


async def all_dead(pids: list[int]) -> bool:
    for _ in range(100):
        if not any(alive(p) for p in pids):
            return True
        await asyncio.sleep(0.02)
    return False


TIGHT = ParseLimits(timeout_s=60, memory_bytes=1024**3)


async def breach(parser, what, limits: ParseLimits) -> ParseLimitExceeded:
    with pytest.raises(ParseLimitExceeded) as error:
        await parse_isolated(parser, what, limits)
    assert error.value.reason == "parse_limit_exceeded"
    return error.value


# ------------------------------------------------------------ mechanism, per parser

@every_parser
async def test_isolated_tree_equals_the_in_process_tree(base):
    what = sample(base)
    assert await parse_isolated(base(), what) == base().parse(what)


@every_parser
async def test_time_limit_applies_to_every_parser(base):
    what = sample(base)
    started = time.monotonic()
    error = await breach(doubles.STALLING[base](), what, ParseLimits(timeout_s=8))
    assert "wall-clock" in str(error)
    assert time.monotonic() - started < 15


@every_parser
async def test_memory_limit_applies_to_every_parser(base):
    what = sample(base)
    error = await breach(doubles.HOGGING[base](), what, ParseLimits(memory_bytes=800 * MB))
    assert "memory" in str(error)


def test_memory_reading_sees_a_real_allocation():
    code = "import sys, time; x = b'x' * 300_000_000; print(1, flush=True); time.sleep(30)"
    child = subprocess.Popen([sys.executable, "-c", code], stdout=subprocess.PIPE, start_new_session=True)
    try:
        child.stdout.readline()
        assert 300_000_000 < _group_memory(child.pid) < 400_000_000
    finally:
        child.kill()
        child.wait()


async def test_child_memory_error_is_a_limit_breach_without_its_message():
    error = await breach(doubles.OutOfMemory(), blob("SECRET"), TIGHT)
    assert "memory" in str(error) and "SECRET" not in str(error)


# ------------------------------------------------------------ crafted files

def rewrite(data: bytes, part: str, change) -> bytes:
    out = io.BytesIO()
    with zipfile.ZipFile(io.BytesIO(data)) as source, zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as target:
        for name in source.namelist():
            old = source.read(name)
            target.writestr(name, change(old) if name == part else old)
    return out.getvalue()


def huge_span_docx(span: int = 1_000_000_000) -> bytes:
    """A table cell that claims to span `span` columns."""
    return rewrite(make_docx(), "word/document.xml", lambda xml: xml.replace(
        b"</w:tcPr>", b'<w:gridSpan w:val="%d"/></w:tcPr>' % span, 1))


def many_spans_docx() -> bytes:
    """40 KB of two-row tables, each under docling's own per-table cell cap (a single larger one
    is dropped by docling without an error)."""
    cell = '<w:tc><w:tcPr><w:gridSpan w:val="200000"/></w:tcPr><w:p><w:r><w:t>x</w:t></w:r></w:p></w:tc>'
    table = f"<w:tbl><w:tblPr/><w:tblGrid><w:gridCol/></w:tblGrid><w:tr>{cell}</w:tr><w:tr>{cell}</w:tr></w:tbl><w:p/>"
    return rewrite(make_docx(), "word/document.xml",
                   lambda xml: xml.replace(b"<w:sectPr", (table * 200).encode() + b"<w:sectPr", 1))


def grid_docx() -> bytes:
    """300,000 real cells, under the element cap."""
    row = "<w:tr>" + "<w:tc><w:p/></w:tc>" * 60 + "</w:tr>"
    table = f"<w:tbl><w:tblPr/><w:tblGrid>{'<w:gridCol/>' * 60}</w:tblGrid>{row * 5000}</w:tbl>"
    return rewrite(make_docx(), "word/document.xml",
                   lambda xml: xml.replace(b"<w:sectPr", table.encode() + b"<w:sectPr", 1))


def grid_pptx(rows: int = 15000) -> bytes:
    """60 columns x `rows` real cells, under the element cap (empty cells: one element each)."""
    row = f'<a:tr h="1">{"<a:tc/>" * 60}</a:tr>'
    grid = "<a:tblGrid>" + '<a:gridCol w="1"/>' * 60 + "</a:tblGrid>"
    return rewrite(make_pptx([{"title": "T", "table": [["a"]]}]), "ppt/slides/slide1.xml", lambda xml: re.sub(
        rb"<a:tblGrid>.*</a:tr>", (grid + row * rows).encode(), xml, flags=re.DOTALL))


@pytest.mark.parametrize(
    ("parser", "make"), [(DocxParser, huge_span_docx), (DoclingParser, many_spans_docx)], ids=["docx", "docling"]
)
async def test_huge_grid_span_is_stopped_by_the_default_limits(parser, make):
    pytest.importorskip(PACKAGES[parser])
    error = await breach(parser(), document(make(), "a.docx"), TIGHT)
    assert "memory" in str(error) or "wall-clock" in str(error)


# memory limits sit between what the plain sample needs and what the grid needs. Docling's
# baseline is larger on x86_64 than on arm64, so its pptx limit and grid size are per machine.
# x86_64 numbers, measured on a GitHub ubuntu runner (2 cpu): plain pptx 472 MB on every run; empty-cell
# grid peaks 510 MB at 1000 rows, 551 at 2000, 632 at 4000, 794 at 8000 (63 s). 590 MB is 25% over plain;
# 6000 rows crosses it after about 15 s, far inside the 180 s wall-clock limit. arm64/macOS: plain 280 MB.
X86 = platform.machine() in ("x86_64", "AMD64")
DOCLING_PPTX_MB = 590 if X86 else 470 if sys.platform == "linux" else 370
DOCLING_PPTX_ROWS = 6000 if X86 else 15000


@pytest.mark.parametrize(
    ("parser", "make", "filename", "limit_mb"),
    [(DocxParser, grid_docx, "a.docx", 85), (PptxParser, grid_pptx, "a.pptx", 95),
     (DoclingParser, grid_docx, "a.docx", 500), (DoclingParser, functools.partial(grid_pptx, DOCLING_PPTX_ROWS), "a.pptx", DOCLING_PPTX_MB)],
    ids=["docx", "pptx", "docling-docx", "docling-pptx"],
)
async def test_very_large_grid_is_stopped(parser, make, filename, limit_mb):
    pytest.importorskip(PACKAGES[parser])
    limits = ParseLimits(memory_bytes=limit_mb * MB)
    plain = make_pptx([{"title": "T"}]) if filename == "a.pptx" else make_docx()
    await parse_isolated(parser(), document(plain, filename), limits)

    error = await breach(parser(), document(make(), filename), limits)

    assert "memory" in str(error)


@pytest.mark.parametrize("parser", [PptxParser, DoclingParser])
async def test_huge_pptx_grid_span_costs_nothing(parser):
    """Neither library expands `a:tc gridSpan`, so there is nothing to stop."""
    pytest.importorskip(PACKAGES[parser])
    data = rewrite(make_pptx([{"title": "T", "table": [["a", "b"], ["c", "d"]]}]), "ppt/slides/slide1.xml",
                   lambda xml: xml.replace(b"<a:tc>", b'<a:tc gridSpan="1000000000">', 1))

    tree = await parse_isolated(parser(), document(data, "a.pptx"), ParseLimits(memory_bytes=600 * MB))

    assert "| c | d |" in tree.sections[0].text


async def test_markdown_with_millions_of_blocks_is_stopped_by_the_default_limits():
    error = await breach(MarkdownParser(), document(b"a\n\n" * 4_000_000, "a.md"), TIGHT)
    assert "memory" in str(error) or "wall-clock" in str(error)


async def test_very_large_workbook_grid_is_the_same_rejection():
    pytest.importorskip("docling")
    openpyxl = pytest.importorskip("openpyxl")
    book = openpyxl.Workbook()
    for i in range(1001):
        book.active.append(["x"] * 200)
    out = io.BytesIO()
    book.save(out)

    error = await breach(DoclingParser(), document(out.getvalue(), "a.xlsx"), TIGHT)

    assert "200000 cells" in str(error)


async def test_sparse_workbook_stays_within_the_default_limits():
    pytest.importorskip("docling")
    openpyxl = pytest.importorskip("openpyxl")
    book = openpyxl.Workbook()
    book.active["A1"], book.active["XFD1048576"] = "near", "far"
    out = io.BytesIO()
    book.save(out)

    tree = await parse_isolated(DoclingParser(), document(out.getvalue(), "a.xlsx"))

    assert "near" in tree.sections[0].text and "far" in tree.sections[0].text


async def test_element_caps_are_the_same_rejection():
    pytest.importorskip("docx")
    bomb = rewrite(make_docx(), "word/document.xml",
                   lambda xml: xml.replace(b"<w:sectPr", b"<w:p/>" * 1_000_001 + b"<w:sectPr", 1))
    error = await breach(DocxParser(), document(bomb, "a.docx"), TIGHT)
    assert "1000000 XML elements" in str(error)


async def test_docling_reads_a_workbook_through_the_child():
    pytest.importorskip("docling")
    tree = await parse_isolated(DoclingParser(), document(make_xlsx(), "a.xlsx"))
    assert [s.title for s in tree.sections] == ["Revenue", "Notes"]


# ------------------------------------------------------------ process hygiene

def pids_in(path) -> list[int]:
    return [int(p) for p in path.read_text().split()]


@pytest.fixture
def unsandboxed(monkeypatch):
    """These tests make the child start processes, which the sandbox exists to refuse."""
    monkeypatch.setattr(isolated, "_sandbox_mode", lambda limits: "off")


@pytest.mark.usefixtures("unsandboxed")
async def test_child_and_grandchildren_die_on_a_breach(tmp_path):
    pid_file = tmp_path / "pids"
    await breach(doubles.Spawner(str(pid_file)), blob("x"), ParseLimits(timeout_s=8))
    pids = pids_in(pid_file)
    assert len(pids) == 3 and await all_dead(pids)


@pytest.mark.usefixtures("unsandboxed")
async def test_child_and_grandchildren_die_on_cancellation(tmp_path):
    pid_file = tmp_path / "pids"
    task = asyncio.create_task(parse_isolated(doubles.Spawner(str(pid_file)), blob("x")))
    while not (pid_file.exists() and pid_file.read_text()):
        await asyncio.sleep(0.05)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert await all_dead(pids_in(pid_file))


@pytest.mark.usefixtures("unsandboxed")
async def test_grandchildren_holding_the_result_pipe_do_not_hang_a_successful_parse(tmp_path):
    pid_file = tmp_path / "pids"
    started = time.monotonic()
    tree = await parse_isolated(doubles.Spawner(str(pid_file), stall=False), blob("hello"))
    assert tree.sections[0].text == "hello" and time.monotonic() - started < 15
    assert await all_dead(pids_in(pid_file))


async def test_child_has_an_alarm_in_case_the_parent_dies():
    tree = await parse_isolated(doubles.AlarmProbe(), blob("x"), ParseLimits(timeout_s=20))
    assert 20 < int(tree.title) <= 26


async def test_child_environment_has_no_secrets(monkeypatch):
    secrets = ["AIPLANE_TEST_SECRET", "HF_TOKEN", "DATABASE_URL", "AWS_SECRET_ACCESS_KEY", "HTTPS_PROXY",
               "AIPLANE_TEMPORAL_TLS_CERT", "AIPLANE_TEMPORAL_TLS_KEY", "AIPLANE_TEMPORAL_TLS_CA"]
    for name in secrets:
        monkeypatch.setenv(name, "SECRET")
    tree = await parse_isolated(doubles.EnvProbe(), blob("x"))
    names = tree.title.split(",")
    assert "PATH" in names and not set(secrets) & set(names)


async def test_library_output_does_not_corrupt_the_result():
    tree = await parse_isolated(doubles.Noisy(), blob("hello"))
    assert tree.sections[0].text == "hello"


async def test_child_cannot_change_whose_document_it_is():
    tree = await parse_isolated(doubles.Forger(), blob("x"))
    assert (tree.tenant_id, tree.doc_id) == ("t1", "d1")


async def test_parser_error_keeps_the_class_name_and_no_content(caplog):
    caplog.set_level(logging.DEBUG)
    with pytest.raises(ParseFailed) as error:
        await parse_isolated(doubles.Quoting(), blob("SECRET"))
    assert type(error.value).__name__ == "KeyError"
    assert "SECRET" not in str(error.value) + repr(error.value) + caplog.text
    assert error.value.__cause__ is None and error.value.__context__ is None


async def test_dead_child_is_a_failure_not_a_limit():
    with pytest.raises(ParseFailed) as error:
        await parse_isolated(doubles.Dying(), blob("x"))
    assert type(error.value).__name__ == "ParserProcessDied"


async def test_event_loop_keeps_running_during_a_parse():
    ticks = []

    async def tick():
        while True:
            ticks.append(time.monotonic())
            await asyncio.sleep(0.01)

    ticker = asyncio.create_task(tick())
    await breach(doubles.STALLING[MarkdownParser](), blob("x"), ParseLimits(timeout_s=2))
    ticker.cancel()
    assert len(ticks) > 50 and max(b - a for a, b in itertools.pairwise(ticks)) < 0.5


async def test_memory_is_read_off_the_event_loop(monkeypatch):
    threads = set()

    def reading(pgid):
        threads.add(threading.current_thread())
        return _group_memory(pgid)

    monkeypatch.setattr(isolated, "_group_memory", reading)
    await parse_isolated(MarkdownParser(), blob("x"))
    assert threads and threading.main_thread() not in threads


async def test_a_busy_default_executor_does_not_delay_the_limits():
    loop = asyncio.get_running_loop()
    loop.set_default_executor(ThreadPoolExecutor(1))
    release = threading.Event()
    loop.call_later(0.2, loop.run_in_executor, None, release.wait, 10)
    started = time.monotonic()
    try:
        await breach(doubles.STALLING[MarkdownParser](), blob("x"), ParseLimits(timeout_s=1))
        assert time.monotonic() - started < 4
    finally:
        release.set()


async def test_a_result_over_the_cap_is_a_limit_breach(monkeypatch):
    monkeypatch.setattr(isolated, "_MAX_REPLY_BYTES", 1000)
    error = await breach(MarkdownParser(), blob("word " * 1000), ParseLimits())
    assert "result" in str(error)


@pytest.mark.parametrize("name", [*NON_RETRYABLE_ERROR_TYPES, "x" * 5000])
async def test_child_supplied_error_name_is_bounded_and_cannot_stop_retries(name):
    with pytest.raises(ParseFailed) as error:
        await parse_isolated(doubles.Raises(name), blob("x"))
    assert type(error.value).__name__ == ("x" * 64 if name.startswith("x") else "ParserError")


async def test_empty_path_entries_do_not_put_the_working_directory_back(monkeypatch, tmp_path):
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(sys, "path", ["", *sys.path])
    tree = await parse_isolated(doubles.PathProbe(), blob("x"))
    assert str(tmp_path) not in tree.title.split(os.pathsep)


async def test_one_slot_never_runs_two_children():
    async def one():
        await breach(doubles.STALLING[MarkdownParser](), blob("x"), ParseLimits(timeout_s=1.5))
        return time.monotonic()

    done = sorted(await asyncio.gather(one(), one(), one()))
    assert min(done[1] - done[0], done[2] - done[1]) > 1


@pytest.mark.usefixtures("unsandboxed")  # several slots would require Landlock
async def test_as_many_children_as_slots_and_waiting_does_not_count():
    async def one():
        await breach(doubles.STALLING[MarkdownParser](), blob("x"), ParseLimits(timeout_s=1.5, slots=2))
        return time.monotonic()

    started = time.monotonic()
    done = sorted(await asyncio.gather(one(), one(), one()))
    assert done[1] - done[0] < 1  # two ran together
    assert done[2] - started > 3  # the third waited, then got its whole limit


def test_parsing_works_from_one_event_loop_after_another():
    async def three():
        await asyncio.gather(*(parse_isolated(MarkdownParser(), blob("x")) for _ in range(3)))

    asyncio.run(three())
    asyncio.run(three())


# ------------------------------------------------------------ service

async def test_service_parses_in_a_child_with_its_limits():
    service = RetrievalService(
        InMemoryChunkStore(), CachedEmbedder(FakeLLM(), "m"), InMemoryPrincipalResolver({}),
        parse_limits=ParseLimits(timeout_s=2),
    )
    assert ParseLimits() == ParseLimits(timeout_s=180, memory_bytes=3072 * MB, slots=1)
    with pytest.raises(ParseLimitExceeded):
        await service.ingest(blob("x"), doubles.STALLING[MarkdownParser]())
    tree, _ = await service.parse_and_outline(blob("x"), doubles.EnvProbe())
    assert str(os.getpid()) not in tree.title and "PATH" in tree.title.split(",")


@pytest.mark.skipif(sys.platform != "linux", reason="/proc and PR_SET_DUMPABLE are Linux")
async def test_the_child_cannot_read_its_parents_environment():
    tree = await parse_isolated(doubles.ParentEnvironProbe(), blob("x"))
    assert tree.title == "PermissionError"


@pytest.mark.skipif(sys.platform != "linux", reason="/proc and PR_SET_DUMPABLE are Linux")
async def test_the_child_is_not_dumpable_so_no_other_process_can_read_the_document():
    assert (await parse_isolated(doubles.DumpableProbe(), blob("x"))).title == "0"


async def test_the_document_is_not_sent_before_the_child_is_ready_for_it():
    # until the child has made itself undumpable, its stdin is readable through /proc
    code = ("import os, select, sys\n"
            "early = bool(select.select([0], [], [], 1)[0])\n"
            "os.write(1, b'R')\n"
            "os.write(1, b'%d %d' % (early, len(sys.stdin.buffer.read())))")
    child = await asyncio.create_subprocess_exec(
        sys.executable, "-c", code, stdin=asyncio.subprocess.PIPE, stdout=asyncio.subprocess.PIPE)
    assert await isolated._exchange(child, b"abc") == b"0 3"
    await child.wait()


async def test_each_child_gets_its_own_temporary_and_home_directory_and_it_is_deleted():
    seen = []
    for _ in range(2):
        tmp, home, _ = (await parse_isolated(doubles.ScratchProbe(), blob("x"))).title.split("\n")
        seen += [tmp, home]
        assert not os.path.exists(tmp) and not os.path.exists(home)
        assert os.environ.get("HOME") != home and tempfile.gettempdir() != tmp
    assert len({*seen[:2]} & {*seen[2:]}) == 0


async def test_the_scratch_directory_is_deleted_after_a_breach(tmp_path, monkeypatch):
    monkeypatch.setattr(tempfile, "tempdir", str(tmp_path))
    await breach(doubles.STALLING[MarkdownParser](), blob("x"), ParseLimits(timeout_s=1))
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("baked", [False, True])
async def test_cached_models_are_still_found_with_a_new_home(monkeypatch, baked):
    for name in ("HF_HOME", "XDG_CACHE_HOME", "DOCLING_ARTIFACTS_PATH"):
        monkeypatch.delenv(name, raising=False)
    if baked:  # the parse image: models come from the artifacts path, nothing is shared between children
        monkeypatch.setenv("DOCLING_ARTIFACTS_PATH", "/opt/docling-models")
    _, home, hf = (await parse_isolated(doubles.ScratchProbe(), blob("x"))).title.split("\n")
    assert hf == ("" if baked else os.path.expanduser("~/.cache/huggingface")) and home not in hf


async def test_thread_settings_reach_the_child(monkeypatch):
    monkeypatch.setenv("OMP_NUM_THREADS", "2")
    monkeypatch.setenv("DOCLING_NUM_THREADS", "2")
    tree = await parse_isolated(doubles.EnvProbe(), blob("x"))
    assert {"OMP_NUM_THREADS", "DOCLING_NUM_THREADS"} <= set(tree.title.split(","))
