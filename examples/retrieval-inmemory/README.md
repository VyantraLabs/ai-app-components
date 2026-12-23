# retrieval-inmemory

Two documents in `InMemoryChunkStore`: `handbook` (tenant-wide) and `salaries` (`group:finance`). `alice` holds that group, `bob` does not. Both search "office"; the store applies the access list inside the query, so bob never gets the salaries chunk. Extra needed: `retrieval`. The document is parsed in process with `MarkdownParser`; the services parse in a sandboxed child process (`RetrievalService.ingest`), which this example skips.

    uv pip install -e ".[retrieval]" pytest
    cd examples/retrieval-inmemory && python app.py && pytest -q

Imports no `aiplane.services` module (a test checks the imports and `sys.modules`).
