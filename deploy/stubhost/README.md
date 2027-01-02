# Stub host

A stand-in for the host application on a dev cluster: the HTTP contract of `docs/HOST-INTEGRATION.md` over fixed data. Public tokens, nothing stored. Never deploy it anywhere real.

Files: `stubhost.py` (stdlib server; `python-docx` and `python-pptx` build the office files), `Dockerfile`. Run locally: `python deploy/stubhost/stubhost.py` (port `PORT`, default 8080). Set `STUBHOST_AUTH_HEADER` to a full `Authorization` value to require it on every call but `/healthz`.

Build (the Dockerfile is multi-arch; no image is built by the tests):

    docker build --label com.docker.compose.project=aiplane -t aiplane-stubhost -f deploy/stubhost/Dockerfile deploy/stubhost

## Endpoints

| call | answer |
| --- | --- |
| `GET /healthz` | 200, no auth |
| `POST /verify` `{"token"}` | `Identity` JSON, 401 for an unknown token |
| `GET /principals/{tenant}/{user}` | `{"principals": ["user:<id>", "group:<g>", ...]}` |
| `GET /documents/{tenant}/{doc}` | document metadata with `download_url` (`/files/{tenant}/{doc}`), 404 if unknown |
| `GET /sessions/{tenant}/{session}/audience` | `{"tenant_id", "session_id", "audience": [user ids]}`; read by aiplane's `session_context` `http` adapter |
| `POST /artifacts`, `POST /notifications` | recorded, 200; read back with `GET /seen` (which also lists the last 50 `chat_requests`: model and the full prompt text, so a test can see what reached the gateway) |

## Dev tokens

| token | tenant | user | roles | principals |
| --- | --- | --- | --- | --- |
| `dev-alice` | acme | alice | member, source_admin | `user:alice`, `group:finance`, `group:eng` |
| `dev-bob` | acme | bob | member | `user:bob`, `group:eng` |
| `dev-carol` | globex | carol | member | `user:carol`, `group:ops` |

## Documents

| tenant | doc id | file | acl_principals | who may read it |
| --- | --- | --- | --- | --- |
| acme | `notes` | text (markdown) | none | everyone in acme |
| acme | `salaries` | text (markdown) | `group:finance` | alice, not bob |
| acme | `report` | docx | none | everyone in acme |
| acme | `roadmap` | pptx | `group:eng` | alice and bob |
| acme | `hostile` | pptx, 17000 x 60 empty table cells, over the parsers' 1,000,000-element cap (small zip, huge once parsed) | none | everyone in acme; the parse limits must stop it |
| globex | `notes` | text (markdown) | none | carol; acme ids are 404 under globex and the reverse |

Sessions: `s-acme` has audience alice and bob; `s-globex` has carol.

## Pointing aiplane at it

`token_verifier` posts to `{base}/verify`, so its base is the service root. The other ports use the same root. The `session_context` port uses the `http` adapter against the stub's audience endpoint (a contract test runs the real adapter against the stub). `<ns>` is the namespace the stub runs in.

    # --set-file files.platformConfig=config/default.yaml   (unchanged; the stub needs nothing in it)
    files:
      hostPorts: |
        token_verifier:     {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        principal_resolver: {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        document_source:    {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        result_sink:        {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        notification_sink:  {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        session_context:    {adapter: http, base_url: "http://stubhost.<ns>.svc:8080"}
        # fixed audience instead: {adapter: plugin, class: "aiplane.agents:StaticSessionContext",
        #                          options: {context: null, audience: [alice, bob]}}  (bridge image needs the `agents` extra)

Use tenant `acme` with `dev-alice` or `dev-bob` and session `s-acme` to see allowed against denied (`salaries` for bob). NetworkPolicy must allow the aiplane pods to reach port 8080 of the stub.

## Fake model gateway

`POST /v1/chat/completions` (OpenAI shape; with `response_format.json_schema` the reply is JSON with the required keys filled: strings `stub answer`, numbers 1; the translate recipe's "JSON list of exactly N strings" gets `stub answer: <source>` per string) and `POST /v1/embeddings` (1536 numbers by default, `STUBHOST_EMBED_DIM`; the same hashed bag-of-words as `FakeLLM`, so texts that share words are close). `STUBHOST_GATEWAY_DELAY_S` (or the request header `x-stub-delay-s`, at most 600) sleeps before answering, so a job can be made long enough to kill a worker. Same auth rule as the other routes.

## Bench additions

Used by `bench/` (`bench/README.md`); all off by default.

| setting | effect |
| --- | --- |
| `"stream": true` in the chat body | SSE, one event per word of the answer at `STUBHOST_STREAM_TOKENS_PER_S` (default 50), then `data: [DONE]`. Headers leave with the first token, so a client's time to first byte is the first-token latency (after the delay) |
| header `x-stub-answer-tokens: N` | the answer is N words (`tok tok ...`); `usage.completion_tokens` is N |
| `STUBHOST_TPM` (0 = off) | a token bucket per `x-tenant-id` header on chat calls (prompt estimate plus answer tokens); an empty bucket answers 429 with `Retry-After` and `{"error": {"type": "rate_limit_exceeded"}}`. Embeddings are not limited |
| `STUBHOST_BENCH_TENANTS=N` | tenants `t01`..`tNN`, tokens `bench-tNN-uM` (M 1..20, role member), principals `user:uM` and `group:g(M mod 4)`, session `s-bench` (audience u1..u20), documents `pdf-<pages>` (text layer), `scan-<pages>` (bitmap only; an optional `-<suffix>` makes another id of the same content), and `memo`, `scan`, `bigscan` for every bench tenant. Pages 1..400 |
