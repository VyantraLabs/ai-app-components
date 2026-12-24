"""The realtime bridge reads `session_context` from the shared host ports and its image has no fastapi:
loading `aiplane.agents:StaticSessionContext` must not import the HTTP layer, the runtime or any other heavy module."""
import subprocess
import sys
import textwrap


def test_static_session_context_loads_without_fastapi():
    code = textwrap.dedent("""
        import sys
        for blocked in ("fastapi", "uvicorn", "psycopg", "psycopg_pool", "tiktoken", "redis"):
            sys.modules[blocked] = None   # an import of any of these raises ImportError
        from aiplane.core.adapters.registry import build_ports
        spec = {
            "token_verifier": {"adapter": "memory"}, "principal_resolver": {"adapter": "memory"},
            "document_source": {"adapter": "memory"}, "result_sink": {"adapter": "memory"},
            "notification_sink": {"adapter": "memory"},
            "session_context": {"adapter": "plugin", "class": "aiplane.agents:StaticSessionContext",
                                "options": {"context": None, "audience": ["alice"]}},
        }
        ports = build_ports(spec)
        assert type(ports.session_context).__name__ == "StaticSessionContext"
        assert "aiplane.agents.api" not in sys.modules and "aiplane.agents.runtime" not in sys.modules
        print("ok")
    """)
    out = subprocess.run([sys.executable, "-I", "-c", code], check=False, capture_output=True, text=True)
    assert out.returncode == 0 and out.stdout.strip() == "ok", out.stderr[-600:]


def test_public_names_still_import_from_the_package():
    from aiplane import agents

    for name in agents.__all__:
        assert getattr(agents, name) is not None
    assert "create_app" in dir(agents)
