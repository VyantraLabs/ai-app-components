"""CLI. `python -m aiplane.certify --component retrieval --url URL --token T [...]` runs the suite and writes the report.
`python -m aiplane.certify seed --component retrieval ...` seeds the contract. Exit: 0 certified, 1 failed, 3 not certified."""
from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
import tempfile
from datetime import UTC, datetime
from pathlib import Path

import aiplane

from . import NotCertifiable
from .config import LIBRARY_MODE, load_config
from .report import build_report, write_report
from .seed import run_seed

EXIT = {"certified": 0, "failed": 1, "not certified": 3}


def _tests_dir(given: str | None) -> Path:
    if given:
        return Path(given)
    for root in (Path(aiplane.__file__).resolve().parents[2], Path.cwd()):
        if (root / "tests" / "certify").is_dir():
            return root / "tests" / "certify"
    raise SystemExit("tests/certify not found next to the aiplane source or in the current directory: pass --tests-dir")


def _parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="python -m aiplane.certify", description=__doc__)
    p.add_argument("command", nargs="?", choices=["run", "seed"], default="run")
    p.add_argument("--component", required=True)
    p.add_argument("--url", help="the component's base URL (env AIPLANE_CERTIFY_URL)")
    p.add_argument("--jobs-url", help="job API base URL, the seed path (env AIPLANE_CERTIFY_JOBS_URL)")
    p.add_argument("--token", help="tenant A authorised user (env AIPLANE_CERTIFY_TOKEN; env or --config keep it out of ps)")
    p.add_argument("--unauthorised-token", help="tenant A user without the access group (env AIPLANE_CERTIFY_UNAUTHORISED_TOKEN)")
    p.add_argument("--other-tenant-token", help="tenant B user (env AIPLANE_CERTIFY_OTHER_TENANT_TOKEN)")
    p.add_argument("--connector-module", help="connectors library mode: an importable module with MANIFEST, SAMPLE_CALLS, fake_transport()")
    p.add_argument("--speech-engine-module", help="speech library mode: your module with make_engine() (see tests/certify/README.md)")
    p.add_argument("--shape", help="label for the report, e.g. 'A retrieval-only'")
    p.add_argument("--config", type=Path, help="YAML file; flags and environment override it")
    p.add_argument("--out", type=Path, default=Path("certify-reports"))
    p.add_argument("--tests-dir", help="directory holding <component>/ suites (default tests/certify of the repo)")
    return p


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    flags = {k: getattr(args, k) for k in ("url", "jobs_url", "token", "unauthorised_token", "other_tenant_token", "shape", "connector_module", "speech_engine_module")}
    cfg = load_config(args.component, args.config, dict(os.environ), flags)
    if args.command == "seed":
        try:
            for line in run_seed(cfg):
                print(line)
        except NotCertifiable as exc:
            print(f"not certified: {exc}")
            return EXIT["not certified"]
        return 0
    if args.component not in cfg.urls and args.component not in LIBRARY_MODE and not cfg.options.get("connector_module"):
        print(f"no URL for {args.component}: pass --url or set AIPLANE_CERTIFY_URL", file=sys.stderr)
        return 2
    suite = _tests_dir(args.tests_dir) / args.component
    if not suite.is_dir():
        print(f"no suite at {suite}", file=sys.stderr)
        return 2
    started = datetime.now(UTC)
    with tempfile.TemporaryDirectory() as tmp:   # the config file holds tokens: 0700 directory, removed afterwards
        config_file, results = Path(tmp) / "config.json", Path(tmp) / "results.json"
        config_file.write_text(cfg.model_dump_json())
        code = subprocess.run([sys.executable, "-m", "pytest", str(suite), "-p", "aiplane.certify.plugin", "-p", "no:cacheprovider",
                               "--certify-config", str(config_file), "--certify-results", str(results), "-q", "--tb=no"], check=False,
                              env={**os.environ, "PYTHONDONTWRITEBYTECODE": "1"}).returncode
        checks = json.loads(results.read_text()) if results.exists() else []
    if not checks and code:
        checks = [{"id": "suite", "category": "functional", "outcome": "failed", "seconds": 0,
                   "reason": f"the suite did not run (pytest exit {code})"}]
    report = build_report(cfg, checks, started)
    md, js = write_report(report, args.out)
    print(f"{report['verdict']}: {report['counts']} -> {md} and {js}")
    return EXIT[report["verdict"]]


if __name__ == "__main__":
    raise SystemExit(main())
