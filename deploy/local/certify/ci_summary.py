"""CI summary of the certification reports: one table row per component (passed, failed, not certified, verdict), also written to
$GITHUB_STEP_SUMMARY. Usage: ci_summary.py <reports dir> <component>... [--gate <component>...]
Exit 1 when a gated component has verdict "failed" or no report at all (a suite that did not run is not a pass). Standard library only."""
import json
import os
import sys
from pathlib import Path


def latest(reports: Path, component: str) -> dict | None:
    files = sorted(reports.glob(f"{component}-*.json"))
    return json.loads(files[-1].read_text()) if files else None


def main(argv: list[str]) -> int:
    reports, rest = Path(argv[0]), argv[1:]
    split = rest.index("--gate") if "--gate" in rest else len(rest)
    components, gated = rest[:split], rest[split + 1:]
    lines = ["| component | verdict | passed | failed | not certified |", "| --- | --- | --- | --- | --- |"]
    bad = []
    for c in components:
        rep = latest(reports, c)
        if rep is None:
            lines.append(f"| {c} | NO REPORT | - | - | - |")
            if c in gated:
                bad.append(c)
            continue
        n = rep["counts"]
        lines.append(f"| {c} | {rep['verdict']} | {n['passed']} | {n['failed']} | {n['not_certified']} |")
        for chk in rep["checks"]:
            if chk["outcome"] == "failed":
                lines.append(f"|  | failed: {chk['id'].split('::', 1)[-1]} | | | |")
        if c in gated and rep["verdict"] == "failed":
            bad.append(c)
    text = "\n".join(lines)
    print(text)
    if os.environ.get("GITHUB_STEP_SUMMARY"):
        with open(os.environ["GITHUB_STEP_SUMMARY"], "a") as f:
            f.write(text + "\n\n")
    if bad:
        print(f"gate failed for: {', '.join(bad)}", file=sys.stderr)
    return 1 if bad else 0


if __name__ == "__main__":
    raise SystemExit(main(sys.argv[1:]))
