"""5b-chat-e2e.js gives every virtual user its own user and so its own partial channel (two on one channel interleave their partials)."""
import json
import shutil
import subprocess
from pathlib import Path

import pytest

K6 = Path(__file__).resolve().parents[2] / "bench" / "k6"
PROBE = """
import { credentials, partialChannel } from './5b-chat-e2e.js';
export const options = { vus: 1, iterations: 1 };
export default function () {
  const fixed = [{ tenant: 'acme', user: 'alice', token: 'a', session: 's-acme' }, { tenant: 'acme', user: 'bob', token: 'b' }];
  const bench = [1, 2, 3].map((vu) => credentials(vu));
  const named = [1, 2].map((vu) => credentials(vu, fixed));
  let tooMany = '';
  try { credentials(3, fixed); } catch (e) { tooMany = String(e); }
  console.log('RESULT ' + JSON.stringify({ bench, named, tooMany, channels: [...bench, ...named].map((c) => partialChannel(c.tenant, c.session, c.user)) }));
}
"""


@pytest.mark.skipif(shutil.which("k6") is None, reason="k6 is not installed")
def test_each_virtual_user_has_its_own_user_and_channel():
    probe = K6 / "_probe_users.js"
    probe.write_text(PROBE)
    try:
        run = subprocess.run(["k6", "run", "--quiet", str(probe)], check=False, capture_output=True, text=True, cwd=K6, timeout=60)
    finally:
        probe.unlink()
    assert run.returncode == 0, run.stderr[-500:]
    line = next(line for line in (run.stderr + run.stdout).splitlines() if "RESULT " in line)   # msg="RESULT {\"a\":1}" source=console
    out = json.loads(line.split("RESULT ", 1)[1].rsplit('" source', 1)[0].replace('\\"', '"'))
    users = [(c["tenant"], c["user"]) for c in out["bench"]]
    assert len(set(users)) == 3 and len({c["token"] for c in out["bench"]}) == 3
    assert [c["session"] for c in out["named"]] == ["s-acme", "s-bench"] and "VUs need 3" in out["tooMany"]
    assert len(set(out["channels"])) == 5
