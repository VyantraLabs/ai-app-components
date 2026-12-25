import json

from aiplane.certify.__main__ import main
from aiplane.certify.config import load_config


def test_engine_module_flag_lands_in_the_speech_section():
    cfg = load_config("speech", None, {}, {"speech_engine_module": "my.engine", "token": "t"})
    assert cfg.speech.engine_module == "my.engine" and cfg.tokens.authorised == "t"


def test_speech_secrets_are_listed_for_redaction():
    cfg = load_config("speech", None, {}, {"token": "t"})
    cfg.speech.pg_url = "postgresql://u:pw@h/db"
    assert "postgresql://u:pw@h/db" in cfg.secrets() and "t" in cfg.secrets()


def test_speech_runs_without_a_url_but_retrieval_does_not(tmp_path, capsys):
    assert main(["--component", "retrieval", "--out", str(tmp_path)]) == 2
    code = main(["--component", "speech", "--out", str(tmp_path)])   # library mode: deployed checks are not certified, the rest run
    report = json.loads(next(tmp_path.glob("speech-*.json")).read_text())
    assert code in (0, 1, 3) and report["checks"]
    assert all(c["outcome"] == "not_certified" for c in report["checks"] if "deployed" in c["id"])
