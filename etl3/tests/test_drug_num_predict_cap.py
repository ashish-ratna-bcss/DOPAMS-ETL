"""Drug extraction gets its own num_predict cap, independent of accused.

Regression context: ~30 historical FIRs were timing out at 180s in
production. Most had unusually large brief_facts text, but a few were small
— consistent with a degenerate/repetitive generation loop with nothing to
stop it, since num_predict was unlimited for every call. Accused extraction
genuinely needs unlimited output for large multi-accused rosters
(ETL3_AI_NUM_PREDICT must stay unset there), so the cap is scoped to drugs
only via a separate env var.
"""
from __future__ import annotations

import json
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

from etl3.enrichment import ai


def _capture_payload(monkeypatch):
    captured = {}

    class _FakeResp:
        def __init__(self, body: bytes):
            self._body = body
            self.status = 200

        def read(self):
            return self._body

        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

    def _fake_urlopen(request, timeout=None):
        captured["body"] = json.loads(request.data.decode("utf-8"))
        return _FakeResp(json.dumps({"message": {"content": "{}"}}).encode("utf-8"))

    monkeypatch.setattr(ai.urllib.request, "urlopen", _fake_urlopen)
    return captured


def test_drug_client_applies_default_cap(monkeypatch):
    monkeypatch.delenv("ETL3_AI_NUM_PREDICT", raising=False)
    monkeypatch.delenv("ETL3_AI_DRUG_NUM_PREDICT", raising=False)
    captured = _capture_payload(monkeypatch)

    client = ai.OllamaDrugClient("http://host", "model", 30)
    client.complete("some brief facts")

    assert captured["body"]["options"]["num_predict"] == 4096


def test_drug_client_honors_env_override(monkeypatch):
    monkeypatch.setenv("ETL3_AI_DRUG_NUM_PREDICT", "2048")
    captured = _capture_payload(monkeypatch)

    client = ai.OllamaDrugClient("http://host", "model", 30)
    client.complete("some brief facts")

    assert captured["body"]["options"]["num_predict"] == 2048


def test_accused_client_stays_unlimited_by_default(monkeypatch):
    monkeypatch.delenv("ETL3_AI_NUM_PREDICT", raising=False)
    monkeypatch.setenv("ETL3_AI_DRUG_NUM_PREDICT", "2048")
    captured = _capture_payload(monkeypatch)

    client = ai.OllamaAccusedClient("http://host", "model", 30)
    client.complete("some brief facts", "roster text")

    assert "num_predict" not in captured["body"]["options"]
