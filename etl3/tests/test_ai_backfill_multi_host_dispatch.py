"""Regression test for the AI backfill single-GPU dispatch bug.

Bug: etl3/run_ai_backfill.py's per-FIR call site pre-built a single
OllamaDrugClient/OllamaAccusedClient bound to ai["host"] (worker_hosts[0])
and passed it as the drug_client/accused_client override. run_per_fir_
ai_backfill always honours a non-None override over its own per-worker_hosts
client list, so every real inference call was silently pinned onto one
GPU/worker regardless of how many OLLAMA_WORKER_HOSTS were configured.

Confirmed in production: a two-worker backfill run left one T1000 GPU at 0%
utilization the entire run (the other at 99%), and `GET /api/ps` on the idle
worker's port returned an empty model list, while the startup banner had
correctly logged two worker_hosts the whole time -- the settings layer was
never the problem, only the call site's client override.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent.parent))

import etl3.run_ai_backfill as RB
from etl3.enrichment import runner as R


_ENV = {
    "ETL3_AI_ENABLED": "1",
    "OLLAMA_BASE_URL": "http://10.12.1.124:11434",
    "OLLAMA_HOST": "",
    "OLLAMA_MODEL": "test-model",
    "LLM_MODEL_EXTRACTION": "",
    "OLLAMA_WORKER_HOSTS": "http://10.12.1.124:11434,http://10.12.1.124:11435",
    "ETL3_AI_PARALLEL": "2",
    "ETL3_AI_MODE": "backfill",
    "ETL3_AI_LIMIT": "0",
}


def test_per_fir_backfill_passes_none_clients_for_multi_host_fanout():
    """run_backfill() must not pre-build a single client when >1
    worker_hosts are configured -- it must pass None so
    run_per_fir_ai_backfill builds one client per worker_hosts entry
    itself."""
    fake_conn = mock.Mock()
    captured = {}

    def fake_run_per_fir(*_args, **kwargs):
        captured.update(kwargs)
        return {"status": "ok", "drugs": {}, "accused": {}}

    with mock.patch.dict(os.environ, _ENV, clear=False), \
            mock.patch.object(RB.connections, "get_unified_connection", return_value=fake_conn), \
            mock.patch.object(RB.drug_kb, "load_drug_kb", return_value=mock.Mock(items=[])), \
            mock.patch.object(RB, "print_status", return_value={}), \
            mock.patch.object(RB, "run_per_fir_ai_backfill", side_effect=fake_run_per_fir):
        RB.run_backfill(drugs=True, accused=True)

    assert captured.get("drug_client") is None, (
        "drug_client must be None so run_per_fir_ai_backfill fans out across "
        "all configured worker_hosts instead of pinning to a single client"
    )
    assert captured.get("accused_client") is None, (
        "accused_client must be None for the same reason"
    )
    settings_passed = captured.get("settings") or {}
    assert len(settings_passed.get("worker_hosts") or []) == 2, (
        "test setup sanity check: two worker_hosts must actually be configured"
    )


def test_run_per_fir_ai_backfill_fans_out_across_all_worker_hosts():
    """Mechanism-level check: given drug_client=accused_client=None and two
    worker_hosts, dispatched crimes must actually be spread across both
    configured hosts, not just worker_hosts[0]."""
    settings = {
        "enabled": True,
        "host": "http://h1:11434",
        "worker_hosts": ["http://h1:11434", "http://h2:11435"],
        "model": "test-model",
        "timeout": 30,
        "mode": "backfill",
        "limit": 0,
        "batch_size": 5,
        "parallel": 1,  # serial path keeps per-crime host assignment easy to verify
        "max_retries": 1,
        "request_delay_sec": 0,
        "health_cooldown_sec": 0.01,
    }
    facts = {
        "C1": ("V2", "facts one"),
        "C2": ("V2", "facts two"),
    }
    conn = mock.Mock()
    seen_hosts_by_crime = {}

    def fake_process_one_crime_ai(_conn, _run_id, crime_id, *, drug_client, accused_client, **_kwargs):
        seen_hosts_by_crime[crime_id] = drug_client.host
        return {
            "crime_id": crime_id, "drug": {}, "accused": {},
            "paused": False, "db_dead": False,
            "drug_called": True, "accused_called": False,
        }

    with mock.patch.object(R, "_pairs", return_value=[("C1",), ("C2",)]), \
            mock.patch.object(R, "_brief_facts", return_value=facts), \
            mock.patch.object(R, "_load_accused_by_crime", return_value={}), \
            mock.patch.object(R, "_crime_recency_map", return_value={}), \
            mock.patch.object(R, "_process_one_crime_ai", side_effect=fake_process_one_crime_ai), \
            mock.patch.object(R, "_merge_stat_block"):
        R.run_per_fir_ai_backfill(
            conn, "run-multi-host", kb_items=[],
            drug_client=None, accused_client=None,
            settings=settings, do_drugs=True, do_accused=False,
        )

    hosts_used = set(seen_hosts_by_crime.values())
    assert hosts_used == {"http://h1:11434", "http://h2:11435"}, (
        f"expected both worker hosts to receive dispatched crimes, got {hosts_used}"
    )


def test_run_per_fir_ai_backfill_single_host_falls_back_cleanly():
    """With only one worker_hosts entry (legacy single-GPU config), all
    crimes correctly land on that one host -- no regression for the
    single-worker case."""
    settings = {
        "enabled": True,
        "host": "http://h1:11434",
        "worker_hosts": ["http://h1:11434"],
        "model": "test-model",
        "timeout": 30,
        "mode": "backfill",
        "limit": 0,
        "batch_size": 5,
        "parallel": 1,
        "max_retries": 1,
        "request_delay_sec": 0,
        "health_cooldown_sec": 0.01,
    }
    facts = {"C1": ("V2", "facts one"), "C2": ("V2", "facts two")}
    conn = mock.Mock()
    seen_hosts_by_crime = {}

    def fake_process_one_crime_ai(_conn, _run_id, crime_id, *, drug_client, accused_client, **_kwargs):
        seen_hosts_by_crime[crime_id] = drug_client.host
        return {
            "crime_id": crime_id, "drug": {}, "accused": {},
            "paused": False, "db_dead": False,
            "drug_called": True, "accused_called": False,
        }

    with mock.patch.object(R, "_pairs", return_value=[("C1",), ("C2",)]), \
            mock.patch.object(R, "_brief_facts", return_value=facts), \
            mock.patch.object(R, "_load_accused_by_crime", return_value={}), \
            mock.patch.object(R, "_crime_recency_map", return_value={}), \
            mock.patch.object(R, "_process_one_crime_ai", side_effect=fake_process_one_crime_ai), \
            mock.patch.object(R, "_merge_stat_block"):
        R.run_per_fir_ai_backfill(
            conn, "run-single-host", kb_items=[],
            drug_client=None, accused_client=None,
            settings=settings, do_drugs=True, do_accused=False,
        )

    assert set(seen_hosts_by_crime.values()) == {"http://h1:11434"}


def main():
    tests = [
        test_per_fir_backfill_passes_none_clients_for_multi_host_fanout,
        test_run_per_fir_ai_backfill_fans_out_across_all_worker_hosts,
        test_run_per_fir_ai_backfill_single_host_falls_back_cleanly,
    ]
    failed = 0
    for fn in tests:
        try:
            fn()
            print(f"OK  {fn.__name__}")
        except Exception as exc:
            failed += 1
            print(f"FAIL {fn.__name__}: {exc}")
    if failed:
        raise SystemExit(failed)
    print("ALL AI BACKFILL MULTI-HOST DISPATCH TESTS PASSED")


if __name__ == "__main__":
    main()
