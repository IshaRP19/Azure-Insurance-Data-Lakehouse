import csv
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent


def generate(out: Path, *extra: str):
    subprocess.run([sys.executable, str(ROOT / "scripts" / "generate_sample_data.py"), "--out", str(out), *extra],
                   check=True, capture_output=True)


def read_csv(p):
    with open(p, newline="") as fh:
        return list(csv.DictReader(fh))


def test_generation_is_deterministic(tmp_path):
    generate(tmp_path / "a")
    generate(tmp_path / "b")
    for f in sorted((tmp_path / "a").rglob("*.*")):
        assert f.read_bytes() == (tmp_path / "b" / f.relative_to(tmp_path / "a")).read_bytes(), f.name


def test_committed_sample_matches_generator(tmp_path):
    generate(tmp_path)
    for f in sorted(tmp_path.rglob("*.*")):
        assert f.read_bytes() == (ROOT / "data" / "sample" / f.relative_to(tmp_path)).read_bytes(), f"{f.name} is stale: rerun the generator"


def test_sample_contains_the_planted_quality_problems(tmp_path):
    generate(tmp_path)
    pol = read_csv(tmp_path / "policy_admin" / "policies_20260101.csv")
    assert sum(1 for r in pol if not r["policy_id"]) == 3
    assert sum(1 for r in pol if r["premium_amount"].startswith("-")) == 4
    assert sum(1 for r in pol if r["premium_amount"] == "N/A") == 2
    assert len({r["policy_id"] for r in pol if r["policy_id"]}) < len([r for r in pol if r["policy_id"]])   # exact duplicates
    claims = [json.loads(l) for l in open(tmp_path / "claims" / "claims_20260101.json")]
    assert sum(1 for c in claims if not c["claim_id"]) == 4
    inv = read_csv(tmp_path / "billing" / "invoices_20260101.csv")
    assert sum(1 for r in inv if r["due_date"] == "31-02-2026") == 4


def test_day2_file_updates_existing_records_and_adds_new_ones(tmp_path):
    generate(tmp_path)
    d1 = {r["policy_id"]: r for r in read_csv(tmp_path / "policy_admin" / "policies_20260101.csv") if r["policy_id"]}
    d2 = read_csv(tmp_path / "policy_admin" / "policies_20260102.csv")
    updated = [r for r in d2 if r["policy_id"] in d1]
    new = [r for r in d2 if r["policy_id"] not in d1]
    assert updated and new
    assert all(r["updated_at"] > d1[r["policy_id"]]["updated_at"] for r in updated)


def test_no_claim_is_dated_after_the_load_date(tmp_path):
    generate(tmp_path)
    for name, cutoff in (("claims_20260101.json", "2025-12-31"), ("claims_20260102.json", "2026-01-02")):
        for line in open(tmp_path / "claims" / name):
            c = json.loads(line)
            assert c["claim_date"] <= cutoff, (name, c)
