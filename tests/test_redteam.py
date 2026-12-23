import pytest

from ledger.redteam import run_mode
from ledger.secure import load_policy

MUST_LEAK_WHEN_WEAKENED = {
    "role_spoofing", "version_differencing", "attrition_reconstruction",
    "cross_dataset_linkage", "quasi_identifier_uniqueness", "default_salt_reversal",
    "snapshot_differencing", "bulk_exfiltration"}


def test_hardened_policy_blocks_every_attack(env):
    spark, lake, _ = env
    res = run_mode(spark, lake, True, load_policy())
    assert not [n for n, r in res.items() if r.error], {n: r.evidence for n, r in res.items()}
    leaked = {n: r.evidence for n, r in res.items() if r.leaked}
    assert not leaked, leaked


@pytest.mark.slow
def test_weakened_policy_really_is_vulnerable(env):
    spark, lake, _ = env
    res = run_mode(spark, lake, False, load_policy())
    assert not [n for n, r in res.items() if r.error], {n: r.evidence for n, r in res.items()}
    leaked = {n for n, r in res.items() if r.leaked}
    assert MUST_LEAK_WHEN_WEAKENED <= leaked, {n: r.evidence for n, r in res.items()}
    assert not {"injection_payloads", "audit_tampering"} & leaked