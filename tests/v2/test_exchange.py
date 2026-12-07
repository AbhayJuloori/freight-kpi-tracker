"""Tests for the encrypted partner exchange: masking, round trip and loud failures."""

from __future__ import annotations

import json
from pathlib import Path

import pandas as pd
import pytest
from cryptography.fernet import Fernet

from freight_v2.cli import main
from freight_v2.config import SeedSource
from freight_v2.exchange import (
    EXTRACT,
    MANIFEST,
    ExchangeError,
    Secrets,
    _sign,
    export_partner,
    import_partner,
    mask_id,
)
from freight_v2.run_builder import build_run


@pytest.fixture(scope="module")
def run_dir(tmp_path_factory: pytest.TempPathFactory) -> Path:
    return build_run(
        artifact_root=tmp_path_factory.mktemp("exchange-runs"),
        seed_source=SeedSource.TEST,
        rows=400,
        random_seed=711,
        anomaly_seed=712,
        fixture_name="exchange",
    )


@pytest.fixture
def secrets() -> Secrets:
    return Secrets(key=Fernet.generate_key(), salt=b"test-salt-not-a-secret")


@pytest.fixture
def exported(tmp_path: Path, run_dir: Path, secrets: Secrets) -> Path:
    export_partner(run_dir, tmp_path / "out", secrets)
    return tmp_path / "out"


def test_round_trip_reconciles_against_source(exported, run_dir, secrets):
    extract, report = import_partner(exported, secrets, source_run_dir=run_dir)
    source = pd.read_parquet(run_dir / "shipments.parquet")
    assert len(extract) == len(source) == report["rows"]
    assert all(c["passed"] for c in report["checks"])
    assert {c["check"] for c in report["checks"]} >= {"source_ids", "source_totals", "decrypt"}
    assert set(extract.shipment_id) == {mask_id(v, secrets.salt) for v in source.shipment_id}


def test_extract_is_masked_and_encrypted(exported, run_dir, secrets):
    source = pd.read_parquet(run_dir / "shipments.parquet")
    token = (exported / EXTRACT).read_bytes()
    manifest_text = (exported / MANIFEST).read_text()
    for raw in (source.shipment_id.iloc[0], source.carrier_id.iloc[0], source.origin_city.iloc[0]):
        assert raw.encode() not in token and raw not in manifest_text
    extract, _ = import_partner(exported, secrets)
    assert not {"origin_city", "destination_city"} & set(extract.columns)
    assert not set(source.shipment_id) & set(extract.shipment_id)
    assert secrets.salt.decode() not in manifest_text and secrets.key.decode() not in manifest_text


def test_tampered_file_detected(exported, secrets):
    token = bytearray((exported / EXTRACT).read_bytes())
    token[40] ^= 1
    (exported / EXTRACT).write_bytes(bytes(token))
    with pytest.raises(ExchangeError, match="ciphertext_sha256"):
        import_partner(exported, secrets)


def test_tampered_file_with_updated_checksum_still_rejected(exported, secrets):
    # An attacker without the key can fix the checksum but not the signature or the Fernet MAC.
    token = bytearray((exported / EXTRACT).read_bytes())
    token[40] ^= 1
    (exported / EXTRACT).write_bytes(bytes(token))
    manifest = json.loads((exported / MANIFEST).read_text())
    import hashlib

    manifest["ciphertext_sha256"] = hashlib.sha256(bytes(token)).hexdigest()
    (exported / MANIFEST).write_text(json.dumps(manifest))
    with pytest.raises(ExchangeError, match="manifest_signature"):
        import_partner(exported, secrets)


def test_wrong_key_rejected(exported, secrets):
    wrong = Secrets(key=Fernet.generate_key(), salt=secrets.salt)
    with pytest.raises(ExchangeError, match="manifest_signature"):
        import_partner(exported, wrong)


def test_row_count_mismatch_fails(exported, secrets):
    # A correctly signed manifest that disagrees with the file (e.g. a truncated load upstream).
    manifest = json.loads((exported / MANIFEST).read_text())
    manifest["rows"] += 1
    manifest["signature"] = _sign(manifest, secrets.key)
    (exported / MANIFEST).write_text(json.dumps(manifest))
    with pytest.raises(ExchangeError, match="row_count"):
        import_partner(exported, secrets)


def test_source_mismatch_fails(exported, run_dir, secrets, tmp_path):
    source = pd.read_parquet(run_dir / "shipments.parquet").iloc[:-1]
    other = tmp_path / "other"
    other.mkdir()
    source.to_parquet(other / "shipments.parquet", index=False)
    with pytest.raises(ExchangeError, match="source_row_count"):
        import_partner(exported, secrets, source_run_dir=other)


def test_missing_env_secrets(monkeypatch, run_dir, tmp_path):
    monkeypatch.delenv("FREIGHT_EXCHANGE_KEY", raising=False)
    monkeypatch.delenv("FREIGHT_EXCHANGE_SALT", raising=False)
    with pytest.raises(ExchangeError, match="FREIGHT_EXCHANGE_KEY"):
        export_partner(run_dir, tmp_path / "out")


def test_cli_import_writes_nothing_on_failure(monkeypatch, exported, secrets, tmp_path, capsys):
    monkeypatch.setenv("FREIGHT_EXCHANGE_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("FREIGHT_EXCHANGE_SALT", secrets.salt.decode())
    inbound = tmp_path / "inbound"
    code = main(["exchange-import", "--exchange-dir", str(exported), "--output", str(inbound)])
    assert code == 1 and not inbound.exists()
    assert "exchange failed" in capsys.readouterr().err
