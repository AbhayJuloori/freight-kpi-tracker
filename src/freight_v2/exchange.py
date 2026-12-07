"""Encrypted partner data exchange with masking, a signed manifest and import-side reconciliation.

Export (one run's shipments to a partner):
  1. Mask: shipment, carrier and rate IDs become salted SHA-256 digests (salt from
     FREIGHT_EXCHANGE_SALT); city names are dropped and only states are kept. The run has no
     free-text contact fields; city is the most specific location detail it carries.
  2. Encrypt the Parquet extract with Fernet (AES-128-CBC + HMAC-SHA256, key from
     FREIGHT_EXCHANGE_KEY).
  3. Write a manifest: row count, column list, cost and weight totals, SHA-256 of the plaintext and
     of the ciphertext, and an HMAC-SHA256 over the manifest keyed with the exchange key.

Import fails loudly, with nothing written, on any of: manifest signature mismatch, ciphertext
checksum mismatch, wrong key or tampered token, plaintext checksum mismatch, row count or totals
differing from the manifest, or (with the source run) row count, totals or masked IDs differing
from the source. Keys and salts are never written to disk by this module.
"""

from __future__ import annotations

import hashlib
import hmac
import io
import json
import os
from dataclasses import dataclass
from pathlib import Path

import pandas as pd
from cryptography.fernet import Fernet, InvalidToken

KEY_ENV = "FREIGHT_EXCHANGE_KEY"
SALT_ENV = "FREIGHT_EXCHANGE_SALT"
EXTRACT = "partner_extract.parquet.enc"
MANIFEST = "manifest.json"
HASHED_IDS = ("shipment_id", "carrier_id", "rate_id")
DROPPED = ("origin_city", "destination_city")
OUTBOUND = (
    "shipment_id",
    "ship_date",
    "lane_id",
    "origin_state",
    "destination_state",
    "carrier_id",
    "mode",
    "weight_lbs",
    "freight_class",
    "rate_id",
    "base_cost",
    "fuel_surcharge",
    "total_cost",
    "on_time_flag",
    "transit_days",
)
TOTALS = ("total_cost", "weight_lbs")


class ExchangeError(RuntimeError):
    """An exchange check failed; the import wrote nothing."""


@dataclass(frozen=True)
class Secrets:
    key: bytes
    salt: bytes

    @classmethod
    def from_env(cls) -> Secrets:
        key, salt = os.environ.get(KEY_ENV), os.environ.get(SALT_ENV)
        if not key or not salt:
            raise ExchangeError(f"set {KEY_ENV} (a Fernet key) and {SALT_ENV} in the environment")
        return cls(key.encode(), salt.encode())


def _sha256(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def mask_id(value: str, salt: bytes) -> str:
    return hashlib.sha256(salt + str(value).encode()).hexdigest()


def masked_extract(shipments: pd.DataFrame, salt: bytes) -> pd.DataFrame:
    out = shipments.loc[:, list(OUTBOUND)].copy()
    for column in HASHED_IDS:
        out[column] = out[column].map(lambda v: mask_id(v, salt))
    return out.sort_values("shipment_id").reset_index(drop=True)


def _totals(frame: pd.DataFrame) -> dict[str, float]:
    return {column: round(float(frame[column].sum()), 2) for column in TOTALS}


def _sign(manifest: dict, key: bytes) -> str:
    body = json.dumps({k: v for k, v in manifest.items() if k != "signature"}, sort_keys=True)
    return hmac.new(key, body.encode(), hashlib.sha256).hexdigest()


def export_partner(run_dir: Path, out_dir: Path, secrets: Secrets | None = None) -> dict:
    secrets = secrets or Secrets.from_env()
    shipments = pd.read_parquet(run_dir / "shipments.parquet")
    extract = masked_extract(shipments, secrets.salt)
    buffer = io.BytesIO()
    extract.to_parquet(buffer, index=False)
    plaintext = buffer.getvalue()
    try:
        token = Fernet(secrets.key).encrypt(plaintext)
    except ValueError as err:  # malformed key
        raise ExchangeError(f"{KEY_ENV} is not a valid Fernet key") from err
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / EXTRACT).write_bytes(token)
    manifest = {
        "source_run_id": str(shipments.run_id.iloc[0]),
        "file": EXTRACT,
        "rows": len(extract),
        "columns": list(extract.columns),
        "totals": _totals(extract),
        "plaintext_sha256": _sha256(plaintext),
        "ciphertext_sha256": _sha256(token),
        "masking": {"salted_sha256": list(HASHED_IDS), "dropped": list(DROPPED)},
        "encryption": "Fernet (AES-128-CBC, HMAC-SHA256)",
    }
    manifest["signature"] = _sign(manifest, secrets.key)
    (out_dir / MANIFEST).write_text(json.dumps(manifest, indent=2) + "\n")
    return manifest


def import_partner(
    exchange_dir: Path, secrets: Secrets | None = None, source_run_dir: Path | None = None
) -> tuple[pd.DataFrame, dict]:
    """Verify, decrypt and reconcile. Returns the extract and a reconciliation report."""
    secrets = secrets or Secrets.from_env()
    manifest = json.loads((exchange_dir / MANIFEST).read_text())
    checks = []

    def check(name: str, ok: bool, detail: str) -> None:
        checks.append({"check": name, "passed": bool(ok), "detail": detail})
        if not ok:
            raise ExchangeError(f"{name} failed: {detail}")

    check(
        "manifest_signature",
        hmac.compare_digest(manifest.get("signature", ""), _sign(manifest, secrets.key)),
        "HMAC-SHA256 over the manifest, keyed with the exchange key",
    )
    token = (exchange_dir / manifest["file"]).read_bytes()
    digest = _sha256(token)
    check(
        "ciphertext_sha256",
        digest == manifest["ciphertext_sha256"],
        f"{digest[:16]} vs {manifest['ciphertext_sha256'][:16]} in manifest",
    )
    try:
        plaintext = Fernet(secrets.key).decrypt(token)
    except (InvalidToken, ValueError):
        check("decrypt", False, "Fernet token rejected: wrong key or tampered file")
    checks.append({"check": "decrypt", "passed": True, "detail": "Fernet token authenticated"})
    digest = _sha256(plaintext)
    check(
        "plaintext_sha256",
        digest == manifest["plaintext_sha256"],
        f"{digest[:16]} vs {manifest['plaintext_sha256'][:16]} in manifest",
    )
    extract = pd.read_parquet(io.BytesIO(plaintext))
    check(
        "row_count",
        len(extract) == manifest["rows"],
        f"{len(extract)} rows vs {manifest['rows']} in manifest",
    )
    totals = _totals(extract)
    check("totals", totals == manifest["totals"], f"{totals} vs {manifest['totals']} in manifest")
    if source_run_dir is not None:
        source = pd.read_parquet(source_run_dir / "shipments.parquet")
        check(
            "source_row_count",
            len(source) == len(extract),
            f"{len(extract)} rows vs {len(source)} in source run",
        )
        check(
            "source_totals",
            _totals(source) == totals,
            f"{totals} vs {_totals(source)} in source run",
        )
        expected = set(source.shipment_id.map(lambda v: mask_id(v, secrets.salt)))
        check(
            "source_ids",
            expected == set(extract.shipment_id),
            f"{len(expected ^ set(extract.shipment_id))} masked shipment IDs differ from source",
        )
    report = {
        "source_run_id": manifest["source_run_id"],
        "rows": len(extract),
        "totals": totals,
        "reconciled_against_source": source_run_dir is not None,
        "checks": checks,
    }
    return extract, report
