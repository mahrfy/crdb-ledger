"""HTTP-layer tests. The database is faked, so these run without CockroachDB.

Run from the repo root:  python -m pytest tests/test_api_http.py
"""
import uuid
from datetime import datetime, timezone

import psycopg
import pytest
from fastapi.testclient import TestClient

from api import main
from repo import (AccountNotFound, CurrencyMismatch, IdempotencyConflict,
                  InsufficientFunds, TransferResult)

A, B = str(uuid.uuid4()), str(uuid.uuid4())
KEY = {"Idempotency-Key": str(uuid.uuid4())}
BODY = {"from_account": A, "to_account": B, "amount_minor": 5000}
client = TestClient(main.app)


def fake_transfer(replayed=False, raises=None):
    def _f(factory, src, dst, amount, key, **kw):
        if raises:
            raise raises
        return TransferResult(uuid.uuid4(), replayed)
    return _f


def test_new_transfer_returns_201(monkeypatch):
    monkeypatch.setattr(main, "transfer", fake_transfer())
    r = client.post("/transfers", json=BODY, headers=KEY)
    assert r.status_code == 201 and r.json()["replayed"] is False


def test_replayed_transfer_returns_200(monkeypatch):
    monkeypatch.setattr(main, "transfer", fake_transfer(replayed=True))
    r = client.post("/transfers", json=BODY, headers=KEY)
    assert r.status_code == 200 and r.json()["replayed"] is True


def test_missing_idempotency_key_is_422():
    assert client.post("/transfers", json=BODY).status_code == 422


@pytest.mark.parametrize("patch", [
    {"amount_minor": 0}, {"amount_minor": -5}, {"amount_minor": "5000"},
    {"amount_minor": 50.5}, {"from_account": "not-a-uuid"}, {"to_account": A},
])
def test_bad_body_is_422(patch):
    assert client.post("/transfers", json={**BODY, **patch}, headers=KEY).status_code == 422


def test_blank_key_rejected_by_core_is_422(monkeypatch):
    monkeypatch.setattr(main, "transfer", fake_transfer(raises=ValueError("blank key")))
    assert client.post("/transfers", json=BODY, headers={"Idempotency-Key": " "}).status_code == 422


@pytest.mark.parametrize("exc,code", [
    (AccountNotFound("x"), 404), (InsufficientFunds("x"), 409),
    (IdempotencyConflict("x"), 409), (CurrencyMismatch("x"), 422),
])
def test_domain_errors_are_mapped(monkeypatch, exc, code):
    monkeypatch.setattr(main, "transfer", fake_transfer(raises=exc))
    assert client.post("/transfers", json=BODY, headers=KEY).status_code == code


def test_db_down_is_503_with_retry_after(monkeypatch):
    monkeypatch.setattr(main, "transfer", fake_transfer(raises=psycopg.OperationalError("node down")))
    r = client.post("/transfers", json=BODY, headers=KEY)
    assert r.status_code == 503 and r.headers["Retry-After"] == "1"


def test_non_retryable_db_error_is_500(monkeypatch):
    monkeypatch.setattr(main, "transfer", fake_transfer(raises=psycopg.errors.CheckViolation("bad")))
    assert client.post("/transfers", json=BODY, headers=KEY).status_code == 500


def test_get_account(monkeypatch):
    acct = {"id": A, "account_name": "Fares", "currency_code": "EGP", "balance_minor": 100,
            "created_at": datetime.now(timezone.utc)}
    monkeypatch.setattr(main.store, "get_account", lambda i: acct)
    assert client.get(f"/accounts/{A}").json()["balance_minor"] == 100


def test_unknown_account_and_transfer_are_404(monkeypatch):
    monkeypatch.setattr(main.store, "get_account", lambda i: None)
    monkeypatch.setattr(main.store, "get_transfer", lambda i: None)
    assert client.get(f"/accounts/{A}").status_code == 404
    assert client.get(f"/transfers/{B}").status_code == 404
    assert client.get("/accounts/not-a-uuid").status_code == 422


def test_create_account_validation():
    assert client.post("/accounts", json={"account_name": ""}).status_code == 422
    assert client.post("/accounts", json={"account_name": "x", "currency_code": "egp"}).status_code == 422
    assert client.post("/accounts", json={"account_name": "x", "opening_balance_minor": -1}).status_code == 422
    assert client.post("/accounts", json={"account_name": "   "}).status_code == 422


def test_health_ok_and_503(monkeypatch):
    monkeypatch.setattr(main.store, "ping", lambda: None)
    assert client.get("/health").status_code == 200
    def down(): raise psycopg.OperationalError("down")
    monkeypatch.setattr(main.store, "ping", down)
    assert client.get("/health").status_code == 503
