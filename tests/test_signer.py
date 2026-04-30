"""Test the SigV4 signer wrapper."""

import pytest
from botocore.credentials import Credentials

from polly_streaming._signer import get_credentials, sign


def test_sign_returns_signed_headers() -> None:
    """`sign` returns headers including SigV4 Authorization and X-Amz-Date."""
    creds = Credentials(
        access_key="AKIAIOSFODNN7EXAMPLE",
        secret_key="wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY",  # noqa: S106
    )

    signed = sign(
        method="POST",
        url="https://polly.eu-west-1.amazonaws.com/v1/speech",
        body=b"",
        headers={"Content-Type": "application/json"},
        service="polly",
        region="eu-west-1",
        credentials=creds,
    )

    assert "Authorization" in signed
    assert signed["Authorization"].startswith("AWS4-HMAC-SHA256 ")
    assert "X-Amz-Date" in signed
    assert signed["Content-Type"] == "application/json"


def test_get_credentials_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    """`get_credentials` resolves credentials from env vars via default chain."""
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY")
    monkeypatch.delenv("AWS_PROFILE", raising=False)

    creds = get_credentials()
    assert creds.access_key == "AKIAIOSFODNN7EXAMPLE"
    assert creds.secret_key == "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"  # noqa: S105


def test_get_credentials_raises_when_none(monkeypatch: pytest.MonkeyPatch) -> None:
    """`get_credentials` raises RuntimeError when no credentials are found."""
    monkeypatch.delenv("AWS_ACCESS_KEY_ID", raising=False)
    monkeypatch.delenv("AWS_SECRET_ACCESS_KEY", raising=False)
    monkeypatch.delenv("AWS_PROFILE", raising=False)
    monkeypatch.delenv("AWS_DEFAULT_PROFILE", raising=False)

    # Force the default chain to fail by also setting an explicit empty profile
    # if the user happens to have ~/.aws/credentials. This test may need adjustment.
    monkeypatch.setattr("botocore.session.Session.get_credentials", lambda self: None)  # noqa: ARG005

    with pytest.raises(RuntimeError, match="No AWS credentials"):
        get_credentials()
