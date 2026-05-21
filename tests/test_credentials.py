"""Test `AwsCrtCredentialsResolver`."""

from __future__ import annotations

from concurrent.futures import Future
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest
from smithy_aws_core.identity import AWSCredentialsIdentity, AWSIdentityProperties

from amazon_polly_streaming import AwsCrtCredentialsResolver


def _fake_provider_returning(credentials: object) -> MagicMock:
    """Build a fake awscrt provider whose `get_credentials()` resolves to `credentials`."""
    provider = MagicMock()

    def make_future() -> Future[object]:
        fut: Future[object] = Future()
        fut.set_result(credentials)
        return fut

    provider.get_credentials.side_effect = make_future
    return provider


@pytest.mark.asyncio
async def test_get_identity_maps_awscrt_credentials_to_smithy_identity() -> None:
    """Maps each awscrt credential field to the corresponding smithy identity field."""
    expiration = datetime(2099, 1, 1, tzinfo=UTC)
    creds = MagicMock(
        access_key_id="AKIATEST",
        secret_access_key="testsecretkey",  # noqa: S106
        session_token="testtoken",  # noqa: S106
        expiration=expiration,
    )
    resolver = AwsCrtCredentialsResolver(provider=_fake_provider_returning(creds))

    identity = await resolver.get_identity(properties=AWSIdentityProperties())

    assert isinstance(identity, AWSCredentialsIdentity)
    assert identity.access_key_id == "AKIATEST"
    assert identity.secret_access_key == "testsecretkey"  # noqa: S105
    assert identity.session_token == "testtoken"  # noqa: S105
    assert identity.expiration == expiration
    assert identity.account_id is None


@pytest.mark.asyncio
async def test_get_identity_passes_none_session_token_when_absent() -> None:
    """When awscrt returns no session_token, the smithy identity has session_token=None."""
    creds = MagicMock(
        access_key_id="AKIA",
        secret_access_key="secret",  # noqa: S106
        session_token=None,
        expiration=None,
    )
    resolver = AwsCrtCredentialsResolver(provider=_fake_provider_returning(creds))

    identity = await resolver.get_identity(properties=AWSIdentityProperties())

    assert identity.session_token is None


@pytest.mark.asyncio
async def test_get_identity_invokes_provider_on_each_call_without_caching() -> None:
    """Each call to `get_identity` delegates to the provider; awscrt manages expiry/refresh."""
    creds = MagicMock(
        access_key_id="AKIA",
        secret_access_key="secret",  # noqa: S106
        session_token=None,
        expiration=None,
    )
    provider = _fake_provider_returning(creds)
    resolver = AwsCrtCredentialsResolver(provider=provider)

    await resolver.get_identity(properties=AWSIdentityProperties())
    await resolver.get_identity(properties=AWSIdentityProperties())

    expected_calls = 2
    assert provider.get_credentials.call_count == expected_calls


def test_constructor_without_argument_builds_default_chain() -> None:
    """Constructing without `provider=` does not raise (uses awscrt default chain)."""
    AwsCrtCredentialsResolver()
