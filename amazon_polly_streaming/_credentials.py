# pyright: reportUnknownMemberType=false, reportUnknownVariableType=false
# pyright: reportUnknownArgumentType=false
# Rationale: awscrt ships no type stubs; its `AwsCredentialsProvider` and
# `AwsCredentials` attributes are untyped. Suppression scoped to this module.
"""AWS credentials resolver delegating to awscrt's default credential provider chain.

Smithy's ``EnvironmentCredentialsResolver`` only reads ``AWS_ACCESS_KEY_ID`` and
``AWS_SECRET_ACCESS_KEY`` from environment variables. ``AwsCrtCredentialsResolver``
extends the resolution surface to the full AWS chain supported by ``awscrt``:
environment variables, ``AWS_PROFILE`` + ``~/.aws/credentials``, ECS container
metadata, IMDS (EC2 metadata). Bridges ``awscrt.auth.AwsCredentialsProvider`` to
the smithy ``IdentityResolver`` protocol so ``aws_sdk_signers.AsyncEventSigner``
can consume the resulting ``AWSCredentialsIdentity``.

This wrapper does not cache: each ``get_identity`` call delegates to ``awscrt``,
which manages its own credential refresh for expirable sources (IMDS, ECS, role
assumption).
"""

from __future__ import annotations

import asyncio

from awscrt.auth import AwsCredentialsProvider
from smithy_aws_core.identity import AWSCredentialsIdentity, AWSIdentityProperties
from smithy_core.aio.interfaces.identity import IdentityResolver


class AwsCrtCredentialsResolver(IdentityResolver[AWSCredentialsIdentity, AWSIdentityProperties]):
    """Resolve AWS credentials via the ``awscrt`` default provider chain.

    The default chain covers, in order: environment variables, ``AWS_PROFILE``
    + ``~/.aws/credentials``, ECS container metadata, and IMDS (EC2 metadata).
    This is broader than smithy's ``EnvironmentCredentialsResolver`` (env only)
    and matches the behaviour previously achieved with ``botocore.session``.
    """

    def __init__(self, provider: AwsCredentialsProvider | None = None) -> None:
        """Bind the resolver to an awscrt credentials provider.

        Args:
            provider: An awscrt credentials provider. Defaults to
                ``AwsCredentialsProvider.new_default_chain()`` (env, profile,
                ECS, IMDS).
        """
        self._provider = provider or AwsCredentialsProvider.new_default_chain()

    async def get_identity(
        self,
        *,
        properties: AWSIdentityProperties,  # noqa: ARG002
    ) -> AWSCredentialsIdentity:
        """Resolve credentials from awscrt and adapt them to ``AWSCredentialsIdentity``.

        Args:
            properties: Smithy identity properties. Unused by this resolver
                because awscrt's chain does not accept additional parameters.

        Returns:
            An ``AWSCredentialsIdentity`` with fields mirroring the awscrt
            credentials. ``account_id`` is always ``None`` because ``awscrt``
            does not expose it.
        """
        creds = await asyncio.wrap_future(self._provider.get_credentials())
        return AWSCredentialsIdentity(
            access_key_id=creds.access_key_id,
            secret_access_key=creds.secret_access_key,
            session_token=creds.session_token,
            expiration=creds.expiration,
            account_id=None,
        )
