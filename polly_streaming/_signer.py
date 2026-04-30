"""SigV4 request signer wrapping botocore.auth.SigV4Auth.

Thin wrapper that returns signed headers ready to attach to an httpx request,
reusing botocore's standard SigV4 implementation rather than re-implementing
HMAC-SHA256 / canonical-request / string-to-sign manually.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from botocore.auth import SigV4Auth
from botocore.awsrequest import AWSRequest
from botocore.session import Session

if TYPE_CHECKING:
    from botocore.credentials import Credentials


def get_credentials() -> Credentials:
    """Resolve AWS credentials via botocore's default chain.

    Returns:
        AWS credentials object resolved from environment variables, the AWS
        credentials file, IAM role, etc.

    Raises:
        RuntimeError: if no credentials can be resolved.
    """
    session = Session()
    creds = session.get_credentials()
    # botocore-stubs annotates this as non-Optional, but at runtime it returns
    # None when no credentials are resolved, hence the explicit guard.
    if creds is None:  # pyright: ignore[reportUnnecessaryComparison]
        msg = "No AWS credentials found in the default chain"
        raise RuntimeError(msg)
    return creds


def sign(  # noqa: PLR0913
    *,
    method: str,
    url: str,
    body: bytes,
    headers: dict[str, str],
    service: str,
    region: str,
    credentials: Credentials | None = None,
) -> dict[str, str]:
    """Sign an HTTP request with SigV4 and return the resulting headers.

    Args:
        method: HTTP method, e.g. "POST".
        url: Full request URL.
        body: Request body bytes.
        headers: Initial headers; SigV4 headers are merged on top.
        service: AWS service name, e.g. "polly".
        region: AWS region, e.g. "eu-west-1".
        credentials: AWS credentials; if None, resolved via default chain.

    Returns:
        Dict of headers including the SigV4 ``Authorization`` and ``X-Amz-Date``.
    """
    creds = credentials if credentials is not None else get_credentials()

    request = AWSRequest(method=method, url=url, data=body, headers=headers)
    SigV4Auth(creds, service, region).add_auth(request)

    return dict(request.headers)
