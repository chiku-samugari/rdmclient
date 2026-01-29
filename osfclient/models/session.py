import os
from urllib.parse import urlparse

import httpx

from ..exceptions import UnauthorizedException


def _parse_timeout(timeout, default):
    timeout = timeout.strip()
    if not timeout:
        return default
    return float(timeout)


def _same_origin(url1: str, url2: str) -> bool:
    """Check if two URLs have the same origin (scheme + host + port)."""
    p1 = urlparse(url1)
    p2 = urlparse(url2)
    return (p1.scheme, p1.netloc) == (p2.scheme, p2.netloc)


# rdmclient needs to support uploading large (>GB) files, so
# the timeout period can be set using the OSF_CLIENT_TIMEOUT environment variable.
DEFAULT_TIMEOUT = httpx.Timeout(
    _parse_timeout(os.environ.get('OSF_CLIENT_TIMEOUT', ''), default=30.0),
    read=None
)


class _SafeRedirectStream:
    """Async context manager for streaming with safe external redirect handling.

    When following redirects to external domains (e.g., S3), API-specific headers
    are stripped to avoid breaking presigned URL signatures.
    """

    def __init__(self, session, method, url, args, kwargs):
        self._session = session
        self._method = method
        self._url = url
        self._args = args
        self._kwargs = kwargs
        self._stream_context = None
        self._external_client = None
        self._external_stream_context = None

    async def __aenter__(self):
        kwargs_no_redirect = self._kwargs.copy()
        kwargs_no_redirect.pop('follow_redirects', None)

        # Use parent's stream method
        self._stream_context = super(OSFSession, self._session).stream(
            self._method, self._url, *self._args,
            follow_redirects=False, **kwargs_no_redirect
        )
        response = await self._stream_context.__aenter__()

        # Check for external redirect
        if response.status_code in (301, 302, 303, 307, 308):
            location = response.headers.get('location')
            if location and not _same_origin(str(response.url), location):
                # Close the original stream first
                await self._stream_context.__aexit__(None, None, None)
                self._stream_context = None

                # Follow external redirect with minimal headers
                clean_headers = {
                    'User-Agent': self._session.headers.get('User-Agent', 'osfclient v0.0.1'),
                    'Accept-Charset': self._session.headers.get('Accept-Charset', 'utf-8'),
                }
                self._external_client = httpx.AsyncClient(timeout=self._session._timeout)
                await self._external_client.__aenter__()
                self._external_stream_context = self._external_client.stream(
                    'GET', location, headers=clean_headers
                )
                return await self._external_stream_context.__aenter__()

        return response

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        if self._external_stream_context:
            await self._external_stream_context.__aexit__(exc_type, exc_val, exc_tb)
        if self._external_client:
            await self._external_client.__aexit__(exc_type, exc_val, exc_tb)
        if self._stream_context:
            await self._stream_context.__aexit__(exc_type, exc_val, exc_tb)


class OSFSession(httpx.AsyncClient):
    def __init__(self, timeout=DEFAULT_TIMEOUT):
        """Handle HTTP session related work."""
        super(OSFSession, self).__init__(timeout=timeout)
        self.headers.update({
            # Only accept JSON responses
            'Accept': 'application/vnd.api+json',
            # Only accept UTF-8 encoded data
            'Accept-Charset': 'utf-8',
            # Always send JSON
            'Content-Type': "application/json",
            # Custom User-Agent string
            'User-Agent': 'osfclient v0.0.1',
            })
        self.base_url = 'https://api.osf.io/v2/'

    def set_endpoint(self, base_url):
        self.base_url = base_url

    def token_auth(self, token: str):
        self.headers['Authorization'] = 'Bearer ' + token

    def build_url(self, *args):
        base_url = str(self.base_url)
        base_url = base_url[:-1] if base_url.endswith('/') else base_url
        parts = [base_url]
        parts.extend(args)
        # canonical OSF URLs end with a slash
        return '/'.join(parts) + '/'

    async def put(self, url, *args, **kwargs):
        kwargs_ = self.modify_kwargs(kwargs)
        response = await super(OSFSession, self).put(url, *args, **kwargs_)
        if response.status_code == 401:
            raise UnauthorizedException()
        return response

    def stream(self, method, url, *args, **kwargs):
        """Stream with safe redirect handling for external domains.

        When WaterButler returns a redirect to S3 (or other external storage),
        we must not forward Content-Type and Accept headers because they would
        break S3's presigned URL signature validation.
        """
        return _SafeRedirectStream(self, method, url, args, kwargs)

    async def get(self, url, *args, **kwargs):
        kwargs_ = self.modify_kwargs(kwargs)
        response = await super(OSFSession, self).get(url, *args, **kwargs_)
        if response.status_code == 401:
            raise UnauthorizedException()
        return response

    def modify_kwargs(self, kwargs):
        if 'follow_redirects' in kwargs:
            return kwargs
        r = kwargs.copy()
        r.update(dict(follow_redirects=True))
        return r
