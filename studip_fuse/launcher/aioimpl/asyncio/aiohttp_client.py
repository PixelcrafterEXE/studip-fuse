import asyncio
import enum
import logging
import os
import re
import time
import warnings
from asyncio import CancelledError, Future
from datetime import datetime
from stat import S_ISREG
from typing import Awaitable, Callable, Optional, Union

import aiofiles
import aiofiles.os
import aiohttp
import attr
from aiohttp import ClientRequest, hdrs, helpers
from contextlib import AsyncExitStack, asynccontextmanager
from oauthlib.oauth1 import Client as OAuth1Client
from pyrsistent import freeze
from yarl import URL

from studip_fuse.launcher.aioimpl.asyncio.alru import alru_cache
from studip_fuse.studipfs.api.aiobase import BaseHTTPClient
from studip_fuse.studipfs.api.aiointerface import Download

log = logging.getLogger(__name__)

async_stat = aiofiles.os.stat
async_utime = aiofiles.os.wrap(os.utime)


class AuthenticatedClientRequest(ClientRequest):
    def update_auth(self, auth, trust_env=False):
        if auth is None:
            auth = self.auth
        if auth is None:
            return

        if isinstance(auth, helpers.BasicAuth):
            self.headers[hdrs.AUTHORIZATION] = auth.encode()
        elif isinstance(auth, OAuth1Client):
            url, headers, _ = auth.sign(
                str(self.url), str(self.method), None, self.headers
            )
            self.url = URL(url)
            self.update_headers(headers)
        elif callable(auth):
            auth(self)
        else:
            raise TypeError('auth should be a BasicAuth() tuple, OAuth1Client or Callable')


@attr.s()
class AiohttpClient(BaseHTTPClient):
    http_session = attr.ib()  # type: Union[aiohttp.ClientSession, Callable[[], aiohttp.ClientSession]]
    exit_stack = attr.ib(init=False, default=attr.Factory(AsyncExitStack))  # type: AsyncExitStack
    relogin = attr.ib(init=False, default=None)  # type: Optional[Callable[[], Awaitable[None]]]
    auth_generation = attr.ib(init=False, default=0)  # type: int
    auth_lock = attr.ib(init=False, default=attr.Factory(asyncio.Lock))  # type: asyncio.Lock

    @property
    def loop(self):
        return self.http_session.loop

    async def __aenter__(self):
        if callable(self.http_session):
            self.http_session = self.http_session()
        self.http_session = await self.exit_stack.enter_async_context(self.http_session)
        self.get_json = alru_cache(self.get_json)
        return self

    async def __aexit__(self, exc_type, exc_val, exc_tb):
        await self.exit_stack.aclose()

    async def reauthenticate(self, generation) -> bool:
        """Log in again after a request with the given auth generation got a 401. Returns whether to retry."""
        if not self.relogin:
            return False
        async with self.auth_lock:
            if self.auth_generation == generation:  # nobody else logged in again in the meantime
                log.info("Stud.IP session expired, logging in again")
                await self.relogin()
                self.auth_generation += 1
        return True

    RETRY_DELAYS = (2, 5, 15)  # seconds to wait before retrying after a connection problem

    async def request_with_retries(self, method, url, **kwargs):
        """http_session.request(), retried a few times on connection problems (e.g. a short network outage)."""
        for delay in self.RETRY_DELAYS + (None,):
            try:
                return await self.http_session.request(method, url, **kwargs)
            except (aiohttp.ClientConnectionError, asyncio.TimeoutError) as e:
                if delay is None:
                    raise
                log.info("%s %s failed (%s), retrying in %ss", method, url, e, delay)
                await asyncio.sleep(delay)

    @asynccontextmanager
    async def request(self, method, url, **kwargs):
        """Like http_session.request(), but logs in again once if the session expired."""
        generation = self.auth_generation
        resp = await self.request_with_retries(method, url, **kwargs)
        if resp.status == 401 and await self.reauthenticate(generation):
            resp.release()
            resp = await self.request_with_retries(method, url, **kwargs)
        try:
            yield resp
        finally:
            resp.release()

    async def get_json(self, url):
        async with self.request("GET", url) as resp:
            resp.raise_for_status()
            return freeze(await resp.json(content_type=None))  # JSON:API uses application/vnd.api+json

    async def retrieve_missing(self, uid, url, overwrite_created, expected_size):
        download = AiohttpDownload(uid, url, self.uid_to_path(uid), expected_size, overwrite_created, self)
        self.exit_stack.push_async_exit(download.aclose)
        return download

    async def basic_auth(self, username, password):
        self.http_session._default_auth = aiohttp.BasicAuth(username, password)

    async def token_auth(self, token):
        self.http_session.headers[hdrs.AUTHORIZATION] = "Bearer %s" % token

    async def oauth1_auth(self, **kwargs):
        self.http_session._default_auth = OAuth1Client(**kwargs)

    async def shib_auth(self, start_url, username, password):
        async def login():
            await self.shib_login(URL(start_url), username, password)

        await login()
        self.relogin = login  # the Stud.IP session cookie expires, so keep the means to renew it

    async def shib_login(self, start_url: URL, username, password):
        """Log in via a Shibboleth IdP, using either SAML or OIDC (e.g. Stud.IP's sso=shib or sso=oidc)."""
        async with self.http_session.get(start_url) as resp:
            resp.raise_for_status()
            url, html = resp.url, await resp.text()

        sent_credentials = False
        for _ in range(10):
            forms = self.parse_forms(html)
            login_form = next(((a, f) for a, f in forms if "j_password" in f), None)
            saml_form = next(((a, f) for a, f in forms if "SAMLResponse" in f), None)
            if login_form:
                if sent_credentials:
                    raise PermissionError("Shibboleth login failed: %s" % (
                        self.parse_error_message(html) or "the login form was shown again"))
                action, data = login_form
                data.update(j_username=username, j_password=password, _eventId_proceed="")
                sent_credentials = True
            elif saml_form:
                action, data = saml_form
            elif url.host == start_url.host:
                return  # redirected back to Stud.IP, which set its session cookie
            else:
                raise PermissionError(
                    "Unexpected page during Shibboleth login at %s: %s. If the identity provider asks for a "
                    "confirmation (e.g. to release your data to Stud.IP), log in once in the browser at %s and accept it."
                    % (url.with_query(None), self.parse_error_message(html) or "no login form found", start_url))

            async with self.http_session.post(url.join(URL(action)), data=data) as resp:
                resp.raise_for_status()
                url, html = resp.url, await resp.text()

        raise PermissionError("Shibboleth login did not finish after 10 steps, last page was %s" % url.with_query(None))


class DownloadState(enum.Enum):
    EMPTY = 1

    VALIDATING = 2
    LOADING = 3

    DONE = 4
    FAILED = 5


@attr.s()
class AiohttpDownload(Download):
    http_client = attr.ib()  # type: AiohttpClient

    state = attr.ib(init=False, default=DownloadState.EMPTY)  # type: DownloadState
    future = attr.ib(init=False, default=None)  # type: Future

    @property
    def http_session(self):
        return self.http_client.http_session

    @property
    def loop(self):
        return self.http_client.loop

    @property
    def is_loading(self) -> bool:
        # The background task sets DONE just before it closes the file and response, so the state alone isn't
        # enough: also count a running task as loading (getxattr may ask at exactly that moment).
        if self.state == DownloadState.VALIDATING:
            return True
        return self.future is not None and not self.future.done()

    @property
    def is_completed(self) -> bool:
        return self.state == DownloadState.DONE and not self.is_loading and not self.exception()

    def exception(self):
        if self.future and self.future.done():
            try:
                return self.future.exception()
            except CancelledError as e:
                return e
        return None

    async def aclose(self, exc_type=None, exc_val=None, exc_tb=None):
        """Wait for a running background download, e.g. on shutdown. Failures are reported by await_readable."""
        if self.future and not self.future.done():
            try:
                await self.future
            except Exception as e:
                log.debug("Background download of %s failed", self.url, exc_info=e)

    @asynccontextmanager
    async def state_manager(self):
        assert not self.is_loading and not self.is_completed
        self.state = DownloadState.VALIDATING
        try:
            yield
        finally:
            if self.state != DownloadState.DONE:
                self.state = DownloadState.FAILED

    async def run_in_background(self, stack, aiofile, resp):
        async with stack:
            self.state = DownloadState.LOADING
            async for data in resp.content.iter_any():
                await aiofile.write(data)
            position = await aiofile.tell()
            assert position == self.total_length, "Download %s only got %s of %s bytes" % (self, position, self.total_length)
            timestamp = time.mktime(self.last_modified.timetuple())
            if os.utime in os.supports_fd:
                await async_utime(aiofile.fileno(), (timestamp, timestamp))
            else:
                await aiofile.close()
                await async_utime(self.local_path, (timestamp, timestamp))  # FIXME mtime is not stable on Windows
            self.state = DownloadState.DONE

    async def start_loading(self):
        if self.is_loading:
            return
        if self.is_completed:
            assert await self.is_cached_locally(), "Cache file %s is gone." % self.local_path
            return

        if self.exception():
            # a previous attempt failed (e.g. the network was down): try again
            log.info("Retrying failed download of %s (%s)", self.local_path, self.exception())
            self.future = None
            self.state = DownloadState.EMPTY
        async with AsyncExitStack() as stack:
            await stack.enter_async_context(self.state_manager())

            if await self.is_cached_locally():
                self.state = DownloadState.DONE
                return
            await self.validate_headers()

            aiofile = await stack.enter_async_context(aiofiles.open(self.local_path, "wb", buffering=0))
            await aiofile.truncate(self.total_length)
            await aiofile.seek(0, os.SEEK_SET)

            resp = await stack.enter_async_context(self.http_client.request("GET", self.url))
            resp.raise_for_status()

            # After stack.pop_all(), the former exit stack will be contained in the self.future/run_in_background() 'closure'
            # and reliably cleaned up by self.aclose() right after the background Task completed.
            self.future = asyncio.ensure_future(self.run_in_background(stack.pop_all(), aiofile, resp))

    async def await_readable(self, offset=0, length=-1):
        # TODO would be sufficient to only wait for requested range
        if self.future:
            await self.future  # raises if the download failed, so the read fails instead of returning partial data

    async def is_cached_locally(self):
        try:
            stat = await async_stat(self.local_path)
            assert S_ISREG(stat.st_mode), \
                "Was told to load Stud.IP file from irregular local file %s (%s)" % (self.local_path, stat)
            if self.total_length:
                assert self.total_length == stat.st_size, \
                    "Was told to load Stud.IP file with size %s from local file %s with size %s" % \
                    (self.total_length, self.local_path, stat.st_size)
            if self.last_modified:
                st_mtime = datetime.fromtimestamp(stat.st_mtime)
                assert self.last_modified == st_mtime, \
                    "Was told to load Stud.IP file with last change %s from local file %s with last change %s" % \
                    (self.last_modified, self.local_path, st_mtime)
            return True
        except FileNotFoundError:
            return False

    async def validate_headers(self):
        async with self.http_client.request("HEAD", self.url) as r:
            if r.status == 405:
                warnings.warn("Server doesn't allow HEAD requests for Download URLs.")
                return
            r.raise_for_status()
            accept_ranges = r.headers.get("Accept-Ranges", "")
            if accept_ranges != "bytes":
                log.debug("Server is not indicating Accept-Ranges for file download:\n%s\n%s",
                          r.request_info, r)
            total_length = r.content_length or r.headers.get("Content-Length", None)
            if not total_length and "Content-Range" in r.headers:
                content_range = r.headers["Content-Range"]
                log.debug("Stud.IP didn't send Content-Length but Content-Range '%s'", content_range)
                match = re.match("bytes ([0-9]*)-([0-9]*)/([0-9]*)", content_range)
                log.debug("Extracted Content-Length from Content-Range: %s => %s", match,
                          match.groups() if match else "()")
                total_length = match.group(3)
            if not total_length:
                # e.g. Stud.IP 5.5's JSON:API answers HEAD without Content-Length; the size from the file's
                # metadata is still checked once the download completed
                log.debug("Server sent no file length for %s, relying on the metadata (%s bytes)", self.url, self.total_length)
                return
            assert self.total_length == int(total_length), \
                "Was told to load Stud.IP file with size %s from HTTP download reporting size %s" % \
                (self.total_length, total_length)
