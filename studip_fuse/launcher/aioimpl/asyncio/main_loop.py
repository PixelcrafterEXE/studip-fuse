import asyncio
import concurrent.futures
import inspect
import logging
import warnings
from asyncio import AbstractEventLoop
from concurrent.futures import CancelledError
from contextlib import ExitStack, contextmanager

import aiohttp
from yarl import URL
from contextlib import AsyncExitStack

from studip_fuse.launcher.cmd_util import get_environment
from studip_fuse.studipfs.api.aiointerface import HTTPClient
from studip_fuse.studipfs.api.jsonapi_session import JsonApiStudIPSession, is_jsonapi_url, jsonapi_url_for
from studip_fuse.studipfs.api.session import StudIPSession
from studip_fuse.studipfs.fuse_ops import LoopSetupResult

log = logging.getLogger(__name__)


def setup_asyncio_loop(args, session_context_manager=None):
    if not session_context_manager:
        session_context_manager = session_context

    def start(future: concurrent.futures.Future):
        with ExitStack() as stack:
            future = stack.enter_context(future_context(future))
            check_cancelled(future)
            loop = stack.enter_context(loop_context(args))  # type: AbstractEventLoop
            check_cancelled(future)
            root_rp = stack.enter_context(session_context_manager(args, loop, future))
            check_cancelled(future)

            log.info("Loop and session ready, sending result back to main thread")

            def async_result(corofn, *args, **kwargs):
                assert not inspect.iscoroutine(corofn)
                assert inspect.iscoroutinefunction(corofn)
                if not loop.is_running():
                    warnings.warn("Submitting coroutinefunction %s to paused main asyncio loop %s, this shouldn't happen",
                                  corofn, loop)
                return asyncio.run_coroutine_threadsafe(corofn(*args, **kwargs), loop).result()

            future.set_result(LoopSetupResult(
                loop_stop_fn=lambda: loop.call_soon_threadsafe(loop.stop),
                loop_run_fn=async_result,
                root_rp=root_rp))

            log.info("Running asyncio event loop...")
            loop.run_forever()

    return start


def check_cancelled(future):
    if future.cancelled():
        raise CancelledError()


@contextmanager
def future_context(future):
    try:
        yield future
    except Exception as e:
        if not future.done():
            future.set_exception(e)
        else:
            raise
    finally:
        if not future.done():
            msg = "Event loop thread did not report result back to main thread."
            log.warning(msg)
            future.set_exception(RuntimeError(msg))


@contextmanager
def loop_context(args):
    log.info("Initializing asyncio event loop...")
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    if args.debug_aio:
        loop.set_debug(True)
    try:
        yield loop
    finally:
        async def drain_loop_async(loop):
            log.debug("Draining loop")
            # loop.stop will already have been called, otherwise run_forever wouldn't have terminated
            await asyncio.sleep(1)
            await loop.shutdown_asyncgens()
            log.debug("Loop drained")

        loop.run_until_complete(drain_loop_async(loop))
        loop.close()
        log.info("Event loop closed")


async def detect_api(args, http_client) -> str:
    if args.api != "auto":
        return args.api
    if is_jsonapi_url(args.studip_url):
        return "jsonapi"
    # the legacy REST API answers 401 for unauthenticated requests; Stud.IP 6+ no longer has it (404)
    # and Stud.IP 5 instances may have it disabled (e.g. 503)
    async with http_client.http_session.get(URL(args.studip_url).join(URL("discovery")), auth=None) as resp:
        if resp.status not in (200, 401, 403):
            log.info("%s doesn't provide the legacy REST API (HTTP %s), using the JSON:API instead",
                     args.studip_url, resp.status)
            return "jsonapi"
    return "legacy"


async def create_session(args, http_client) -> StudIPSession:
    api = await detect_api(args, http_client)
    if api == "legacy":
        if args.login_method == "token":
            raise ValueError("Login method 'token' requires the Stud.IP JSON:API, use --api jsonapi")
        return StudIPSession(studip_base=args.studip_url, http=http_client)

    if args.login_method == "oauth":
        raise ValueError("The Stud.IP JSON:API doesn't support OAuth1, use --login-method token, basic or shib")
    url = args.studip_url if is_jsonapi_url(args.studip_url) else jsonapi_url_for(args.studip_url)
    session = JsonApiStudIPSession(studip_base=url, http=http_client)
    session.unlock_locked_files = args.unlock_locked_files
    session.writable = getattr(args, "writable", False)
    return session


@contextmanager
def session_context(args, loop, future: concurrent.futures.Future, *, ioimpl=None, vpathimpl=None, rpathimpl=None):
    if not ioimpl:
        import studip_fuse.launcher.aioimpl.asyncio as ioimpl
    if not vpathimpl:
        from studip_fuse.studipfs.path.studip_path import StudIPPath as vpathimpl
    if not rpathimpl:
        from studip_fuse.launcher.aioimpl.asyncio.alru_realpath import CachingRealPath as rpathimpl

    stack = AsyncExitStack()

    async def enter():
        client_session = aiohttp.ClientSession(
            headers={"User-Agent": get_environment()},
            request_class=ioimpl.AuthenticatedClientRequest,
        )  # will be aentered/aexited by http_client
        http_client = await stack.enter_async_context(
            ioimpl.HTTPClient(http_session=client_session, storage_dir=args.cache_dir)
        )  # type: HTTPClient
        session = await create_session(args, http_client)
        check_cancelled(future)

        log.info("Logging in via %s...", args.login_method)
        if args.login_method == "shib":
            await http_client.shib_auth(start_url=args.shib_url, username=args.user, password=args.get_password())
        elif args.login_method == "oauth":
            await http_client.oauth1_auth(**args.get_oauth_args())
        elif args.login_method == "token":
            await http_client.token_auth(token=args.get_password())
        else:  # if args.login_method == "basic":
            await http_client.basic_auth(username=args.user, password=args.get_password())
        await session.check_login(username=args.user)
        await session.prefetch_globals()
        log.info("Logged in as %s on %s", args.user, await session.get_instance_name())

        root_vp = vpathimpl(parent=None, path_segments=[], known_data={}, next_path_segments=args.format.split("/"),
                            session=session, pipeline_type=ioimpl.Pipeline, extras=args.extras)
        root_rp = rpathimpl(parent=None, generating_vps={root_vp})
        return root_rp

    try:
        log.info("Opening StudIP session...")
        task = loop.create_task(enter())
        future.add_done_callback(lambda f: task.cancel() if f.cancelled() else None)
        check_cancelled(future)
        yield loop.run_until_complete(task)
    finally:
        async def cleanup():
            log.debug("Closing session")
            await stack.aclose()
            log.debug("Session closed")

        log.info("Initiating shut down sequence...")
        loop.run_until_complete(cleanup())
