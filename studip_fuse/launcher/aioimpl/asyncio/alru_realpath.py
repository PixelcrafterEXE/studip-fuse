from asyncio import CancelledError

from studip_fuse.launcher.aioimpl.asyncio.alru import alru_cache, peek_cache

from studip_fuse.avfs.real_path import RealPath

cache = alru_cache

__all__ = ["CachingRealPath"]


class CachingRealPath(RealPath.with_middleware(cache, cache), RealPath):
    async def getxattr(self):
        xattrs = await super(CachingRealPath, self).getxattr()
        if self.is_folder:
            fut = peek_cache(self.list_contents)
            if fut is not None:
                if fut.done():
                    try:
                        exc = fut.exception()
                    except CancelledError as e:
                        exc = e
                    if exc:
                        xattrs["contents-status"] = "failed"
                        xattrs["contents-exception"] = exc
                    else:
                        xattrs["contents-status"] = "available"
                        xattrs["contents-exception"] = ""
                else:
                    xattrs["contents-status"] = "pending"
                    xattrs["contents-exception"] = "InvalidStateError: operation is not complete yet"
            else:
                xattrs["contents-status"] = "unknown"
                xattrs["contents-exception"] = "InvalidStateError: operation was not started yet"
        if isinstance(xattrs.get("contents-exception", None), BaseException):
            exc = xattrs["contents-exception"]
            xattrs["contents-exception"] = "%s: %s" % (type(exc).__name__, exc)
        return xattrs
