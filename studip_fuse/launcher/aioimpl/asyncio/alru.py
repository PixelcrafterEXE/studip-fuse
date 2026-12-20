import asyncio
import functools
from collections import OrderedDict

__all__ = ["alru_cache", "peek_cache"]


class _AlruCache(object):
    """Minimal asyncio LRU cache for coroutine functions and methods.

    Concurrent calls with the same arguments share one task. Failed or cancelled
    calls are not cached. Replaces the async-lru 1.x behaviour this project was
    written against (``cache_exceptions=False``).
    """

    def __init__(self, fn, maxsize=128):
        functools.update_wrapper(self, fn)
        self._fn = fn
        self._maxsize = maxsize
        self._cache = OrderedDict()

    def __get__(self, instance, owner=None):
        if instance is None:
            return self
        return _BoundAlruCache(self, instance)

    def _key(self, args, kwargs):
        return functools._make_key(args, kwargs, False)

    def peek(self, *args, **kwargs):
        return self._cache.get(self._key(args, kwargs))

    def clear(self):
        """Drop all cached results, forcing the next call to recompute (e.g. after a write)."""
        self._cache.clear()

    def _discard_failed(self, key, task):
        if task.cancelled() or task.exception() is not None:
            if self._cache.get(key) is task:
                del self._cache[key]

    async def __call__(self, *args, **kwargs):
        key = self._key(args, kwargs)
        task = self._cache.get(key)
        if task is None:
            task = asyncio.ensure_future(self._fn(*args, **kwargs))
            task.add_done_callback(functools.partial(self._discard_failed, key))
            self._cache[key] = task
            if self._maxsize is not None and len(self._cache) > self._maxsize:
                self._cache.popitem(last=False)
        else:
            self._cache.move_to_end(key)
        return await asyncio.shield(task)


class _BoundAlruCache(object):
    def __init__(self, cache, instance):
        self._cache = cache
        self.__self__ = instance
        functools.update_wrapper(self, cache._fn)

    def peek(self, *args, **kwargs):
        return self._cache.peek(self.__self__, *args, **kwargs)

    async def __call__(self, *args, **kwargs):
        return await self._cache(self.__self__, *args, **kwargs)


def alru_cache(fn=None, maxsize=128):
    if fn is None:
        return functools.partial(alru_cache, maxsize=maxsize)
    return _AlruCache(fn, maxsize)


def peek_cache(cached_func, *args, **kwargs):
    """Return the task cached for the given arguments without starting a call, or None."""
    return cached_func.peek(*args, **kwargs)
