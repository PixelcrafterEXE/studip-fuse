"""Files and folders that studip-fuse generates itself instead of downloading them from Stud.IP,
e.g. announcements as Markdown or links to the tabs of a course.

They duck-type the parts of VirtualPath that RealPath and the FUSE operations use.
"""
import hashlib
import os
from stat import S_IFDIR, S_IFREG, S_IRGRP, S_IROTH, S_IRUSR, S_IXGRP, S_IXOTH, S_IXUSR
from typing import Awaitable, Callable, Iterable, Optional

import attr


__all__ = ["GeneratedFile", "GeneratedFolder", "GeneratedDownload", "unique_names", "link_html"]


def _owner():
    d = {}
    if hasattr(os, "getuid"):
        d["st_uid"] = os.getuid()
    if hasattr(os, "getgid"):
        d["st_gid"] = os.getgid()
    return d


@attr.s(frozen=True)
class GeneratedDownload(object):
    """A Download whose content is already complete in a local file."""
    local_path = attr.ib()  # type: str
    is_loading = False
    is_completed = True

    def exception(self):
        return None

    async def start_loading(self):
        pass

    async def await_readable(self, offset=0, length=-1):
        pass

    async def aclose(self, *args):
        pass


@attr.s(frozen=True, eq=False, str=False)
class GeneratedFile(object):
    partial_path = attr.ib()  # type: str
    content = attr.ib(repr=False)  # type: bytes
    mtime = attr.ib(default=None)  # type: Optional[int]
    cache_dir = attr.ib(default=None, repr=False)  # type: str
    url = attr.ib(default=None)  # type: Optional[str]

    is_folder = False
    is_root = False

    def __eq__(self, other):
        return isinstance(other, GeneratedFile) and other.partial_path == self.partial_path

    def __hash__(self):
        return hash(("GeneratedFile", self.partial_path))

    def __str__(self):
        return "[%s](generated file)" % self.partial_path

    async def access(self, mode):
        pass

    async def getattr(self):
        d = dict(st_mode=S_IFREG | S_IRUSR | S_IRGRP | S_IROTH, st_nlink=1, st_size=len(self.content), **_owner())
        if self.mtime:
            d["st_mtime"] = d["st_ctime"] = self.mtime
        return d

    async def getxattr(self):
        return {"url": self.url} if self.url else {}

    async def open_file(self, flags=None):
        name = hashlib.sha1(self.partial_path.encode()).hexdigest()
        local_path = os.path.join(self.cache_dir, "generated-%s" % name)
        try:
            with open(local_path, "rb") as f:
                up_to_date = f.read() == self.content
        except FileNotFoundError:
            up_to_date = False
        if not up_to_date:
            tmp = local_path + ".tmp"
            with open(tmp, "wb") as f:
                f.write(self.content)
            os.replace(tmp, local_path)
        if self.mtime:
            os.utime(local_path, (self.mtime, self.mtime))
        return GeneratedDownload(local_path)

    async def list_contents(self):
        raise NotADirectoryError(self.partial_path)


@attr.s(frozen=True, eq=False, str=False)
class GeneratedFolder(object):
    partial_path = attr.ib()  # type: str
    # called on listing, returns the GeneratedFiles in this folder given its path
    load_contents = attr.ib(repr=False)  # type: Callable[[str], Awaitable[Iterable[GeneratedFile]]]
    mtime = attr.ib(default=None)  # type: Optional[int]

    is_folder = True
    is_root = False

    def __eq__(self, other):
        return isinstance(other, GeneratedFolder) and other.partial_path == self.partial_path

    def __hash__(self):
        return hash(("GeneratedFolder", self.partial_path))

    def __str__(self):
        return "[%s](generated folder)" % self.partial_path

    async def access(self, mode):
        pass

    async def getattr(self):
        d = dict(st_mode=S_IFDIR | S_IRUSR | S_IRGRP | S_IROTH | S_IXUSR | S_IXGRP | S_IXOTH, st_nlink=1, **_owner())
        if self.mtime:
            d["st_mtime"] = d["st_ctime"] = self.mtime
        return d

    async def getxattr(self):
        return {}

    async def open_file(self, flags=None):
        raise IsADirectoryError(self.partial_path)

    async def list_contents(self):
        for item in await self.load_contents(self.partial_path):
            yield item


def link_html(title, url) -> bytes:
    """A small HTML page that opens the given URL, used as a shortcut file."""
    from html import escape
    url, title = escape(str(url)), escape(title)
    return ('<!DOCTYPE html>\n<html><head><meta charset="utf-8">\n'
            '<meta http-equiv="refresh" content="0; url=%s">\n<title>%s</title></head>\n'
            '<body><a href="%s">%s</a></body></html>\n' % (url, title, url, title)).encode()


def unique_names(names_and_items, suffix):
    """Yield (file name, item), appending " (2)", " (3)", ... to names that would otherwise collide."""
    seen = {}
    for name, item in names_and_items:
        count = seen.get(name.lower(), 0) + 1
        seen[name.lower()] = count
        yield (name if count == 1 else "%s (%d)" % (name, count)) + suffix, item

