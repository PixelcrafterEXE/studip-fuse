import concurrent.futures
import errno
import functools
import inspect
import logging.handlers
import os
import pprint
import threading
import uuid
from collections import defaultdict
from stat import S_IFREG
from threading import Lock, Thread
from typing import Callable, Dict, List, NamedTuple, Optional

import attr
from attr import Factory
from refuse.high import FuseOSError, fuse_get_context

from studip_fuse.avfs.path_util import path_name
from studip_fuse.avfs.real_path import RealPath
from studip_fuse.studipfs.api.aiointerface import Download

__all__ = ["LoopSetupResult", "FUSEView", "log_status", "status_queue"]
ENOATTR = getattr(errno, "ENOATTR", getattr(errno, "ENODATA"))

log = logging.getLogger(__name__)
log_ops = log.getChild("ops")
cached_signature = functools.lru_cache(typed=True)(inspect.signature)
status_queue = None


def log_status(status, args=None, suffix=tuple(), level=logging.INFO):
    data = (status, *fuse_get_context(), os.getpid(), args.user if args else "?", args.mount if args else "?") + suffix
    if status_queue:
        status_queue.put(data)
    logging.getLogger("studip_fuse.status").log(level, " ".join(["%s"] * len(data)), *data)


def join_thread(loop_thread):
    import sys
    import traceback

    counter = 0
    while loop_thread.is_alive() and counter < 4:
        loop_thread.join(5)
        counter += 1
        if loop_thread.is_alive():
            log.info("Waiting for loop thread to abort...")
            if log.isEnabledFor(logging.DEBUG):
                stack = sys._current_frames()[loop_thread.ident]
                stack = stack[0] if isinstance(stack, list) else stack
                log.debug("Thread stack trace:\n %s", "".join(traceback.format_stack(stack)))

    if loop_thread.is_alive():
        log.warning("Shutting down main thread and thus killing hung event loop daemon thread")


LoopSetupResult = NamedTuple("LoopSetupResult", [
    ("loop_stop_fn", Callable),
    ("loop_run_fn", Callable),
    ("root_rp", RealPath),
])


def syncify(asyncfun):
    @functools.wraps(asyncfun)
    def sync_wrapper(self, *args, **kwargs):
        return self.loop_run_fn(asyncfun, self, *args, **kwargs)

    return sync_wrapper


@attr.s
class WriteHandle(object):
    """A file being written: buffered in a local temp file, uploaded to Stud.IP on release()."""
    fileno = attr.ib()  # type: int
    local_path = attr.ib()  # type: str
    path = attr.ib()  # type: str # the FUSE path being written
    parent_rp = attr.ib()  # type: RealPath # the containing (writable) folder
    name = attr.ib()  # type: str # the file's base name
    existing_rp = attr.ib(default=None)  # type: Optional[RealPath] # set when overwriting an existing file
    dirty = attr.ib(default=False)  # type: bool


@attr.s(hash=False)
class FUSEView(object):
    log_args = attr.ib()
    loop_setup_fn = attr.ib()

    loop_future = attr.ib(init=False, default=None)
    setup_exception = attr.ib(init=False, default=None)  # set if mounting failed, e.g. because of a failed login
    loop_thread = attr.ib(init=False, default=None)

    loop_stop_fn = attr.ib(init=False, default=None)
    loop_run_fn = attr.ib(init=False, default=None)
    root_rp = attr.ib(init=False, default=None)  # type: RealPath

    open_files = attr.ib(init=False, default=Factory(dict))  # type: Dict[int, Download]
    read_locks = attr.ib(init=False, repr=False, default=Factory(lambda: ThreadSafeDefaultDict(Lock)))

    # write support (only reachable when the session was created with --writable)
    write_files = attr.ib(init=False, default=Factory(dict))  # type: Dict[int, WriteHandle]
    pending = attr.ib(init=False, default=Factory(dict))  # type: Dict[str, WriteHandle] # created, not yet uploaded
    write_lock = attr.ib(init=False, repr=False, default=Factory(Lock))
    _write_dir = attr.ib(init=False, default=None)  # type: Optional[str]

    @staticmethod
    def saferepr(val):
        val = pprint.saferepr(val)
        if len(val) > 2000:
            val = val[:1985] + "[...]" + val[-10:]
        return val

    def __call__(self, op, path, *args):
        if log_ops.isEnabledFor(logging.DEBUG):
            signature = cached_signature(getattr(self, op))
            bound_args = signature.bind(path, *args)
            bound_args.apply_defaults()
            log_ops.debug('-> %s %s %s', op, path, self.saferepr(bound_args.arguments))

        ret = '[Unhandled Exception]'
        try:
            if not hasattr(self, op):
                raise FuseOSError(errno.ENOSYS)
            ret = getattr(self, op)(path, *args)
            return ret
        except OSError as e:
            ret = str(e)
            raise
        finally:
            if log_ops.isEnabledFor(logging.DEBUG):
                log_ops.debug('<- %s %s', op, self.saferepr(ret))

    def init(self, path):
        log_status("INITIALIZING", args=self.log_args)
        log.debug("Mounting at %s (uid=%s, gid=%s, pid=%s, python pid=%s)", path, *fuse_get_context(), os.getpid())

        self.loop_future = concurrent.futures.Future()
        self.loop_thread = Thread(target=self.loop_setup_fn, args=(self.loop_future,), name="aio event loop", daemon=True)
        self.loop_thread.start()

        log.debug("Event loop thread started, waiting for initialization to complete")
        try:
            self.loop_stop_fn, self.loop_run_fn, self.root_rp = self.loop_future.result()
        except BaseException as e:
            self.setup_exception = e
            raise

        log_status("READY", args=self.log_args)
        log.info("Mounting complete")

    def destroy(self, path):
        log_status("STOPPING", args=self.log_args)
        log.info("Unmounting from %s (uid=%s, gid=%s, pid=%s, python pid=%s)", path, *fuse_get_context(),
                 os.getpid())

        if self.loop_future:
            self.loop_future.cancel()
        if self.loop_stop_fn:
            self.loop_stop_fn()
        if self.loop_thread:
            join_thread(self.loop_thread)

        log.info("Unmounting complete")

    @syncify
    async def _resolve(self, path: str) -> RealPath:
        return await self.root_rp.resolve(path)

    @syncify
    async def readdir(self, path, fh=None) -> List[str]:
        resolved_real_file = await self.root_rp.resolve(path)
        if not resolved_real_file:
            raise FuseOSError(errno.ENOENT)
        elif resolved_real_file.is_folder:
            names = [path_name(rp.path) for rp in await resolved_real_file.list_contents()]
            for name in self._pending_children(path):
                if name not in names:
                    names.append(name)
            return ['.', '..'] + names
        else:
            raise FuseOSError(errno.ENOTDIR)

    def _pending_children(self, path) -> List[str]:
        parent = os.path.normpath(path)
        with self.write_lock:
            paths = list(self.pending.keys())
        return [os.path.basename(p) for p in paths if os.path.dirname(p) == parent]

    def _pending_getattr(self, handle: "WriteHandle") -> dict:
        st = os.stat(handle.local_path)
        d = dict(st_ino=hash(handle.path), st_nlink=1, st_mode=S_IFREG | 0o644, st_size=st.st_size,
                 st_ctime=st.st_ctime, st_mtime=st.st_mtime, st_atime=st.st_atime)
        if hasattr(os, "getuid"):
            d["st_uid"] = os.getuid()
        if hasattr(os, "getgid"):
            d["st_gid"] = os.getgid()
        return d

    @syncify
    async def access(self, path, mode):
        if path in self.pending:
            return
        resolved_real_file = await self.root_rp.resolve(path)
        if resolved_real_file:
            await resolved_real_file.access(mode)

    @syncify
    async def getattr(self, path, fh=None):
        handle = self.pending.get(path)
        if handle is not None:
            return self._pending_getattr(handle)
        resolved_real_file = await self.root_rp.resolve(path)
        if not resolved_real_file:
            raise FuseOSError(errno.ENOENT)
        else:
            return await resolved_real_file.getattr()

    @syncify
    async def getxattr(self, path, name, position=0):
        resolved_real_file = await self.root_rp.resolve(path)
        if not resolved_real_file:
            raise FuseOSError(errno.ENOENT)
        else:
            xattr = await resolved_real_file.getxattr()
            if name.startswith("user."):
                name = name[len("user."):]
            if name.startswith("studip-fuse."):
                name = name[len("studip-fuse."):]
            if name in xattr:
                return str(xattr[name]).encode()
            else:
                raise FuseOSError(ENOATTR)

    @syncify
    async def listxattr(self, path):
        resolved_real_file = await self.root_rp.resolve(path)
        if not resolved_real_file:
            raise FuseOSError(errno.ENOENT)
        else:
            xattr = await resolved_real_file.getxattr()
            xattr = ["user.studip-fuse.%s" % k for k in xattr.keys()]
            return xattr

    def open(self, path, flags):
        write_intent = flags & (os.O_WRONLY | os.O_RDWR)
        resolved_real_file = self._resolve(path)  # type: RealPath
        if write_intent and path in self.pending:  # reopening a file we're still writing
            return self._reopen_write_handle(path, flags)
        if not resolved_real_file:
            raise FuseOSError(errno.ENOENT)
        elif resolved_real_file.is_folder:
            raise FuseOSError(errno.EISDIR)
        elif write_intent:
            if not resolved_real_file.writable():
                raise FuseOSError(errno.EACCES)
            parent_rp = self._resolve(os.path.dirname(path))
            # O_TRUNC starts empty; otherwise we preload the current content so partial writes keep the rest
            handle = self._new_write_handle(path, parent_rp, os.path.basename(path),
                                            existing_rp=resolved_real_file,
                                            preload=not (flags & os.O_TRUNC))
            return handle.fileno
        else:
            download = self.loop_run_fn(resolved_real_file.open_file, flags)  # type: Download
            self.loop_run_fn(download.start_loading)
            if os.name == 'nt' and not flags & getattr(os, "O_TEXT", 16384):
                flags |= os.O_BINARY
            fileno = os.open(download.local_path, flags)
            self.open_files[fileno] = download
            return fileno

    def create(self, path, mode, fi=None):
        parent_rp = self._resolve(os.path.dirname(path))  # type: RealPath
        if not parent_rp or not parent_rp.is_folder:
            raise FuseOSError(errno.ENOENT)
        if not self.loop_run_fn(parent_rp.resolve_writable_folder_id):
            raise FuseOSError(errno.EACCES)
        existing = self._resolve(path)
        if existing and existing.is_folder:
            raise FuseOSError(errno.EISDIR)
        handle = self._new_write_handle(path, parent_rp, os.path.basename(path), existing_rp=existing)
        return handle.fileno

    def _writes_dir(self) -> str:
        if not self._write_dir:
            storage_dir = next(iter(self.root_rp.generating_vps)).session.http.storage_dir
            self._write_dir = os.path.join(storage_dir, ".writes")
            os.makedirs(self._write_dir, exist_ok=True)
        return self._write_dir

    def _new_write_handle(self, path, parent_rp, name, existing_rp=None, preload=False) -> "WriteHandle":
        local_path = os.path.join(self._writes_dir(), uuid.uuid4().hex)
        fileno = os.open(local_path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o600)
        if preload and existing_rp is not None and not existing_rp.is_folder:
            try:
                download = self.loop_run_fn(existing_rp.open_file, os.O_RDONLY)
                size = self.loop_run_fn(existing_rp.getattr).get("st_size", 0)
                self.loop_run_fn(download.await_readable, 0, size)
                with open(download.local_path, "rb") as src:
                    while True:
                        chunk = src.read(1 << 16)
                        if not chunk:
                            break
                        os.write(fileno, chunk)
                os.lseek(fileno, 0, os.SEEK_SET)
            except OSError:
                raise
            except Exception as e:
                os.close(fileno)
                os.unlink(local_path)
                log.warning("Could not preload %s for writing: %s", path, e)
                raise FuseOSError(errno.EIO)
        handle = WriteHandle(fileno=fileno, local_path=local_path, path=path, parent_rp=parent_rp,
                             name=name, existing_rp=existing_rp)
        with self.write_lock:
            self.write_files[fileno] = handle
            self.pending[path] = handle
        return handle

    def _reopen_write_handle(self, path, flags) -> int:
        # a tool closed and reopened a file still staged for upload: hand out a second fd on the same temp file
        handle = self.pending[path]
        if flags & os.O_TRUNC:
            os.ftruncate(handle.fileno, 0)
            handle.dirty = True
        fileno = os.open(handle.local_path, os.O_RDWR)
        with self.write_lock:
            self.write_files[fileno] = handle
        return fileno

    def read(self, path, length, offset, fh):
        if fh not in self.write_files:
            download = self.open_files.get(fh, None)
            if download:
                self.loop_run_fn(download.await_readable, offset, length)

        with self.read_locks[fh]:
            os.lseek(fh, offset, os.SEEK_SET)
            return os.read(fh, length)

    def write(self, path, data, offset, fh):
        handle = self.write_files.get(fh)
        if handle is None:
            raise FuseOSError(errno.EBADF)
        with self.read_locks[fh]:
            os.lseek(fh, offset, os.SEEK_SET)
            written = os.write(fh, data)
        handle.dirty = True
        return written

    def truncate(self, path, length, fh=None):
        if fh is not None and fh in self.write_files:
            os.ftruncate(fh, length)
            self.write_files[fh].dirty = True
            return 0
        handle = self.pending.get(path)
        if handle is not None:
            os.ftruncate(handle.fileno, length)
            handle.dirty = True
            return 0
        # path-based truncate without an open write handle: stage, resize and upload immediately
        resolved = self._resolve(path)
        if resolved is None:
            raise FuseOSError(errno.ENOENT)
        if resolved.is_folder:
            raise FuseOSError(errno.EISDIR)
        if not resolved.writable():
            raise FuseOSError(errno.EACCES)
        parent_rp = self._resolve(os.path.dirname(path))
        handle = self._new_write_handle(path, parent_rp, os.path.basename(path),
                                        existing_rp=resolved, preload=length > 0)
        os.ftruncate(handle.fileno, length)
        handle.dirty = True
        self._release_write_handle(handle.fileno)
        return 0

    def flush(self, path, fh):
        if fh in self.write_files:
            try:
                os.fsync(fh)
            except OSError:
                pass
            return 0
        return os.fsync(fh)

    def fsync(self, path, fdatasync, fh):
        return self.flush(path, fh)

    def release(self, path, fh):
        if fh in self.write_files:
            return self._release_write_handle(fh)
        self.open_files.pop(fh, None)
        return os.close(fh)

    def _release_write_handle(self, fh) -> int:
        with self.write_lock:
            handle = self.write_files.pop(fh, None)
        if handle is None:
            return os.close(fh)
        still_open = any(h is handle for h in self.write_files.values())
        try:
            os.close(fh)
        except OSError:
            pass
        if still_open:  # another fd on the same staged file is still open; upload when the last one closes
            return 0
        try:
            if handle.dirty or handle.existing_rp is None:
                self._finalize_write(handle)
        finally:
            with self.write_lock:
                if self.pending.get(handle.path) is handle:
                    self.pending.pop(handle.path, None)
            try:
                os.unlink(handle.local_path)
            except OSError:
                pass
        return 0

    def _finalize_write(self, handle: "WriteHandle"):
        try:
            if handle.existing_rp is not None:
                self.loop_run_fn(handle.existing_rp.overwrite, handle.local_path)
            else:
                if not handle.parent_rp.writable_folder_id():
                    raise FuseOSError(errno.EACCES)
                self.loop_run_fn(handle.parent_rp.create_child, handle.name, handle.local_path)
        except FuseOSError:
            raise
        except Exception as e:
            log.error("Uploading %s to Stud.IP failed: %s", handle.path, e)
            raise FuseOSError(errno.EIO)
        self.root_rp.invalidate()

    def unlink(self, path):
        with self.write_lock:
            handle = self.pending.get(path)
        if handle is not None and handle.existing_rp is None:
            # removing a brand-new file that was never uploaded: just drop the staged copy
            with self.write_lock:
                self.pending.pop(path, None)
                stale = [fh for fh, h in self.write_files.items() if h is handle]
                for fh in stale:
                    self.write_files.pop(fh, None)
            for fh in stale:
                try:
                    os.close(fh)
                except OSError:
                    pass
            try:
                os.unlink(handle.local_path)
            except OSError:
                pass
            return 0
        resolved = self._resolve(path)
        if resolved is None:
            raise FuseOSError(errno.ENOENT)
        if resolved.is_folder:
            raise FuseOSError(errno.EISDIR)
        if not resolved.writable():
            raise FuseOSError(errno.EACCES)
        try:
            self.loop_run_fn(resolved.remove)
        except FuseOSError:
            raise
        except Exception as e:
            log.error("Deleting %s on Stud.IP failed: %s", path, e)
            raise FuseOSError(errno.EIO)
        self.root_rp.invalidate()
        return 0

    def mkdir(self, path, mode):
        parent_rp = self._resolve(os.path.dirname(path))
        if not parent_rp or not parent_rp.is_folder:
            raise FuseOSError(errno.ENOENT)
        if not self.loop_run_fn(parent_rp.resolve_writable_folder_id):
            raise FuseOSError(errno.EACCES)
        if self._resolve(path):
            raise FuseOSError(errno.EEXIST)
        try:
            self.loop_run_fn(parent_rp.mkdir_child, os.path.basename(path))
        except FuseOSError:
            raise
        except Exception as e:
            log.error("Creating folder %s on Stud.IP failed: %s", path, e)
            raise FuseOSError(errno.EIO)
        self.root_rp.invalidate()
        return 0

    def rmdir(self, path):
        resolved = self._resolve(path)
        if resolved is None:
            raise FuseOSError(errno.ENOENT)
        if not resolved.is_folder:
            raise FuseOSError(errno.ENOTDIR)
        if not resolved.writable_folder_id():
            raise FuseOSError(errno.EACCES)
        children = [rp for rp in self.loop_run_fn(resolved.list_contents) if rp.path != resolved.path]
        if children or self._pending_children(path):
            raise FuseOSError(errno.ENOTEMPTY)
        try:
            self.loop_run_fn(resolved.remove)
        except FuseOSError:
            raise
        except Exception as e:
            log.error("Removing folder %s on Stud.IP failed: %s", path, e)
            raise FuseOSError(errno.EIO)
        self.root_rp.invalidate()
        return 0

    def rename(self, old, new):
        source = self._resolve(old)
        if source is None:
            raise FuseOSError(errno.ENOENT)
        if source.is_folder:
            if not source.folder_editable():  # need edit permission on the folder itself
                raise FuseOSError(errno.EACCES)
        elif not source.writable():  # need write access on the source folder to delete the original
            raise FuseOSError(errno.EACCES)
        dest_parent = self._resolve(os.path.dirname(new))
        dest_folder_id = self.loop_run_fn(dest_parent.resolve_writable_folder_id) if dest_parent else None
        if not dest_folder_id:
            raise FuseOSError(errno.EACCES)
        dest = self._resolve(new)
        if dest is not None:
            if source.is_folder != dest.is_folder:
                raise FuseOSError(errno.EISDIR if dest.is_folder else errno.ENOTDIR)
            if dest.is_folder:  # replacing an existing dir is only allowed if it is empty
                children = [c for c in self.loop_run_fn(dest.list_contents) if c.path != dest.path]
                if children or self._pending_children(new):
                    raise FuseOSError(errno.ENOTEMPTY)
        try:
            if dest is not None:  # overwrite: remove the existing target first
                self.loop_run_fn(dest.remove)
            self.loop_run_fn(source.move_to, dest_folder_id, os.path.basename(new))
        except FuseOSError:
            raise
        except Exception as e:
            log.error("Renaming %s to %s on Stud.IP failed: %s", old, new, e)
            raise FuseOSError(errno.EIO)
        self.root_rp.invalidate()
        return 0

    def chmod(self, path, mode):
        return 0  # Stud.IP has no POSIX permissions; accept so tools like cp/editors don't fail

    def chown(self, path, uid, gid):
        return 0

    def utimens(self, path, times=None):
        return 0


class ThreadSafeDefaultDict(defaultdict):
    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.__lock = threading.Lock()

    def __missing__(self, key):
        with self.__lock:
            if key in self:
                return super().__getitem__(key)
            else:
                return super().__missing__(key)
