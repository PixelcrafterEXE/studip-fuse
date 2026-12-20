import errno
import logging
import os
import re
import warnings
from datetime import datetime
from enum import IntEnum
from stat import S_IFDIR, S_IFREG, S_IRGRP, S_IROTH, S_IRUSR, S_IWUSR, S_IXGRP, S_IXOTH, S_IXUSR
from typing import FrozenSet, Optional, Tuple, Type

import attr
from functools import cached_property
from refuse.high import FuseOSError

from studip_fuse.avfs.path_util import join_path, path_head, path_name
from studip_fuse.avfs.virtual_path import FormatTokenGeneratorVirtualPath, VirtualPath
from studip_fuse.studipfs.api.aiointerface import Download, Pipeline
from studip_fuse.studipfs.api.session import StudIPSession
from studip_fuse.studipfs.path.encoding import Charset, EscapeMode, escape_file_name

log = logging.getLogger(__name__)


class DataField(IntEnum):
    Semester = 1
    Course = 2
    Folder = 3
    File = 4


Semester = DataField.Semester
Course = DataField.Course
Folder = DataField.Folder
File = DataField.File


class Abbrev:
    # matches e.g. "WS 18/19", "SoSe 2024" and "WiSe 2024/25"
    SEMESTER_RE = re.compile(r'^(So?Se?|Wi?Se?) (?:20)?(\d{2})(.(?:20)?(\d{2}))?')
    WORD_SEPARATOR_RE = re.compile(r'[-. _/()]+')
    NUMBER_RE = re.compile(r'^([0-9]+)|([IVXLCDM]+)$')

    @classmethod
    def semester_lexical_short(cls, title):
        return re.sub("[a-z]", "", cls.SEMESTER_RE.sub(r'20\2\1', title))

    @classmethod
    def semester_lexical(cls, title):
        # "WiSe 2024/25" -> "2024-25 WiSe", "SoSe 2025" -> "2025 SoSe"; sorts chronologically, as " " < "-"
        def repl(m):
            return "20%s%s %s" % (m.group(2), "-" + m.group(4) if m.group(4) else "", m.group(1))

        return cls.SEMESTER_RE.sub(repl, title).strip()

    @classmethod
    def course_abbrev(cls, name):
        words = cls.WORD_SEPARATOR_RE.split(name)
        number = ""
        abbrev = ""
        if len(words) > 1 and cls.NUMBER_RE.match(words[-1]):
            number = words[-1]
            words = words[0:len(words) - 1]
        if len(words) < 3:
            abbrev = "".join(w[0: min(3, len(w))] for w in words)
        elif len(words) >= 3:
            abbrev = "".join(w[0] for w in words if len(w) > 0)
        return abbrev + number


@attr.s(frozen=True, str=False, repr=False, hash=False)
class StudIPPath(FormatTokenGeneratorVirtualPath):
    session = attr.ib()  # type: StudIPSession
    pipeline_type = attr.ib()  # type: Type[Pipeline]
    # generated entries in each course folder: "announcements", "wiki" and/or "links" (to the course's other tabs)
    extras = attr.ib(default=frozenset(), converter=frozenset)  # type: FrozenSet[str]

    def validate(self):
        inv_keys = set(self.known_data.keys()).difference(DataField)
        if inv_keys:
            raise ValueError("Invalid keys for known_data: %s" % inv_keys)

        if not self.is_folder:
            assert self._folder and self._folder.get("folder_type", None) and \
                   self._file and self._file.get("mime_type", None), \
                "Virtual path %s has no more possible path segments (and thus must be a file, " \
                "not a folder), but doesn't uniquely describe a single file. " \
                "Does your path format specification make sense?" % self

        super().validate()

    # FS-API  ##########################################################################################################

    async def list_contents(self):
        assert self.is_folder, "list_contents called on non-folder %s" % self

        has = max(self.known_data.keys(), default=0)
        wants = max(self.content_options, default=0)

        if wants <= has and not self.segment_needs_expand_loop:
            # we already know all we want to know
            yield self._mk_sub_path()
        else:
            needs = [field for field in DataField if has < field <= wants]
            pipeline = self.pipeline_type()
            if Semester in needs:
                pipeline.add_processor(self.__list_semesters)
            if Course in needs:
                pipeline.add_processor(self.__list_courses)
            if Folder in needs:
                pipeline.add_processor(self.__get_root_folder)
            if File in needs or self.segment_needs_expand_loop:
                pipeline.add_processor(self.__list_folder_contents)
                pipeline.add_processor(self.__inflate_file_ids)
            pipeline.put(self.known_data)
            async for data in pipeline.drain():
                if not isinstance(data, VirtualPath):
                    data = self._mk_sub_path(new_known_data=data)
                yield data

        if self.is_course_folder:
            for item in await self.course_extras():
                yield item

    @cached_property
    def is_course_folder(self) -> bool:
        """Whether this is the folder named after the course, which gets the generated extras."""
        return bool(self.extras) and self.is_folder and self._course is not None and self._folder is None \
               and bool(self.path_segments) and "{course}" in self.path_segments[-1]

    async def course_extras(self):
        import asyncio
        from studip_fuse.studipfs.path.generated import GeneratedFile, GeneratedFolder, unique_names

        session = self.session
        if not hasattr(session, "get_course_news"):
            return []  # only the JSON:API session provides these
        cache_dir = session.http.storage_dir
        course_path = self.partial_path

        async def fetch(enabled, coro_fn):
            if not enabled:
                return []
            try:
                return await coro_fn(self._course)
            except Exception as e:  # extras must never break listing the course
                # 403/404: the tool (e.g. the wiki) is not activated in this course
                level = logging.DEBUG if getattr(e, "status", None) in (403, 404) else logging.WARNING
                log.log(level, "Could not load %s of course %s: %s", coro_fn.__name__, self._course["title"], e)
                return []

        news, wiki, tabs = await asyncio.gather(
            fetch("announcements" in self.extras, session.get_course_news),
            fetch("wiki" in self.extras, session.get_course_wiki_pages),
            fetch("links" in self.extras, session.get_course_tabs))

        def folder(name, files):
            folder_path = join_path(course_path, name)
            items = [GeneratedFile(join_path(folder_path, file_name), content, mtime, cache_dir)
                     for file_name, (content, mtime) in files]

            async def load(_path, items=items):
                return items

            return GeneratedFolder(folder_path, load, max((i.mtime or 0 for i in items), default=None) or None)

        extras = []
        if news:
            extras.append(folder("announcements", unique_names((
                (self.escape("%s %s" % (datetime.fromtimestamp(n["date"]).strftime("%Y-%m-%d") if n["date"] else "",
                                        n["title"])), (self.announcement_markdown(n), n["chdate"] or n["date"]))
                for n in news), ".md")))
        if wiki:
            extras.append(folder("wiki", unique_names((
                (self.escape(p["name"]), (self.wiki_markdown(p), p["chdate"])) for p in wiki), ".md")))
        tab_mtime = int(self.mod_times[0].timestamp()) if self.mod_times[0] else None
        for file_name, (title, url) in unique_names(
                ((self.escape(title), (title, url)) for title, url in tabs if not self.is_tab_in_mount(url)), ".html"):
            extras.append(GeneratedFile(join_path(course_path, file_name), self.link_html(title, url),
                                        tab_mtime, cache_dir, url=str(url)))
        return extras

    def is_tab_in_mount(self, url) -> bool:
        """Whether the tab is the files or wiki tab, whose contents are already part of the mount."""
        path = url.path
        return "/course/files" in path or ("/wiki" in path and "wiki" in self.extras)

    def announcement_markdown(self, news) -> bytes:
        date = datetime.fromtimestamp(news["date"]).strftime("%d.%m.%Y %H:%M") if news["date"] else ""
        byline = ", ".join(filter(None, [news["author"], date]))
        parts = ["# %s" % news["title"], "*%s*" % byline if byline else "", news["content"]]
        return ("\n\n".join(filter(None, parts)) + "\n").encode()

    def wiki_markdown(self, page) -> bytes:
        changed = datetime.fromtimestamp(page["chdate"]).strftime("%d.%m.%Y %H:%M") if page["chdate"] else None
        footer = " ".join(filter(None, [
            "Version %s," % page["version"] if page["version"] else None,
            "last changed",
            "by %s" % page["author"] if page["author"] else None,
            "on %s" % changed if changed else None]))
        if footer == "last changed":
            footer = None
        parts = ["# %s" % page["name"], page["content"], "---\n*%s*" % footer if footer else ""]
        return ("\n\n".join(filter(None, parts)) + "\n").encode()

    def link_html(self, title, url) -> bytes:
        from studip_fuse.studipfs.path.generated import link_html
        return link_html("%s - %s" % (title, self._course["title"]), url)

    async def __list_semesters(self, item, out_queue):
        async for semester in self.session.get_semesters():
            out_queue.put_nowait({Semester: semester})

    async def __list_courses(self, item, out_queue):
        semester = item[Semester]
        async for course in self.session.get_courses(semester):
            out_queue.put_nowait({Semester: semester, Course: course})

    async def __get_root_folder(self, item, out_queue):
        semester = item[Semester]
        course = item[Course]
        folder, subfolders, files = await self.session.get_course_root_folder(course)
        out_queue.put_nowait({Semester: semester, Course: course, Folder: folder})

    async def __list_folder_contents(self, item, out_queue):
        folder, subfolders, files = await self.session.get_folder_details(item[Folder])
        for subfolderid in subfolders:
            out_queue.put_nowait({**item, Folder: subfolderid})
        for fileid in files:
            out_queue.put_nowait({**item, File: fileid})

    async def __inflate_file_ids(self, item, out_queue):
        # the legacy API lists folder contents as ids that need to be resolved, the JSON:API returns full resources
        if File in item:
            file = item[File]
            if isinstance(file, str):
                file = await self.session.get_file_details(file)
            out_queue.put_nowait({**item, File: file})
        elif Folder in item:
            subfolder = item[Folder]
            if isinstance(subfolder, str):
                subfolder, subsubfolders, subfiles = await self.session.get_folder_details(subfolder)
            if not subfolder.get("is_visible", False) or not subfolder.get("is_readable", False):
                warnings.warn("Ignoring non-readable folder with id %s: %s" % (item[Folder], subfolder))
            else:
                # we need to set increment_path_segments=False, so put full VirtualPath object instead of data dict into queue
                out_queue.put_nowait(self._mk_sub_path(
                    new_known_data={**item, Folder: subfolder},
                    increment_path_segments=False))

    def _can_unlock(self) -> bool:
        # a frontend-locked but readable file can still be fetched via a personal copy, if the user opted in
        return bool(self._file) and self._file.get("is_readable", True) \
            and not self._file.get("is_downloadable", True) \
            and getattr(self.session, "unlock_locked_files", False) \
            and hasattr(self.session, "retrieve_locked_file")

    def _can_write(self) -> bool:
        # writing is opt-in (--writable) and only where Stud.IP grants write access to the containing folder;
        # for a file, self._folder is its parent folder (so it can be overwritten/deleted/renamed)
        return getattr(self.session, "writable", False) \
            and bool(self._folder) and bool(self._folder.get("is_writable", False))

    @property
    def writable_folder_id(self):
        """The id of the Stud.IP folder this path *is*, if it is a writable folder with a concrete backing folder
        (a real subfolder). The course's top file area has no backing folder here: use resolve_writable_folder_id."""
        if self.is_folder and self._can_write():
            return self._folder["id"]
        return None

    @cached_property
    def _is_course_file_root(self) -> bool:
        """Whether this folder is a course's top file area (the literal 'files' level): it has a course but no backing
        folder, and its direct children are the course's root folder contents (its next segment is a folder/file token)."""
        if self._folder is not None or self._course is None or not self.is_folder or not self.next_path_segments:
            return False
        head = path_head(self.next_path_segments)
        return any(token in head for token in ("{path}", "{short-path}", "{file-"))

    async def resolve_writable_folder_id(self):
        """The id of the Stud.IP folder new entries should be created in, or None if it isn't writable. Resolves the
        course root folder for the top file area (which has no backing folder in the path tree)."""
        if not getattr(self.session, "writable", False) or not self.is_folder:
            return None
        if self._folder is not None:
            return self._folder["id"] if self._folder.get("is_writable", False) else None
        if self._is_course_file_root:
            root, _, _ = await self.session.get_course_root_folder(self._course)
            if root.get("is_writable", False):
                return root["id"]
        return None

    # write operations, gated on write permission; the RealPath layer calls these on the backing VirtualPath  #########

    async def make_child_folder(self, name):
        folder_id = await self.resolve_writable_folder_id()
        if not folder_id:
            raise FuseOSError(errno.EACCES)
        return await self.session.create_folder(folder_id, name)

    async def create_child_file(self, name, local_path):
        folder_id = await self.resolve_writable_folder_id()
        if not folder_id:
            raise FuseOSError(errno.EACCES)
        return await self.session.upload_file(folder_id, name, local_path)

    async def remove_file(self):
        if self.is_folder or not self._can_write():
            raise FuseOSError(errno.EACCES)
        return await self.session.delete_file_ref(self._file["id"])

    async def remove_folder(self):
        if not (self.is_folder and self._can_write()):
            raise FuseOSError(errno.EACCES)
        return await self.session.delete_folder(self._folder["id"])

    async def overwrite_file(self, local_path):
        if self.is_folder or not self._can_write():
            raise FuseOSError(errno.EACCES)
        return await self.session.overwrite_file(self._file, local_path)

    async def move_file_to(self, dest_folder_id, new_name):
        if self.is_folder or not self._can_write():  # need write on the source folder to delete the original
            raise FuseOSError(errno.EACCES)
        return await self.session.move_file(self._file, dest_folder_id, new_name)

    def _can_edit_folder(self) -> bool:
        # renaming/moving a folder needs edit permission on the folder itself (is_editable), not just is_writable
        return getattr(self.session, "writable", False) and self.is_folder and bool(self._folder) \
            and bool(self._folder.get("is_editable", False))

    async def move_folder_to(self, dest_parent_id, new_name):
        if not self._can_edit_folder():
            raise FuseOSError(errno.EACCES)
        if self._folder["id"] == dest_parent_id:
            raise FuseOSError(errno.EINVAL)  # can't move a folder into itself
        return await self.session.move_folder(self._folder["id"], dest_parent_id, new_name)

    async def access(self, mode):
        if self._file and not (self._file.get("is_downloadable", True) and self._file.get("is_readable", True)) \
                and not self._can_unlock():
            raise FuseOSError(errno.EACCES)
        await super(StudIPPath, self).access(mode)

    async def getattr(self):
        d = dict(st_ino=hash(self.partial_path), st_nlink=1,
                 st_mode=S_IFDIR if self.is_folder else S_IFREG)
        if self.is_folder or (self._file.get("is_downloadable", True) and self._file.get("is_readable", True)) \
                or self._can_unlock():
            d["st_mode"] |= S_IRUSR | S_IRGRP | S_IROTH
        if self.is_folder:
            d["st_mode"] |= S_IXUSR | S_IXGRP | S_IXOTH
        if self._can_write():
            d["st_mode"] |= S_IWUSR
        elif getattr(self.session, "writable", False) and self._is_course_file_root:
            try:  # the top file area has no backing folder; its writability is the course root folder's
                root, _, _ = await self.session.get_course_root_folder(self._course)
                if root.get("is_writable", False):
                    d["st_mode"] |= S_IWUSR
            except Exception as e:
                log.debug("Could not determine writability of %s: %s", self.partial_path, e)
        if hasattr(os, "getuid"):
            d["st_uid"] = os.getuid()
        if hasattr(os, "getgid"):
            d["st_gid"] = os.getgid()
        if self.mod_times[0]:
            d["st_ctime"] = self.mod_times[0].timestamp()
        if self.mod_times[1]:
            d["st_mtime"] = self.mod_times[1].timestamp()
        if not self.is_folder:
            d["st_size"] = int(self._file["size"])
        return d

    async def getxattr(self):
        import json
        from pyrsistent import thaw

        xattrs = {"known-tokens": json.dumps(self.known_tokens)}

        if self.is_folder:
            # list_contents is not cached, so we don't know here whether that information is available
            # see studip_fuse.launcher.aioimpl.asyncio.alru_realpath.CachingRealPath for an implementation
            pass
        else:
            try:
                download = await self.open_file()
                if download.is_loading:
                    xattrs["contents-status"] = "pending"
                    xattrs["contents-exception"] = "InvalidStateError: operation is not complete yet"
                elif download.is_completed:
                    xattrs["contents-status"] = "available"
                    xattrs["contents-exception"] = ""
                elif download.exception():
                    xattrs["contents-status"] = "failed"
                    xattrs["contents-exception"] = download.exception()
                else:
                    xattrs["contents-status"] = "unknown"
                    xattrs["contents-exception"] = "InvalidStateError: operation was not started yet"
            except FuseOSError as e:
                xattrs["contents-status"] = "unavailable"
                xattrs["contents-exception"] = e
        if isinstance(xattrs.get("contents-exception", None), BaseException):
            exc = xattrs["contents-exception"]
            xattrs["contents-exception"] = "%s: %s" % (type(exc).__name__, exc)

        url = "/studip/dispatch.php/"
        if self._file:
            url += "file/details/%s?cid=%s" % (self._file["id"], self._course["course_id"])
        elif self._folder:
            url += "course/files/index/%s?cid=%s" % (self._folder["id"], self._course["course_id"])
        elif self._course:
            url += "course/files?cid=%s" % (self._course["course_id"])
        elif self._semester:
            url += "my_courses/set_semester?sem_select=%s" % (self._semester["id"])
        else:
            url += "my_courses"
        xattrs["url"] = self.session.studip_url(url)

        xattrs["json"] = json.dumps({
            "semester": thaw(self._semester),
            "course": thaw(self._course),
            "folder": thaw(self._folder),
            "file": {k: v for k, v in (thaw(self._file) or {}).items() if k != "link_content"} if self._file else None
        })
        return xattrs

    async def open_file(self, flags=None) -> Download:
        await self.access(flags)
        assert not self.is_folder, "open_file called on folder %s" % self
        if self._file.get("link_content"):
            from studip_fuse.studipfs.path.generated import GeneratedFile
            return await GeneratedFile(self.partial_path, self._file["link_content"], int(self._file["chdate"]),
                                       self.session.http.storage_dir).open_file()
        if self._can_unlock():
            return await self.session.retrieve_locked_file(self._file)
        return await self.session.retrieve_file(self._file)

    # public properties  ###############################################################################################

    @classmethod
    def get_format_token_generators(cls):
        from studip_fuse.avfs.virtual_path import FormatToken, FormatTokenGenerator as FTG

        class SimpleFTG(FTG):
            def __init__(self, key: FormatToken, req_key, val_key, doc=None):
                super().__init__(key, [req_key], self.generator, doc)
                self.req_key = req_key
                self.val_key = val_key

            def generator(self, vp: "StudIPPath"):
                return vp.escape(vp.known_data[self.req_key][self.val_key])

        return [
            FTG("path", [],
                lambda self: self.escape_path(self.known_folder_path[0]),
                """path to the file, relative to the root folder of the course"""),
            FTG("short-path", [],
                lambda self: self.escape_path(self.known_folder_path[1]),
                """path to the file, relative to the root folder of the course, stripped from common parts"""),

            FTG("semester-lexical", [Semester],
                lambda self: self.escape(Abbrev.semester_lexical(self._semester["title"])),
                """full semester name, allowing alphabetic sorting"""),
            FTG("semester-lexical-short", [Semester],
                lambda self: self.escape(Abbrev.semester_lexical_short(self._semester["title"])),
                """shortened semester name, allowing alphabetic sorting"""),

            FTG("course-number", [Course],
                lambda self: self.escape(re.sub("[^0-9]", "", str(self._course["number"]))),
                """number assigned to the course in the course catalogue"""),
            FTG("course-abbrev", [Course],
                lambda self: self.escape(Abbrev.course_abbrev(self._course["title"])),
                """abbreviation of the course name, generated from its initials"""),
            FTG("course-type-short", [Course],
                lambda self: self.escape(re.sub("[0-9]", "", str(self._course["number"]))),
                """abbreviated type of the course, usually the letter appended to the course number in the course catalogue"""),

            SimpleFTG("semester-id", Semester, "id",
                      """system-internal hexadecimal UUID of the semester"""),
            SimpleFTG("semester", Semester, "description",
                      """full semester name"""),
            SimpleFTG("semester-short", Semester, "title",
                      """shortened semester name"""),

            SimpleFTG("course-id", Course, "course_id",
                      """system-internal hexadecimal UUID of the course"""),
            SimpleFTG("course", Course, "title",
                      """official name of the course, usually excluding its type"""),
            SimpleFTG("course-subtitle", Course, "subtitle",
                      """optional subtitle assigned to the course"""),
            SimpleFTG("course-description", Course, "description",
                      """optional description given for the course"""),
            SimpleFTG("course-type", Course, "type",
                      """type of the course (lecture, exercise,...)"""),
            SimpleFTG("course-class", Course, "class",
                      """type of the course (teaching, community,...)"""),
            SimpleFTG("course-location", Course, "location",
                      """room where the course is held"""),
            SimpleFTG("course-group", Course, "group",
                      """user-assigned (color-)group of the course on the Stud.IP overview page"""),

            SimpleFTG("file-id", File, "id",
                      """system-internal hexadecimal UUID of the file"""),
            # SimpleFTG("file-author", File, "user_id", # unfortunately, we would need another API call to resolve the name
            #           """the UUID of the person that uploaded this file"""),
            SimpleFTG("file-name", File, "name",
                      """(base-)name of the file, including its extension"""),
            SimpleFTG("file-description", File, "description",
                      """optional description given for the file"""),
            SimpleFTG("file-size", File, "size",
                      """file size in bytes"""),
            SimpleFTG("file-mime-type", File, "mime_type",
                      """file's mime-type detected by Stud.IP"""),
            SimpleFTG("file-terms", File, "content_terms_of_use_id",
                      """terms on which the file might be used"""),
            SimpleFTG("file-storage", File, "storage",
                      """how the file is stored on the Stud.IP server"""),
            SimpleFTG("file-downloads", File, "downloads",
                      """number of times the file has been downloaded"""),
        ]

    @cached_property
    def segment_needs_expand_loop(self) -> bool:
        return self.path_segments and any(t in path_name(self.path_segments) for t in ["{path}", "{short-path}"])

    @cached_property
    def known_folder_path(self) -> Tuple[str, str]:
        path = short_path = []
        vp = self
        visited_folders = []
        while vp and vp._folder:
            if vp._folder not in visited_folders:
                if visited_folders:
                    # we are walking the hierarchy up, so the next upper folder should be the parent of the lower folder
                    assert vp._folder["id"] == visited_folders[-1]["parent_id"]
                visited_folders.append(vp._folder)
                path = [vp._folder["name"]] + path

                is_ghost_folder = vp._folder.get("folder_type", None) in ["RootFolder"]
                guess_ghost_folder = vp._folder["name"] in [
                    None, "", "Allgemeiner Dateiordner", "Hauptordner",
                    self._course["title"] if self._course else None]
                is_special_folder = vp._folder.get("folder_type", None) not in ["StandardFolder", "PermissionEnabledFolder"]
                if guess_ghost_folder and not is_ghost_folder and is_special_folder:
                    warnings.warn("Folder has name '%s' indicating a ghost folder, but type is %s: %s" % (
                        vp._folder["name"], vp._folder["folder_type"], vp._folder))
                if not (is_ghost_folder or guess_ghost_folder):
                    short_path = [vp._folder["name"]] + short_path

            assert vp is not vp.parent
            vp = vp.parent

        return path, short_path

    # utils  ###########################################################################################################

    def escape(self, val):
        # TODO make customizable?
        # strip, as dropping non-ASCII characters can leave whitespace at the ends (e.g. "‼️Upload here ‼️"),
        # which path formatting strips in some places but not in others
        escaped = escape_file_name(val, Charset.Ascii, EscapeMode.Similar).strip()
        if not escaped and val is not None and str(val).strip():
            return "_"  # e.g. a folder named only with an emoji; an empty name stays empty (top folder of a course)
        return escaped

    def escape_path(self, folders):
        return join_path(*map(self.escape, folders)) if folders else ""

    @cached_property
    def _file(self):
        return self.known_data.get(File, None)

    @cached_property
    def _folder(self):
        return self.known_data.get(Folder, None)

    @cached_property
    def _course(self):
        return self.known_data.get(Course, None)

    @cached_property
    def _semester(self):
        return self.known_data.get(Semester, None)

    @cached_property
    def mod_times(self) -> Tuple[Optional[datetime], Optional[datetime]]:
        vals = None
        if self._semester:
            # "begin", "end", "seminars_begin", "seminars_end"
            vals = (self._semester["begin"],) * 2
        if self._course:
            vals = (self._course["start_date"],) * 2
        if self._folder:
            vals = self._folder["mkdate"], self._folder["chdate"]
        if self._file:
            vals = self._file["mkdate"], self._file["chdate"]

        if vals:
            # noinspection PyTypeChecker
            return tuple(datetime.fromtimestamp(int(val)) for val in vals)
        else:
            return None, None

    def known_data_str(self, key: DataField, value):
        if key == DataField.Course:
            return "%s(%s %s %s)" % (key, value["number"], value["type"], value["title"])
        else:
            return "%s(%s)" % (key, getattr(value, "title", getattr(value, "name", getattr(value, "id", "?"))))
