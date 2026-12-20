"""Stud.IP JSON:API (``jsonapi.php/v1``) backend.

Stud.IP 6 removed the legacy REST API (``api.php``) that :class:`StudIPSession` talks to.
This session reads the same information from the JSON:API and converts every resource into
the dict layout the legacy API returned, so the path, formatting and caching layers work unchanged.

Authentication works via HTTP Basic auth, a personal access token (``Authorization: Bearer``)
or a Stud.IP session cookie (as obtained by the Shibboleth login). OAuth1 is not supported by the JSON:API.
"""
import asyncio
import json
import logging
import os
import re
import time
from collections import defaultdict
from datetime import datetime
from typing import List, Mapping, Optional, Tuple

import aiohttp
import attr
from aiohttp import ClientResponseError
from more_itertools import first
from pyrsistent import freeze, pvector as FrozenList
from yarl import URL

from studip_fuse.studipfs.api.aiointerface import AsyncGenerator, FrozenDict
from studip_fuse.studipfs.api.session import StudIPSession

__all__ = ["JsonApiStudIPSession", "is_jsonapi_url", "jsonapi_url_for"]
log = logging.getLogger(__name__)

PAGE_LIMIT = 100
UNLOCK_FOLDER_NAME = ".studip-fuse"  # hidden folder in the user's personal files for temporary unlock copies


def is_jsonapi_url(url) -> bool:
    return "jsonapi.php" in URL(url).path


def jsonapi_url_for(legacy_url) -> URL:
    """Map .../api.php/ to .../jsonapi.php/v1/ of the same instance."""
    url = URL(legacy_url)
    prefix, sep, _ = url.path.partition("api.php")
    if not sep:
        raise ValueError("Can't derive the JSON:API URL from %s" % url)
    return url.with_path(prefix + "jsonapi.php/v1/").with_query(None)


HTML_MARKER = "<!--HTML-->"
HTML_TAG_RE = re.compile(r"<(p|div|br|ul|ol|li|h[1-6]|a|strong|em|b|i|table|span|img)\b", re.IGNORECASE)


def studip_text_to_markdown(text: str) -> str:
    """Stud.IP stores formatted text as HTML (WYSIWYG editor, often marked with <!--HTML-->) or in its older
    wiki-like markup. Convert HTML to Markdown; the markup is mostly readable as it is and kept."""
    text = text.strip()
    if text.startswith(HTML_MARKER) or HTML_TAG_RE.search(text):
        from markdownify import markdownify
        text = markdownify(text.replace(HTML_MARKER, ""), heading_style="ATX", bullets="-")
        text = re.sub(r"\n{3,}", "\n\n", text).strip()
    return text


def _timestamp(value) -> Optional[int]:
    if not value:
        return None
    return int(datetime.fromisoformat(value).timestamp())


def _snake(attributes: Mapping) -> dict:
    return {key.replace("-", "_"): value for key, value in attributes.items()}


def _rel_id(resource: Mapping, name: str) -> Optional[str]:
    data = resource.get("relationships", {}).get(name, {}).get("data")
    if isinstance(data, Mapping):
        return data.get("id")
    return None


@attr.s(hash=False, str=False, repr=False)
class JsonApiStudIPSession(StudIPSession):
    studip_sem_type_names = attr.ib(init=False, default=None)  # type: FrozenDict # sem-type id -> name
    studip_sem_class_names = attr.ib(init=False, default=None)  # type: FrozenDict # sem-class id -> name
    studip_semester_courses = attr.ib(init=False, default=None)  # type: FrozenDict # semester id -> list of courses
    unlock_locked_files = attr.ib(init=False, default=False)  # type: bool # download frontend-locked files via a copy
    writable = attr.ib(init=False, default=False)  # type: bool # allow uploads/deletes where Stud.IP grants write access
    _unlock_lock = attr.ib(init=False, default=attr.Factory(asyncio.Lock))  # type: asyncio.Lock
    _unlock_folder_id = attr.ib(init=False, default=None)  # type: Optional[str]
    _security_token = attr.ib(init=False, default=None)  # type: Optional[str]

    # JSON:API access  #################################################################################################

    async def get_studip_json(self, url):
        return await self.http.get_json(self.studip_url(url))

    async def get_resource(self, url) -> FrozenDict:
        return (await self.get_studip_json(url))["data"]

    async def iter_resources(self, url) -> AsyncGenerator[FrozenDict, None]:
        url = self.studip_url(url)
        if "page[limit]" not in url.query:
            url = url.update_query({"page[limit]": str(PAGE_LIMIT)})
        while url:
            doc = await self.get_studip_json(url)
            for resource in doc["data"]:
                yield resource
            next_url = doc.get("links", {}).get("next")
            url = self.studip_url(next_url) if next_url else None

    # conversion to the legacy data layout  ############################################################################

    def convert_semester(self, res) -> FrozenDict:
        a = res["attributes"]
        return freeze({
            "id": res["id"],
            "title": a["title"],
            "token": a.get("token"),
            "description": a.get("description") or a["title"],
            "begin": _timestamp(a["start"]),
            "end": _timestamp(a["end"]),
            "seminars_begin": _timestamp(a.get("start-of-lectures")),
            "seminars_end": _timestamp(a.get("end-of-lectures")),
        })

    def convert_course(self, res) -> FrozenDict:
        a = res["attributes"]
        course = {
            "id": res["id"],
            "course_id": res["id"],
            "number": a.get("course-number") or "",
            "title": a["title"],
            "subtitle": a.get("subtitle"),
            "description": a.get("description"),
            "location": a.get("location"),
            "type_id": _rel_id(res, "sem-type"),
            "class_id": _rel_id(res, "sem-class"),
            "group": None,  # the colour group of the course overview is not available via the JSON:API
        }
        course["type"] = self.studip_sem_type_names.get(course["type_id"], a.get("course-type") or "")
        course["class"] = self.studip_sem_class_names.get(course["class_id"], "")
        for which in ("start", "end"):
            sem = self.studip_semester.get(_rel_id(res, "%s-semester" % which))
            course["%s_semester" % which] = sem
            course["%s_date" % which] = sem[{"start": "begin", "end": "end"}[which]] if sem else None
        if course["start_date"] is None:
            course["start_date"] = _timestamp(a.get("mkdate"))
        return freeze(course)

    def convert_folder(self, res) -> FrozenDict:
        folder = _snake(res["attributes"])
        folder.update(
            id=res["id"],
            folder_id=res["id"],
            parent_id=_rel_id(res, "parent"),
            mkdate=_timestamp(folder.get("mkdate")),
            chdate=_timestamp(folder.get("chdate")),
        )
        if not folder["parent_id"]:
            # the legacy API returned the top folder of a course without a name, which the {path} token relies on
            folder["full_name"], folder["name"] = folder["name"], ""
        return freeze(folder)

    def convert_file(self, res) -> FrozenDict:
        file = _snake(res["attributes"])
        file.update(
            id=res["id"],
            file_id=_rel_id(res, "file"),
            folder_id=_rel_id(res, "parent"),
            size=file.pop("filesize", 0),
            mime_type=file.get("mime_type") or "application/octet-stream",
            content_terms_of_use_id=_rel_id(res, "terms-of-use"),
            mkdate=_timestamp(file.get("mkdate")),
            chdate=_timestamp(file.get("chdate")),
            download_url=res.get("meta", {}).get("download-url"),
            storage=file.get("storage"),
        )
        return freeze(file)

    # session API  #####################################################################################################

    async def check_login(self, username=None):
        try:
            user = await self.get_user()
        except ClientResponseError as e:
            if e.status == 401:
                raise RuntimeError("Login failed, please check your credentials and try again.") from e
            elif e.status == 403:
                raise RuntimeError("Access to the Stud.IP JSON:API at %s was denied." % self.studip_base) from e
            raise
        if username and user["username"] != username:
            raise RuntimeError("Requested to login as %s, but the credentials belong to %s."
                               % (username, user["username"]))
        return user

    async def prefetch_globals(self):
        self.studip_semester = freeze({
            res["id"]: self.convert_semester(res) async for res in self.iter_resources("semesters")})
        self.studip_sem_type_names = freeze({
            res["id"]: res["attributes"]["name"] async for res in self.iter_resources("sem-types")})
        self.studip_sem_class_names = freeze({
            res["id"]: res["attributes"]["name"] async for res in self.iter_resources("sem-classes")})
        self.studip_settings = freeze({})
        self.studip_course_type = self.studip_course_class = self.studip_file_tou = self.studip_folder_type = freeze({})

    async def get_instance_name(self):
        try:
            version = await self.get_version()
        except Exception as e:  # version is only informational, it's scraped from an HTML page
            log.debug("Could not determine Stud.IP version", exc_info=e)
            version = "(unknown version)"
        return "Stud.IP v%s running at %s (JSON:API)" % (version, self.studip_base)

    async def get_user(self) -> FrozenDict:
        res = await self.get_resource("users/me")
        a = res["attributes"]
        return freeze({
            "id": res["id"],
            "user_id": res["id"],
            "username": a["username"],
            "name": a.get("formatted-name"),
        })

    async def get_semester_courses(self):
        """Assign the user's courses to semesters the way Stud.IP's "My courses" page does (MyRealmModel):
        a course is listed in every semester from its start to its end semester, an open-ended course (no end
        semester) only in the current semester. Semesters without courses are left out."""
        if self.studip_semester_courses is None:
            semesters = sorted(self.studip_semester.values(), key=lambda s: s["begin"])
            index = {s["id"]: i for i, s in enumerate(semesters)}
            now = time.time()
            current = next((i for i, s in enumerate(semesters) if s["begin"] <= now <= s["end"]), None)
            if current is None:  # between two semesters: the next one, as Stud.IP takes the first non-past semester
                current = next((i for i, s in enumerate(semesters) if s["begin"] > now), len(semesters) - 1)

            assigned = defaultdict(list)
            user = await self.get_user()
            async for res in self.iter_resources("users/%s/courses" % user["id"]):
                course = self.convert_course(res)
                start, end = index.get(_rel_id(res, "start-semester")), index.get(_rel_id(res, "end-semester"))
                if start is None or end is None:
                    assigned[current].append(course)
                else:
                    for i in range(start, end + 1):
                        assigned[i].append(course)
            self.studip_semester_courses = freeze({
                semesters[i]["id"]: sorted(courses, key=lambda c: c["title"]) for i, courses in assigned.items()})
        return self.studip_semester_courses

    async def get_semesters_(self):
        semester_courses = await self.get_semester_courses()
        for semester in sorted(self.studip_semester.values(), key=lambda s: s["begin"]):
            if semester["id"] in semester_courses:
                yield semester

    def get_semesters(self) -> AsyncGenerator[FrozenDict, None]:
        return self.get_semesters_()

    async def get_courses_(self, semester):
        for course in (await self.get_semester_courses()).get(self.extract_id(semester), []):
            yield course

    async def get_course_root_folder(self, course) -> Tuple[FrozenDict, List, List]:
        # the folder list of a course starts with its top folder, followed by all visible subfolders
        url = URL("courses/%s/folders" % self.extract_id(course)).with_query({"page[limit]": "1"})
        doc = await self.get_studip_json(url)
        root = first((r for r in doc["data"] if not _rel_id(r, "parent")), None) or first(doc["data"], None)
        if root is None:
            raise RuntimeError("Course %s has no visible file area" % self.extract_id(course))
        return self.convert_folder(root), FrozenList(), FrozenList()

    async def get_folder_details(self, parent) -> Tuple[FrozenDict, List, List]:
        folder_id = self.extract_id(parent)
        if isinstance(parent, Mapping) and "folder_type" in parent:
            folder = freeze(parent)
        else:
            folder = self.convert_folder(await self.get_resource("folders/%s" % folder_id))
        # unlike the legacy API, the JSON:API returns full resources here, so no further requests are needed per entry
        subfolders = [self.convert_folder(r) async for r in self.iter_resources("folders/%s/folders" % folder_id)]
        files = [self.convert_file(r) async for r in self.iter_resources("folders/%s/file-refs" % folder_id)]
        files = await asyncio.gather(*(self.resolve_link_file(f) for f in files))
        folder = folder.set("subfolder_count", len(subfolders)).set("file_count", len(files))
        return folder, FrozenList(subfolders), FrozenList(files)

    async def get_file_details(self, parent) -> FrozenDict:
        return await self.resolve_link_file(self.convert_file(await self.get_resource("file-refs/%s" % self.extract_id(parent))))

    async def resolve_link_file(self, file) -> FrozenDict:
        """Files that are links to a URL (e.g. Mediasite recordings) can't be downloaded via the JSON:API
        (Stud.IP 5.5 fails with an internal error). Stud.IP's own download link redirects to their target, so
        detect them by that and turn them into an HTML shortcut "<name>.html" to the target."""
        if file.get("mime_type") != "text/html" or not file.get("download_url"):
            return file
        url = self.studip_root.join(URL(file["download_url"].lstrip("/")))
        try:
            async with self.http.http_session.head(url, allow_redirects=False) as resp:
                target = resp.headers.get("Location") if resp.status in (301, 302, 303, 307, 308) else None
        except Exception as e:
            log.debug("Could not check whether %s is a link", file["name"], exc_info=e)
            return file
        if not target:
            return file
        target = resp.url.join(URL(target))
        if target.host == self.studip_root.host and target.path.endswith(("/index.php", "/login")):
            return file  # redirected to the login page: no session cookie (e.g. basic auth), can't tell
        from studip_fuse.studipfs.path.generated import link_html
        content = link_html(file["name"], target)
        name = file["name"] if file["name"].lower().endswith((".html", ".htm")) else file["name"] + ".html"
        return file.update({"name": name, "size": len(content), "link_url": str(target), "link_content": content})

    # course extras: announcements, wiki pages and the tabs of a course  ###############################################

    @property
    def studip_root(self) -> URL:
        """The Stud.IP installation the API belongs to, e.g. https://host/studip/ for https://host/studip/jsonapi.php/v1/"""
        prefix = self.studip_base.path.partition("jsonapi.php")[0]
        return self.studip_base.with_path(prefix or "/").with_query(None)

    async def iter_documents(self, url) -> AsyncGenerator[FrozenDict, None]:
        """Like iter_resources, but yields (resource, included resources by (type, id)) to resolve includes."""
        url = self.studip_url(url)
        if "page[limit]" not in url.query:
            url = url.update_query({"page[limit]": str(PAGE_LIMIT)})
        while url:
            doc = await self.get_studip_json(url)
            included = {(r["type"], r["id"]): r for r in doc.get("included", [])}
            for resource in doc["data"]:
                yield resource, included
            next_url = doc.get("links", {}).get("next")
            url = self.studip_url(next_url) if next_url else None

    @staticmethod
    def _author_name(resource, included):
        data = resource.get("relationships", {}).get("author", {}).get("data")
        user = included.get(("users", data["id"])) if isinstance(data, Mapping) else None
        return user["attributes"].get("formatted-name") if user else None

    async def get_course_news(self, course) -> List[FrozenDict]:
        url = URL("courses/%s/news" % self.extract_id(course)).with_query({"include": "author"})
        news = []
        async for res, included in self.iter_documents(url):
            a = res["attributes"]
            news.append(freeze({
                "id": res["id"],
                "title": a.get("title") or "",
                "content": studip_text_to_markdown(a.get("content") or ""),
                "date": _timestamp(a.get("publication-start")) or _timestamp(a.get("mkdate")),
                "chdate": _timestamp(a.get("chdate")),
                "author": self._author_name(res, included),
            }))
        return sorted(news, key=lambda n: n["date"] or 0, reverse=True)

    async def get_course_wiki_pages(self, course) -> List[FrozenDict]:
        url = URL("courses/%s/wiki-pages" % self.extract_id(course)).with_query({"include": "author"})
        pages = []
        async for res, included in self.iter_documents(url):
            a = res["attributes"]
            pages.append(freeze({
                "id": res["id"],
                "name": a.get("keyword") or a.get("name") or res["id"],
                "content": studip_text_to_markdown(a.get("content") or ""),
                "chdate": _timestamp(a.get("chdate")),
                "version": a.get("version"),
                "author": self._author_name(res, included),
            }))
        return sorted(pages, key=lambda p: p["name"].lower())

    async def get_course_tabs(self, course) -> List[Tuple[str, URL]]:
        """The tabs of a course page as (title, URL), read from its HTML navigation.
        Needs a Stud.IP session cookie (shib login); returns nothing if the page can't be read."""
        from bs4 import BeautifulSoup
        page = self.studip_root.join(URL("dispatch.php/course/overview")).with_query({"cid": self.extract_id(course)})
        try:
            async with self.http.http_session.get(page) as resp:
                if resp.status != 200:
                    return []
                soup = BeautifulSoup(await resp.text(), "lxml")
                base = resp.url
        except Exception as e:
            log.debug("Could not read tabs of course %s", self.extract_id(course), exc_info=e)
            return []
        tabs = []
        for a in soup.select("ul#tabs li a[href]"):
            title = a.select_one(".tab-title")
            title = " ".join((title or a).get_text(" ").split())
            if title:
                tabs.append((title, base.join(URL(a["href"]))))
        return tabs

    async def retrieve_file(self, file):
        return await self.http.retrieve(
            uid=file["id"],
            url=self.studip_url("file-refs/%s/content" % file["id"]),
            overwrite_created=datetime.fromtimestamp(int(file["chdate"])),
            expected_size=int(file["size"])
        )

    # write support: uploads, deletes, folders and moves (JSON:API, verified on Stud.IP 5.5)  ##########################

    async def upload_file(self, folder_id, name, local_path, terms_of_use_id=None) -> str:
        """Upload a local file into the folder as a new file-ref, returning its id.
        Stud.IP accepts a multipart POST with a JSON:API ``data`` part and the binary ``file`` part."""
        data_doc = {"data": {"type": "file-refs", "attributes": {"name": name}}}
        if terms_of_use_id:
            data_doc["data"]["relationships"] = {
                "terms-of-use": {"data": {"type": "terms-of-use", "id": terms_of_use_id}}}
        form = aiohttp.FormData()
        form.add_field("data", json.dumps(data_doc), content_type="application/vnd.api+json")
        fh = open(local_path, "rb")  # aiohttp streams this during the request
        try:
            form.add_field("file", fh, filename=name, content_type="application/octet-stream")
            async with self.http.http_session.post(
                    self.studip_url("folders/%s/file-refs" % folder_id), data=form) as resp:
                resp.raise_for_status()
                location = resp.headers.get("Location")
        finally:
            fh.close()
        ref_id = URL(location).name if location else None
        if not ref_id:  # older instances may not send Location: find the just-uploaded ref by name
            newest, newest_mkdate = None, -1
            async for ref in self.iter_resources("folders/%s/file-refs" % folder_id):
                if ref["attributes"].get("name") == name:
                    mkdate = _timestamp(ref["attributes"].get("mkdate")) or 0
                    if mkdate >= newest_mkdate:
                        newest, newest_mkdate = ref["id"], mkdate
            ref_id = newest
        if not ref_id:
            raise RuntimeError("Upload of %r to folder %s did not return a file id" % (name, folder_id))
        return ref_id

    async def create_folder(self, parent_id, name) -> str:
        body = {"data": {"type": "folders",
                         "attributes": {"name": name, "folder-type": "StandardFolder"},
                         "relationships": {"parent": {"data": {"type": "folders", "id": parent_id}}}}}
        return (await self.post_json("folders/%s/folders" % parent_id, body))["data"]["id"]

    async def delete_folder(self, folder_id):
        async with self.http.http_session.delete(self.studip_url("folders/%s" % folder_id)) as resp:
            if resp.status not in (200, 202, 204, 404):
                resp.raise_for_status()

    async def move_folder(self, folder_id, dest_parent_id, new_name) -> str:
        """Rename and/or re-parent a folder in place (its id and contents are kept). Stud.IP honours a PATCH of the
        folder's name and parent relationship, so no recursive copy is needed."""
        body = {"data": {"type": "folders", "id": folder_id,
                         "attributes": {"name": new_name},
                         "relationships": {"parent": {"data": {"type": "folders", "id": dest_parent_id}}}}}
        async with self.http.http_session.patch(
                self.studip_url("folders/%s" % folder_id), json=body,
                headers={"Content-Type": "application/vnd.api+json"}) as resp:
            resp.raise_for_status()
            return (await resp.json(content_type=None))["data"]["id"]

    async def overwrite_file(self, file, local_path) -> str:
        """Replace a file's content by deleting the existing ref and uploading the new content under the same name
        (Stud.IP's PATCH route can't change content, and a same-name upload would be renamed to ``name[2]``)."""
        await self.delete_file_ref(file["id"])
        return await self.upload_file(file["folder_id"], file["name"], local_path,
                                      terms_of_use_id=file.get("content_terms_of_use_id"))

    async def move_file(self, file, dest_folder_id, new_name) -> str:
        """Rename/move a file by re-uploading its content under the new name/folder and deleting the original."""
        import aiofiles
        tmp = os.path.join(self.http.storage_dir, "move-%s.part" % file["id"])
        async with self.http.http_session.get(self.studip_url("file-refs/%s/content" % file["id"])) as resp:
            resp.raise_for_status()
            async with aiofiles.open(tmp, "wb") as f:
                async for chunk in resp.content.iter_chunked(1 << 16):
                    await f.write(chunk)
        try:
            new_ref = await self.upload_file(dest_folder_id, new_name, tmp,
                                             terms_of_use_id=file.get("content_terms_of_use_id"))
        finally:
            try:
                os.unlink(tmp)
            except OSError:
                pass
        await self.delete_file_ref(file["id"])
        return new_ref

    # downloading frontend-locked files via a personal copy  ###########################################################

    async def get_security_token(self) -> str:
        """Stud.IP's legacy web endpoints need a security_token (CSRF ticket), scraped from any dispatch page."""
        if self._security_token is None:
            from bs4 import BeautifulSoup
            async with self.http.http_session.get(self.studip_root.join(URL("dispatch.php/files"))) as resp:
                resp.raise_for_status()
                field = BeautifulSoup(await resp.text(), "lxml").find("input", {"name": "security_token"})
            if not field or not field.get("value"):
                raise RuntimeError("Could not obtain a Stud.IP security token")
            self._security_token = field["value"]
        return self._security_token

    async def ensure_unlock_folder(self) -> str:
        """Return the id of a '.studip-fuse' folder in the user's personal files, creating it if needed, and clean
        out any copies an interrupted earlier unlock left behind."""
        if self._unlock_folder_id is not None:
            return self._unlock_folder_id
        user = await self.get_user()
        folders = [f async for f in self.iter_resources("users/%s/folders" % user["id"])]
        root = first((f for f in folders if not _rel_id(f, "parent")), None)
        if root is None:
            raise RuntimeError("Could not find the personal file area")
        existing = first((f for f in folders if _rel_id(f, "parent") == root["id"]
                          and f["attributes"].get("name") == UNLOCK_FOLDER_NAME), None)
        if existing is not None:
            folder_id = existing["id"]
        else:
            body = {"data": {"type": "folders",
                             "attributes": {"name": UNLOCK_FOLDER_NAME, "folder-type": "StandardFolder",
                                            "description": "Temporary copies made by studip-fuse. Safe to delete."},
                             "relationships": {"parent": {"data": {"type": "folders", "id": root["id"]}}}}}
            folder_id = (await self.post_json("folders/%s/folders" % root["id"], body))["data"]["id"]
        # remove leftovers from interrupted runs
        async for ref in self.iter_resources("folders/%s/file-refs" % folder_id):
            await self.delete_file_ref(ref["id"])
        self._unlock_folder_id = folder_id
        return folder_id

    async def post_json(self, url, body) -> dict:
        async with self.http.http_session.post(self.studip_url(url), json=body,
                                               headers={"Content-Type": "application/vnd.api+json"}) as resp:
            resp.raise_for_status()
            return await resp.json(content_type=None)

    async def delete_file_ref(self, ref_id):
        async with self.http.http_session.delete(self.studip_url("file-refs/%s" % ref_id)) as resp:
            if resp.status not in (200, 202, 204, 404):
                resp.raise_for_status()

    async def copy_to_folder(self, src_ref_id, dest_folder_id) -> str:
        """Copy a file-ref into a folder via Stud.IP's legacy web endpoint, which (unlike every JSON:API download
        route) only requires the source folder to be readable, not downloadable. Returns the new file-ref id."""
        token = await self.get_security_token()
        url = self.studip_root.join(URL("dispatch.php/file/choose_file/%s" % dest_folder_id))
        data = {"to_folder_id": dest_folder_id, "file_id": src_ref_id, "security_token": token}
        async with self.http.http_session.post(url, data=data,
                                               headers={"X-Requested-With": "XMLHttpRequest"}) as resp:
            resp.raise_for_status()
            result = await resp.json(content_type=None)
        new_id = (result.get("html") or {}).get("id")
        if not new_id:
            raise RuntimeError("Copying the locked file did not return a new file: %s" % result)
        return new_id

    async def retrieve_locked_file(self, file):
        import os
        import aiofiles
        from studip_fuse.studipfs.path.generated import GeneratedDownload

        uid = file["id"]
        local_path = os.path.join(self.http.storage_dir, "unlocked-%s" % uid)
        expected_size = int(file["size"])
        mtime = int(file["chdate"])
        try:
            st = os.stat(local_path)
            if st.st_size == expected_size:  # already fetched in an earlier run
                return GeneratedDownload(local_path)
        except FileNotFoundError:
            pass

        async with self._unlock_lock:  # one copy at a time keeps the temp folder tidy
            folder_id = await self.ensure_unlock_folder()
            new_ref = await self.copy_to_folder(uid, folder_id)
            try:
                tmp = local_path + ".part"
                async with self.http.http_session.get(self.studip_url("file-refs/%s/content" % new_ref)) as resp:
                    resp.raise_for_status()
                    async with aiofiles.open(tmp, "wb") as f:
                        async for chunk in resp.content.iter_chunked(1 << 16):
                            await f.write(chunk)
                os.utime(tmp, (mtime, mtime))
                os.replace(tmp, local_path)
            finally:
                await self.delete_file_ref(new_ref)
        log.info("Downloaded frontend-locked file %s via a personal copy", file["name"])
        return GeneratedDownload(local_path)
