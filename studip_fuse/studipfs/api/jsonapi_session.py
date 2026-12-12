"""Stud.IP JSON:API (``jsonapi.php/v1``) backend.

Stud.IP 6 removed the legacy REST API (``api.php``) that :class:`StudIPSession` talks to.
This session reads the same information from the JSON:API and converts every resource into
the dict layout the legacy API returned, so the path, formatting and caching layers work unchanged.

Authentication works via HTTP Basic auth, a personal access token (``Authorization: Bearer``)
or a Stud.IP session cookie (as obtained by the Shibboleth login). OAuth1 is not supported by the JSON:API.
"""
import logging
import time
from collections import defaultdict
from datetime import datetime
from typing import List, Mapping, Optional, Tuple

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


def is_jsonapi_url(url) -> bool:
    return "jsonapi.php" in URL(url).path


def jsonapi_url_for(legacy_url) -> URL:
    """Map .../api.php/ to .../jsonapi.php/v1/ of the same instance."""
    url = URL(legacy_url)
    prefix, sep, _ = url.path.partition("api.php")
    if not sep:
        raise ValueError("Can't derive the JSON:API URL from %s" % url)
    return url.with_path(prefix + "jsonapi.php/v1/").with_query(None)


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
        folder = folder.set("subfolder_count", len(subfolders)).set("file_count", len(files))
        return folder, FrozenList(subfolders), FrozenList(files)

    async def get_file_details(self, parent) -> FrozenDict:
        return self.convert_file(await self.get_resource("file-refs/%s" % self.extract_id(parent)))

    async def retrieve_file(self, file):
        return await self.http.retrieve(
            uid=file["id"],
            url=self.studip_url("file-refs/%s/content" % file["id"]),
            overwrite_created=datetime.fromtimestamp(int(file["chdate"])),
            expected_size=int(file["size"])
        )
