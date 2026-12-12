import os
from abc import abstractmethod
from datetime import datetime
from typing import Dict, Optional

import attr
from bs4 import BeautifulSoup
from yarl import URL

from studip_fuse.studipfs.api.aiointerface import Download, HTTPClient

__all__ = ["BaseHTTPClient"]


@attr.s()
class BaseHTTPClient(HTTPClient):
    storage_dir = attr.ib()  # type: str
    download_cache = attr.ib(init=False, default=attr.Factory(dict))  # type: Dict[str, "AiohttpDownload"]

    def uid_to_path(self, uid):
        return os.path.join(self.storage_dir, uid)

    @abstractmethod
    async def retrieve_missing(self, uid, url, overwrite_created, expected_size):
        pass

    async def retrieve(self, uid: str, url: str, overwrite_created: Optional[datetime] = None, expected_size: Optional[int] = None) -> "Download":
        if uid in self.download_cache:
            download = self.download_cache[uid]
            assert download.url == URL(url)
            assert download.total_length is None or download.total_length == expected_size
            assert download.last_modified is None or download.last_modified == overwrite_created
            return download
        else:
            download = await self.retrieve_missing(uid, url, overwrite_created, expected_size)
            self.download_cache[uid] = download
            return download

    @staticmethod
    def parse_forms(html):
        """Return (action, fields) for every form in the page, fields being the names and values of its inputs."""
        soup = BeautifulSoup(html, 'lxml')
        forms = []
        for form in soup.find_all('form'):
            fields = {}
            for input_elem in form.find_all('input'):
                name = input_elem.attrs.get('name')
                if not name or input_elem.attrs.get('type') in ('checkbox', 'radio', 'submit'):
                    continue
                fields[name] = input_elem.attrs.get('value', '')
            forms.append((form.attrs.get('action', ''), fields))
        return forms

    @staticmethod
    def parse_error_message(html):
        soup = BeautifulSoup(html, 'lxml')
        for elem in soup.select('.form-error, .form-element--error, .output--error, .login-card__error, .error, '
                                '[role=alert]'):
            text = " ".join(elem.get_text(" ").split())
            if text:
                return text
        return None
