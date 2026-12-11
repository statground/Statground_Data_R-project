"""Read Reddit post notifications delivered by IFTTT to a private Dropbox inbox."""

from __future__ import annotations

import datetime as dt
import json
import os
import re
from typing import Any
from urllib.parse import urlsplit

import requests


SCHEMA = "webr.reddit.ifttt.v1"
SUBREDDITS = frozenset(("rstats", "rprogramming"))
FILENAME = re.compile(r"(?:rstats|rprogramming)-t3_[a-z0-9]+\.txt")
POST_PATH = re.compile(r"/r/([a-z0-9_]+)/comments/([a-z0-9]+)(?:/[a-z0-9_-]*)?/?", re.IGNORECASE)
MAX_FILE_BYTES = 64 * 1024


class RedditInboxError(RuntimeError):
    pass


def decode_post(raw: bytes, subreddit: str, filename: str, now: dt.datetime) -> dict[str, str]:
    try:
        row = json.loads(raw)
    except (ValueError, UnicodeError):
        raise RedditInboxError("Reddit inbox contains invalid JSON") from None
    if not isinstance(row, dict) or set(row) != {"schema", "subreddit", "url", "published_at", "title", "content"}:
        raise RedditInboxError("Reddit inbox record fields are invalid")
    if not all(isinstance(value, str) for value in row.values()):
        raise RedditInboxError("Reddit inbox record contains a non-text field")
    if row["schema"] != SCHEMA or row["subreddit"].lower() != subreddit or not row["title"].strip():
        raise RedditInboxError("Reddit inbox record does not match its source")
    try:
        url = urlsplit(row["url"])
        published = dt.datetime.fromisoformat(row["published_at"].replace("Z", "+00:00"))
    except ValueError:
        raise RedditInboxError("Reddit inbox post URL or timestamp is invalid") from None
    match = POST_PATH.fullmatch(url.path)
    if (
        url.scheme not in ("http", "https")
        or url.netloc.lower() not in ("www.reddit.com", "reddit.com")
        or match is None
        or match[1].lower() != subreddit
        or filename != f"{subreddit}-t3_{match[2].lower()}.txt"
    ):
        raise RedditInboxError("Reddit inbox link does not match the subreddit and file ID")
    if published.tzinfo is None or published > now:
        raise RedditInboxError("Reddit inbox post must have an original timestamp with a time zone")
    return {
        "id": "t3_" + match[2].lower(),
        "url": f"https://www.reddit.com/r/{subreddit}/comments/{match[2].lower()}/",
        "title": row["title"],
        "content": row["content"],
        "published_at": published.isoformat(timespec="seconds"),
    }


class RedditDropboxInbox:
    def __init__(self, root: str) -> None:
        if not re.fullmatch(r"(?:/[A-Za-z0-9 _-]+)+", root):
            raise RedditInboxError("Reddit Dropbox folder must be an absolute Dropbox path")
        self.root = root
        self.session = requests.Session()
        self.session.trust_env = False
        self.token = ""
        self.files: list[tuple[dt.datetime, str, str]] | None = None

    def _request(self, url: str, operation: str, **kwargs: Any) -> requests.Response:
        try:
            response = self.session.post(url, timeout=20, allow_redirects=False, **kwargs)
        except requests.RequestException:
            raise RedditInboxError(f"Dropbox {operation} request failed") from None
        if response.status_code != 200:
            response.close()
            raise RedditInboxError(f"Dropbox {operation} returned HTTP {response.status_code}")
        return response

    def _json(self, url: str, operation: str, **kwargs: Any) -> dict[str, Any]:
        with self._request(url, operation, **kwargs) as response:
            try:
                payload = response.json()
            except ValueError:
                raise RedditInboxError(f"Dropbox {operation} returned invalid JSON") from None
        if not isinstance(payload, dict):
            raise RedditInboxError(f"Dropbox {operation} returned an invalid response")
        return payload

    def _headers(self) -> dict[str, str]:
        if not self.token:
            app_key = os.environ.get("R_COMMUNITY_REDDIT_DROPBOX_APP_KEY", "")
            app_secret = os.environ.get("R_COMMUNITY_REDDIT_DROPBOX_APP_SECRET", "")
            refresh = os.environ.get("R_COMMUNITY_REDDIT_DROPBOX_REFRESH_TOKEN", "")
            if not all(re.fullmatch(r"[!-~]+", value) for value in (app_key, app_secret, refresh)):
                raise RedditInboxError("Reddit inbox requires read-only Dropbox OAuth credentials")
            reply = self._json(
                "https://api.dropboxapi.com/oauth2/token", "OAuth",
                auth=(app_key, app_secret), data={"grant_type": "refresh_token", "refresh_token": refresh},
            )
            token = reply.get("access_token")
            if not isinstance(token, str) or not re.fullmatch(r"[!-~]+", token):
                raise RedditInboxError("Dropbox OAuth did not provide an access token")
            self.token = token
        return {"Authorization": f"Bearer {self.token}"}

    def _files(self) -> list[tuple[dt.datetime, str, str]]:
        endpoint = "https://api.dropboxapi.com/2/files/list_folder"
        params = {"path": self.root, "limit": 500}
        newest = []
        headers = self._headers()
        for _ in range(10):
            page = self._json(endpoint, "folder listing", headers=headers, json=params)
            entries = page.get("entries")
            if not isinstance(entries, list) or type(page.get("has_more")) is not bool:
                raise RedditInboxError("Dropbox inbox listing is invalid")
            for entry in entries:
                if not isinstance(entry, dict) or entry.get(".tag") != "file":
                    continue
                name = entry.get("name")
                revision = entry.get("rev")
                if not isinstance(name, str) or not FILENAME.fullmatch(name):
                    continue
                if entry.get("path_lower") != f"{self.root}/{name}".lower():
                    raise RedditInboxError("Dropbox listing returned a file outside the selected inbox")
                if not isinstance(revision, str) or not re.fullmatch(r"[A-Za-z0-9]+", revision):
                    raise RedditInboxError("Dropbox inbox file revision is invalid")
                try:
                    modified = dt.datetime.fromisoformat(entry["server_modified"].replace("Z", "+00:00"))
                except (AttributeError, KeyError, ValueError):
                    raise RedditInboxError("Dropbox inbox file time is invalid") from None
                if modified.tzinfo is None:
                    raise RedditInboxError("Dropbox inbox file time has no time zone")
                newest.append((modified, name, revision))
            if not page["has_more"]:
                return sorted(newest, reverse=True)
            cursor = page.get("cursor")
            if not isinstance(cursor, str) or not cursor:
                raise RedditInboxError("Dropbox inbox listing did not provide its next cursor")
            endpoint = "https://api.dropboxapi.com/2/files/list_folder/continue"
            params = {"cursor": cursor}
        raise RedditInboxError("Dropbox inbox listing exceeded the page budget")

    def posts(self, subreddit: str, limit: int, since_days: int | None) -> list[dict[str, str]]:
        if subreddit not in SUBREDDITS:
            raise RedditInboxError("Subreddit is outside the configured Dropbox inbox")
        now = dt.datetime.now(dt.timezone.utc)
        cutoff = now - dt.timedelta(days=since_days) if since_days is not None else dt.datetime.min.replace(tzinfo=dt.timezone.utc)
        if self.files is None:
            self.files = self._files()
        files = [(name, revision) for modified, name, revision in self.files
                 if modified >= cutoff and name.startswith(f"{subreddit}-")]
        posts = []
        for filename, revision in files[:max(1, min(limit, 100))]:
            headers = self._headers()
            headers["Dropbox-API-Arg"] = json.dumps({"path": "rev:" + revision})
            try:
                with self._request("https://content.dropboxapi.com/2/files/download",
                                   "file download", headers=headers, stream=True) as response:
                    body = response.raw.read(MAX_FILE_BYTES + 1, decode_content=True)
            except (OSError, requests.RequestException):
                raise RedditInboxError("Dropbox file download could not be read") from None
            if len(body) > MAX_FILE_BYTES:
                raise RedditInboxError("Reddit inbox file exceeds the size limit")
            post = decode_post(body, subreddit, filename, now)
            if dt.datetime.fromisoformat(post["published_at"]) >= cutoff:
                posts.append(post)
        return posts
