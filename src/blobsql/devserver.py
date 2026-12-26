"""Minimal blob-storage servers for local development and tests.

Our own implementations (MIT), standard library only. Three emulators share
one file-backed multiversion _Store (objects under <root>/<bucket>/,
versions under .versions/<key>/<vid>.data / <vid>.del, content MD5 as ETag):

* DevS3Server - S3-compatible API (SigV4). PUT with If-Match/If-None-Match,
  GET/HEAD/DELETE with ?versionId=, DELETE without versionId creates a delete
  marker, ?versions, PUT ?versioning, ?list-type=2.
* DevAzureServer - Azure Blob Storage API (Shared Key, Azurite-style
  path addressing /<account>/<container>/<blob>). Verifies the SharedKey
  signature with the well-known Azurite account key, so the client's string
  to sign is exercised end to end. Version-less DELETE archives the current
  version (no delete markers, like real Azure); ?versionid= addresses and
  permanently deletes a specific version; ?restype=container&comp=list lists
  blobs, include=versions lists every version.
* DevGCSServer - Google Cloud Storage XML API (GOOG4-HMAC-SHA256). Verifies
  the signature with a fixed test HMAC key. x-goog-if-generation-match
  preconditions (0 = create-if-absent, N = CAS), ?generation= addresses a
  specific version, version-less DELETE archives the live generation (no
  delete markers, like real GCS); ?versions lists every generation.

All bind to loopback by default. These are NOT production object stores;
they exist so the Azure/GCS code paths (Shared Key / GOOG4 signing,
conditional requests, versioned reads, XML listing) are exercised end-to-end
without external services.
"""

from __future__ import annotations

import base64
import datetime
import hashlib
import hmac
import itertools
import json
import os
import threading
import urllib.parse
import xml.sax.saxutils as saxutils
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

_LIST_NS = "http://s3.amazonaws.com/doc/2006-03-01/"

# Well-known Azurite development account key (public, documented by Microsoft;
# used only by the in-process dev server to verify client signatures).
AZURITE_ACCOUNT = "devstoreaccount1"
AZURITE_KEY = ("Eby8vdM02xNOcqFlqUwJPLlmEtlCDXJ1OUzFT50uSRZ6IFsuFq2UVErCz4I6tq"
               "/K1SZFPTOtr/KBHBeksoGMGw==")

# Fixed test HMAC credentials for the GCS dev server.
GCS_ACCESS_KEY = "GOOGTESTACCESSKEY"
GCS_SECRET_KEY = "testsecretkey-testsecretkey-testsecret"


class _Store:
    def __init__(self, root: str, bucket: str, versioning: bool = True):
        self.root = os.path.abspath(root)
        self.bucket = bucket
        self.versioning = versioning
        self.lock = threading.Lock()
        self._vid = itertools.count(1)
        os.makedirs(self._bucket_dir(), exist_ok=True)

    def _bucket_dir(self) -> str:
        return os.path.join(self.root, self.bucket)

    def _vdir(self, key: str) -> str:
        return os.path.join(self.root, self.bucket, ".versions", *key.split("/"))

    def _obj_path(self, key: str) -> str:
        key = key.lstrip("/")
        path = os.path.abspath(os.path.join(self._bucket_dir(), key))
        base = self._bucket_dir()
        if not (path == base or path.startswith(base + os.sep)):
            raise ValueError("bad key")
        return path

    def _current(self, key: str) -> str | None:
        try:
            with open(os.path.join(self._vdir(key), "current"), "r") as f:
                return f.read().strip()
        except FileNotFoundError:
            return None

    @staticmethod
    def _md5(data: bytes) -> str:
        return hashlib.md5(data).hexdigest()

    def put(self, key: str, data: bytes, if_match: str | None,
            if_none_match: bool) -> tuple[str | None, str | None, int | None]:
        """Returns (etag, version_id, None) or (None, None, error_status)."""
        with self.lock:
            cur = self._current(key)
            live = cur is not None and cur != "del"
            if if_none_match and live:
                return None, None, 412
            if if_match is not None:
                if not live:
                    return None, None, 412
                with open(os.path.join(self._vdir(key), f"{cur}.data"), "rb") as f:
                    if self._md5(f.read()) != if_match.strip('"'):
                        return None, None, 412
            vid = f"v{next(self._vid)}"
            vdir = self._vdir(key)
            os.makedirs(vdir, exist_ok=True)
            tmp = os.path.join(vdir, f"{vid}.tmp-{os.getpid()}")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, os.path.join(vdir, f"{vid}.data"))
            with open(os.path.join(vdir, "current"), "w") as f:
                f.write(vid)
            path = self._obj_path(key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path + ".tmp", "wb") as f:
                f.write(data)
            os.replace(path + ".tmp", path)
            return self._md5(data), vid, None

    def get(self, key: str, version_id: str | None):
        vdir = self._vdir(key)
        if version_id is not None:
            marker = os.path.join(vdir, f"{version_id}.del")
            path = os.path.join(vdir, f"{version_id}.data")
            if os.path.exists(marker) or not os.path.exists(path):
                return None
            with open(path, "rb") as f:
                data = f.read()
            return data, self._md5(data), version_id
        cur = self._current(key)
        if cur is None or cur == "del":
            return None
        path = os.path.join(vdir, f"{cur}.data")
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            data = f.read()
        return data, self._md5(data), cur

    def delete(self, key: str, if_match: str | None,
               version_id: str | None) -> int:
        with self.lock:
            vdir = self._vdir(key)
            if version_id is not None:
                vpath = os.path.join(vdir, f"{version_id}.data")
                marker = os.path.join(vdir, f"{version_id}.del")
                if not os.path.exists(vpath) and not os.path.exists(marker):
                    return 404
                if if_match is not None:
                    if not os.path.exists(vpath):
                        return 412
                    with open(vpath, "rb") as f:
                        if self._md5(f.read()) != if_match.strip('"'):
                            return 412
                for p in (vpath, marker):
                    try:
                        os.unlink(p)
                    except FileNotFoundError:
                        pass
                if self._current(key) == version_id:
                    try:
                        os.unlink(os.path.join(vdir, "current"))
                    except FileNotFoundError:
                        pass
                    try:
                        os.unlink(self._obj_path(key))
                    except FileNotFoundError:
                        pass
                return 204
            cur = self._current(key)
            if cur is None:
                return 404
            if if_match is not None:
                if cur == "del":
                    return 412
                with open(os.path.join(vdir, f"{cur}.data"), "rb") as f:
                    if self._md5(f.read()) != if_match.strip('"'):
                        return 412
            vid = f"v{next(self._vid)}"
            os.makedirs(vdir, exist_ok=True)
            open(os.path.join(vdir, f"{vid}.del"), "w").close()
            with open(os.path.join(vdir, "current"), "w") as f:
                f.write("del")
            try:
                os.unlink(self._obj_path(key))
            except FileNotFoundError:
                pass
            return 204

    def list(self, prefix: str, max_keys: int, token: str | None):
        keys: list[str] = []
        base = self._bucket_dir()
        for dirpath, dirnames, files in os.walk(base):
            if os.path.abspath(dirpath) == base:
                dirnames[:] = [d for d in dirnames if d != ".versions"]
            for fn in files:
                if ".tmp" in fn:
                    continue
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(full, base).replace(os.sep, "/")
                if rel.startswith(prefix):
                    keys.append(rel)
        keys.sort()
        start = 0
        if token:
            start = keys.index(token) + 1 if token in keys else len(keys)
        page = keys[start: start + max_keys]
        next_token = page[-1] if len(keys) > start + max_keys and page else None
        out = []
        for k in page:
            got = self.get(k, None)
            if got is None:
                continue
            data, etag, vid = got
            out.append((k, etag, len(data), vid))
        return out, next_token

    def list_versions(self, prefix: str, max_keys: int, token: str | None):
        vroot = os.path.join(self._bucket_dir(), ".versions")
        entries: list[tuple[str, str, bool, str, int]] = []  # key, vid, marker, etag, size
        if os.path.isdir(vroot):
            for dirpath, _dirnames, files in os.walk(vroot):
                for fn in files:
                    if fn in ("current",) or ".tmp" in fn:
                        continue
                    full = os.path.join(dirpath, fn)
                    rel = os.path.relpath(dirpath, vroot).replace(os.sep, "/")
                    if not rel.startswith(prefix):
                        continue
                    if fn.endswith(".data"):
                        vid = fn[:-5]
                        with open(full, "rb") as f:
                            data = f.read()
                        entries.append((rel, vid, False, self._md5(data), len(data)))
                    elif fn.endswith(".del"):
                        entries.append((rel, fn[:-4], True, "", 0))
        entries.sort(key=lambda e: (e[0], int(e[1][1:])))
        # newest first
        entries.reverse()
        start = 0
        if token:
            idx = next((i for i, e in enumerate(entries)
                        if e[0] == token[0] and e[1] == token[1]), None)
            start = idx + 1 if idx is not None else len(entries)
        page = entries[start: start + max_keys]
        next_token = page[-1][:2] if len(entries) > start + max_keys and page else None
        out = []
        for k, vid, marker, etag, size in page:
            cur = self._current(k)
            latest = (cur == "del") if marker else (cur == vid)
            out.append((k, vid, marker, etag, size, latest))
        return out, next_token


def _error_xml(code: str, message: str) -> bytes:
    return (f'<?xml version="1.0" encoding="UTF-8"?>'
            f'<Error><Code>{code}</Code><Message>{saxutils.escape(message)}'
            f'</Message></Error>').encode()


class _Handler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    store: _Store = None  # set by DevS3Server

    def log_message(self, *args):
        pass

    # -- helpers ---------------------------------------------------------------

    def _split(self):
        parts = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        path = urllib.parse.unquote(parts.path)
        segs = [s for s in path.split("/") if s]
        bucket = segs[0] if segs else ""
        key = "/".join(segs[1:])
        return bucket, key, query

    def _versioning_on(self) -> bool:
        return getattr(self.store, "versioning", False)

    def _maybe_toggle_versioning(self, query):
        if "versioning" in query:
            status = query.get("status", ["Enabled"])[0]
            self.store.versioning = status == "Enabled"
            return True
        return False

    def _send(self, status: int, body: bytes = b"",
              headers: dict[str, str] | None = None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        if length:
            return self.rfile.read(length)
        if (self.headers.get("Transfer-Encoding") or "").lower() == "chunked":
            chunks = []
            while True:
                line = self.rfile.readline().strip()
                n = int(line, 16)
                if n == 0:
                    self.rfile.readline()
                    break
                chunks.append(self.rfile.read(n))
                self.rfile.readline()
            return b"".join(chunks)
        return b""

    def _bucket_store(self, bucket: str) -> _Store | None:
        if bucket != self.store.bucket:
            self._send(404, _error_xml("NoSuchBucket", bucket))
            return None
        return self.store

    # -- verbs -----------------------------------------------------------------

    def do_PUT(self):
        bucket, key, query = self._split()
        store = self._bucket_store(bucket)
        if store is None:
            return
        if "versioning" in query:
            self._maybe_toggle_versioning(query)
            self._send(200)
            return
        body = self._read_body()
        if_match = self.headers.get("If-Match")
        if_none = (self.headers.get("If-None-Match") or "") == "*"
        if not key:
            self._send(200)
            return
        etag, vid, err = store.put(key, body, if_match, if_none)
        if err:
            self._send(err, _error_xml("PreconditionFailed", key))
            return
        self._send(200, headers={"ETag": f'"{etag}"', "x-amz-version-id": vid})

    def do_GET(self):
        bucket, key, query = self._split()
        store = self._bucket_store(bucket)
        if store is None:
            return
        if "versions" in query:
            prefix = query.get("prefix", [""])[0]
            max_keys = int(query.get("max-keys", ["1000"])[0])
            km = query.get("key-marker", [None])[0]
            vm = query.get("version-id-marker", [None])[0]
            token = (km, vm) if (km and vm) else None
            items, next_token = store.list_versions(prefix, max_keys, token)
            parts = [f'<?xml version="1.0" encoding="UTF-8"?>',
                     f'<ListVersionsResult xmlns="{_LIST_NS}">',
                     f"<IsTruncated>{'true' if next_token else 'false'}</IsTruncated>"]
            for k, vid, marker, etag, size, latest in items:
                latest_s = "true" if latest else "false"
                if marker:
                    parts.append(
                        f"<DeleteMarker><Key>{saxutils.escape(k)}</Key>"
                        f"<VersionId>{vid}</VersionId>"
                        f"<IsLatest>{latest_s}</IsLatest></DeleteMarker>")
                else:
                    parts.append(
                        f"<Version><Key>{saxutils.escape(k)}</Key>"
                        f"<VersionId>{vid}</VersionId><ETag>\"{etag}\"</ETag>"
                        f"<Size>{size}</Size><IsLatest>{latest_s}</IsLatest></Version>")
            if next_token:
                parts.append(f"<NextKeyMarker>{saxutils.escape(next_token[0])}"
                             f"</NextKeyMarker>")
                parts.append(f"<NextVersionIdMarker>{saxutils.escape(next_token[1])}"
                             f"</NextVersionIdMarker>")
            parts.append("</ListVersionsResult>")
            self._send(200, "".join(parts).encode(),
                       {"Content-Type": "application/xml"})
            return
        if not key or query.get("list-type"):
            prefix = query.get("prefix", [""])[0]
            max_keys = int(query.get("max-keys", ["1000"])[0])
            token = query.get("continuation-token", [None])[0]
            items, next_token = store.list(prefix, max_keys, token)
            parts = [f'<?xml version="1.0" encoding="UTF-8"?>',
                     f'<ListBucketResult xmlns="{_LIST_NS}">',
                     f"<IsTruncated>{'true' if next_token else 'false'}</IsTruncated>"]
            for k, etag, size, vid in items:
                parts.append(
                    f"<Contents><Key>{saxutils.escape(k)}</Key>"
                    f'<ETag>"{etag}"</ETag><Size>{size}</Size>'
                    f"<VersionId>{vid}</VersionId></Contents>")
            if next_token:
                parts.append(f"<NextContinuationToken>{saxutils.escape(next_token)}"
                             f"</NextContinuationToken>")
            parts.append("</ListBucketResult>")
            self._send(200, "".join(parts).encode(),
                       {"Content-Type": "application/xml"})
            return
        version_id = query.get("versionId", [None])[0]
        got = store.get(key, version_id)
        if got is None:
            self._send(404, _error_xml("NoSuchKey", key))
            return
        data, etag, vid = got
        self._send(200, data, {"ETag": f'"{etag}"', "x-amz-version-id": vid,
                               "Content-Type": "application/octet-stream"})

    def do_HEAD(self):
        bucket, key, query = self._split()
        store = self._bucket_store(bucket)
        if store is None:
            return
        version_id = query.get("versionId", [None])[0]
        got = store.get(key, version_id)
        if got is None:
            self._send(404)
            return
        data, etag, vid = got
        self.send_response(200)
        self.send_header("ETag", f'"{etag}"')
        self.send_header("x-amz-version-id", vid)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

    def do_DELETE(self):
        bucket, key, query = self._split()
        store = self._bucket_store(bucket)
        if store is None:
            return
        if not key:
            self._send(204)
            return
        status = store.delete(key, self.headers.get("If-Match"),
                              query.get("versionId", [None])[0])
        if status == 204:
            self._send(204)
        else:
            self._send(status, _error_xml("Error", key))


# ---------------------------------------------------------------------------
# Shared helpers for the Azure / GCS dev servers
# ---------------------------------------------------------------------------

def _rfc1123_to_unix(value: str) -> float:
    return datetime.datetime.strptime(
        value, "%a, %d %b %Y %H:%M:%S GMT").replace(
            tzinfo=datetime.timezone.utc).timestamp()


def _skew_ok(x_ms_date: str | None) -> bool:
    if not x_ms_date:
        return False
    try:
        return abs(_rfc1123_to_unix(x_ms_date) - datetime.datetime.now(
            datetime.timezone.utc).timestamp()) <= 15 * 60
    except ValueError:
        return False


class _ArchiveStore(_Store):
    """_Store with Azure/GCS delete semantics.

    Real Azure and GCS have no delete markers: a version-less DELETE archives
    the current version (the blob then has NO live version) and a
    version-scoped DELETE permanently removes that version. This class
    implements that on top of the same file layout (".del" markers become
    "archived" records that are invisible to current reads and listings but
    keep the archived versions addressable and listable).
    """

    def put(self, key: str, data: bytes, if_match: str | None,
            if_none_match: bool):
        with self.lock:
            cur = self._current(key)
            live = cur is not None and cur != "del"
            if if_none_match and live:
                return None, None, 412
            if if_match is not None:
                if not live:
                    return None, None, 412
                with open(os.path.join(self._vdir(key), f"{cur}.data"), "rb") as f:
                    if self._etag_for(f.read()) != if_match.strip('"'):
                        return None, None, 412
            vid = f"v{next(self._vid)}"
            vdir = self._vdir(key)
            os.makedirs(vdir, exist_ok=True)
            tmp = os.path.join(vdir, f"{vid}.tmp-{os.getpid()}")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, os.path.join(vdir, f"{vid}.data"))
            with open(os.path.join(vdir, "current"), "w") as f:
                f.write(vid)
            path = self._obj_path(key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path + ".tmp", "wb") as f:
                f.write(data)
            os.replace(path + ".tmp", path)
            return self._etag_for(data), vid, None

    @staticmethod
    def _etag_for(data: bytes) -> str:
        # Azure-style opaque ETag: monotonic-looking hex token, changes per write
        return f"0x{int.from_bytes(hashlib.md5(data).digest()[:8], 'big'):016X}"

    def delete(self, key: str, if_match: str | None,
               version_id: str | None) -> int:
        with self.lock:
            vdir = self._vdir(key)
            if version_id is not None:
                vpath = os.path.join(vdir, f"{version_id}.data")
                marker = os.path.join(vdir, f"{version_id}.del")
                if not os.path.exists(vpath) and not os.path.exists(marker):
                    return 404
                if if_match is not None:
                    if not os.path.exists(vpath):
                        return 412
                    with open(vpath, "rb") as f:
                        if self._etag_for(f.read()) != if_match.strip('"'):
                            return 412
                for p in (vpath, marker):
                    try:
                        os.unlink(p)
                    except FileNotFoundError:
                        pass
                if self._current(key) == version_id:
                    try:
                        os.unlink(os.path.join(vdir, "current"))
                    except FileNotFoundError:
                        pass
                    try:
                        os.unlink(self._obj_path(key))
                    except FileNotFoundError:
                        pass
                return 202
            cur = self._current(key)
            if cur is None or cur == "del":
                return 404
            if if_match is not None:
                with open(os.path.join(vdir, f"{cur}.data"), "rb") as f:
                    if self._etag_for(f.read()) != if_match.strip('"'):
                        return 412
            # archive: record the archived version, remove the live pointer
            vid = f"v{next(self._vid)}"
            os.makedirs(vdir, exist_ok=True)
            open(os.path.join(vdir, f"{vid}.del"), "w").close()
            try:
                os.unlink(os.path.join(vdir, "current"))
            except FileNotFoundError:
                pass
            try:
                os.unlink(self._obj_path(key))
            except FileNotFoundError:
                pass
            return 202

    def get(self, key: str, version_id: str | None):
        vdir = self._vdir(key)
        if version_id is not None:
            marker = os.path.join(vdir, f"{version_id}.del")
            path = os.path.join(vdir, f"{version_id}.data")
            if os.path.exists(marker) or not os.path.exists(path):
                return None
            with open(path, "rb") as f:
                data = f.read()
            return data, self._etag_for(data), version_id
        cur = self._current(key)
        if cur is None or cur == "del":
            return None
        path = os.path.join(vdir, f"{cur}.data")
        if not os.path.exists(path):
            return None
        with open(path, "rb") as f:
            data = f.read()
        return data, self._etag_for(data), cur

    def list_versions(self, prefix: str, max_keys: int, token):
        """Every version of every object, newest first.

        Archived versions appear with is_latest=False; there are no delete
        markers. Returns entries as (key, vid, is_archived, etag, size,
        is_latest).
        """
        vroot = os.path.join(self._bucket_dir(), ".versions")
        entries = []
        if os.path.isdir(vroot):
            for dirpath, _dirnames, files in os.walk(vroot):
                for fn in files:
                    if fn in ("current",) or ".tmp" in fn:
                        continue
                    full = os.path.join(dirpath, fn)
                    rel = os.path.relpath(dirpath, vroot).replace(os.sep, "/")
                    if not rel.startswith(prefix):
                        continue
                    if fn.endswith(".data"):
                        vid = fn[:-5]
                        with open(full, "rb") as f:
                            data = f.read()
                        entries.append([rel, vid, False, self._etag_for(data), len(data)])
                    elif fn.endswith(".del"):
                        entries.append([rel, fn[:-4], True, "", 0])
        def _vid_num(vid: str) -> tuple[int, str]:
            if vid.startswith("v") and vid[1:].isdigit():
                return (0, vid[1:].zfill(20))
            if vid.isdigit():
                return (0, vid.zfill(20))
            return (1, vid)
        entries.sort(key=lambda e: (e[0], _vid_num(e[1])))
        entries.reverse()
        start = 0
        if token:
            idx = next((i for i, e in enumerate(entries)
                        if e[0] == token[0] and e[1] == token[1]), None)
            start = idx + 1 if idx is not None else len(entries)
        page = entries[start: start + max_keys]
        next_token = page[-1][:2] if len(entries) > start + max_keys and page else None
        out = []
        for k, vid, archived, etag, size in page:
            cur = self._current(k)
            latest = (cur is not None and cur != "del" and cur == vid)
            out.append((k, vid, archived, etag, size, latest))
        return out, next_token


# ---------------------------------------------------------------------------
# Azure dev server (Shared Key verification)
# ---------------------------------------------------------------------------

class _AzureAuth:
    """Verifies Shared Key signatures exactly like the Azure service."""

    def __init__(self, account: str, key_b64: str):
        self.account = account
        self.key = base64.b64decode(key_b64)

    def check(self, method: str, raw_path: str, query: dict[str, list[str]],
              headers) -> bool:
        auth = headers.get("Authorization") or ""
        if not auth.startswith("SharedKey "):
            return False
        try:
            account, signature = auth[len("SharedKey "):].split(":", 1)
        except ValueError:
            return False
        if account != self.account:
            return False
        if not _skew_ok(headers.get("x-ms-date")):
            return False
        hdrs = {k.lower(): str(v).strip() for k, v in headers.items()}
        ms_headers = {k: " ".join(v.split()) for k, v in hdrs.items()
                      if k.startswith("x-ms-")}
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in sorted(ms_headers.items()))
        length = hdrs.get("content-length", "")
        content_length_field = length if length and length != "0" else ""
        string_to_sign = "\n".join([
            method.upper(),
            hdrs.get("content-encoding", ""),
            hdrs.get("content-language", ""),
            content_length_field,
            hdrs.get("content-md5", ""),
            hdrs.get("content-type", ""),
            "",
            hdrs.get("if-modified-since", ""),
            hdrs.get("if-match", ""),
            hdrs.get("if-none-match", ""),
            hdrs.get("if-unmodified-since", ""),
            hdrs.get("range", ""),
        ]) + "\n" + canonical_headers + self._canonical_resource(raw_path, query)
        expected = base64.b64encode(
            hmac.new(self.key, string_to_sign.encode("utf-8"),
                     hashlib.sha256).digest()).decode("ascii")
        return hmac.compare_digest(expected, signature)

    @staticmethod
    def _canonical_resource(path: str, query: dict[str, list[str]]) -> str:
        canon = path  # path-style: already starts with /<account>
        for name in sorted(k.lower() for k in query):
            values = sorted(query[name])
            canon += f"\n{name}:{','.join(values)}"
        return canon


class _AzureHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    emulator: "DevAzureServer" = None  # set by DevAzureServer

    def log_message(self, *args):
        pass

    # -- helpers ---------------------------------------------------------------

    def _split(self):
        parts = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        path = urllib.parse.unquote(parts.path)
        segs = [s for s in path.split("/") if s]
        account = segs[0] if segs else ""
        container = segs[1] if len(segs) > 1 else ""
        key = "/".join(segs[2:])
        return account, container, key, query, path

    def _send(self, status: int, body: bytes = b"",
              headers: dict[str, str] | None = None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""

    def _auth(self, method: str, path: str, query) -> bool:
        if self.emulator.auth.check(method, path, query, self.headers):
            return True
        body = (b"<?xml version=\"1.0\" encoding=\"utf-8\"?>"
                b"<Error><Code>AuthenticationFailed</Code>"
                b"<Message>bad signature</Message></Error>")
        self._send(403, body, {"Content-Type": "application/xml"})
        return False

    def _store(self, container: str) -> _ArchiveStore | None:
        if container != self.emulator.container:
            self._send(404, b"<?xml version=\"1.0\"?><Error><Code>ContainerNotFound</Code></Error>")
            return None
        return self.emulator.store

    # -- verbs -----------------------------------------------------------------

    def do_PUT(self):
        account, container, key, query, path = self._split()
        if not self._auth("PUT", path, query):
            return
        if "restype" in query and query.get("restype", [""])[0] == "service":
            # Set Blob Service Properties (enable versioning)
            self._read_body()
            self.emulator.versioning = True
            self._send(202)
            return
        store = self._store(container)
        if store is None:
            return
        if not key:
            # Create Container
            self._read_body()
            self._send(201)
            return
        body = self._read_body()
        etag, vid, err = store.put(key, body, self.headers.get("If-Match"),
                                  (self.headers.get("If-None-Match") or "") == "*")
        if err:
            self._send(err, b"<?xml version=\"1.0\"?><Error><Code>ConditionNotMet</Code></Error>")
            return
        self._send(201, headers={"ETag": f'"{etag}"', "x-ms-version-id": vid,
                                 "x-ms-version": "2020-12-06"})

    def do_GET(self):
        account, container, key, query, path = self._split()
        if not self._auth("GET", path, query):
            return
        store = self._store(container)
        if store is None:
            return
        if not key:
            # List Blobs
            prefix = query.get("prefix", [""])[0]
            maxresults = int(query.get("maxresults", ["5000"])[0])
            marker = query.get("marker", [None])[0]
            include_versions = "versions" in query.get("include", [""])[0].split(",")
            if include_versions:
                items, next_token = store.list_versions(prefix, maxresults, None)
                # apply marker pagination client-side (dev server: small data)
                if marker:
                    items = [it for it in items
                             if (it[0], it[1]) > (marker, "")]
                    items = items[:maxresults]
                    next_token = None
                parts = ['<?xml version="1.0" encoding="utf-8"?>',
                         "<EnumerationResults>", "<Blobs>"]
                for k, vid, archived, etag, size, latest in items:
                    latest_s = "true" if latest else "false"
                    cur_s = "<IsCurrentVersion>true</IsCurrentVersion>" if latest else ""
                    parts.append(
                        f"<Blob><Name>{saxutils.escape(k)}</Name>"
                        f"<VersionId>{vid}</VersionId>{cur_s}"
                        f"<Properties><Etag>\"{etag}\"</Etag>"
                        f"<Content-Length>{size}</Content-Length></Properties>"
                        f"</Blob>")
                parts.append("</Blobs>")
                if next_token:
                    parts.append(f"<NextMarker>{saxutils.escape(next_token[0])}"
                                 f"_{saxutils.escape(next_token[1])}</NextMarker>")
                parts.append("</EnumerationResults>")
                self._send(200, "".join(parts).encode(),
                           {"Content-Type": "application/xml"})
                return
            items, next_token = store.list(prefix, maxresults, marker)
            parts = ['<?xml version="1.0" encoding="utf-8"?>',
                     "<EnumerationResults>", "<Blobs>"]
            for k, etag, size, vid in items:
                parts.append(
                    f"<Blob><Name>{saxutils.escape(k)}</Name>"
                    f"<IsCurrentVersion>true</IsCurrentVersion>"
                    f"<Properties><Etag>\"{etag}\"</Etag>"
                    f"<Content-Length>{size}</Content-Length></Properties>"
                    f"</Blob>")
            parts.append("</Blobs>")
            if next_token:
                parts.append(f"<NextMarker>{saxutils.escape(next_token)}</NextMarker>")
            parts.append("</EnumerationResults>")
            self._send(200, "".join(parts).encode(),
                       {"Content-Type": "application/xml"})
            return
        version_id = query.get("versionid", [None])[0]
        got = store.get(key, version_id)
        if got is None:
            self._send(404, b"<?xml version=\"1.0\"?><Error><Code>BlobNotFound</Code></Error>")
            return
        data, etag, vid = got
        self._send(200, data, {"ETag": f'"{etag}"', "x-ms-version-id": vid,
                               "Content-Type": "application/octet-stream"})

    def do_HEAD(self):
        account, container, key, query, path = self._split()
        if not self._auth("HEAD", path, query):
            return
        store = self._store(container)
        if store is None:
            return
        version_id = query.get("versionid", [None])[0]
        got = store.get(key, version_id)
        if got is None:
            self._send(404)
            return
        data, etag, vid = got
        self.send_response(200)
        self.send_header("ETag", f'"{etag}"')
        self.send_header("x-ms-version-id", vid)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

    def do_DELETE(self):
        account, container, key, query, path = self._split()
        if not self._auth("DELETE", path, query):
            return
        store = self._store(container)
        if store is None:
            return
        if not key:
            self._send(202)
            return
        status = store.delete(key, self.headers.get("If-Match"),
                              query.get("versionid", [None])[0])
        if status == 202:
            self._send(202)
        else:
            self._send(status, b"<?xml version=\"1.0\"?><Error><Code>BlobNotFound</Code></Error>")


class DevAzureServer:
    """In-process Azure Blob Storage emulator (loopback only)."""

    def __init__(self, root: str, container: str = "dev",
                 account: str = AZURITE_ACCOUNT, key: str = AZURITE_KEY,
                 host: str = "127.0.0.1", port: int = 0,
                 versioning: bool = True):
        self.store = _ArchiveStore(root, container, versioning=versioning)
        self.container = container
        self.versioning = versioning
        self.auth = _AzureAuth(account, key)
        self._httpd = ThreadingHTTPServer((host, port), _AzureHandler)
        self._httpd.daemon_threads = True
        _AzureHandler.emulator = self
        self.host, self.port = self._httpd.server_address[:2]
        self._thread: threading.Thread | None = None

    @property
    def endpoint(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> "DevAzureServer":
        self._thread = threading.Thread(target=self._httpd.serve_forever,
                                        daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def __enter__(self) -> "DevAzureServer":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


# ---------------------------------------------------------------------------
# GCS dev server (GOOG4-HMAC-SHA256 verification)
# ---------------------------------------------------------------------------

class _GCSAuth:
    """Verifies GOOG4-HMAC-SHA256 signatures exactly like GCS."""

    def __init__(self, access_key: str, secret_key: str):
        self.access_key = access_key
        self.secret = secret_key

    def check(self, method: str, path: str, query: dict[str, list[str]],
              headers) -> bool:
        auth = headers.get("Authorization") or ""
        if not auth.startswith("GOOG4-HMAC-SHA256 "):
            return False
        fields = {}
        for part in auth[len("GOOG4-HMAC-SHA256 "):].split(", "):
            k, _, v = part.partition("=")
            fields[k.strip()] = v.strip()
        cred = fields.get("Credential", "")
        parts = cred.split("/")
        if len(parts) != 5 or parts[0] != self.access_key:
            return False
        date_stamp, location, service, terminal = parts[1:]
        if service != "storage" or terminal != "goog4_request":
            return False
        goog_date = headers.get("x-goog-date") or ""
        if not goog_date.startswith(date_stamp):
            return False
        payload_hash = headers.get("x-goog-content-sha256") or ""
        signed_names = [s.strip() for s in
                        fields.get("SignedHeaders", "").split(";")]
        canonical_headers = "".join(
            f"{k}:{' '.join(str(headers.get(k, '')).split())}\n"
            for k in signed_names)
        canon_query = "&".join(
            f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
            for k, v in sorted(
                (k, vs[0]) for k, vs in query.items()))
        canonical = "\n".join([method, path, canon_query, canonical_headers,
                                ";".join(signed_names), payload_hash])
        scope = f"{date_stamp}/{location}/storage/goog4_request"
        string_to_sign = "\n".join(["GOOG4-HMAC-SHA256", goog_date, scope,
                                    hashlib.sha256(canonical.encode()).hexdigest()])
        k_date = hmac.new(("GOOG4" + self.secret).encode(), date_stamp.encode(),
                          hashlib.sha256).digest()
        k_loc = hmac.new(k_date, location.encode(), hashlib.sha256).digest()
        k_svc = hmac.new(k_loc, b"storage", hashlib.sha256).digest()
        k_sign = hmac.new(k_svc, b"goog4_request", hashlib.sha256).digest()
        expected = hmac.new(k_sign, string_to_sign.encode(),
                            hashlib.sha256).hexdigest()
        return hmac.compare_digest(expected, fields.get("Signature", ""))


class _GCSStore(_ArchiveStore):
    """_ArchiveStore with GCS generation numbers as version ids and ETags."""

    def put(self, key: str, data: bytes, if_generation_match: str | None):
        with self.lock:
            cur = self._current(key)
            live = cur is not None and cur != "del"
            if if_generation_match is not None:
                if if_generation_match == "0":
                    if live:
                        return None, None, 412
                else:
                    if not live or cur != if_generation_match:
                        return None, None, 412
            vid = str(int(cur) + 1) if (live and cur.isdigit()) else "1"
            vdir = self._vdir(key)
            os.makedirs(vdir, exist_ok=True)
            tmp = os.path.join(vdir, f"{vid}.tmp-{os.getpid()}")
            with open(tmp, "wb") as f:
                f.write(data)
            os.replace(tmp, os.path.join(vdir, f"{vid}.data"))
            with open(os.path.join(vdir, "current"), "w") as f:
                f.write(vid)
            path = self._obj_path(key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            with open(path + ".tmp", "wb") as f:
                f.write(data)
            os.replace(path + ".tmp", path)
            return vid, vid, None  # etag := generation

    def get(self, key: str, generation: str | None):
        data, _etag, vid = super().get(key, generation) or (None, None, None)
        if data is None:
            return None
        return data, vid, vid

    def delete(self, key: str, if_generation_match: str | None,
               generation: str | None) -> int:
        with self.lock:
            vdir = self._vdir(key)
            if generation is not None:
                vpath = os.path.join(vdir, f"{generation}.data")
                if not os.path.exists(vpath):
                    return 404
                if if_generation_match is not None and \
                        if_generation_match != generation:
                    return 412
                try:
                    os.unlink(vpath)
                except FileNotFoundError:
                    pass
                if self._current(key) == generation:
                    try:
                        os.unlink(os.path.join(vdir, "current"))
                    except FileNotFoundError:
                        pass
                    try:
                        os.unlink(self._obj_path(key))
                    except FileNotFoundError:
                        pass
                return 200
            cur = self._current(key)
            if cur is None or cur == "del":
                return 404
            if if_generation_match is not None and cur != if_generation_match:
                return 412
            vid = str(int(cur) + 1)
            os.makedirs(vdir, exist_ok=True)
            open(os.path.join(vdir, f"{vid}.del"), "w").close()
            try:
                os.unlink(os.path.join(vdir, "current"))
            except FileNotFoundError:
                pass
            try:
                os.unlink(self._obj_path(key))
            except FileNotFoundError:
                pass
            return 200


class _GCSHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"
    emulator: "DevGCSServer" = None  # set by DevGCSServer

    def log_message(self, *args):
        pass

    def _split(self):
        parts = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        path = urllib.parse.unquote(parts.path)
        segs = [s for s in path.split("/") if s]
        bucket = segs[0] if segs else ""
        key = "/".join(segs[1:])
        return bucket, key, query, path

    def _send(self, status: int, body: bytes = b"",
              headers: dict[str, str] | None = None):
        self.send_response(status)
        self.send_header("Content-Length", str(len(body)))
        for k, v in (headers or {}).items():
            self.send_header(k, v)
        self.end_headers()
        if body and self.command != "HEAD":
            self.wfile.write(body)

    def _read_body(self) -> bytes:
        length = int(self.headers.get("Content-Length") or 0)
        return self.rfile.read(length) if length else b""

    def _auth(self, method: str, path: str, query) -> bool:
        if self.emulator.auth.check(method, path, query, self.headers):
            return True
        self._send(403, _error_xml("SignatureDoesNotMatch", "bad signature"))
        return False

    def _store(self, bucket: str) -> _GCSStore | None:
        if bucket != self.emulator.bucket:
            self._send(404, _error_xml("NoSuchBucket", bucket))
            return None
        return self.emulator.store

    @staticmethod
    def _gen_headers(gen: str) -> dict[str, str]:
        return {"x-goog-generation": gen, "x-goog-metageneration": "1"}

    def do_PUT(self):
        bucket, key, query, path = self._split()
        if not self._auth("PUT", path, query):
            return
        if "versioning" in query:
            self._read_body()
            self.emulator.versioning = True
            self._send(200)
            return
        store = self._store(bucket)
        if store is None:
            return
        body = self._read_body()
        if not key:
            self._send(200)  # create bucket (no-op in dev server)
            return
        gen, vid, err = store.put(key, body,
                                  self.headers.get("x-goog-if-generation-match"))
        if err:
            self._send(err, _error_xml("PreconditionFailed", key))
            return
        self._send(200, headers=self._gen_headers(gen))

    def do_GET(self):
        bucket, key, query, path = self._split()
        if not self._auth("GET", path, query):
            return
        store = self._store(bucket)
        if store is None:
            return
        if "versions" in query:
            prefix = query.get("prefix", [""])[0]
            max_keys = int(query.get("max-keys", ["1000"])[0])
            km = query.get("key-marker", [None])[0]
            vm = query.get("version-id-marker", [None])[0]
            token = (km, vm) if (km and vm) else None
            items, next_token = store.list_versions(prefix, max_keys, token)
            parts = ['<?xml version="1.0" encoding="UTF-8"?>',
                     "<ListVersionsResult>"]
            for k, vid, archived, etag, size, latest in items:
                latest_s = "true" if latest else "false"
                parts.append(
                    f"<Version><Key>{saxutils.escape(k)}</Key>"
                    f"<Generation>{vid}</Generation>"
                    f"<IsLatest>{latest_s}</IsLatest>"
                    f"<Size>{size}</Size></Version>")
            if next_token:
                parts.append(f"<NextKeyMarker>{saxutils.escape(next_token[0])}"
                             f"</NextKeyMarker>")
                parts.append(f"<NextVersionIdMarker>{saxutils.escape(next_token[1])}"
                             f"</NextVersionIdMarker>")
            parts.append("<IsTruncated>"
                         f"{'true' if next_token else 'false'}</IsTruncated>")
            parts.append("</ListVersionsResult>")
            self._send(200, "".join(parts).encode(),
                       {"Content-Type": "application/xml"})
            return
        if not key:
            prefix = query.get("prefix", [""])[0]
            max_keys = int(query.get("max-keys", ["1000"])[0])
            token = query.get("key-marker", [None])[0]
            items, next_token = store.list(prefix, max_keys, token)
            parts = ['<?xml version="1.0" encoding="UTF-8"?>',
                     "<ListBucketResult>"]
            for k, etag, size, vid in items:
                parts.append(
                    f"<Contents><Key>{saxutils.escape(k)}</Key>"
                    f"<Generation>{vid}</Generation>"
                    f"<Size>{size}</Size></Contents>")
            parts.append("<IsTruncated>"
                         f"{'true' if next_token else 'false'}</IsTruncated>")
            if next_token:
                parts.append(f"<NextKeyMarker>{saxutils.escape(next_token)}"
                             f"</NextKeyMarker>")
            parts.append("</ListBucketResult>")
            self._send(200, "".join(parts).encode(),
                       {"Content-Type": "application/xml"})
            return
        generation = query.get("generation", [None])[0]
        got = store.get(key, generation)
        if got is None:
            self._send(404, _error_xml("NoSuchKey", key))
            return
        data, etag, gen = got
        self._send(200, data, {**self._gen_headers(gen),
                               "Content-Type": "application/octet-stream"})

    def do_HEAD(self):
        bucket, key, query, path = self._split()
        if not self._auth("HEAD", path, query):
            return
        store = self._store(bucket)
        if store is None:
            return
        generation = query.get("generation", [None])[0]
        got = store.get(key, generation)
        if got is None:
            self._send(404)
            return
        data, etag, gen = got
        self.send_response(200)
        for k, v in self._gen_headers(gen).items():
            self.send_header(k, v)
        self.send_header("Content-Length", str(len(data)))
        self.end_headers()

    def do_DELETE(self):
        bucket, key, query, path = self._split()
        if not self._auth("DELETE", path, query):
            return
        store = self._store(bucket)
        if store is None:
            return
        if not key:
            self._send(204)
            return
        status = store.delete(key,
                              self.headers.get("x-goog-if-generation-match"),
                              query.get("generation", [None])[0])
        if status == 200:
            self._send(204)
        else:
            self._send(status, _error_xml("Error", key))


class DevGCSServer:
    """In-process GCS XML API emulator (loopback only)."""

    def __init__(self, root: str, bucket: str = "dev",
                 access_key: str = GCS_ACCESS_KEY,
                 secret_key: str = GCS_SECRET_KEY,
                 host: str = "127.0.0.1", port: int = 0,
                 versioning: bool = True):
        self.store = _GCSStore(root, bucket, versioning=versioning)
        self.bucket = bucket
        self.versioning = versioning
        self.auth = _GCSAuth(access_key, secret_key)
        self._httpd = ThreadingHTTPServer((host, port), _GCSHandler)
        self._httpd.daemon_threads = True
        _GCSHandler.emulator = self
        self.host, self.port = self._httpd.server_address[:2]
        self._thread: threading.Thread | None = None

    @property
    def endpoint(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> "DevGCSServer":
        self._thread = threading.Thread(target=self._httpd.serve_forever,
                                        daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def __enter__(self) -> "DevGCSServer":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()


class DevS3Server:
    def __init__(self, root: str, bucket: str = "dev", host: str = "127.0.0.1",
                 port: int = 0, versioning: bool = True):
        self.store = _Store(root, bucket, versioning=versioning)
        self._httpd = ThreadingHTTPServer((host, port), _Handler)
        self._httpd.daemon_threads = True
        _Handler.store = self.store
        self.host, self.port = self._httpd.server_address[:2]
        self._thread: threading.Thread | None = None

    @property
    def endpoint(self) -> str:
        return f"http://{self.host}:{self.port}"

    def start(self) -> "DevS3Server":
        self._thread = threading.Thread(target=self._httpd.serve_forever,
                                        daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        self._httpd.shutdown()
        self._httpd.server_close()
        if self._thread is not None:
            self._thread.join(timeout=5)

    def __enter__(self) -> "DevS3Server":
        return self.start()

    def __exit__(self, *exc) -> None:
        self.stop()
