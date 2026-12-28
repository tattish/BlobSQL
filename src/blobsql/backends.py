"""Blob storage backends.

Four implementations behind one interface:

* FileSystemBackend - a local directory, for development and tests. Emulates
  S3 semantics including write-only multiversioning: every PUT creates a new
  immutable version, version-less DELETE creates a delete marker, and a
  specific version can be addressed and permanently deleted.
* S3Backend - any S3-compatible endpoint (path-style addressing), with a
  self-contained SigV4 signer built on the standard library only
  (hmac/hashlib/urllib). Works with Hetzner, OVHcloud, Scaleway, Exoscale,
  or any other S3-compatible European provider.
* AzureBackend - Azure Blob Storage, Shared Key authorization (stdlib only).
  Works against the real Azure service or the Azurite emulator.
* GCSBackend - Google Cloud Storage XML API, GOOG4-HMAC-SHA256
  interoperability authorization (stdlib only). The GCS generation number is
  used as both the version id and the ETag for CAS, so manifest commits map
  onto x-goog-if-generation-match.

Storage model assumed by the engine (all backends provide it):

* Objects are write-only: PUT creates a new version; nothing mutates in place.
* Conditional writes: If-Match (CAS on current ETag), If-None-Match: *
  (create-if-absent). GCS translates these to x-goog-if-generation-match.
* Versioning: get/head/delete accept a version_id; list_versions enumerates
  every version. This is what makes timepoint reads possible: an old manifest
  version is still readable forever.

Note on delete markers: S3 uses explicit delete-marker objects for a
version-less DELETE. Azure and GCS do not - a version-less DELETE simply
archives the current version (it becomes noncurrent), so list_versions()
reports no is_delete_marker entries for those backends. The engine only
relies on get/head raising NotFound for a deleted current version, which all
backends provide.
"""

from __future__ import annotations

import base64
import datetime
import fcntl
import hashlib
import hmac
import json
import os
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import xml.etree.ElementTree as ET
from contextlib import contextmanager
from dataclasses import dataclass


class StorageError(Exception):
    def __init__(self, message: str, status: int | None = None):
        super().__init__(message)
        self.status = status


class PreconditionFailed(StorageError):
    def __init__(self, message: str = "precondition failed"):
        super().__init__(message, status=412)


class NotFound(StorageError):
    def __init__(self, message: str = "not found"):
        super().__init__(message, status=404)


@dataclass
class PutResult:
    etag: str
    version_id: str | None = None


@dataclass
class ObjectInfo:
    key: str
    etag: str
    size: int
    version_id: str | None = None


@dataclass
class VersionInfo:
    key: str
    version_id: str
    etag: str
    size: int
    is_delete_marker: bool
    is_latest: bool


class BlobStore:
    """Minimal S3-flavoured, multiversion-capable object store interface."""

    def get(self, key: str, version_id: str | None = None) -> tuple[bytes, str]:
        raise NotImplementedError

    def head(self, key: str, version_id: str | None = None) -> ObjectInfo:
        raise NotImplementedError

    def put(self, key: str, data: bytes,
            if_match: str | None = None,
            if_none_match: bool = False) -> PutResult:
        """Store data as a NEW immutable version, returning its identity.

        if_match: only write if the current version's ETag matches (CAS).
        if_none_match: only write if no live current version exists (create).
        Raises PreconditionFailed otherwise.
        """
        raise NotImplementedError

    def delete(self, key: str, if_match: str | None = None,
               version_id: str | None = None) -> None:
        """Delete an object.

        Without version_id on a versioned store: S3 creates a delete marker;
        Azure/GCS archive the current version (no live version remains).
        With version_id: permanently deletes that specific version.
        """
        raise NotImplementedError

    def list(self, prefix: str = "") -> list[ObjectInfo]:
        """List current live objects (delete markers excluded)."""
        raise NotImplementedError

    def list_versions(self, prefix: str = "") -> list[VersionInfo]:
        """List every version of every object, newest first."""
        raise NotImplementedError

    def enable_versioning(self) -> None:
        """Enable bucket versioning (no-op where emulated/always-on)."""

    def create_container(self) -> None:
        """Ensure the container/bucket exists (no-op if it does)."""

    def close(self) -> None:
        pass


# ---------------------------------------------------------------------------
# Filesystem backend (emulates write-only multiversion S3)
# ---------------------------------------------------------------------------

class FileSystemBackend(BlobStore):
    """Directory-backed store.

    Current live objects live at <root>/<key>. Every version ever written
    (data and delete markers) lives under <root>/.versions/<key>/<n>.data /
    <n>.del plus a `current` pointer file. Version ids are "v1", "v2", ...
    """

    def __init__(self, root: str):
        self.root = os.path.abspath(root)
        os.makedirs(self.root, exist_ok=True)
        self._locks: dict[str, threading.Lock] = {}
        self._locks_guard = threading.Lock()
        self._vcounter = 0
        self._vcounter_lock = threading.Lock()

    # -- paths ---------------------------------------------------------------

    def _path(self, key: str) -> str:
        path = os.path.abspath(os.path.join(self.root, key))
        if not (path == self.root or path.startswith(self.root + os.sep)):
            raise StorageError(f"key escapes container root: {key}")
        return path

    def _vdir(self, key: str) -> str:
        return os.path.join(self.root, ".versions", *key.split("/"))

    def _current_file(self, key: str) -> str:
        return os.path.join(self._vdir(key), "current")

    def _read_current(self, key: str) -> str | None:
        """Current version id, "del" for a delete marker, None if never written."""
        try:
            with open(self._current_file(key), "r", encoding="ascii") as f:
                return f.read().strip()
        except FileNotFoundError:
            return None

    def _write_current(self, key: str, value: str) -> None:
        """Atomically replace the `current` pointer (temp file + os.replace).

        Lock-free readers then always see a complete old-or-new pointer,
        matching real object stores. A non-atomic truncate+write lets
        concurrent readers see torn pointers (spurious NotFound, stale or
        partial version ids) - the emulator must not be noisier than S3.
        """
        path = self._current_file(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
        try:
            with os.fdopen(fd, "w", encoding="ascii") as f:
                f.write(value)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, path)
        except BaseException:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            raise

    def _is_latest(self, key: str, vid: str, is_marker: bool) -> bool:
        cur = self._read_current(key)
        if is_marker:
            return cur == "del"
        return cur == vid

    def _lock(self, key: str) -> threading.Lock:
        with self._locks_guard:
            lock = self._locks.get(key)
            if lock is None:
                lock = threading.Lock()
                self._locks[key] = lock
            return lock

    def _lock_file(self, key: str) -> str:
        """Path to the cross-process lock file for a key."""
        # lock files live next to the version directory, under a .locks dir
        return os.path.join(self.root, ".locks", *key.split("/")) + ".lock"

    @contextmanager
    def _xlock(self, key: str):
        """Cross-process exclusive lock for a key (flock on a lock file).

        The filesystem backend simulates S3/Azure/GCS conditional-write
        semantics (If-None-Match, If-Match). Real object stores provide
        server-side atomicity for these; the FS backend needs a cross-process
        lock to match. flock(2) is released automatically when the fd closes
        (or the process exits), so a crashed process never holds the lock.
        """
        path = self._lock_file(key)
        os.makedirs(os.path.dirname(path), exist_ok=True)
        fd = os.open(path, os.O_CREAT | os.O_RDWR, 0o644)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            try:
                fcntl.flock(fd, fcntl.LOCK_UN)
            finally:
                os.close(fd)

    def _next_version_id(self) -> str:
        with self._vcounter_lock:
            self._vcounter += 1
            return f"v{self._vcounter}"

    @staticmethod
    def _md5(data: bytes) -> str:
        return hashlib.md5(data).hexdigest()

    # -- BlobStore API ---------------------------------------------------------

    def get(self, key: str, version_id: str | None = None) -> tuple[bytes, str]:
        if version_id is not None:
            marker = os.path.join(self._vdir(key), f"{version_id}.del")
            path = os.path.join(self._vdir(key), f"{version_id}.data")
            if os.path.exists(marker) or not os.path.exists(path):
                raise NotFound(f"{key}@{version_id}")
            with open(path, "rb") as f:
                data = f.read()
            return data, self._md5(data)
        cur = self._read_current(key)
        if cur is None or cur == "del":
            raise NotFound(key)
        try:
            with open(os.path.join(self._vdir(key), f"{cur}.data"), "rb") as f:
                data = f.read()
        except FileNotFoundError:
            raise NotFound(key)
        return data, self._md5(data)

    def head(self, key: str, version_id: str | None = None) -> ObjectInfo:
        if version_id is not None:
            marker = os.path.join(self._vdir(key), f"{version_id}.del")
            path = os.path.join(self._vdir(key), f"{version_id}.data")
            if os.path.exists(marker) or not os.path.exists(path):
                raise NotFound(f"{key}@{version_id}")
            with open(path, "rb") as f:
                data = f.read()
            return ObjectInfo(key, self._md5(data), len(data), version_id)
        cur = self._read_current(key)
        if cur is None or cur == "del":
            raise NotFound(key)
        path = os.path.join(self._vdir(key), f"{cur}.data")
        try:
            with open(path, "rb") as f:
                data = f.read()
        except FileNotFoundError:
            raise NotFound(key)
        return ObjectInfo(key, self._md5(data), len(data), cur)

    def put(self, key: str, data: bytes,
            if_match: str | None = None,
            if_none_match: bool = False) -> PutResult:
        # Cross-process lock for conditional-write atomicity (matches
        # S3/Azure/GCS server-side If-None-Match / If-Match semantics).
        # The per-key threading lock is kept as an inner lock for thread safety.
        with self._xlock(key), self._lock(key):
            cur = self._read_current(key)
            live = cur is not None and cur != "del"
            if if_none_match and live:
                raise PreconditionFailed(f"object exists: {key}")
            if if_match is not None:
                if not live:
                    raise PreconditionFailed(f"object missing: {key}")
                with open(os.path.join(self._vdir(key), f"{cur}.data"), "rb") as f:
                    if self._md5(f.read()) != if_match:
                        raise PreconditionFailed(f"etag mismatch: {key}")
            vid = self._next_version_id()
            vdir = self._vdir(key)
            os.makedirs(vdir, exist_ok=True)
            vpath = os.path.join(vdir, f"{vid}.data")
            fd, tmp = tempfile.mkstemp(dir=vdir, prefix=".tmp-")
            with os.fdopen(fd, "wb") as f:
                f.write(data)
                f.flush()
                os.fsync(f.fileno())
            os.replace(tmp, vpath)
            self._write_current(key, vid)
            # current-object view (what list() enumerates)
            path = self._path(key)
            os.makedirs(os.path.dirname(path), exist_ok=True)
            fd, tmp = tempfile.mkstemp(dir=os.path.dirname(path), prefix=".tmp-")
            with os.fdopen(fd, "wb") as f:
                f.write(data)
            os.replace(tmp, path)
        return PutResult(self._md5(data), vid)

    def delete(self, key: str, if_match: str | None = None,
               version_id: str | None = None) -> None:
        # Cross-process lock for conditional-delete atomicity
        with self._xlock(key), self._lock(key):
            vdir = self._vdir(key)
            if version_id is not None:
                vpath = os.path.join(vdir, f"{version_id}.data")
                marker = os.path.join(vdir, f"{version_id}.del")
                if not os.path.exists(vpath) and not os.path.exists(marker):
                    raise NotFound(f"{key}@{version_id}")
                if if_match is not None:
                    if not os.path.exists(vpath):
                        raise PreconditionFailed(f"delete marker has no etag: {key}@{version_id}")
                    with open(vpath, "rb") as f:
                        if self._md5(f.read()) != if_match:
                            raise PreconditionFailed(f"etag mismatch: {key}@{version_id}")
                for p in (vpath, marker):
                    try:
                        os.unlink(p)
                    except FileNotFoundError:
                        pass
                if self._read_current(key) == version_id:
                    try:
                        os.unlink(self._current_file(key))
                    except FileNotFoundError:
                        pass
                    try:
                        os.unlink(self._path(key))
                    except FileNotFoundError:
                        pass
                return
            cur = self._read_current(key)
            if cur is None:
                raise NotFound(key)
            if if_match is not None:
                if cur == "del":
                    raise PreconditionFailed(f"already deleted: {key}")
                with open(os.path.join(vdir, f"{cur}.data"), "rb") as f:
                    if self._md5(f.read()) != if_match:
                        raise PreconditionFailed(f"etag mismatch: {key}")
            vid = self._next_version_id()
            os.makedirs(vdir, exist_ok=True)
            open(os.path.join(vdir, f"{vid}.del"), "w").close()
            self._write_current(key, "del")
            try:
                os.unlink(self._path(key))
            except FileNotFoundError:
                pass

    def list(self, prefix: str = "") -> list[ObjectInfo]:
        out: list[ObjectInfo] = []
        for dirpath, dirnames, filenames in os.walk(self.root):
            if os.path.abspath(dirpath) == self.root:
                dirnames[:] = [d for d in dirnames
                               if d not in (".versions", ".locks")]
            for fn in filenames:
                if fn.startswith(".tmp-"):
                    continue
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(full, self.root).replace(os.sep, "/")
                if not rel.startswith(prefix):
                    continue
                try:
                    with open(full, "rb") as f:
                        data = f.read()
                except FileNotFoundError:
                    # the live object was deleted (versionless delete removes
                    # the top-level file) between os.walk's readdir and our
                    # open - a concurrent writer's stale-entry cleanup or an
                    # applier's GC. Skip it: it is not a live object.
                    continue
                out.append(ObjectInfo(rel, self._md5(data), len(data),
                                     self._read_current(rel)))
        out.sort(key=lambda o: o.key)
        return out

    def list_versions(self, prefix: str = "") -> list[VersionInfo]:
        vroot = os.path.join(self.root, ".versions")
        out: list[VersionInfo] = []
        if not os.path.isdir(vroot):
            return out
        for dirpath, _dirnames, filenames in os.walk(vroot):
            for fn in filenames:
                if fn in ("current",) or fn.startswith(".tmp-"):
                    continue
                if fn.endswith(".data"):
                    vid, is_marker = fn[:-5], False
                elif fn.endswith(".del"):
                    vid, is_marker = fn[:-4], True
                else:
                    continue
                full = os.path.join(dirpath, fn)
                rel = os.path.relpath(dirpath, vroot).replace(os.sep, "/")
                if not rel.startswith(prefix):
                    continue
                size, etag = 0, ""
                if not is_marker:
                    with open(full, "rb") as f:
                        data = f.read()
                    size, etag = len(data), self._md5(data)
                out.append(VersionInfo(rel, vid, etag, size, is_marker,
                                       self._is_latest(rel, vid, is_marker)))
        out.sort(key=lambda v: (v.key, v.version_id), reverse=True)
        return out

    def enable_versioning(self) -> None:
        pass  # emulated, always on


# ---------------------------------------------------------------------------
# S3 backend (stdlib SigV4)
# ---------------------------------------------------------------------------

def _sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _hmac_sha256(key: bytes, msg: str) -> bytes:
    return hmac.new(key, msg.encode("utf-8"), hashlib.sha256).digest()


def _retry_sleep(attempt: int) -> float:
    return min(0.5 * 2 ** attempt, 8.0)


@dataclass
class S3Config:
    endpoint: str            # e.g. https://s3.eu-central-1.hetzner.cloud  (or http://127.0.0.1:9000)
    bucket: str
    access_key: str
    secret_key: str
    region: str = "us-east-1"
    path_style: bool = True  # required by most non-AWS providers


class S3Backend(BlobStore):
    def __init__(self, config: S3Config, timeout: float = 60.0,
                 max_retries: int = 5):
        self.cfg = config
        self.timeout = timeout
        self.max_retries = max_retries
        self._endpoint = config.endpoint.rstrip("/")

    # -- signing ---------------------------------------------------------------

    def _sign(self, method: str, path: str, query: dict[str, str],
              headers: dict[str, str], payload_hash: str,
              now: tuple[str, str] | None = None) -> dict[str, str]:
        amz_date, date_stamp = now or _amz_dates()
        headers = dict(headers)
        headers["host"] = urllib.parse.urlsplit(self._endpoint).netloc
        headers["x-amz-date"] = amz_date
        headers["x-amz-content-sha256"] = payload_hash
        signed = sorted((k.lower(), " ".join(str(v).split()))
                        for k, v in headers.items())
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in signed)
        signed_names = ";".join(k for k, _ in signed)
        canon_query = "&".join(
            f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
            for k, v in sorted(query.items()))
        canonical = "\n".join([method, path, canon_query, canonical_headers,
                               signed_names, payload_hash])
        scope = f"{date_stamp}/{self.cfg.region}/s3/aws4_request"
        string_to_sign = "\n".join(["AWS4-HMAC-SHA256", amz_date, scope,
                                    _sha256_hex(canonical.encode())])
        k_date = _hmac_sha256(("AWS4" + self.cfg.secret_key).encode(), date_stamp)
        k_region = _hmac_sha256(k_date, self.cfg.region)
        k_service = _hmac_sha256(k_region, "s3")
        k_signing = _hmac_sha256(k_service, "aws4_request")
        signature = hmac.new(k_signing, string_to_sign.encode(),
                             hashlib.sha256).hexdigest()
        headers["authorization"] = (
            f"AWS4-HMAC-SHA256 Credential={self.cfg.access_key}/{scope}, "
            f"SignedHeaders={signed_names}, Signature={signature}")
        return headers

    # -- request plumbing --------------------------------------------------------

    def _url(self, key: str, query: dict[str, str] | None = None) -> tuple[str, str]:
        quoted = "/".join(urllib.parse.quote(part, safe="")
                          for part in key.split("/"))
        if self.cfg.path_style:
            path = f"/{self.cfg.bucket}/{quoted}" if quoted else f"/{self.cfg.bucket}"
        else:
            host = urllib.parse.urlsplit(self._endpoint)
            path = f"/{quoted}" if quoted else "/"
            netloc = f"{self.cfg.bucket}.{host.netloc}"
            return f"{host.scheme}://{netloc}{path}", path
        qs = ""
        if query:
            qs = "?" + "&".join(f"{k}={urllib.parse.quote(v, safe='')}"
                                for k, v in query.items())
        return f"{self._endpoint}{path}{qs}", path

    def _request(self, method: str, key: str, data: bytes | None = None,
                 headers: dict[str, str] | None = None,
                 query: dict[str, str] | None = None):
        url, path = self._url(key, query)
        payload = data or b""
        payload_hash = _sha256_hex(payload)
        hdrs = self._sign(method, path, query or {}, headers or {}, payload_hash)
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            req = urllib.request.Request(url, data=payload if method in ("PUT", "POST") else None,
                                         method=method)
            for k, v in hdrs.items():
                req.add_header(k, v)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.status, resp.read(), resp.headers
            except urllib.error.HTTPError as e:
                body = e.read()
                if e.code == 404:
                    raise NotFound(key) from e
                if e.code == 405:
                    # GET/HEAD on a delete-marker version
                    raise NotFound(f"{key} (delete marker)") from e
                if e.code == 412:
                    raise PreconditionFailed(f"precondition failed: {key}") from e
                if e.code == 403 and attempt < self.max_retries:
                    last_exc = StorageError(f"403 on {method} {key}: {body[:200]!r}", 403)
                    time.sleep(_retry_sleep(attempt))
                    continue
                if e.code >= 500 or e.code == 429:
                    if attempt < self.max_retries:
                        time.sleep(_retry_sleep(attempt))
                        continue
                raise StorageError(f"S3 {method} {key} -> {e.code}: {body[:300]!r}", e.code) from e
            except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
                last_exc = StorageError(f"network error on {method} {key}: {e}")
                if attempt < self.max_retries:
                    time.sleep(_retry_sleep(attempt))
                    continue
                raise last_exc from e
        raise last_exc or StorageError("unreachable")

    # -- BlobStore API -----------------------------------------------------------

    def get(self, key: str, version_id: str | None = None) -> tuple[bytes, str]:
        query = {"versionId": version_id} if version_id else None
        _status, body, hdrs = self._request("GET", key, query=query)
        etag = hdrs.get("ETag", "").strip('"')
        return body, etag

    def head(self, key: str, version_id: str | None = None) -> ObjectInfo:
        query = {"versionId": version_id} if version_id else None
        _status, _body, hdrs = self._request("HEAD", key, query=query)
        etag = hdrs.get("ETag", "").strip('"')
        size = int(hdrs.get("Content-Length", "0"))
        return ObjectInfo(key, etag, size, hdrs.get("x-amz-version-id"))

    def put(self, key: str, data: bytes,
            if_match: str | None = None,
            if_none_match: bool = False) -> PutResult:
        headers: dict[str, str] = {}
        if if_match is not None:
            headers["if-match"] = if_match
        if if_none_match:
            headers["if-none-match"] = "*"
        _status, _body, hdrs = self._request("PUT", key, data=data, headers=headers)
        return PutResult(hdrs.get("ETag", "").strip('"'),
                         hdrs.get("x-amz-version-id"))

    def delete(self, key: str, if_match: str | None = None,
               version_id: str | None = None) -> None:
        headers = {}
        if if_match is not None:
            headers["if-match"] = if_match
        query = {"versionId": version_id} if version_id else None
        try:
            self._request("DELETE", key, headers=headers, query=query)
        except NotFound:
            raise NotFound(key)

    def list(self, prefix: str = "") -> list[ObjectInfo]:
        out: list[ObjectInfo] = []
        token: str | None = None
        while True:
            query = {"list-type": "2", "prefix": prefix, "encoding-type": "url"}
            if token:
                query["continuation-token"] = token
            _status, body, _hdrs = self._request("GET", "", query=query)
            root = ET.fromstring(body)
            ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
            for c in root.findall(f"{ns}Contents"):
                out.append(ObjectInfo(
                    urllib.parse.unquote(c.findtext(f"{ns}Key", "")),
                    (c.findtext(f"{ns}ETag", "") or "").strip('"'),
                    int(c.findtext(f"{ns}Size", "0")),
                    c.findtext(f"{ns}VersionId")))
            truncated = root.findtext(f"{ns}IsTruncated", "false") == "true"
            tok = root.findtext(f"{ns}NextContinuationToken")
            token = urllib.parse.unquote(tok) if tok else None
            if not truncated or not token:
                break
        out.sort(key=lambda o: o.key)
        return out

    def list_versions(self, prefix: str = "") -> list[VersionInfo]:
        out: list[VersionInfo] = []
        token: tuple[str, str] | None = None
        while True:
            query = {"versions": "", "prefix": prefix, "encoding-type": "url"}
            if token:
                query["key-marker"] = token[0]
                query["version-id-marker"] = token[1]
            _status, body, _hdrs = self._request("GET", "", query=query)
            root = ET.fromstring(body)
            ns = "{http://s3.amazonaws.com/doc/2006-03-01/}"
            for c in root.findall(f"{ns}Version"):
                out.append(VersionInfo(
                    urllib.parse.unquote(c.findtext(f"{ns}Key", "")),
                    c.findtext(f"{ns}VersionId", ""),
                    (c.findtext(f"{ns}ETag", "") or "").strip('"'),
                    int(c.findtext(f"{ns}Size", "0")),
                    False,
                    (c.findtext(f"{ns}IsLatest", "") or "") == "true"))
            for c in root.findall(f"{ns}DeleteMarker"):
                out.append(VersionInfo(
                    urllib.parse.unquote(c.findtext(f"{ns}Key", "")),
                    c.findtext(f"{ns}VersionId", ""),
                    "", 0, True,
                    (c.findtext(f"{ns}IsLatest", "") or "") == "true"))
            truncated = root.findtext(f"{ns}IsTruncated", "false") == "true"
            key_marker = root.findtext(f"{ns}NextKeyMarker")
            marker = urllib.parse.unquote(key_marker) if key_marker else None
            vm = root.findtext(f"{ns}NextVersionIdMarker")
            token = (marker, vm) if (marker and vm) else None
            if not truncated or not token:
                break
        return out

    def enable_versioning(self) -> None:
        body = (b'<VersioningConfiguration xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                b"<Status>Enabled</Status></VersioningConfiguration>")
        self._request("PUT", "", data=body, query={"versioning": ""})

    def create_container(self) -> None:
        try:
            self._request("PUT", "")
        except StorageError as e:
            if e.status not in (409, None):
                raise


# ---------------------------------------------------------------------------
# Azure Blob Storage backend (Shared Key authorization, stdlib only)
# ---------------------------------------------------------------------------

_AZURE_API_VERSION = "2020-12-06"


@dataclass
class AzureConfig:
    account: str                      # storage account name
    key: str                          # base64 account key
    container: str
    endpoint: str = "https://{account}.blob.core.windows.net"
    path_style: bool = False         # True for Azurite/emulators: http://host:10000/<account>/...


class AzureBackend(BlobStore):
    """Azure Blob Storage via the REST API with Shared Key signing.

    ETag semantics: Azure ETags are quoted opaque version tokens
    ("0x8CB..."); they change on every write and are used purely for
    If-Match CAS - never for content verification (the engine verifies
    content by md5 against the block id).
    """

    def __init__(self, config: AzureConfig, timeout: float = 60.0,
                 max_retries: int = 5):
        self.cfg = config
        self.timeout = timeout
        self.max_retries = max_retries
        self._endpoint = config.endpoint.format(account=config.account).rstrip("/")
        self._key_bytes = base64.b64decode(config.key)

    # -- signing ---------------------------------------------------------------

    @staticmethod
    def _rfc1123_gmt() -> str:
        return datetime.datetime.now(datetime.timezone.utc).strftime(
            "%a, %d %b %Y %H:%M:%S GMT")

    @staticmethod
    def _normalize_query_value(value: str) -> str:
        """Canonicalized-resource query values are the URL-DECODED parameter
        values; our query dict already holds decoded values, so use as-is."""
        return value

    def _canonical_resource(self, path: str, query: dict[str, list[str]]) -> str:
        """/accountname/<path> plus sorted, lowercased query params."""
        if self.cfg.path_style:
            # path already starts with /<account>/...
            account_path = path
        else:
            account_path = f"/{self.cfg.account}{path}"
        canon = account_path
        for name in sorted(k.lower() for k in query):
            values = sorted(self._normalize_query_value(v)
                            for v in query[name])
            canon += f"\n{name}:{','.join(values)}"
        return canon

    def _string_to_sign(self, method: str, path: str,
                        query: dict[str, list[str]],
                        headers: dict[str, str], content_length: int,
                        now: str | None = None) -> str:
        """Shared Key StringToSign (service version 2015-02-21+):

            VERB, Content-Encoding, Content-Language, Content-Length,
            Content-MD5, Content-Type, Date, If-Modified-Since, If-Match,
            If-None-Match, If-Unmodified-Since, Range (one per line),
            then CanonicalizedHeaders, then CanonicalizedResource.

        Content-Length is the empty string when zero (not "0"); Date is empty
        because x-ms-date is sent. All x-ms-* headers (including x-ms-date and
        x-ms-version) are canonicalized and signed.
        """
        hdrs = {k.lower(): str(v).strip() for k, v in headers.items()}
        hdrs["x-ms-date"] = now or self._rfc1123_gmt()
        hdrs["x-ms-version"] = _AZURE_API_VERSION
        ms_headers = {k: " ".join(v.split()) for k, v in hdrs.items()
                      if k.startswith("x-ms-")}
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in sorted(ms_headers.items()))
        content_length_field = str(content_length) if content_length > 0 else ""
        return "\n".join([
            method.upper(),
            hdrs.get("content-encoding", ""),
            hdrs.get("content-language", ""),
            content_length_field,
            hdrs.get("content-md5", ""),
            hdrs.get("content-type", ""),
            "",  # Date: empty, x-ms-date is used instead
            hdrs.get("if-modified-since", ""),
            hdrs.get("if-match", ""),
            hdrs.get("if-none-match", ""),
            hdrs.get("if-unmodified-since", ""),
            hdrs.get("range", ""),
        ]) + "\n" + canonical_headers + self._canonical_resource(path, query)

    def _sign(self, method: str, path: str, query: dict[str, list[str]],
              headers: dict[str, str], content_length: int,
              now: str | None = None) -> dict[str, str]:
        string_to_sign = self._string_to_sign(method, path, query, headers,
                                              content_length, now)
        signature = base64.b64encode(
            hmac.new(self._key_bytes, string_to_sign.encode("utf-8"),
                     hashlib.sha256).digest()).decode("ascii")
        out = dict(headers)
        out["x-ms-date"] = now or self._rfc1123_gmt()
        out["x-ms-version"] = _AZURE_API_VERSION
        out["authorization"] = f"SharedKey {self.cfg.account}:{signature}"
        return out

    # -- request plumbing --------------------------------------------------------

    def _url(self, key: str, query: dict[str, str] | None = None) -> tuple[str, str]:
        quoted = "/".join(urllib.parse.quote(part, safe="")
                          for part in key.split("/"))
        if self.cfg.path_style:
            path = f"/{self.cfg.account}/{self.cfg.container}"
            if quoted:
                path += f"/{quoted}"
        else:
            path = f"/{self.cfg.container}"
            if quoted:
                path += f"/{quoted}"
        qs = ""
        if query:
            qs = "?" + "&".join(f"{k}={urllib.parse.quote(v, safe='')}"
                                for k, v in query.items())
        return f"{self._endpoint}{path}{qs}", path

    def _request(self, method: str, key: str, data: bytes | None = None,
                 headers: dict[str, str] | None = None,
                 query: dict[str, str] | None = None,
                 path_override: str | None = None):
        url, path = self._url(key, query)
        if path_override is not None:
            # service-level call (e.g. Set Blob Service Properties): sign and
            # send the account root instead of the container path
            path = path_override
            qs = ""
            if query:
                qs = "?" + "&".join(f"{k}={urllib.parse.quote(v, safe='')}"
                                    for k, v in query.items())
            url = f"{self._endpoint}{path}{qs}"
        payload = data or b""
        # group query params for canonicalization (values are single here)
        grouped: dict[str, list[str]] = {}
        for k, v in (query or {}).items():
            grouped.setdefault(k, []).append(v)
        hdrs_in = dict(headers or {})
        if method in ("PUT", "POST"):
            # urllib would otherwise add Content-Type: application/x-www-form-urlencoded,
            # which Shared Key signs - so set it explicitly and sign the same value.
            hdrs_in.setdefault("Content-Type", "application/octet-stream")
        hdrs = self._sign(method, path, grouped, hdrs_in, len(payload))
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            req = urllib.request.Request(
                url, data=payload if method in ("PUT", "POST") else None,
                method=method)
            for k, v in hdrs.items():
                req.add_header(k, v)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.status, resp.read(), resp.headers
            except urllib.error.HTTPError as e:
                body = e.read()
                if e.code == 404:
                    raise NotFound(key) from e
                if e.code == 412:
                    raise PreconditionFailed(f"precondition failed: {key}") from e
                if e.code == 403 and attempt < self.max_retries:
                    last_exc = StorageError(f"403 on {method} {key}: {body[:200]!r}", 403)
                    time.sleep(_retry_sleep(attempt))
                    continue
                if e.code >= 500 or e.code == 429:
                    if attempt < self.max_retries:
                        time.sleep(_retry_sleep(attempt))
                        continue
                raise StorageError(f"Azure {method} {key} -> {e.code}: {body[:300]!r}", e.code) from e
            except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
                last_exc = StorageError(f"network error on {method} {key}: {e}")
                if attempt < self.max_retries:
                    time.sleep(_retry_sleep(attempt))
                    continue
                raise last_exc from e
        raise last_exc or StorageError("unreachable")

    # -- BlobStore API -----------------------------------------------------------

    @staticmethod
    def _unquote_etag(value: str | None) -> str:
        return (value or "").strip('"')

    def get(self, key: str, version_id: str | None = None) -> tuple[bytes, str]:
        query = {"versionid": version_id} if version_id else None
        _status, body, hdrs = self._request("GET", key, query=query)
        return body, self._unquote_etag(hdrs.get("ETag"))

    def head(self, key: str, version_id: str | None = None) -> ObjectInfo:
        query = {"versionid": version_id} if version_id else None
        _status, _body, hdrs = self._request("HEAD", key, query=query)
        return ObjectInfo(key, self._unquote_etag(hdrs.get("ETag")),
                          int(hdrs.get("Content-Length", "0")),
                          hdrs.get("x-ms-version-id"))

    def put(self, key: str, data: bytes,
            if_match: str | None = None,
            if_none_match: bool = False) -> PutResult:
        headers: dict[str, str] = {"x-ms-blob-type": "BlockBlob"}
        if if_match is not None:
            headers["if-match"] = f'"{if_match}"' if not if_match.startswith('"') else if_match
        if if_none_match:
            headers["if-none-match"] = "*"
        _status, _body, hdrs = self._request("PUT", key, data=data, headers=headers)
        return PutResult(self._unquote_etag(hdrs.get("ETag")),
                         hdrs.get("x-ms-version-id"))

    def delete(self, key: str, if_match: str | None = None,
               version_id: str | None = None) -> None:
        headers = {}
        if if_match is not None:
            headers["if-match"] = f'"{if_match}"' if not if_match.startswith('"') else if_match
        query = {"versionid": version_id} if version_id else None
        self._request("DELETE", key, headers=headers, query=query)

    def _list_blobs(self, prefix: str, include_versions: bool) -> list[dict]:
        """Raw blob entries from List Blobs, following marker pagination.

        Each entry: {name, etag, size, version_id, is_current}.
        """
        out: list[dict] = []
        marker: str | None = None
        while True:
            query: dict[str, str] = {
                "restype": "container", "comp": "list",
                "prefix": prefix, "maxresults": "5000",
            }
            if include_versions:
                query["include"] = "versions"
            if marker:
                query["marker"] = marker
            _status, body, _hdrs = self._request("GET", "", query=query)
            root = ET.fromstring(body)
            blobs = root.find("Blobs")
            if blobs is not None:
                for blob in blobs.findall("Blob"):
                    props = blob.find("Properties")
                    if props is None:
                        continue
                    out.append({
                        "name": blob.findtext("Name", ""),
                        "etag": self._unquote_etag(props.findtext("Etag")),
                        "size": int(props.findtext("Content-Length", "0")),
                        "version_id": blob.findtext("VersionId"),
                        "is_current": (blob.findtext("IsCurrentVersion") or "") == "true",
                    })
            next_marker = root.findtext("NextMarker")
            marker = next_marker or None
            if not marker:
                break
        return out

    def list(self, prefix: str = "") -> list[ObjectInfo]:
        out = [ObjectInfo(e["name"], e["etag"], e["size"], e["version_id"])
               for e in self._list_blobs(prefix, include_versions=True)
               if e["is_current"]]
        out.sort(key=lambda o: o.key)
        return out

    def list_versions(self, prefix: str = "") -> list[VersionInfo]:
        out = [VersionInfo(e["name"], e["version_id"], e["etag"], e["size"],
                           False, e["is_current"])
               for e in self._list_blobs(prefix, include_versions=True)]
        out.sort(key=lambda v: (v.key, v.version_id), reverse=True)
        return out

    def enable_versioning(self) -> None:
        body = (b"<?xml version=\"1.0\" encoding=\"utf-8\"?>"
                b"<StorageServiceProperties>"
                b"<Versioning><Enabled>true</Enabled></Versioning>"
                b"</StorageServiceProperties>")
        # service-level call: account root, not the container path
        root = f"/{self.cfg.account}" if self.cfg.path_style else "/"
        self._request("PUT", "", data=body,
                      query={"restype": "service", "comp": "properties"},
                      path_override=root)

    def create_container(self) -> None:
        try:
            self._request("PUT", "", query={"restype": "container"})
        except StorageError as e:
            # 409 ContainerAlreadyExists
            if e.status not in (409, None):
                raise


# ---------------------------------------------------------------------------
# Google Cloud Storage backend (XML API, GOOG4-HMAC-SHA256, stdlib only)
# ---------------------------------------------------------------------------

@dataclass
class GCSConfig:
    bucket: str
    access_key: str                   # HMAC access key id (GOOG...)
    secret_key: str                   # HMAC secret (used raw, NOT base64-decoded)
    endpoint: str = "https://storage.googleapis.com"
    location: str = "auto"            # accepted by GCS in the credential scope


class GCSBackend(BlobStore):
    """Google Cloud Storage via the XML API with HMAC interoperability auth.

    GCS has no ETag-based write preconditions, but every object version has a
    monotonically increasing *generation* number, and
    x-goog-if-generation-match performs exactly the CAS the engine needs.
    We therefore report etag := the generation number (as a string) and use
    version_id := generation. This keeps manifest commit CAS stateless and
    correct across processes: the ETag the engine remembers is the generation
    it last observed, and the next commit succeeds only if nothing newer was
    written in between.
    """

    def __init__(self, config: GCSConfig, timeout: float = 60.0,
                 max_retries: int = 5):
        self.cfg = config
        self.timeout = timeout
        self.max_retries = max_retries
        self._endpoint = config.endpoint.rstrip("/")

    # -- signing ---------------------------------------------------------------

    def _sign(self, method: str, path: str, query: dict[str, str],
              headers: dict[str, str], payload: bytes,
              now: tuple[str, str] | None = None) -> dict[str, str]:
        """GOOG4-HMAC-SHA256 Authorization header (SigV4-flavoured)."""
        goog_date, date_stamp = now or _goog_dates()
        payload_hash = _sha256_hex(payload)
        headers = dict(headers)
        headers["host"] = urllib.parse.urlsplit(self._endpoint).netloc
        headers["x-goog-date"] = goog_date
        headers["x-goog-content-sha256"] = payload_hash
        signed = sorted((k.lower(), " ".join(str(v).split()))
                        for k, v in headers.items())
        canonical_headers = "".join(f"{k}:{v}\n" for k, v in signed)
        signed_names = ";".join(k for k, _ in signed)
        canon_query = "&".join(
            f"{urllib.parse.quote(k, safe='')}={urllib.parse.quote(v, safe='')}"
            for k, v in sorted(query.items()))
        canonical = "\n".join([method, path, canon_query, canonical_headers,
                               signed_names, payload_hash])
        scope = f"{date_stamp}/{self.cfg.location}/storage/goog4_request"
        string_to_sign = "\n".join(["GOOG4-HMAC-SHA256", goog_date, scope,
                                    _sha256_hex(canonical.encode())])
        # GCS HMAC secrets are used raw (unlike AWS/Azure keys).
        k_date = _hmac_sha256(("GOOG4" + self.cfg.secret_key).encode(), date_stamp)
        k_location = _hmac_sha256(k_date, self.cfg.location)
        k_service = _hmac_sha256(k_location, "storage")
        k_signing = _hmac_sha256(k_service, "goog4_request")
        signature = hmac.new(k_signing, string_to_sign.encode(),
                             hashlib.sha256).hexdigest()
        headers["authorization"] = (
            f"GOOG4-HMAC-SHA256 Credential={self.cfg.access_key}/{scope}, "
            f"SignedHeaders={signed_names}, Signature={signature}")
        return headers

    # -- request plumbing --------------------------------------------------------

    def _url(self, key: str, query: dict[str, str] | None = None) -> tuple[str, str]:
        quoted = "/".join(urllib.parse.quote(part, safe="")
                          for part in key.split("/"))
        path = f"/{self.cfg.bucket}"
        if quoted:
            path += f"/{quoted}"
        qs = ""
        if query:
            qs = "?" + "&".join(f"{k}={urllib.parse.quote(v, safe='')}"
                                for k, v in query.items())
        return f"{self._endpoint}{path}{qs}", path

    def _request(self, method: str, key: str, data: bytes | None = None,
                 headers: dict[str, str] | None = None,
                 query: dict[str, str] | None = None):
        url, path = self._url(key, query)
        payload = data or b""
        hdrs = self._sign(method, path, query or {}, headers or {}, payload)
        last_exc: Exception | None = None
        for attempt in range(self.max_retries + 1):
            req = urllib.request.Request(
                url, data=payload if method in ("PUT", "POST") else None,
                method=method)
            for k, v in hdrs.items():
                req.add_header(k, v)
            try:
                with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                    return resp.status, resp.read(), resp.headers
            except urllib.error.HTTPError as e:
                body = e.read()
                if e.code == 404:
                    raise NotFound(key) from e
                if e.code == 412:
                    raise PreconditionFailed(f"precondition failed: {key}") from e
                if e.code == 403 and attempt < self.max_retries:
                    last_exc = StorageError(f"403 on {method} {key}: {body[:200]!r}", 403)
                    time.sleep(_retry_sleep(attempt))
                    continue
                if e.code >= 500 or e.code == 429:
                    if attempt < self.max_retries:
                        time.sleep(_retry_sleep(attempt))
                        continue
                raise StorageError(f"GCS {method} {key} -> {e.code}: {body[:300]!r}", e.code) from e
            except (urllib.error.URLError, ConnectionError, TimeoutError) as e:
                last_exc = StorageError(f"network error on {method} {key}: {e}")
                if attempt < self.max_retries:
                    time.sleep(_retry_sleep(attempt))
                    continue
                raise last_exc from e
        raise last_exc or StorageError("unreachable")

    # -- BlobStore API -----------------------------------------------------------

    def get(self, key: str, version_id: str | None = None) -> tuple[bytes, str]:
        query = {"generation": version_id} if version_id else None
        _status, body, hdrs = self._request("GET", key, query=query)
        # etag reported to callers is the generation number (CAS token)
        return body, hdrs.get("x-goog-generation", "")

    def head(self, key: str, version_id: str | None = None) -> ObjectInfo:
        query = {"generation": version_id} if version_id else None
        _status, _body, hdrs = self._request("HEAD", key, query=query)
        return ObjectInfo(key, hdrs.get("x-goog-generation", ""),
                          int(hdrs.get("Content-Length", "0")),
                          hdrs.get("x-goog-generation"))

    def put(self, key: str, data: bytes,
            if_match: str | None = None,
            if_none_match: bool = False) -> PutResult:
        headers: dict[str, str] = {}
        if if_none_match:
            # succeed only if no live version exists
            headers["x-goog-if-generation-match"] = "0"
        elif if_match is not None:
            headers["x-goog-if-generation-match"] = if_match
        _status, _body, hdrs = self._request("PUT", key, data=data, headers=headers)
        generation = hdrs.get("x-goog-generation", "")
        return PutResult(generation, generation)

    def delete(self, key: str, if_match: str | None = None,
               version_id: str | None = None) -> None:
        headers = {}
        if if_match is not None:
            headers["x-goog-if-generation-match"] = if_match
        query = {"generation": version_id} if version_id else None
        self._request("DELETE", key, headers=headers, query=query)

    def list(self, prefix: str = "") -> list[ObjectInfo]:
        out: list[ObjectInfo] = []
        token: str | None = None
        while True:
            query = {"prefix": prefix, "max-keys": "1000"}
            if token:
                query["key-marker"] = token
            _status, body, _hdrs = self._request("GET", "", query=query)
            root = ET.fromstring(body)
            for c in root.findall("Contents"):
                name = c.findtext("Key", "")
                gen = c.findtext("Generation", "")
                out.append(ObjectInfo(name, gen,
                                     int(c.findtext("Size", "0")), gen))
            truncated = (root.findtext("IsTruncated") or "") == "true"
            marker = root.findtext("NextKeyMarker")
            token = marker or None
            if not truncated or not token:
                break
        out.sort(key=lambda o: o.key)
        return out

    def list_versions(self, prefix: str = "") -> list[VersionInfo]:
        out: list[VersionInfo] = []
        token: tuple[str, str] | None = None
        while True:
            query = {"versions": "", "prefix": prefix, "max-keys": "1000"}
            if token:
                query["key-marker"] = token[0]
                query["version-id-marker"] = token[1]
            _status, body, _hdrs = self._request("GET", "", query=query)
            root = ET.fromstring(body)
            for c in root.findall("Version"):
                name = c.findtext("Key", "")
                gen = c.findtext("Generation", "")
                out.append(VersionInfo(
                    name, gen, gen,
                    int(c.findtext("Size", "0")),
                    False,  # GCS has no delete markers
                    (c.findtext("IsLatest") or "") == "true"))
            truncated = (root.findtext("IsTruncated") or "") == "true"
            marker = root.findtext("NextKeyMarker")
            vm = root.findtext("NextVersionIdMarker")
            token = (marker, vm) if (marker and vm) else None
            if not truncated or not token:
                break
        return out

    def enable_versioning(self) -> None:
        body = (b"<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                b"<VersioningConfiguration>"
                b"<Status>Enabled</Status></VersioningConfiguration>")
        self._request("PUT", "", data=body, query={"versioning": ""})

    def create_container(self) -> None:
        try:
            self._request("PUT", "")
        except StorageError as e:
            # 409 BucketAlreadyExists / BucketAlreadyOwnedByYou
            if e.status not in (409, None):
                raise


def _amz_dates() -> tuple[str, str]:
    now = time.gmtime()
    return (time.strftime("%Y%m%dT%H%M%SZ", now),
            time.strftime("%Y%m%d", now))


def _goog_dates() -> tuple[str, str]:
    now = time.gmtime()
    return (time.strftime("%Y%m%dT%H%M%SZ", now),
            time.strftime("%Y%m%d", now))


def store_from_uri(uri: str, **kwargs) -> BlobStore:
    """Build a backend from a URI:

        fs:///path/to/dir
        s3://bucket?endpoint=https%3A%2F%2Fs3.example.cloud&region=eu-central-1
             &access_key=...&secret_key=...
        az://container?account=myaccount&key=<base64 account key>
             [&endpoint=https%3A%2F%2F...&path_style=true]
        gs://bucket?access_key=GOOG...&secret_key=...
             [&endpoint=https%3A%2F%2Fstorage.googleapis.com&location=auto]
    """
    parsed = urllib.parse.urlsplit(uri)
    if parsed.scheme == "fs":
        return FileSystemBackend(urllib.parse.unquote(parsed.path))
    if parsed.scheme == "s3":
        q = urllib.parse.parse_qs(parsed.query)
        cfg = S3Config(
            endpoint=q["endpoint"][0],
            bucket=parsed.netloc or parsed.path.lstrip("/").split("/")[0],
            access_key=q["access_key"][0],
            secret_key=q["secret_key"][0],
            region=q.get("region", ["us-east-1"])[0],
        )
        return S3Backend(cfg, **kwargs)
    if parsed.scheme == "az":
        q = urllib.parse.parse_qs(parsed.query)
        cfg = AzureConfig(
            account=q["account"][0],
            key=q["key"][0],
            container=parsed.netloc or parsed.path.lstrip("/").split("/")[0],
            endpoint=q.get("endpoint", ["https://{account}.blob.core.windows.net"])[0],
            path_style=q.get("path_style", ["false"])[0].lower() in ("1", "true", "yes"),
        )
        return AzureBackend(cfg, **kwargs)
    if parsed.scheme == "gs":
        q = urllib.parse.parse_qs(parsed.query)
        cfg = GCSConfig(
            bucket=parsed.netloc or parsed.path.lstrip("/").split("/")[0],
            access_key=q["access_key"][0],
            secret_key=q["secret_key"][0],
            endpoint=q.get("endpoint", ["https://storage.googleapis.com"])[0],
            location=q.get("location", ["auto"])[0],
        )
        return GCSBackend(cfg, **kwargs)
    raise StorageError(f"unsupported storage uri scheme: {parsed.scheme}")


def config_from_json_file(path: str) -> str:
    """Read a JSON config file with {"store": "<uri>", ...} and return the uri."""
    with open(path, "r", encoding="utf-8") as f:
        cfg = json.load(f)
    return cfg["store"]
