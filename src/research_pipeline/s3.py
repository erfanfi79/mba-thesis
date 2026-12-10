"""Anonymous S3 discovery and byte-exact conditional reads (no AWS credentials)."""
from __future__ import annotations

import time
from dataclasses import dataclass
from http.client import IncompleteRead
from urllib.error import HTTPError, URLError
from urllib.parse import quote, urlencode
from urllib.request import Request, urlopen
from xml.etree import ElementTree as ET


@dataclass(frozen=True)
class Object:
    key: str
    size: int
    etag: str
    last_modified: str
    group: str


class PublicS3:
    def __init__(self, bucket: str, prefix: str):
        self.bucket = bucket
        self.prefix = prefix
        self.endpoint = f"https://{bucket}.s3.amazonaws.com/"

    @staticmethod
    def _read(request: Request, limit: int, expected_range: str | None = None,
              etag: str | None = None) -> bytes:
        for attempt in range(3):
            try:
                with urlopen(request, timeout=30) as response:
                    if expected_range and (response.status != 206 or
                                           response.headers.get("Content-Range") != expected_range):
                        raise ValueError("S3 did not honor requested byte range")
                    if etag and response.headers.get("ETag") != etag:
                        raise ValueError("ETag differs from inventory")
                    body = response.read(limit + 1)
                    if len(body) > limit:
                        raise ValueError("Response exceeds the byte limit")
                    return body
            except (URLError, TimeoutError, IncompleteRead) as exc:
                if isinstance(exc, HTTPError) and exc.code not in {429, 500, 502, 503, 504}:
                    raise
                if attempt == 2:
                    raise
                time.sleep(2**attempt)
        raise AssertionError("unreachable")

    def inventory(self, page_size: int = 1000) -> list[Object]:
        if not 1 <= page_size <= 1000:
            raise ValueError("S3 list page size must be between 1 and 1000")
        query = {"list-type": "2", "prefix": self.prefix, "max-keys": str(page_size)}
        seen_tokens = set()
        objects = {}
        while True:
            page = ET.fromstring(self._read(Request(self.endpoint + "?" + urlencode(query)), 8 << 20))
            if page.tag.split("}")[-1] != "ListBucketResult":
                raise ValueError("Invalid S3 listing")
            for item in page.findall("{*}Contents"):
                key = item.find("{*}Key").text
                if not key.startswith(self.prefix) or key in objects:
                    raise ValueError(f"Unexpected or repeated key: {key}")
                relative = key.removeprefix(self.prefix)
                group = relative.rpartition("/")[0] or "(root)"
                objects[key] = Object(key, int(item.find("{*}Size").text),
                                      item.find("{*}ETag").text, item.find("{*}LastModified").text, group)
            truncated = page.findtext("{*}IsTruncated")
            if truncated == "false":
                return sorted(objects.values(), key=lambda o: o.key)
            token = page.findtext("{*}NextContinuationToken")
            if truncated != "true" or not token or token in seen_tokens:
                raise ValueError("Incomplete S3 listing or repeated continuation token")
            seen_tokens.add(token)
            query["continuation-token"] = token

    def read_prefix(self, obj: Object, length: int) -> bytes:
        return self.read_range(obj, 0, length)

    def read_range(self, obj: Object, start: int, length: int) -> bytes:
        if start < 0 or length <= 0 or start + length > obj.size:
            raise ValueError("Range outside object")
        end = start + length - 1
        request = Request(self.endpoint + quote(obj.key),
                          headers={"Range": f"bytes={start}-{end}", "If-Match": obj.etag})
        body = self._read(request, length, f"bytes {start}-{end}/{obj.size}", obj.etag)
        if len(body) != length:
            raise ValueError("Truncated S3 response")
        return body
