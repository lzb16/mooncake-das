"""HTTP client for the active Master's runtime configuration endpoint."""

import http.client
import json
import math
from urllib.parse import urlencode, urlsplit


class AdminError(Exception):
    """The management request failed or did not return a valid result."""


def _number(value):
    return type(value) is int or (type(value) is float and math.isfinite(value))


class MooncakeAdminClient:
    def __init__(self, endpoint, timeout=5):
        self.endpoint = endpoint
        self.timeout = timeout
        try:
            parts = urlsplit("//" + endpoint)
            self.host = parts.hostname
            self.port = parts.port
        except ValueError as exc:
            raise AdminError("Expected HOST:PORT or [IPv6]:PORT") from exc
        if (
            not self.host or not self.port or parts.netloc != endpoint
            or parts.username is not None or "\\" in endpoint
            or any(c.isspace() for c in endpoint)
        ):
            raise AdminError("Expected HOST:PORT or [IPv6]:PORT")

    def _request(self, method, name=None, payload=None):
        path = "/api/v1/config"
        if name is not None:
            path += "?" + urlencode({"name": name})
        body = None if payload is None else json.dumps(payload, allow_nan=False)
        # One direct request. Never redirect or retry a write on another Master.
        conn = http.client.HTTPConnection(self.host, self.port, timeout=self.timeout)
        try:
            conn.request(method, path, body, {"Content-Type": "application/json"})
            response = conn.getresponse()
            raw = response.read(65537)
        except (OSError, http.client.HTTPException, UnicodeError) as exc:
            raise AdminError(f"{method} {self.endpoint}: {exc}") from exc
        finally:
            conn.close()
        try:
            data = json.loads(raw)
        except (ValueError, RecursionError):
            data = None
        if not isinstance(data, dict) or len(raw) > 65536:
            raise AdminError(
                f"HTTP {response.status}: invalid admin response; check the metrics "
                "port and Master support for /api/v1/config"
            )
        if response.status != 200 or data.get("success") is not True:
            detail = data.get("error_message") or data.get("error") or response.reason
            raise AdminError(f"HTTP {response.status}: {detail}")
        return data

    def get_config(self, name=None):
        data = self._request("GET", name=name)
        rows = data.get("configs")
        if data.get("role") != "master" or not isinstance(rows, list) or not rows:
            raise AdminError("Expected a non-empty Master configuration response")
        seen = set()
        for row in rows:
            if (
                not isinstance(row, dict)
                or not isinstance(row.get("name"), str)
                or not row["name"] or row["name"] in seen
                or (name is not None and row["name"] != name)
                or not isinstance(row.get("type"), str)
                or not isinstance(row.get("mutable"), bool)
                or not _number(row.get("current")) or not _number(row.get("default"))
            ):
                raise AdminError("Invalid configuration record returned by Master")
            seen.add(row["name"])
        return rows

    def put_config(self, name, value):
        data = self._request("PUT", payload={"name": name, "value": value})
        if (
            data.get("name") != name or not _number(data.get("previous"))
            or not _number(data.get("current")) or data.get("persistent") is not False
        ):
            raise AdminError("Invalid update acknowledgement")
        return data
