"""Client REST API tối giản (thuần stdlib) để thực thi SQL trên Trino coordinator."""
from __future__ import annotations

import json
import time
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any, Dict, List, Optional


class TrinoQueryError(RuntimeError):
    """Lỗi khi thực thi truy vấn SQL trên Trino."""

    def __init__(self, message: str, query_id: Optional[str] = None, error_name: Optional[str] = None):
        super().__init__(message)
        self.query_id = query_id
        self.error_name = error_name


@dataclass
class TrinoResult:
    columns: List[str]
    rows: List[List[Any]]
    query_id: Optional[str]
    elapsed_ms: float

    def as_dicts(self) -> List[Dict[str, Any]]:
        return [dict(zip(self.columns, row)) for row in self.rows]


class TrinoClient:
    """Giao tiếp với Trino coordinator qua REST API /v1/statement và /v1/info."""

    def __init__(
        self,
        base_url: str,
        user: str = "serving_admin",
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
        timeout_s: float = 30.0,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.user = user
        self.catalog = catalog
        self.schema = schema
        self.timeout_s = timeout_s

    def get_info(self) -> dict:
        req = urllib.request.Request(f"{self.base_url}/v1/info", method="GET")
        with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
            return json.loads(resp.read().decode("utf-8"))

    def wait_until_ready(self, timeout_s: float = 120.0, poll_interval_s: float = 2.0) -> dict:
        deadline = time.monotonic() + timeout_s
        last_err: Optional[Exception] = None
        while time.monotonic() < deadline:
            try:
                info = self.get_info()
                if info.get("starting") is False:
                    return info
            except Exception as exc:  # noqa: BLE001
                last_err = exc
            time.sleep(poll_interval_s)
        raise TimeoutError(f"Trino tại {self.base_url} chưa sẵn sàng sau {timeout_s}s: {last_err}")

    def execute(
        self,
        sql: str,
        catalog: Optional[str] = None,
        schema: Optional[str] = None,
    ) -> TrinoResult:
        """Gửi câu lệnh SQL và đọc toàn bộ trang kết quả qua nextUri."""
        t0 = time.perf_counter()
        headers = {
            "X-Trino-User": self.user,
            "Content-Type": "text/plain; charset=utf-8",
        }
        cat = catalog if catalog is not None else self.catalog
        sch = schema if schema is not None else self.schema
        if cat:
            headers["X-Trino-Catalog"] = cat
        if sch:
            headers["X-Trino-Schema"] = sch

        req = urllib.request.Request(
            f"{self.base_url}/v1/statement",
            data=sql.encode("utf-8"),
            headers=headers,
            method="POST",
        )
        payload = self._fetch_json(req)

        columns: List[str] = []
        rows: List[List[Any]] = []
        query_id: Optional[str] = payload.get("id")

        while True:
            if "error" in payload and payload["error"]:
                err = payload["error"]
                raise TrinoQueryError(
                    err.get("message", "Lỗi truy vấn Trino không xác định"),
                    query_id=payload.get("id") or query_id,
                    error_name=err.get("errorName"),
                )
            if not columns and payload.get("columns"):
                columns = [str(col["name"]) for col in payload["columns"]]
            if payload.get("data"):
                rows.extend(payload["data"])

            next_uri = payload.get("nextUri")
            if not next_uri:
                break

            next_req = urllib.request.Request(
                next_uri,
                headers={"X-Trino-User": self.user},
                method="GET",
            )
            payload = self._fetch_json(next_req)

        elapsed_ms = round((time.perf_counter() - t0) * 1000.0, 2)
        return TrinoResult(columns=columns, rows=rows, query_id=query_id, elapsed_ms=elapsed_ms)

    def _fetch_json(self, req: urllib.request.Request) -> dict:
        try:
            with urllib.request.urlopen(req, timeout=self.timeout_s) as resp:
                return json.loads(resp.read().decode("utf-8"))
        except urllib.error.HTTPError as exc:
            body = exc.read().decode("utf-8", errors="replace")
            raise TrinoQueryError(f"HTTP {exc.code} từ Trino: {body}") from exc
