"""Minimal InfluxDB 1.x query client (InfluxQL over HTTP)."""
from __future__ import annotations

import re
from typing import Any, Dict, List, Optional

import httpx

NURSE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
# Same rule as Sites.SITE_ID in the Flink job.
SITE_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{0,31}$")
MEASUREMENT = "stress_predictions"


class InfluxClient:
    def __init__(self, url: str, database: str, timeout_s: float = 5.0):
        self.url = url.rstrip("/")
        self.database = database
        self._http = httpx.Client(timeout=timeout_s)

    def query(self, q: str) -> List[Dict[str, Any]]:
        """Run one InfluxQL statement; return rows as dicts (with 'time' in ms)."""
        r = self._http.get(f"{self.url}/query",
                           params={"db": self.database, "q": q, "epoch": "ms"})
        r.raise_for_status()
        rows: List[Dict[str, Any]] = []
        for result in r.json().get("results", []):
            if "error" in result:
                raise RuntimeError(result["error"])
            for series in result.get("series", []):
                cols = series["columns"]
                tags = series.get("tags", {})
                for values in series["values"]:
                    rows.append({**tags, **dict(zip(cols, values, strict=True))})
        return rows

    @staticmethod
    def _site_clause(site: Optional[str]) -> str:
        if site is None:
            return ""
        if not SITE_ID_RE.match(site):
            raise ValueError("invalid site id")
        return f" AND \"site\" = '{site}'"

    def latest_for_nurse(self, nurse_id: str, limit: int, site: Optional[str] = None) -> List[Dict[str, Any]]:
        # Ids are validated by the caller (path patterns); these checks are the injection
        # guard, because InfluxQL has no bind parameters in 1.x.
        if not NURSE_ID_RE.match(nurse_id):
            raise ValueError("invalid nurse id")
        return self.query(
            f"SELECT * FROM {MEASUREMENT} WHERE \"id\" = '{nurse_id}'{self._site_clause(site)} "
            f"ORDER BY time DESC LIMIT {int(limit)}"
        )

    def window_for_nurse(self, nurse_id: str, window_start_ms: int, site: Optional[str] = None) -> List[Dict[str, Any]]:
        if not NURSE_ID_RE.match(nurse_id):
            raise ValueError("invalid nurse id")
        return self.query(
            f"SELECT * FROM {MEASUREMENT} WHERE \"id\" = '{nurse_id}'{self._site_clause(site)} "
            f"AND time = {int(window_start_ms)}ms"
        )

    def nurse_ids(self, site: Optional[str] = None) -> List[str]:
        where = "" if site is None else " WHERE" + self._site_clause(site)[4:]
        rows = self.query(f'SHOW TAG VALUES FROM {MEASUREMENT} WITH KEY = "id"{where}')
        return sorted({r["value"] for r in rows})

    def site_ids(self) -> List[str]:
        rows = self.query(f'SHOW TAG VALUES FROM {MEASUREMENT} WITH KEY = "site"')
        return sorted({r["value"] for r in rows})

    def recent(self, fields: List[str], minutes: int) -> List[Dict[str, Any]]:
        cols = ", ".join(f'"{f}"' for f in fields)
        return self.query(f"SELECT {cols} FROM {MEASUREMENT} WHERE time > now() - {int(minutes)}m")
