"""Minimal InfluxDB 1.x query client (InfluxQL over HTTP)."""
from __future__ import annotations

import re
from typing import Any, Dict, List

import httpx

NURSE_ID_RE = re.compile(r"^[A-Za-z0-9_-]{1,32}$")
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
                    rows.append({**tags, **dict(zip(cols, values))})
        return rows

    def latest_for_nurse(self, nurse_id: str, limit: int) -> List[Dict[str, Any]]:
        # nurse_id is validated against NURSE_ID_RE by the caller; this is the
        # injection guard, because InfluxQL has no bind parameters in 1.x.
        if not NURSE_ID_RE.match(nurse_id):
            raise ValueError("invalid nurse id")
        return self.query(
            f"SELECT * FROM {MEASUREMENT} WHERE \"id\" = '{nurse_id}' "
            f"ORDER BY time DESC LIMIT {int(limit)}"
        )

    def nurse_ids(self) -> List[str]:
        rows = self.query(f'SHOW TAG VALUES FROM {MEASUREMENT} WITH KEY = "id"')
        return sorted(r["value"] for r in rows)

    def recent(self, fields: List[str], minutes: int) -> List[Dict[str, Any]]:
        cols = ", ".join(f'"{f}"' for f in fields)
        return self.query(f"SELECT {cols} FROM {MEASUREMENT} WHERE time > now() - {int(minutes)}m")
