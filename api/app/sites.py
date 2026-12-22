"""Per-site settings shared with the Flink job: config/sites.json (SITES_CONFIG)."""
from __future__ import annotations

import json
import logging
import os
from typing import Any, Dict

from .influx import SITE_ID_RE

log = logging.getLogger("api.sites")


def load_sites(path: str) -> Dict[str, Dict[str, Any]]:
    """{site id: settings}. A missing file means no configured sites; a bad one fails startup,
    the same as in the Flink job, so a typo cannot silently drop a site's alert rule."""
    if not path or not os.path.exists(path):
        log.warning("no sites file at %s", path)
        return {}
    with open(path, encoding="utf-8") as fh:
        doc = json.load(fh)
    sites: Dict[str, Dict[str, Any]] = doc.get("sites", {})
    bad = [s for s in sites if not SITE_ID_RE.match(s)]
    if bad:
        raise ValueError(f"invalid site ids in {path}: {bad}")
    return sites
