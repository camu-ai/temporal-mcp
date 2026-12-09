"""Optional guard for list queries that would scan the whole visibility store.

On the SQL visibility stores (PostgreSQL, MySQL, SQLite) a ``STARTS_WITH``
filter becomes ``LIKE 'x%'``, which no visibility index serves. Unless
something else narrows the rows, the database reads every execution of the
namespace: on a large namespace one such query takes seconds of database CPU,
and an agent that guesses prefixes sends dozens of them.

The guard is off unless ``TEMPORAL_MCP_LIST_PREFIX_GUARD=true``. When on, a
query with ``STARTS_WITH`` runs only if it is also narrowed by either

* an equality on one of the attributes in
  ``TEMPORAL_MCP_LIST_PREFIX_SCOPE_ATTRIBUTES`` (comma-separated, for example an
  indexed tenant keyword), or
* a ``StartTime`` window no wider than
  ``TEMPORAL_MCP_LIST_PREFIX_MAX_WINDOW_MINUTES`` (default 60) that ends now or
  earlier: ``StartTime > '<t>'`` / ``>=`` with ``t`` at most that old, or
  ``StartTime BETWEEN '<a>' AND '<b>'`` with ``b - a`` at most that wide.

Otherwise the tool returns an error that says how to search instead. This is a
guard against accidental full scans by a cooperative client, not a security
boundary: it reads the query with regular expressions and does not follow
``OR`` branches.

``TEMPORAL_MCP_LIST_MAX_LIMIT`` (default 0, no cap) caps ``limit``.
"""

import os
import re
from datetime import datetime, timedelta, timezone
from typing import Optional

_STARTS_WITH = re.compile(r"\bSTARTS_WITH\b", re.IGNORECASE)
_START_TIME_LOWER = re.compile(r"\bStartTime\s*>=?\s*(['\"])(?P<t>[^'\"]+)\1", re.IGNORECASE)
_START_TIME_BETWEEN = re.compile(
    r"\bStartTime\s+BETWEEN\s+(['\"])(?P<a>[^'\"]+)\1\s+AND\s+(['\"])(?P<b>[^'\"]+)\3",
    re.IGNORECASE,
)


def _enabled() -> bool:
    return os.environ.get("TEMPORAL_MCP_LIST_PREFIX_GUARD", "").strip().lower() == "true"


def _scope_attributes() -> list[str]:
    raw = os.environ.get("TEMPORAL_MCP_LIST_PREFIX_SCOPE_ATTRIBUTES", "")
    return [a.strip() for a in raw.split(",") if a.strip()]


def _max_window() -> timedelta:
    return timedelta(minutes=int(os.environ.get("TEMPORAL_MCP_LIST_PREFIX_MAX_WINDOW_MINUTES", "60")))


def max_limit() -> int:
    """The cap on a list's ``limit``; 0 means no cap."""
    return int(os.environ.get("TEMPORAL_MCP_LIST_MAX_LIMIT", "0"))


def _parse_time(value: str) -> Optional[datetime]:
    try:
        parsed = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
    except ValueError:
        return None
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _has_scope_equality(query: str, attributes: list[str]) -> bool:
    for attribute in attributes:
        pattern = r"`?" + re.escape(attribute) + r"`?\s*=\s*['\"][^'\"]+['\"]"
        if re.search(pattern, query):
            return True
    return False


def _has_short_window(query: str, now: datetime, window: timedelta) -> bool:
    for match in _START_TIME_LOWER.finditer(query):
        start = _parse_time(match.group("t"))
        if start is not None and now - start <= window:
            return True
    for match in _START_TIME_BETWEEN.finditer(query):
        start, end = _parse_time(match.group("a")), _parse_time(match.group("b"))
        if start is not None and end is not None and timedelta(0) <= end - start <= window:
            return True
    return False


def check_list_query(query: str, now: Optional[datetime] = None) -> Optional[str]:
    """Return why the query is refused, or None when it may run."""
    if not _enabled() or not query or not _STARTS_WITH.search(query):
        return None
    now = now or datetime.now(timezone.utc)
    attributes = _scope_attributes()
    window = _max_window()
    if _has_scope_equality(query, attributes) or _has_short_window(query, now, window):
        return None
    minutes = int(window.total_seconds() // 60)
    scope = f" an equality on {', '.join(attributes)}, or" if attributes else ""
    return (
        "STARTS_WITH scans every execution of the namespace on this server, so it needs"
        f"{scope} a StartTime window of at most {minutes} minutes"
        f" (StartTime > '<UTC time at most {minutes} min ago>')."
        " Better: look the workflow up by its exact id (WorkflowId = '...', or describe_workflow),"
        " or filter by WorkflowType = '...' together with the scope above."
    )
