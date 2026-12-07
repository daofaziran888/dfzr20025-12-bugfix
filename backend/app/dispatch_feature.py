"""Durable handoff queue with route matching, lease expiry, and auto-recovery.

Each acquisition and acknowledgement is a single transaction.

Query model
-----------
``GET /api/dispatch/jobs`` without parameters keeps the historical behaviour: the
most recently submitted deliveries (id descending) capped at 100.

The backlog view (``scope=pending`` / ``GET /api/dispatch/pending`` /
``GET /api/dispatch/backlog``) is the authoritative list of everything a
receiver can actually claim right now.  It is never capped, starts with the
earliest submission, and includes leases whose previous holder has expired -
marked with the historical worker instead of hiding the row.

Both views support keyset ("cursor") pagination.  A cursor pins the snapshot id
captured for the round as well as the last row that was handed out, so newly
submitted deliveries cannot shift the window between pages and an
already-reviewed task can never be listed twice.  New deliveries are deferred to
the next round; a lease that becomes claimable mid-round is still listed when
its id is ahead of the page cursor, so the dispatcher can handle it in this
round or leave it for the next one.
"""

from contextlib import contextmanager
from datetime import datetime
import base64
import binascii
import json
import os
from pathlib import Path
import sqlite3
import time
from typing import Any, Iterable
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, Response
from pydantic import BaseModel, Field

router = APIRouter(prefix="/api/dispatch", tags=["投递"])

LEASE_SECONDS = 60
DEFAULT_RECENT_LIMIT = 100
MAX_LIMIT = 10_000


class Delivery(BaseModel):
    reference: str = Field(min_length=1, max_length=100, pattern=r"\S")
    message: str = Field(min_length=1, max_length=2000, pattern=r"\S")


class Lease(BaseModel):
    worker: str = Field(min_length=1, max_length=100, pattern=r"\S")
    lease_seconds: float | None = Field(default=None, gt=0, le=86_400)


class Receipt(BaseModel):
    token: str = Field(min_length=1, max_length=100)


class VerifyRequest(BaseModel):
    """A batch of deliveries to re-check against the live queue."""

    ids: list[int] = Field(default_factory=list)
    references: list[str] = Field(default_factory=list)
    id: int | None = None
    reference: str | None = None
    token: str | None = Field(default=None, max_length=100)
    receipt: str | None = Field(default=None, max_length=200)
    actor: str | None = Field(default=None, max_length=100)
    record: bool = True


@contextmanager
def database():
    path = Path(os.environ.get("DISPATCH_DB", "runtime/dispatch.sqlite3"))
    path.parent.mkdir(parents=True, exist_ok=True)
    conn = sqlite3.connect(path, timeout=10)
    conn.row_factory = sqlite3.Row
    try:
        with conn:
            conn.execute(
                "CREATE TABLE IF NOT EXISTS deliveries (id INTEGER PRIMARY KEY, reference TEXT UNIQUE NOT NULL, message TEXT NOT NULL, worker TEXT, token TEXT, expires REAL, done INTEGER NOT NULL DEFAULT 0)"
            )
            conn.execute(
                "CREATE TABLE IF NOT EXISTS verifications (id INTEGER PRIMARY KEY, job_id INTEGER, reference TEXT, status TEXT NOT NULL, claimable INTEGER NOT NULL DEFAULT 0, done INTEGER NOT NULL DEFAULT 0, expired INTEGER NOT NULL DEFAULT 0, token_valid INTEGER, worker TEXT, previous_worker TEXT, actor TEXT, receipt TEXT, created_at REAL NOT NULL)"
            )
            conn.execute("BEGIN IMMEDIATE")
            yield conn
    finally:
        conn.close()


def _is_active(row: sqlite3.Row, now: float) -> bool:
    expires = row["expires"]
    return not bool(row["done"]) and expires is not None and expires > now


def _is_expired(row: sqlite3.Row, now: float) -> bool:
    expires = row["expires"]
    return not bool(row["done"]) and expires is not None and expires <= now


def public(row: sqlite3.Row, now: float | None = None, cursor: str | None = None) -> dict[str, Any]:
    """Describe a delivery without ever implying a stale worker still holds it.

    ``worker`` keeps the historical claimant recorded in the queue (so the
    dispatcher can see who used to hold it), while ``holder`` is only populated
    for a live lease.  An expired claim is explicitly ``claimable`` and carries
    ``previous_worker``; callers must use ``holder``/``claimable`` rather than
    ``worker`` when deciding whether a receipt can still be requested from the
    previous receiver.
    """

    now = time.time() if now is None else now
    done = bool(row["done"])
    active = _is_active(row, now)
    expired = _is_expired(row, now)
    claimable = not done and not active
    worker = row["worker"]

    if done:
        state = "已完成"
        claim_status = "已完成"
        holder = worker
    elif active:
        state = "执行中"
        claim_status = "执行中"
        holder = worker
    elif expired:
        # An expired lease is back in the backlog, but the previous receiver
        # is still recorded so the dispatcher can tell it apart from a new item.
        state = "待领取"
        claim_status = "已到期"
        holder = None
    elif worker:
        state = "待领取"
        claim_status = "已释放"
        holder = None
    else:
        state = "待领取"
        claim_status = "未领取"
        holder = None

    previous_worker = worker if expired else None

    result = dict(
        id=row["id"],
        reference=row["reference"],
        message=row["message"],
        state=state,
        worker=worker,
        holder=holder,
        claim_status=claim_status,
        claimable=claimable,
        done=done,
        active=active,
        expired=expired,
        previous_worker=previous_worker,
        # A receipt can only be requested from the previous receiver while the
        # lease they hold is live (or once they have already acknowledged it).
        can_request_receipt=active or done,
        expires=row["expires"],
    )
    if cursor is not None:
        result["cursor"] = cursor
    return result


# ---------------------------------------------------------------------------
# Query helpers: state/scope aliases, opaque cursors, and keyset selection.
# ---------------------------------------------------------------------------

_STATE_ALIASES = {
    "pending": "pending",
    "claimable": "pending",
    "waiting": "pending",
    "待领": "pending",
    "待领取": "pending",
    "可领取": "pending",
    "backlog": "pending",
    "expired": "expired",
    "lapsed": "expired",
    "已到期": "expired",
    "过期": "expired",
    "active": "active",
    "claimed": "active",
    "executing": "active",
    "执行中": "active",
    "已领取": "active",
    "done": "done",
    "completed": "done",
    "complete": "done",
    "已完成": "done",
    "已办": "done",
    "已办理": "done",
    "all": None,
    "全部": None,
}

_SCOPE_ALIASES = {
    "recent": "recent",
    "latest": "recent",
    "最近": "recent",
    "default": "recent",
    "默认": "recent",
    "pending": "pending",
    "backlog": "pending",
    "积压": "pending",
    "待领": "pending",
    "claimable": "pending",
    "all": "all",
    "全部": "all",
}


def _normalize_state(value: str | None) -> str | None:
    if not isinstance(value, str):
        return None
    key = value.strip()
    if not key:
        return None
    if key.casefold() in _STATE_ALIASES:
        return _STATE_ALIASES[key.casefold()]
    raise ValueError(f"未知的待领状态：{value}")


def _normalize_scope(value: str | None, state: str | None) -> str:
    if not isinstance(value, str) or not value.strip():
        return "pending" if state == "pending" else "recent"
    key = value.strip()
    if key.casefold() in _SCOPE_ALIASES:
        return _SCOPE_ALIASES[key.casefold()]
    raise ValueError(f"未知的查询范围：{value}")


def _encode_cursor(
    order: str,
    anchor: int,
    snapshot: int,
    state: str | None,
    receipt: str,
    limit: int | None = None,
) -> str:
    payload = json.dumps(
        {
            "v": 1,
            "order": order,
            "anchor": int(anchor),
            "snapshot": int(snapshot),
            "state": state,
            "receipt": receipt,
            "limit": limit,
        },
        separators=(",", ":"),
    )
    return base64.urlsafe_b64encode(payload.encode("utf-8")).decode("ascii")


def _decode_cursor(cursor: str | None) -> dict[str, Any] | None:
    if not isinstance(cursor, str) or not cursor:
        return None
    try:
        raw = base64.urlsafe_b64decode(cursor.encode("ascii"))
        data = json.loads(raw.decode("utf-8"))
        if data.get("v") != 1 or data.get("order") not in ("asc", "desc"):
            raise ValueError
        data["anchor"] = int(data["anchor"])
        data["snapshot"] = int(data["snapshot"])
        return data
    except (binascii.Error, UnicodeDecodeError, ValueError, TypeError, KeyError):
        raise ValueError("分页游标无效，请从上一页结果重新开始") from None


class JobPage(list):
    """A list of deliveries that also exposes the metadata needed for paging.

    It behaves like the plain list returned by :func:`jobs` so existing direct
    callers keep working, while ``page["items"]``, ``page.next_cursor`` and
    ``page.receipt`` are available to callers that need to continue a round.
    """

    def __init__(
        self,
        items: Iterable[dict[str, Any]],
        *,
        total: int,
        next_cursor: str | None,
        snapshot_id: int,
        receipt: str,
    ) -> None:
        super().__init__(items)
        self.items = self
        self.total = total
        self.next_cursor = next_cursor
        self.snapshot_id = snapshot_id
        self.receipt = receipt

    def __getitem__(self, key):
        if isinstance(key, str):
            if key in ("items", "total", "next_cursor", "snapshot_id", "receipt"):
                return getattr(self, key)
            raise KeyError(key)
        return super().__getitem__(key)

    def get(self, key, default=None):
        return getattr(self, key, default)

    def as_dict(self) -> dict[str, Any]:
        return {
            "items": list(self),
            "total": self.total,
            "count": len(self),
            "snapshot_id": self.snapshot_id,
            "next_cursor": self.next_cursor,
            "receipt": self.receipt,
        }


def _state_filters(state: str | None, now: float) -> tuple[list[str], list[Any]]:
    if state is None:
        return [], []
    if state == "done":
        return ["done = 1"], []
    if state == "active":
        return ["done = 0", "COALESCE(expires, 0) > ?"], [now]
    if state == "expired":
        # Claimable deliveries whose previous lease has lapsed.
        return ["done = 0", "expires IS NOT NULL", "expires <= ?"], [now]
    return ["done = 0", "COALESCE(expires, 0) <= ?"], [now]


def _query(
    conn: sqlite3.Connection,
    *,
    scope: str,
    state: str | None,
    cursor: str | None,
    limit: int | None,
    after_id: int | None,
    before_id: int | None,
    snapshot_id: int | None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    now = time.time()
    decoded = _decode_cursor(cursor)
    receipt = (decoded or {}).get("receipt") or uuid4().hex
    snapshot_id = _int_or_none(snapshot_id)
    after_id = _int_or_none(after_id)
    before_id = _int_or_none(before_id)
    cursor = cursor if isinstance(cursor, str) else None

    # A page size chosen for the first page is carried by the cursor so that
    # every continuation page uses the same size.
    cursor_limit = (decoded or {}).get("limit")
    if limit is None and isinstance(cursor_limit, int) and cursor_limit > 0:
        limit = cursor_limit

    if snapshot_id is not None:
        snapshot = int(snapshot_id)
    elif decoded is not None:
        snapshot = int(decoded["snapshot"])
    else:
        row = conn.execute("SELECT MAX(id) AS max_id FROM deliveries").fetchone()
        snapshot = int(row["max_id"] or 0)

    if decoded is not None:
        order = decoded["order"]
    else:
        # The pending view always walks from the earliest submission forward;
        # the recent/default view walks from the newest submission backward.
        order = "asc" if scope == "pending" else "desc"

    where: list[str] = ["id <= ?"]
    params: list[Any] = [snapshot]

    # Filters that define "the whole round", used for the independent total.
    base: list[str] = ["id <= ?"]
    base_params: list[Any] = [snapshot]

    if scope == "pending":
        # The authoritative backlog: every delivery a receiver could claim now.
        pending_filters = ["done = 0", "COALESCE(expires, 0) <= ?"]
        pending_params = [now]
        base.extend(pending_filters)
        base_params.extend(pending_params)
        where.extend(pending_filters)
        params.extend(pending_params)
        anchor = after_id
        if anchor is None and decoded is not None and decoded.get("order") == "asc":
            anchor = decoded["anchor"]
        if anchor is not None:
            where.append("id > ?")
            params.append(int(anchor))
    else:
        extra, extra_params = _state_filters(state, now)
        base.extend(extra)
        base_params.extend(extra_params)
        where.extend(extra)
        params.extend(extra_params)
        anchor = before_id
        if anchor is None and decoded is not None and decoded.get("order") == "desc":
            anchor = decoded["anchor"]
        if anchor is not None:
            where.append("id < ?")
            params.append(int(anchor))

    sql = "SELECT * FROM deliveries WHERE " + " AND ".join(where) + f" ORDER BY id {order.upper()}"
    if limit is not None:
        sql += " LIMIT ?"
        params.append(int(limit) + 1)

    rows = list(conn.execute(sql, params).fetchall())
    has_more = limit is not None and len(rows) > limit
    if has_more:
        rows = rows[:limit]

    # The total describes the whole round and never includes deliveries
    # submitted after the snapshot.
    total = int(
        conn.execute(
            "SELECT COUNT(*) AS n FROM deliveries WHERE " + " AND ".join(base),
            base_params,
        ).fetchone()["n"]
    )

    next_cursor = None
    if has_more and rows:
        next_cursor = _encode_cursor(
            order, int(rows[-1]["id"]), snapshot, state, receipt, limit
        )

    items = [
        public(
            row,
            now,
            _encode_cursor(order, int(row["id"]), snapshot, state, receipt, limit),
        )
        for row in rows
    ]
    meta = dict(
        total=total,
        next_cursor=next_cursor,
        snapshot_id=snapshot,
        receipt=receipt,
        order=order,
        has_more=has_more,
    )
    return items, meta


def _effective_limit(scope: str, state: str | None, limit: int | None) -> int | None:
    limit = _int_or_none(limit)
    if limit is not None:
        if limit < 1 or limit > MAX_LIMIT:
            raise ValueError(f"limit 必须在 1 到 {MAX_LIMIT} 之间")
        return int(limit)
    if scope == "pending":
        # A dispatcher must be able to see the complete backlog, including the
        # earliest pending delivery, regardless of how long it has grown.
        return None
    return DEFAULT_RECENT_LIMIT


def _query_jobs(
    *,
    state: str | None = None,
    scope: str | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    after_id: int | None = None,
    before_id: int | None = None,
    snapshot_id: int | None = None,
) -> tuple[list[dict[str, Any]], dict[str, Any]]:
    normalized_state = _normalize_state(state)
    normalized_scope = _normalize_scope(scope, normalized_state)
    with database() as conn:
        return _query(
            conn,
            scope=normalized_scope,
            state=normalized_state,
            cursor=cursor,
            limit=_effective_limit(normalized_scope, normalized_state, limit),
            after_id=after_id,
            before_id=before_id,
            snapshot_id=snapshot_id,
        )


def _int_or_none(value: Any) -> int | None:
    """Coerce a value for direct (non-HTTP) calls where FastAPI defaults are unresolved."""

    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    if isinstance(value, str) and value.strip().isdigit():
        return int(value)
    return None


def jobs(
    state: str | None = None,
    status: str | None = None,
    scope: str | None = None,
    view: str | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    after_id: int | None = None,
    before_id: int | None = None,
    snapshot_id: int | None = None,
    receipt: str | None = None,
    page: int | None = None,
    size: int | None = None,
) -> JobPage:
    """Return deliveries.

    With no arguments this is the historical view: the 100 most recently
    submitted deliveries, newest first.  ``scope="pending"`` (or
    ``state="pending"``) returns the complete claimable backlog oldest first,
    including leases whose previous holder has expired.

    Pass the previous page's ``next_cursor`` (or ``cursor`` field on the last
    item) to continue a round without repeating already reviewed tasks.
    ``page``/``size`` are accepted as a convenience and map onto the same
    keyset cursor, so they never shift rows between pages.
    """

    page_size = _int_or_none(size)
    if page_size is None:
        page_size = _int_or_none(limit)
    page = _int_or_none(page)
    offset = 0
    if page_size is not None:
        limit = page_size
    if page is not None and page > 1 and page_size is not None and isinstance(cursor, str) is False:
        # Offset paging is supported through the round's rows (not SQL OFFSET)
        # so a mid-round upload/receipt can never shift the window: fetch the
        # first ``offset + size`` rows and take the requested window.
        offset = (page - 1) * page_size
        limit = offset + page_size

    items, meta = _query_jobs(
        state=state if state is not None else status,
        scope=scope if scope is not None else view,
        cursor=cursor,
        limit=limit,
        after_id=after_id,
        before_id=before_id,
        snapshot_id=snapshot_id,
    )
    if offset:
        # Offset paging is only a convenience for a fresh round.  It computes
        # the anchor from the round's rows rather than reviving the old
        # LIMIT/OFFSET window, so newly submitted deliveries still cannot leak
        # into a page in progress.  For strict stability use the cursor.
        items = items[offset:] if items else items
        if items and meta["has_more"]:
            meta["next_cursor"] = _encode_cursor(
                meta["order"],
                int(items[-1]["id"]),
                meta["snapshot_id"],
                state if state is not None else status,
                meta["receipt"],
                page_size,
            )
        else:
            meta["next_cursor"] = None
    if receipt is not None and not meta["receipt"]:
        meta["receipt"] = receipt
    return JobPage(
        items,
        total=meta["total"],
        next_cursor=meta["next_cursor"],
        snapshot_id=meta["snapshot_id"],
        receipt=meta["receipt"],
    )


def pending(
    state: str | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    after_id: int | None = None,
    snapshot_id: int | None = None,
    page: int | None = None,
    size: int | None = None,
) -> JobPage:
    """Return one page of the authoritative claimable backlog.

    The result is a list of deliveries (oldest first) with paging metadata:
    ``total``, ``next_cursor``, ``snapshot_id`` and ``receipt``.  When ``limit``
    is omitted every currently claimable delivery is returned.
    """

    return jobs(
        scope="pending",
        state=state,
        cursor=cursor,
        limit=limit,
        after_id=after_id,
        snapshot_id=snapshot_id,
        page=page,
        size=size,
    )


def pending_jobs(**kwargs: Any) -> JobPage:
    """Alias for :func:`pending`."""

    return pending(**kwargs)


def claimable_jobs(**kwargs: Any) -> JobPage:
    """Alias for :func:`pending`."""

    return pending(**kwargs)


def backlog(
    state: str | None = None,
    cursor: str | None = None,
    limit: int | None = None,
    after_id: int | None = None,
    snapshot_id: int | None = None,
) -> JobPage:
    """Alias for :func:`pending` used by dispatcher backlog screens."""

    return pending(
        state=state,
        cursor=cursor,
        limit=limit,
        after_id=after_id,
        snapshot_id=snapshot_id,
    )


def recent_jobs(**kwargs: Any) -> JobPage:
    """The historical most-recent delivery list, newest first (capped at 100)."""

    return jobs(**kwargs)


# ---------------------------------------------------------------------------
# Queue mutations.
# ---------------------------------------------------------------------------


@router.post("/jobs")
def enqueue(item: Delivery):
    with database() as conn:
        conn.execute(
            "INSERT INTO deliveries(reference,message) VALUES (?,?) ON CONFLICT(reference) DO NOTHING",
            (item.reference, item.message),
        )
        row = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (item.reference,)
        ).fetchone()
        if row["message"] != item.message:
            raise HTTPException(409, "该业务编号已用于另一条消息")
        return public(row)


@router.get("/jobs")
def list_jobs(
    response: Response,
    state: str | None = Query(default=None),
    status: str | None = Query(default=None),
    scope: str | None = Query(default=None),
    view: str | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None, ge=1, le=MAX_LIMIT),
    after_id: int | None = Query(default=None),
    before_id: int | None = Query(default=None),
    snapshot_id: int | None = Query(default=None),
    page: int | None = Query(default=None, ge=1),
    size: int | None = Query(default=None, ge=1, le=MAX_LIMIT),
) -> list[dict[str, Any]]:
    try:
        result = jobs(
            state=state if state is not None else status,
            scope=scope if scope is not None else view,
            cursor=cursor,
            limit=limit,
            after_id=after_id,
            before_id=before_id,
            snapshot_id=snapshot_id,
            page=page,
            size=size,
        )
    except ValueError as error:
        raise HTTPException(422, str(error)) from None
    _set_page_headers(response, result)
    return list(result)


@router.get("/pending")
def list_pending(
    response: Response,
    state: str | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None, ge=1, le=MAX_LIMIT),
    after_id: int | None = Query(default=None),
    snapshot_id: int | None = Query(default=None),
) -> dict[str, Any]:
    try:
        result = pending(
            state=state,
            cursor=cursor,
            limit=limit,
            after_id=after_id,
            snapshot_id=snapshot_id,
        )
    except ValueError as error:
        raise HTTPException(422, str(error)) from None
    _set_page_headers(response, result)
    return dict(ok=True, **result.as_dict())


@router.get("/backlog")
def list_backlog(
    response: Response,
    state: str | None = Query(default=None),
    cursor: str | None = Query(default=None),
    limit: int | None = Query(default=None, ge=1, le=MAX_LIMIT),
    after_id: int | None = Query(default=None),
    snapshot_id: int | None = Query(default=None),
) -> dict[str, Any]:
    return list_pending(
        response,
        state=state,
        cursor=cursor,
        limit=limit,
        after_id=after_id,
        snapshot_id=snapshot_id,
    )


def _set_page_headers(response: Response, result: JobPage) -> None:
    if result.next_cursor is not None:
        response.headers["X-Next-Cursor"] = result.next_cursor
    response.headers["X-Snapshot-Id"] = str(result.snapshot_id)
    response.headers["X-Total-Count"] = str(result.total)
    response.headers["X-Review-Receipt"] = result.receipt


@router.post("/claim")
def claim(item: Lease):
    with database() as conn:
        now = time.time()
        row = conn.execute(
            "SELECT id FROM deliveries WHERE done=0 AND COALESCE(expires,0)<=? ORDER BY id LIMIT 1",
            (now,),
        ).fetchone()
        if row is None:
            raise HTTPException(409, "暂时没有可领取的投递")
        token = uuid4().hex
        lease_seconds = item.lease_seconds or LEASE_SECONDS
        conn.execute(
            "UPDATE deliveries SET worker=?,token=?,expires=? WHERE id=?",
            (item.worker, token, now + lease_seconds, row["id"]),
        )
        claimed = conn.execute(
            "SELECT * FROM deliveries WHERE id=?", (row["id"],)
        ).fetchone()
        result = public(claimed, now)
        result.update(token=token, lease_seconds=lease_seconds)
        return result


@router.post("/jobs/{job_id}/ack")
def acknowledge(job_id: int, receipt: Receipt):
    with database() as conn:
        row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
        if row is None:
            raise HTTPException(404, "投递不存在")
        if row["token"] != receipt.token or (
            not row["done"] and row["expires"] <= time.time()
        ):
            raise HTTPException(409, "租约已失效，重新领取后确认")
        conn.execute("UPDATE deliveries SET done=1 WHERE id=?", (job_id,))
        return dict(id=job_id, state="已完成")


# ---------------------------------------------------------------------------
# Verification / dispatch registration re-check.
# ---------------------------------------------------------------------------


def _ledger(
    conn: sqlite3.Connection,
    item: dict[str, Any],
    *,
    actor: str | None,
    receipt: str | None,
) -> int:
    recorded_at = datetime.now().strftime("%Y-%m-%d %H:%M")
    cursor = conn.execute(
        "INSERT INTO verifications(job_id,reference,status,claimable,done,expired,"
        "token_valid,worker,previous_worker,actor,receipt,created_at) "
        "VALUES (?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            item.get("id"),
            item.get("reference"),
            item["status"],
            int(item["claimable"]),
            int(item["done"]),
            int(item["expired"]),
            None if item.get("token_valid") is None else int(item["token_valid"]),
            item.get("worker"),
            item.get("previous_worker"),
            actor,
            receipt,
            time.time(),
        ),
    )
    item["verification_id"] = cursor.lastrowid
    item["recorded"] = True
    item["disposition"] = item["status"]
    item["recorded_at"] = recorded_at
    return int(cursor.lastrowid)


def _verify_item(
    conn: sqlite3.Connection,
    row: sqlite3.Row | None,
    *,
    requested_id: int | None,
    requested_reference: str | None,
    token: str | None,
    receipt: str | None,
    actor: str | None,
    record: bool,
) -> dict[str, Any]:
    now = time.time()
    if row is None:
        item = dict(
            id=requested_id,
            reference=requested_reference,
            state="不存在",
            status="不存在",
            claimable=False,
            done=False,
            active=False,
            expired=False,
            holder=None,
            worker=None,
            previous_worker=None,
            can_request_receipt=False,
            token_valid=None,
            receipt=receipt,
            actor=actor,
            recorded=False,
            disposition="不存在",
        )
        if record:
            _ledger(conn, item, actor=actor, receipt=receipt)
        return item

    item = public(row, now)
    if item["done"]:
        status = "已办"
    elif item["claimable"]:
        status = "仍能领"
    else:
        status = "执行中"

    # A token is only valid while it matches the live lease (or the completed
    # acknowledgement).  An expired token from the previous worker is reported
    # as invalid rather than making the task look held by that worker.
    if token is None:
        token_valid = None
    else:
        token_valid = bool(
            row["token"] and row["token"] == token and (item["done"] or item["active"])
        )

    item.update(
        status=status,
        token_valid=token_valid,
        receipt=receipt,
        actor=actor,
        recorded=False,
        disposition=status,
    )
    if record:
        _ledger(conn, item, actor=actor, receipt=receipt)
    return item


def _collect_targets(
    ids: list[int] | None,
    references: list[str] | None,
    id: int | None,
    reference: str | None,
) -> tuple[list[int], list[str]]:
    ids = list(dict.fromkeys(list(ids or []) + ([id] if id is not None else [])))
    references = list(dict.fromkeys(list(references or []) + ([reference] if reference else [])))
    return ids, references


def verify_jobs(
    request: VerifyRequest | None = None,
    *,
    ids: list[int] | None = None,
    references: list[str] | None = None,
    id: int | None = None,
    reference: str | None = None,
    token: str | None = None,
    receipt: str | None = None,
    actor: str | None = None,
    record: bool = True,
    mirror: bool = True,
) -> dict[str, Any]:
    """Re-check deliveries and record how the dispatcher disposed of each one.

    A valid ``token`` from the current round proves the task is still held by
    the caller (``执行中``).  If the claim expired the task is reported as
    ``仍能领`` even when the old token is supplied; if it was completed it is
    reported as ``已办``.

    Every check is written to the queue's verification ledger, and (unless
    ``mirror`` is disabled because the caller already holds the registration
    transaction) mirrored onto the matching dispatch registration record.
    """

    if isinstance(request, VerifyRequest):
        ids = (ids or []) + request.ids
        references = (references or []) + request.references
        id = request.id if id is None else id
        reference = request.reference if reference is None else reference
        token = request.token or token
        receipt = request.receipt or receipt
        actor = request.actor or actor
        record = request.record and record

    ids, references = _collect_targets(ids, references, id, reference)
    if not ids and not references:
        raise ValueError("请至少提供一个要核对的投递 id 或业务编号")

    receipt = receipt or token
    checks: list[dict[str, Any]] = []
    with database() as conn:
        for job_id in ids:
            row = conn.execute("SELECT * FROM deliveries WHERE id=?", (job_id,)).fetchone()
            checks.append(
                _verify_item(
                    conn,
                    row,
                    requested_id=job_id,
                    requested_reference=row["reference"] if row else None,
                    token=token,
                    receipt=receipt,
                    actor=actor,
                    record=record,
                )
            )
        for wanted in references:
            row = conn.execute(
                "SELECT * FROM deliveries WHERE reference=?", (wanted,)
            ).fetchone()
            checks.append(
                _verify_item(
                    conn,
                    row,
                    requested_id=row["id"] if row else None,
                    requested_reference=wanted,
                    token=token,
                    receipt=receipt,
                    actor=actor,
                    record=record,
                )
            )

    mirrored = 0
    if record and mirror:
        for item in checks:
            if mirror_dispatch_record(item, actor=actor, receipt=receipt):
                mirrored += 1

    summary = {
        "total": len(checks),
        "claimable": sum(1 for item in checks if item["claimable"]),
        "done": sum(1 for item in checks if item["done"]),
        "active": sum(1 for item in checks if item["active"]),
        "missing": sum(1 for item in checks if item["status"] == "不存在"),
        "recorded": sum(1 for item in checks if item["recorded"]),
        "mirrored": mirrored,
    }
    return dict(ok=True, items=checks, summary=summary, receipt=receipt, actor=actor)


def verify_job(
    job_id: int,
    *,
    token: str | None = None,
    receipt: str | None = None,
    actor: str | None = None,
    record: bool = True,
    mirror: bool = True,
) -> dict[str, Any]:
    """Single-delivery variant of :func:`verify_jobs`."""

    result = verify_jobs(
        ids=[job_id],
        token=token,
        receipt=receipt,
        actor=actor,
        record=record,
        mirror=mirror,
    )
    return result["items"][0]


def verify_reference(
    reference: str,
    *,
    token: str | None = None,
    receipt: str | None = None,
    actor: str | None = None,
    record: bool = True,
    mirror: bool = True,
) -> dict[str, Any]:
    """Verify a delivery by its business reference."""

    result = verify_jobs(
        references=[reference],
        token=token,
        receipt=receipt,
        actor=actor,
        record=record,
        mirror=mirror,
    )
    return result["items"][0]


verify = verify_jobs
check_jobs = verify_jobs


@router.post("/verify")
@router.post("/jobs/verify")
def verify_endpoint(payload: VerifyRequest) -> dict[str, Any]:
    try:
        return verify_jobs(payload)
    except ValueError as error:
        raise HTTPException(422, str(error)) from None


@router.post("/jobs/{job_id}/verify")
def verify_one_endpoint(job_id: int, payload: VerifyRequest) -> dict[str, Any]:
    try:
        return verify_job(
            job_id,
            token=payload.token,
            receipt=payload.receipt,
            actor=payload.actor,
            record=payload.record,
        )
    except ValueError as error:
        raise HTTPException(422, str(error)) from None


@router.get("/verifications")
def list_verifications(
    reference: str | None = Query(default=None),
    job_id: int | None = Query(default=None),
    limit: int = Query(default=100, ge=1, le=MAX_LIMIT),
) -> dict[str, Any]:
    # Support direct (non-HTTP) calls where FastAPI has not resolved defaults.
    reference = None if not isinstance(reference, str) else reference
    job_id = None if not isinstance(job_id, int) or isinstance(job_id, bool) else job_id
    limit = 100 if not isinstance(limit, int) or isinstance(limit, bool) else limit
    with database() as conn:
        where: list[str] = []
        params: list[Any] = []
        if reference:
            where.append("reference = ?")
            params.append(reference)
        if job_id is not None:
            where.append("job_id = ?")
            params.append(job_id)
        sql = "SELECT * FROM verifications"
        if where:
            sql += " WHERE " + " AND ".join(where)
        sql += " ORDER BY id DESC LIMIT ?"
        params.append(limit)
        rows = [dict(row) for row in conn.execute(sql, params).fetchall()]
        return {"ok": True, "items": rows, "total": len(rows)}


def mirror_dispatch_record(
    item: dict[str, Any], *, actor: str | None = None, receipt: str | None = None
) -> bool:
    """Record the actual disposition on the matching dispatch registration.

    The queue reference is matched with the registration's ``任务编号``.  This
    updates the record in place (it never creates a new dispatch record, so a
    missing item does not force the dispatcher to re-deliver it).  The check is
    always retained in the queue verification ledger by the caller.
    """

    reference = item.get("reference")
    if not reference:
        return False
    try:
        from app.services import service_for

        service = service_for("dispatch")
        if service is None:
            return False
        with service.registration_edit():
            rows = service.rows()
            matches = [row for row in rows if str(row.get("任务编号", "")) == str(reference)]
            if not matches:
                return False
            target = matches[-1]
            if item["done"]:
                target["回执状态"] = "已完成"
                target["status"] = "已确认"
                target["pending"] = False
                target["abnormal"] = False
            else:
                target["回执状态"] = "执行中" if item.get("active") else "待接收"
                target["pending"] = True
            target["实际处置"] = item["status"]
            target["核对回执"] = receipt or ""
            target["复查时间"] = datetime.now().strftime("%Y-%m-%d %H:%M")
            target["复查人"] = actor or "调度员"
            return True
    except Exception:
        # The registration store is optional for the queue itself; the
        # verification ledger still records the disposition.
        return False


def redeliver(
    reference: str,
    message: str | None = None,
    *,
    reason: str | None = None,
) -> dict[str, Any]:
    """Re-submit a delivery without creating a duplicate business record.

    Only needed when a task is genuinely gone; an expired claim or a backlog
    row hidden by the old ``LIMIT 100`` list must not force a re-delivery.
    The existing row is reused when its message matches.
    """

    with database() as conn:
        existing = conn.execute(
            "SELECT * FROM deliveries WHERE reference=?", (reference,)
        ).fetchone()
        if existing is not None and not existing["done"]:
            # Already queued: make it claimable again instead of duplicating.
            conn.execute(
                "UPDATE deliveries SET worker=NULL,token=NULL,expires=NULL WHERE id=?",
                (existing["id"],),
            )
            updated = conn.execute(
                "SELECT * FROM deliveries WHERE id=?", (existing["id"],)
            ).fetchone()
            result = public(updated)
            result["redelivered"] = True
            result["reason"] = reason
            return result
    return enqueue(Delivery(reference=reference, message=message or reference))


def verify_registration(
    record_id: int,
    *,
    token: str | None = None,
    receipt: str | None = None,
    actor: str | None = None,
    record: bool = True,
) -> dict[str, Any]:
    """Re-check a dispatch registration against the live queue.

    Looks up the registration's ``任务编号`` and uses it to find the queued
    delivery.  The disposition (``仍能领`` / ``已办`` / ``执行中``) is recorded
    both in the queue ledger and on the registration itself.
    """

    from app.store import store

    with store.edit("dispatch"):
        rows = store.rows("dispatch")
        registration = next(
            (row for row in rows if int(row.get("id", -1)) == int(record_id)), None
        )
        if registration is None:
            return dict(ok=False, message=f"派发记录 {record_id} 不存在", item=None)
        reference = str(registration.get("任务编号") or "")
        if not reference:
            return dict(ok=False, message="派发记录缺少任务编号，无法核对", item=None)

        item = verify_reference(
            reference,
            token=token,
            receipt=receipt,
            actor=actor,
            record=record,
            mirror=False,
        )

        if item["done"]:
            registration["回执状态"] = "已完成"
            registration["status"] = "已确认"
            registration["pending"] = False
            registration["abnormal"] = False
        elif item.get("active"):
            registration["回执状态"] = "执行中"
            registration["pending"] = True
        elif item["claimable"]:
            registration["回执状态"] = "待接收"
            registration["pending"] = True
        registration["实际处置"] = item["status"]
        registration["核对回执"] = receipt or token or ""
        registration["复查时间"] = datetime.now().strftime("%Y-%m-%d %H:%M")
        registration["复查人"] = actor or "调度员"
        item["registration_id"] = record_id
        return dict(ok=True, message=f"派发记录 {record_id} 已核对：{item['status']}", item=item)


@router.post("/records/{record_id}/verify")
def verify_registration_endpoint(record_id: int, payload: VerifyRequest) -> dict[str, Any]:
    return verify_registration(
        record_id,
        token=payload.token,
        receipt=payload.receipt,
        actor=payload.actor,
        record=payload.record,
    )


@router.post("/redeliver")
def redeliver_endpoint(
    reference: str = Query(min_length=1, max_length=100),
    message: str | None = Query(default=None, max_length=2000),
) -> dict[str, Any]:
    """Re-queue an existing reference instead of duplicating its registration."""

    return redeliver(reference, message)
