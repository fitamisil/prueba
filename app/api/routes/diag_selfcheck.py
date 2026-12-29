import asyncio
import os
import time
from datetime import datetime, timezone
from typing import Any

from fastapi import APIRouter, Depends, Header, HTTPException, Query, Request

router = APIRouter(prefix="/api/diag", tags=["diag-selfcheck"])

COLLECTION_NAME = "diag_snapshots"


def get_db(request: Request):
    db = getattr(request.app.state, "database", None)
    if db is None:
        raise HTTPException(status_code=500, detail="Base de datos no inicializada")
    return db


def require_session_user(
    request: Request,
    token: str | None = Header(default=None, alias="token"),
    authorization: str | None = Header(default=None),
) -> str:
    resolver = getattr(request.app.state, "get_user_email_from_token", None)
    if resolver is None:
        raise HTTPException(status_code=500, detail="Auth no inicializada")

    raw = token or authorization
    if not raw:
        raise HTTPException(status_code=401, detail="No autorizado")

    normalized = raw.strip()
    if normalized.lower().startswith("bearer "):
        normalized = normalized[7:].strip()

    try:
        user_email = resolver(normalized)
    except HTTPException:
        raise
    except Exception:
        raise HTTPException(status_code=401, detail="Token inválido o vencido")

    if not user_email:
        raise HTTPException(status_code=401, detail="No autorizado")
    return user_email


def _percentile_p95(values: list[float]) -> float:
    if not values:
        return 0.0
    ordered = sorted(values)
    idx = int(0.95 * (len(ordered) - 1))
    return round(ordered[idx], 2)


async def build_snapshot(app) -> dict[str, Any]:
    meta = getattr(app.state, "diag_meta", {})
    latencies = list(meta.get("latencies_ms") or [])
    in_flight = int(meta.get("in_flight") or 0)
    p95 = _percentile_p95(latencies)

    db = getattr(app.state, "database", None)
    ping_ms: float | None = None
    mongo_ok = False

    if db is not None:
        t0 = time.perf_counter()
        try:
            await asyncio.wait_for(db.command("ping"), timeout=1.5)
            ping_ms = round((time.perf_counter() - t0) * 1000.0, 2)
            mongo_ok = True
        except Exception:
            ping_ms = None
            mongo_ok = False

    warn_p95 = float(os.getenv("DIAG_WARN_P95_MS", "400"))
    crit_p95 = float(os.getenv("DIAG_CRIT_P95_MS", "900"))

    if not mongo_ok or p95 >= crit_p95:
        status = "crit"
    elif p95 >= warn_p95:
        status = "warn"
    else:
        status = "ok"

    now_utc = datetime.now(timezone.utc)
    return {
        "date": now_utc,
        "ts_ms": int(now_utc.timestamp() * 1000),
        "service": "fastapi-backend",
        "instance_id": meta.get("instance_id", "srv-01"),
        "app_version": meta.get("app_version", "1.0.0"),
        "status": status,
        "fastapi": {
            "in_flight": in_flight,
            "latency_ms_p95": p95,
            "samples": len(latencies),
        },
        "mongo": {
            "ok": mongo_ok,
            "ping_ms": ping_ms,
        },
    }


async def write_snapshot_best_effort(app) -> dict[str, Any] | None:
    snap = await build_snapshot(app)
    db = getattr(app.state, "database", None)
    if db is None:
        return None

    try:
        await asyncio.wait_for(
            db[COLLECTION_NAME].insert_one(dict(snap)),
            timeout=1.5,
        )
        return snap
    except Exception as exc:
        print(f"⚠️ [DIAG-SKIP] {type(exc).__name__}: {exc}", flush=True)
        return None


async def diag_snapshot_loop(app, interval_sec: float = 5.0) -> None:
    while True:
        try:
            await write_snapshot_best_effort(app)
        except asyncio.CancelledError:
            break
        except Exception:
            pass
        await asyncio.sleep(interval_sec)


@router.post("/snapshot")
async def trigger_snapshot(
    request: Request,
    _user: str = Depends(require_session_user),
):
    """Dispara un snapshot manual protegido por sesión."""
    saved = await write_snapshot_best_effort(request.app)
    if saved is None:
        return {"status": "skipped", "reason": "mongo_unavailable_or_timeout"}
    saved.pop("_id", None)
    if isinstance(saved.get("date"), datetime):
        saved["date"] = saved["date"].isoformat()
    return {"status": "ok", "snapshot": saved}


@router.get("/latest")
async def get_latest_snapshots(
    request: Request,
    _user: str = Depends(require_session_user),
    limit: int = Query(default=30, ge=1, le=500),
    instance_id: str | None = Query(default=None),
    app_version: str | None = Query(default=None),
    stale_after_sec: int = Query(default=20, ge=5, le=300),
    db=Depends(get_db),
):
    """Devuelve a Nuxt el JSON guardado en Mongo ordenado por date."""
    query: dict[str, Any] = {}
    if instance_id:
        query["instance_id"] = instance_id
    if app_version:
        query["app_version"] = app_version

    cursor = (
        db[COLLECTION_NAME]
        .find(query, {"_id": 0})
        .sort("date", -1)
        .limit(limit)
    )
    docs = await cursor.to_list(length=limit)

    now_utc = datetime.now(timezone.utc)
    items: list[dict[str, Any]] = []
    for doc in docs:
        dt = doc.get("date")
        if isinstance(dt, datetime):
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=timezone.utc)
            age_sec = round((now_utc - dt).total_seconds(), 2)
            doc["date"] = dt.isoformat()
        else:
            age_sec = None
        doc["stale"] = age_sec is None or age_sec > stale_after_sec
        doc["age_sec"] = age_sec
        items.append(doc)

    items.reverse()

    latencies = [x["fastapi"]["latency_ms_p95"] for x in items if x.get("fastapi")]
    summary = {
        "count": len(items),
        "min_p95": min(latencies) if latencies else None,
        "avg_p95": round(sum(latencies) / len(latencies), 2) if latencies else None,
        "max_p95": max(latencies) if latencies else None,
        "latest_stale": items[-1]["stale"] if items else True,
    }

    return {
        "status": "ok",
        "summary": summary,
        "snapshots": items,
    }