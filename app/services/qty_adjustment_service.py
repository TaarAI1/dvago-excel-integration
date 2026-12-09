"""
Quantity Adjustment import service.

Processing pipeline:
  1. Parse CSV — extract Store Code, scanupc, adjquantity columns
  2. Skip blank rows (no scanupc)
  3. Group rows by STORE_CODE — each unique store code = one adjustment document
  4. For each store:
     a. Resolve store SID from Oracle:  SELECT sid FROM rps.store WHERE store_Code = ?
     b. Resolve sbs SID from Oracle:    SELECT sid FROM rps.subsidairy WHERE sbs_no = 1
  5. Chunk the store's rows into batches of 20
  6. For each batch:
     a. POST /api/backoffice/adjustment            → adj_sid
     b. Resolve each item SID from Oracle:
           SELECT sid FROM rps.invn_Sbs_item WHERE upc = ?
     c. POST /api/backoffice/adjustment/{adj_sid}/adjitem
     d. GET  /api/backoffice/adjustment?filter=(sid,eq,{adj_sid})  → rowversion
     e. PUT  /api/backoffice/adjustment/{adj_sid}  → status 4
  7. Persist each adjustment document to qty_adjustment_docs table
"""
import asyncio
import csv
import io
import logging
import uuid as _uuid
from typing import Any, Optional

import httpx

from app.core.timezone import now_pkt

logger = logging.getLogger(__name__)

BATCH_SIZE = 20

_ORA_IN_LIMIT = 999  # Oracle hard-limits IN (...) to 1000 expressions


def _chunks(lst: list, size: int):
    for i in range(0, len(lst), size):
        yield lst[i : i + size]


# ── In-memory cancel state ────────────────────────────────────────────────────
_active_import_id: Optional[str] = None
_cancel_requests: set = set()


def get_active_import_id() -> Optional[str]:
    return _active_import_id


def request_cancel_import() -> bool:
    """Signal the running import to stop after the current store/batch finishes."""
    global _active_import_id
    if not _active_import_id:
        return False
    _cancel_requests.add(_active_import_id)
    logger.info("Cancel requested for qty adjustment import %s", _active_import_id)
    return True


def _is_import_cancelled(import_id: str) -> bool:
    return import_id in _cancel_requests


# ── CSV parsing ──────────────────────────────────────────────────────────────

def parse_qty_adjustment_csv(file_bytes: bytes) -> list[dict]:
    """
    Parse CSV bytes. Returns list of row dicts with normalised uppercase keys.
    Rows without a 'SCANUPC' value are skipped.
    Blank/header-only rows are skipped.
    """
    for encoding in ("utf-8-sig", "utf-8", "latin-1"):
        try:
            text = file_bytes.decode(encoding)
            break
        except UnicodeDecodeError:
            continue
    else:
        raise ValueError("Could not decode CSV (tried utf-8, latin-1).")

    reader = csv.DictReader(io.StringIO(text))
    rows_out: list[dict] = []
    for row in reader:
        normalised = {k.strip().upper().replace(" ", "_"): str(v).strip()
                      for k, v in row.items() if k}
        upc = normalised.get("SCANUPC", "").strip()
        if not upc:
            continue
        rows_out.append(normalised)
    return rows_out


# ── Oracle helpers ────────────────────────────────────────────────────────────

async def _oracle_scalar(sql: str, oc: dict) -> Optional[str]:
    from app.services.oracle_service import run_query
    df = await run_query(
        oc["host"], oc["port"], oc["service_name"], oc["username"], oc["password"], sql
    )
    if df is None or df.is_empty():
        return None
    return str(df.row(0)[0])


async def _get_store_sid(store_code: str, cache: dict, oc: dict) -> Optional[str]:
    key = str(store_code).strip()
    if key not in cache:
        cache[key] = await _oracle_scalar(
            f"SELECT sid FROM rps.store WHERE store_Code = {key}", oc
        )
    return cache[key]


async def _get_sbs_sid(cache: dict, oc: dict) -> Optional[str]:
    if "__sbs1__" not in cache:
        cache["__sbs1__"] = await _oracle_scalar(
            "SELECT sid FROM rps.subsidiary WHERE sbs_no = 1", oc
        )
    return cache["__sbs1__"]


async def _oracle_row(sql: str, oc: dict) -> Optional[tuple]:
    from app.services.oracle_service import run_query
    df = await run_query(
        oc["host"], oc["port"], oc["service_name"], oc["username"], oc["password"], sql
    )
    if df is None or df.is_empty():
        return None
    return df.row(0)


async def _batch_load_item_info(upcs: list[str], cache: dict, oc: dict) -> None:
    """Bulk-load item SID/active for all given (already-normalized) UPCs.

    Uses the same 3-step lookup as _get_item_info but in bulk form:
      1. Exact upc IN (...)
      2. Leading-zero tolerant LTRIM match for numeric keys still missing
      3. ALU fallback for any still missing

    Reduces O(3 * N) individual connections to at most 3 queries total.
    """
    from app.services.item_master_service import _normalize_upc
    from app.services.oracle_service import run_query, run_query_with_pool

    async def _run_sql(sql: str):
        pool = oc.get("pool")
        if pool is not None:
            return await run_query_with_pool(pool, sql)
        return await run_query(
            oc["host"], oc["port"], oc["service_name"], oc["username"], oc["password"], sql
        )

    def _populate(df, key_col: str) -> None:
        if df is None or df.is_empty():
            return
        df.columns = [c.upper() for c in df.columns]
        for row in df.iter_rows(named=True):
            k = str(row.get(key_col) or "").strip()
            if k and k not in cache:
                cache[k] = (
                    str(row["SID"]) if row.get("SID") is not None else None,
                    int(row["ACTIVE"]) if row.get("ACTIVE") is not None else None,
                )

    # Normalize and deduplicate
    norm_upcs = list({_normalize_upc(u) for u in upcs if _normalize_upc(u)})
    unknown = [u for u in norm_upcs if u not in cache]
    if not unknown:
        return

    # Step 1 — exact UPC match
    for chunk in _chunks(unknown, _ORA_IN_LIMIT):
        placeholders = ", ".join(f"'{u.replace(chr(39), chr(39)*2)}'" for u in chunk)
        df = await _run_sql(
            f"SELECT upc, sid, active FROM rps.invn_Sbs_item WHERE upc IN ({placeholders})"
        )
        _populate(df, "UPC")

    # Step 2 — leading-zero tolerant for numeric keys still missing
    numeric_missing = [u for u in unknown if u not in cache and u.isdigit()]
    for chunk in _chunks(numeric_missing, _ORA_IN_LIMIT):
        placeholders = ", ".join(f"LTRIM(TRIM('{u.replace(chr(39), chr(39)*2)}'), '0')" for u in chunk)
        df = await _run_sql(
            f"SELECT upc, sid, active FROM rps.invn_Sbs_item "
            f"WHERE LTRIM(TRIM(upc), '0') IN ({placeholders})"
        )
        _populate(df, "UPC")

    # Step 3 — ALU fallback for anything still missing
    still_missing = [u for u in unknown if u not in cache]
    for chunk in _chunks(still_missing, _ORA_IN_LIMIT):
        placeholders = ", ".join(f"'{u.replace(chr(39), chr(39)*2)}'" for u in chunk)
        df = await _run_sql(
            f"SELECT alu, sid, active FROM rps.invn_Sbs_item WHERE alu IN ({placeholders})"
        )
        _populate(df, "ALU")

    # Mark any remaining unknowns as not found
    for u in unknown:
        if u not in cache:
            cache[u] = (None, None)


async def _get_item_info(upc: str, cache: dict, oc: dict) -> tuple[Optional[str], Optional[int]]:
    """Return (sid, active) for a UPC.  active=1 → active, 0 → inactive, None → not found.

    Lookup order:
      1. Exact upc match
      2. Leading-zero tolerant match (numeric keys only)
      3. ALU fallback (for CSVs that carry ALU/item-code instead of UPC)
    """
    from app.services.item_master_service import _normalize_upc
    key = _normalize_upc(upc)
    if not key:
        return (None, None)

    if key not in cache:
        safe_key = key.replace("'", "''")

        def _extract(row: Optional[tuple]) -> Optional[tuple]:
            if not row:
                return None
            return (
                str(row[0]) if row[0] is not None else None,
                int(row[1]) if row[1] is not None else None,
            )

        # 1. Exact UPC match — let exceptions propagate (no fallback on error)
        row = await _oracle_row(
            f"SELECT sid, active FROM rps.invn_Sbs_item WHERE upc = '{safe_key}'", oc
        )
        result = _extract(row)

        # 2. Leading-zero tolerant (only when the key is purely numeric and step 1 returned no row)
        if result is None and key.isdigit():
            row = await _oracle_row(
                f"SELECT sid, active FROM rps.invn_Sbs_item "
                f"WHERE LTRIM(TRIM(upc), '0') = LTRIM(TRIM('{safe_key}'), '0')",
                oc,
            )
            result = _extract(row)

        # 3. ALU fallback (only when steps 1 and 2 returned no row)
        if result is None:
            row = await _oracle_row(
                f"SELECT sid, active FROM rps.invn_Sbs_item WHERE alu = '{safe_key}'", oc
            )
            result = _extract(row)

        cache[key] = result if result is not None else (None, None)

    return cache[key]


async def _get_adj_reason_sid(oc: dict) -> Optional[str]:
    return await _oracle_scalar(
        "SELECT SID FROM RPS.PREF_REASON WHERE name = 'MANUALLY'", oc
    )


async def _get_item_qty(
    sbs_sid: str,
    store_sid: str,
    item_sid: str,
    cache: dict,
    oc: dict,
) -> int:
    """Return current qty for an item from rps.invn_sbs_item_qty. Returns 0 if not found."""
    key = f"{sbs_sid}:{store_sid}:{item_sid}"
    if key not in cache:
        raw = await _oracle_scalar(
            f"SELECT qty FROM rps.invn_sbs_item_qty "
            f"WHERE sbs_sid = '{sbs_sid}' "
            f"AND store_Sid = '{store_sid}' "
            f"AND invn_sbs_item_sid = '{item_sid}'",
            oc,
        )
        try:
            cache[key] = int(float(raw)) if raw is not None else 0
        except (ValueError, TypeError):
            cache[key] = 0
    return cache[key]


# ── RetailPro API calls ───────────────────────────────────────────────────────

def _rp_headers(auth_session: str) -> dict:
    return {
        "Accept": "application/json, version=2",
        "Auth-Session": auth_session,
        "Content-Type": "application/json",
    }


async def _create_adjustment_doc(
    http: httpx.AsyncClient,
    base_url: str,
    auth_session: str,
    store_sid: str,
    sbs_sid: str,
    adj_reason_sid: Optional[str] = None,
) -> tuple[Optional[str], dict, dict]:
    """POST /api/backoffice/adjustment
    Returns (adj_sid, payload_sent, response_json).
    """
    record: dict = {
        "originapplication": "rProPrismWeb",
        "status": 3,
        "adjtype": 0,
        "sbssid": sbs_sid,
        "creatingdoctype": 8,
        "origstoresid": store_sid,
        "reasonname": "MANUALLY",
        "storesid": store_sid,
    }
    if adj_reason_sid:
        record["adjreasonsid"] = adj_reason_sid
    payload = {"data": [record]}
    resp = await http.post(
        f"{base_url}/api/backoffice/adjustment",
        json=payload,
        headers=_rp_headers(auth_session),
    )
    try:
        resp_json = resp.json()
    except Exception:
        resp_json = {"raw": resp.text}

    data = resp_json.get("data") or [] if isinstance(resp_json, dict) else []
    adj_sid = data[0].get("sid") if data else None
    return adj_sid, payload, resp_json


async def _post_adj_items(
    http: httpx.AsyncClient,
    base_url: str,
    auth_session: str,
    adj_sid: str,
    item: dict,  # single item {item_sid, adj_value, upc}
) -> tuple[dict, dict, int]:
    """POST /api/backoffice/adjustment/{adj_sid}/adjitem for a single item.
    Returns (payload_sent, response_json, http_status_code).
    """
    payload = {
        "data": [
            {
                "originapplication": "RProPrismWeb",
                "adjsid": adj_sid,
                "itemsid": item["item_sid"],
                "itempos": 1,
                "adjvalue": item["adj_value"],
            }
        ]
    }
    resp = await http.post(
        f"{base_url}/api/backoffice/adjustment/{adj_sid}/adjitem",
        json=payload,
        headers=_rp_headers(auth_session),
    )
    try:
        resp_json = resp.json()
    except Exception:
        resp_json = {"raw": resp.text}
    return payload, resp_json, resp.status_code


async def _get_adjustment_rowversion(
    http: httpx.AsyncClient,
    base_url: str,
    auth_session: str,
    adj_sid: str,
) -> tuple[Optional[int], dict]:
    """
    GET /api/backoffice/adjustment?filter=(sid,eq,{adj_sid})
    Returns (rowversion, response_json).
    """
    resp = await http.get(
        f"{base_url}/api/backoffice/adjustment",
        params={"filter": f"(sid,eq,{adj_sid})"},
        headers=_rp_headers(auth_session),
    )
    try:
        resp_json = resp.json()
    except Exception:
        resp_json = {"raw": resp.text}

    data = resp_json.get("data") or [] if isinstance(resp_json, dict) else []
    rowversion = data[0].get("rowversion") if data else None
    return rowversion, resp_json


async def _finalize_adjustment(
    http: httpx.AsyncClient,
    base_url: str,
    auth_session: str,
    adj_sid: str,
    rowversion: int,
) -> tuple[dict, dict, int]:
    """PUT /api/backoffice/adjustment/{adj_sid} → status 4.
    Returns (payload_sent, response_json, http_status_code).
    """
    payload = {"data": [{"rowversion": rowversion, "status": 4}]}
    resp = await http.put(
        f"{base_url}/api/backoffice/adjustment/{adj_sid}",
        json=payload,
        headers=_rp_headers(auth_session),
    )
    try:
        resp_json = resp.json()
    except Exception:
        resp_json = {"raw": resp.text}
    return payload, resp_json, resp.status_code



async def _post_adj_comment(
    http: httpx.AsyncClient,
    base_url: str,
    auth_session: str,
    adj_sid: str,
    comment: str,
) -> tuple[dict, dict]:
    """POST /api/backoffice/adjustment/{adj_sid}/adjcomment with filename as comment."""
    payload = {
        "data": [{
            "originapplication": "RProPrismWeb",
            "adjsid": adj_sid,
            "comments": comment,
        }]
    }
    resp = await http_call_with_retry(
        http.post,
        f"{base_url}/api/backoffice/adjustment/{adj_sid}/adjcomment",
        params={"comments": comment},
        json=payload,
        headers=_rp_headers(auth_session),
        idempotent=False,
    )
    try:
        resp_json = resp.json()
    except Exception:
        resp_json = {"raw": resp.text}
    return payload, resp_json


# ── DB persistence ────────────────────────────────────────────────────────────

async def _persist_adj_doc(doc_data: dict) -> None:
    from app.db.postgres import get_session
    from app.models.qty_adjustment_doc import QtyAdjustmentDoc

    existing_id = doc_data.get("_existing_id")

    async with get_session() as session:
        async with session.begin():
            if existing_id:
                doc = await session.get(QtyAdjustmentDoc, existing_id)
                if doc:
                    doc.store_sid       = doc_data.get("store_sid")
                    doc.sbs_sid         = doc_data.get("sbs_sid")
                    doc.adj_sid         = doc_data.get("adj_sid")
                    doc.item_count      = doc_data.get("item_count", 0)
                    doc.posted_count    = doc_data.get("posted_count", 0)
                    doc.error_count     = doc_data.get("error_count", 0)
                    doc.status          = doc_data.get("status", "pending")
                    doc.error_message   = doc_data.get("error_message")
                    doc.api_create_payload   = doc_data.get("api_create_payload")
                    doc.api_create_response  = doc_data.get("api_create_response")
                    doc.api_items_payload    = doc_data.get("api_items_payload")
                    doc.api_items_response   = doc_data.get("api_items_response")
                    doc.api_get_response     = doc_data.get("api_get_response")
                    doc.api_finalize_payload = doc_data.get("api_finalize_payload")
                    doc.api_finalize_response= doc_data.get("api_finalize_response")
                    doc.api_comment_payload  = doc_data.get("api_comment_payload")
                    doc.api_comment_response = doc_data.get("api_comment_response")
                    doc.items_data      = doc_data.get("items_data")
                    doc.raw_rows        = doc_data.get("raw_rows")
                    if doc_data.get("status") == "posted":
                        doc.posted_at = now_pkt()
                    return
            doc = QtyAdjustmentDoc(
                id=_uuid.uuid4(),
                source_file=doc_data.get("source_file"),
                store_code=doc_data.get("store_code"),
                store_name=doc_data.get("store_name"),
                store_sid=doc_data.get("store_sid"),
                sbs_sid=doc_data.get("sbs_sid"),
                adj_sid=doc_data.get("adj_sid"),
                item_count=doc_data.get("item_count", 0),
                posted_count=doc_data.get("posted_count", 0),
                error_count=doc_data.get("error_count", 0),
                status=doc_data.get("status", "pending"),
                error_message=doc_data.get("error_message"),
                api_create_payload=doc_data.get("api_create_payload"),
                api_create_response=doc_data.get("api_create_response"),
                api_items_payload=doc_data.get("api_items_payload"),
                api_items_response=doc_data.get("api_items_response"),
                api_get_response=doc_data.get("api_get_response"),
                note=doc_data.get("note"),
                api_finalize_payload=doc_data.get("api_finalize_payload"),
                api_finalize_response=doc_data.get("api_finalize_response"),
                api_comment_payload=doc_data.get("api_comment_payload"),
                api_comment_response=doc_data.get("api_comment_response"),
                items_data=doc_data.get("items_data"),
                raw_rows=doc_data.get("raw_rows"),
                posted_at=now_pkt() if doc_data.get("status") == "posted" else None,
            )
            session.add(doc)


# ── File-level duplicate guard ───────────────────────────────────────────────

async def _is_source_file_already_processed(base_name: str) -> bool:
    """Return True if any qty adjustment doc already exists for this filename."""
    from app.db.postgres import get_session
    from app.models.qty_adjustment_doc import QtyAdjustmentDoc
    from sqlalchemy import select, func
    async with get_session() as session:
        count = await session.scalar(
            select(func.count()).select_from(QtyAdjustmentDoc)
            .where(QtyAdjustmentDoc.source_file.like(f"{base_name}::%"))
        )
    return (count or 0) > 0


# ── Already-processed guard (Oracle) ─────────────────────────────────────────



ADJ_ITEM_LIMIT = 900  # max items per adjustment document


async def _process_store_batch(
    store_code: str,
    rows: list[dict],
    source_file: str,
    base_url: str,
    auth_session: str,
    http: httpx.AsyncClient,
    oc: dict,
    store_sid_cache: dict,
    sbs_sid_cache: dict,
    item_info_cache: dict,
    item_qty_cache: dict,
    adj_reason_sid: Optional[str] = None,
    existing_doc_id=None,
) -> list[dict]:
    """
    Process all rows for a single STORE_CODE.
    If items > ADJ_ITEM_LIMIT (900), creates multiple adjustment documents.
    Returns a list of doc result dicts (one per document/chunk).
    """
    store_name = str(rows[0].get("STORE_NAME", "")).strip()

    store_sid = await _get_store_sid(store_code, store_sid_cache, oc)
    sbs_sid = await _get_sbs_sid(sbs_sid_cache, oc)

    # Base error doc (used for early-exit errors)
    err_doc: dict = {
        "source_file": source_file,
        "store_code": store_code,
        "store_name": store_name,
        "store_sid": store_sid,
        "sbs_sid": sbs_sid,
        "adj_sid": None,
        "item_count": len(rows),
        "posted_count": 0,
        "error_count": 0,
        "status": "error",
        "error_message": None,
        "items_data": [],
        "raw_rows": rows,
        "_existing_id": existing_doc_id,
    }

    if not store_sid:
        logger.warning("No store SID found for store_code=%s — skipping %d rows", store_code, len(rows))
        err_doc["error_message"] = f"Store SID not found in Oracle for store_code={store_code}"
        err_doc["error_count"] = len(rows)
        await _persist_adj_doc(err_doc)
        return [err_doc]

    if not sbs_sid:
        logger.warning("[QtyAdj] No sbs SID found (sbs_no=1) for store_code='%s'", store_code)

    # ── Pre-flight: validate every item before any API call ──────────────────
    preflight_items: list[dict] = []
    preflight_has_error = False

    for row in rows:
        upc = row.get("SCANUPC", "").strip()
        try:
            csv_delta = int(float(row.get("ADJQUANTITY", "0") or "0"))
        except (ValueError, TypeError):
            csv_delta = 0

        item_err: Optional[str] = None
        try:
            from app.services.item_master_service import _normalize_upc as _nu
            upc = _nu(upc) or upc
            item_sid, item_active = await _get_item_info(upc, item_info_cache, oc)
        except Exception as _exc:
            item_sid, item_active = None, None
            item_err = f"Oracle lookup error: {_exc}"
            logger.warning("[QtyAdj] Oracle item lookup failed upc=%s: %s", upc, _exc)

        if item_err is None:
            if item_sid is None:
                item_err = "Item not found in Oracle"
                preflight_has_error = True
            elif item_active == 0:
                item_err = "Item is inactive"
                preflight_has_error = True
        else:
            preflight_has_error = True

        preflight_items.append({
            "upc":         upc,
            "csv_delta":   csv_delta,
            "current_qty": 0,
            "adj_value":   0,
            "item_sid":    item_sid,
            "active":      item_active,
            "ok":          False,
            "error":       item_err,
        })

    if preflight_has_error:
        err_doc["items_data"]    = preflight_items
        err_doc["error_count"]   = len(preflight_items)
        err_doc["error_message"] = (
            "One or more items in this group are not found or inactive in Oracle. "
            "Group was not processed — see item details for per-item errors."
        )
        await _persist_adj_doc(err_doc)
        return [err_doc]

    # ── Chunk items into batches of ADJ_ITEM_LIMIT ────────────────────────────
    chunks    = [preflight_items[i:i + ADJ_ITEM_LIMIT] for i in range(0, len(preflight_items), ADJ_ITEM_LIMIT)]
    chunk_rows = [rows[i:i + ADJ_ITEM_LIMIT]           for i in range(0, len(rows),            ADJ_ITEM_LIMIT)]
    file_comment = source_file.split("::")[0]
    all_chunk_docs: list[dict] = []

    for chunk_idx, chunk_pf in enumerate(chunks):
        c_rows = chunk_rows[chunk_idx] if chunk_idx < len(chunk_rows) else rows

        doc_data: dict = {
            "source_file": source_file,
            "store_code":  store_code,
            "store_name":  store_name,
            "store_sid":   store_sid,
            "sbs_sid":     sbs_sid,
            "adj_sid":     None,
            "item_count":  len(chunk_pf),
            "posted_count": 0,
            "error_count":  0,
            "status":       "error",
            "error_message": None,
            "items_data":   list(chunk_pf),
            "raw_rows":     c_rows,
            "_existing_id": existing_doc_id if len(chunks) == 1 else None,
        }

        try:
            # ── Step 1: Create adjustment document ───────────────────────────
            adj_sid, create_payload, create_resp = await _create_adjustment_doc(
                http, base_url, auth_session, store_sid, sbs_sid or "",
                adj_reason_sid=adj_reason_sid,
            )
            doc_data["api_create_payload"]  = create_payload
            doc_data["api_create_response"] = create_resp

            if not adj_sid:
                doc_data["error_message"] = f"No adj_sid in create response: {create_resp}"
                doc_data["error_count"]   = len(chunk_pf)
                await _persist_adj_doc(doc_data)
                all_chunk_docs.append(doc_data)
                continue

            doc_data["adj_sid"] = adj_sid

            # ── Step 1b: Post filename as comment ─────────────────────────────
            comment_payload, comment_resp = await _post_adj_comment(
                http, base_url, auth_session, adj_sid, file_comment
            )
            doc_data["api_comment_payload"]  = comment_payload
            doc_data["api_comment_response"] = comment_resp

            # ── Step 2: Compute adj values for this chunk ─────────────────────
            items_for_api: list[dict] = []
            items_detail:  list[dict] = []

            for row in c_rows:
                upc = row.get("SCANUPC", "").strip()
                try:
                    csv_delta = int(float(row.get("ADJQUANTITY", "0") or "0"))
                except (ValueError, TypeError):
                    csv_delta = 0

                from app.services.item_master_service import _normalize_upc as _nu
                upc = _nu(upc) or upc
                item_sid, _ = await _get_item_info(upc, item_info_cache, oc)

                current_qty = 0
                if item_sid and sbs_sid and store_sid:
                    try:
                        current_qty = await _get_item_qty(
                            sbs_sid, store_sid, item_sid, item_qty_cache, oc
                        )
                    except Exception as qty_exc:
                        logger.warning(
                            "[QtyAdj] Oracle qty lookup failed upc=%s item_sid=%s: %s",
                            upc, item_sid, qty_exc,
                        )

                adj_value = current_qty + csv_delta
                items_detail.append({
                    "upc":         upc,
                    "csv_delta":   csv_delta,
                    "current_qty": current_qty,
                    "adj_value":   adj_value,
                    "item_sid":    item_sid,
                    "ok":          False,
                    "error":       None,
                })
                items_for_api.append({"item_sid": item_sid, "adj_value": adj_value, "upc": upc})

            doc_data["items_data"] = items_detail

            # ── Step 3: Post items one by one ─────────────────────────────────
            all_items_payloads:  list[dict] = []
            all_items_responses: list[dict] = []

            for idx, item in enumerate(items_for_api):
                if not item.get("item_sid"):
                    continue

                for attempt in range(2):
                    try:
                        i_payload, i_resp, i_status = await _post_adj_items(
                            http, base_url, auth_session, adj_sid, item
                        )
                        all_items_payloads.append(i_payload)
                        all_items_responses.append(i_resp)

                        i_ok = i_status < 400
                        if i_ok and isinstance(i_resp, dict):
                            if i_resp.get("errors") or i_resp.get("error"):
                                i_ok = False

                        if not i_ok:
                            _i_err_detail = None
                            if isinstance(i_resp, dict):
                                _i_err_detail = i_resp.get("errors") or i_resp.get("error")
                            items_detail[idx]["error"] = (
                                f"POST adjitem HTTP {i_status}"
                                + (f": {_i_err_detail}" if _i_err_detail else "")
                            )
                            logger.warning(
                                "[QtyAdj] POST adjitem failed store=%s adj_sid=%s upc=%s HTTP %d",
                                store_code, adj_sid, item.get("upc"), i_status,
                            )
                        else:
                            items_detail[idx]["ok"] = True
                        break

                    except (httpx.ReadTimeout, httpx.ConnectTimeout,
                            httpx.ConnectError, httpx.RemoteProtocolError) as net_exc:
                        if attempt == 0:
                            logger.warning(
                                "[QtyAdj] Network error on attempt 1 for upc=%s — waiting 30s",
                                item.get("upc"),
                            )
                            await asyncio.sleep(30)
                        else:
                            items_detail[idx]["error"] = f"Network error (after retry): {net_exc}"
                            logger.warning(
                                "[QtyAdj] POST adjitem failed after retry store=%s upc=%s: %s",
                                store_code, item.get("upc"), net_exc,
                            )

                    except Exception as item_exc:
                        items_detail[idx]["error"] = f"Unexpected error posting item: {item_exc}"
                        logger.warning(
                            "[QtyAdj] POST adjitem unexpected exception store=%s upc=%s: %s",
                            store_code, item.get("upc"), item_exc,
                        )
                        break

                await asyncio.sleep(2)

            doc_data["api_items_payload"]  = all_items_payloads
            doc_data["api_items_response"] = all_items_responses

            # ── Step 4: Get rowversion ────────────────────────────────────────
            rowversion, get_resp = await _get_adjustment_rowversion(
                http, base_url, auth_session, adj_sid
            )
            doc_data["api_get_response"] = get_resp

            if rowversion is None:
                doc_data["error_message"] = f"Could not get rowversion: {get_resp}"
                doc_data["error_count"]   = len(chunk_pf)
                await _persist_adj_doc(doc_data)
                all_chunk_docs.append(doc_data)
                continue

            # ── Step 5: Finalize (status → 4) ────────────────────────────────
            fin_payload, fin_resp, fin_status = await _finalize_adjustment(
                http, base_url, auth_session, adj_sid, rowversion
            )
            doc_data["api_finalize_payload"]  = fin_payload
            doc_data["api_finalize_response"] = fin_resp

            _fin_ok = fin_status < 400
            if _fin_ok and isinstance(fin_resp, dict):
                if fin_resp.get("errors") or fin_resp.get("error"):
                    _fin_ok = False

            if not _fin_ok:
                _fin_err_detail = None
                if isinstance(fin_resp, dict):
                    _fin_err_detail = fin_resp.get("errors") or fin_resp.get("error")
                doc_data["error_message"] = (
                    f"[Step 5 failed] PUT finalize returned HTTP {fin_status}. "
                    + (f"RetailPro error: {_fin_err_detail}. " if _fin_err_detail else "")
                    + "Full response → see Step 5 Finalize Response in API trace."
                )
                doc_data["error_count"] = len(chunk_pf)
                logger.warning(
                    "[QtyAdj] Finalize failed store=%s adj_sid=%s chunk=%d/%d HTTP %d",
                    store_code, adj_sid, chunk_idx + 1, len(chunks), fin_status,
                )
                await _persist_adj_doc(doc_data)
                all_chunk_docs.append(doc_data)
                continue

            logger.info(
                "[QtyAdj] Finalize OK store=%s adj_sid=%s chunk=%d/%d",
                store_code, adj_sid, chunk_idx + 1, len(chunks),
            )
            posted = sum(1 for it in doc_data["items_data"] if it.get("ok"))
            errors = len(doc_data["items_data"]) - posted
            doc_data.update({
                "posted_count": posted,
                "error_count":  errors,
                "status": "posted" if errors == 0 else ("partial" if posted > 0 else "error"),
            })

        except Exception as exc:
            logger.exception("Error processing qty adj store=%s chunk=%d", store_code, chunk_idx)
            doc_data["error_message"] = str(exc)
            doc_data["error_count"]   = len(chunk_pf)

        try:
            await _persist_adj_doc(doc_data)
        except Exception as db_exc:
            logger.error("[QtyAdj] Failed to persist adj doc store=%s chunk=%d: %s", store_code, chunk_idx, db_exc)

        logger.info(
            "[QtyAdj] Store=%s chunk=%d/%d adj_sid=%s items=%d posted=%d errors=%d",
            store_code, chunk_idx + 1, len(chunks), doc_data.get("adj_sid"),
            doc_data["item_count"], doc_data["posted_count"], doc_data["error_count"],
        )
        all_chunk_docs.append(doc_data)

    return all_chunk_docs


# ── Main entry point ──────────────────────────────────────────────────────────

async def process_qty_adjustment_csv(
    file_bytes: bytes,
    source_file: str = "qty_adjustment.csv",
) -> dict:
    """
    Full pipeline: parse CSV → group by STORE_CODE → one adjustment document per store.
    Supports cooperative cancellation via request_cancel_import().
    Returns a summary dict.
    """
    from app.services.retailpro_auth import get_auth_session, sit_session, stand_session
    from app.db.settings_store import get_setting

    global _active_import_id
    import_id = str(_uuid.uuid4())
    _active_import_id = import_id
    _cancel_requests.discard(import_id)

    batch_started_at = now_pkt()

    # File-level duplicate guard — same filename cannot be re-imported
    base_name = source_file.split("::")[0]
    try:
        if await _is_source_file_already_processed(base_name):
            _active_import_id = None
            logger.warning("[QtyAdj] File '%s' already processed — rejecting re-import.", base_name)
            return {
                "ok": False,
                "error": (
                    f"File '{base_name}' has already been processed. "
                    "Same-named files cannot be re-imported. "
                    "Rename the file if this is a new batch."
                ),
                "docs": [],
            }
    except Exception as _dup_exc:
        logger.warning("[QtyAdj] File duplicate check failed (proceeding): %s", _dup_exc)

    rows = parse_qty_adjustment_csv(file_bytes)
    if not rows:
        _active_import_id = None
        return {"ok": False, "error": "No data rows found (all rows missing SCANUPC).", "docs": []}

    oc = {
        "host":         (await get_setting("oracle_host"))         or "",
        "port":         int((await get_setting("oracle_port"))     or "1521"),
        "service_name": (await get_setting("oracle_service_name")) or "",
        "username":     (await get_setting("oracle_username"))     or "",
        "password":     (await get_setting("oracle_password"))     or "",
    }

    # Create Oracle connection pool — reduces per-item connection overhead
    from app.services.oracle_service import create_oracle_pool, close_oracle_pool
    try:
        oc["pool"] = await create_oracle_pool(
            oc["host"], oc["port"], oc["service_name"],
            oc["username"], oc["password"],
            min_size=1, max_size=5,
        )
        logger.info("[QtyAdj] Oracle connection pool created.")
    except Exception as exc:
        logger.warning("[QtyAdj] Oracle pool creation failed, using per-query connections: %s", exc)
        oc["pool"] = None

    base_url = ((await get_setting("retailpro_base_url")) or "").rstrip("/")
    auth_session: Optional[str] = None

    cancelled = False
    all_docs: list[dict] = []
    try:
        auth_session = await get_auth_session()
        await sit_session(base_url, auth_session)

        # Group rows by STORE_CODE — each unique store code = one adjustment document
        store_groups: dict[str, list[dict]] = {}
        for row in rows:
            sc = str(row.get("STORE_CODE", "") or "").strip().upper()
            store_groups.setdefault(sc, []).append(row)

        store_sid_cache: dict = {}
        sbs_sid_cache: dict = {}
        item_info_cache: dict = {}
        item_qty_cache: dict = {}

        adj_reason_sid = await _get_adj_reason_sid(oc)
        if not adj_reason_sid:
            logger.warning("[QtyAdj] Could not resolve adjreasonsid from Oracle (PREF_REASON name=MANUALLY)")

        # Bulk pre-load all item SIDs across the entire CSV in 3 queries max
        from app.services.item_master_service import _normalize_upc as _nu
        all_upcs = list({
            _nu(row.get("SCANUPC", ""))
            for store_rows in store_groups.values()
            for row in store_rows
            if _nu(row.get("SCANUPC", ""))
        })
        if all_upcs:
            await _batch_load_item_info(all_upcs, item_info_cache, oc)
            logger.info("[QtyAdj] Pre-loaded %d UPCs into item cache.", len(all_upcs))

        _timeout = httpx.Timeout(connect=30.0, read=600.0, write=120.0, pool=30.0)
        async with httpx.AsyncClient(timeout=_timeout, verify=False, follow_redirects=True) as http:
            for store_code, store_rows in store_groups.items():
                if _is_import_cancelled(import_id):
                    logger.info(
                        "QTY adjustment import %s cancelled — stopped after %d stores",
                        import_id, len(all_docs),
                    )
                    cancelled = True
                    break
                docs = await _process_store_batch(
                    store_code=store_code,
                    rows=store_rows,
                    source_file=source_file,
                    base_url=base_url,
                    auth_session=auth_session,
                    http=http,
                    oc=oc,
                    store_sid_cache=store_sid_cache,
                    sbs_sid_cache=sbs_sid_cache,
                    item_info_cache=item_info_cache,
                    item_qty_cache=item_qty_cache,
                    adj_reason_sid=adj_reason_sid,
                )
                all_docs.extend(docs)
    finally:
        if _active_import_id == import_id:
            _active_import_id = None
        _cancel_requests.discard(import_id)
        if oc.get("pool") is not None:
            try:
                await close_oracle_pool(oc["pool"])
                logger.info("[QtyAdj] Oracle connection pool closed.")
            except Exception as _pe:
                logger.warning("[QtyAdj] Oracle pool close failed: %s", _pe)
        if auth_session:
            try:
                await stand_session(base_url, auth_session)
            except Exception as _se:
                logger.warning("[QtyAdj] stand_session failed during cleanup: %s", _se)

    total_docs   = len(all_docs)
    posted_docs  = sum(1 for d in all_docs if d.get("status") == "posted")
    partial_docs = sum(1 for d in all_docs if d.get("status") == "partial")
    error_docs   = sum(1 for d in all_docs if d.get("status") == "error")
    total_items  = sum(d.get("item_count", 0) for d in all_docs)
    posted_items = sum(d.get("posted_count", 0) for d in all_docs)

    batch_completed_at = now_pkt()
    duration_seconds   = round((batch_completed_at - batch_started_at).total_seconds())

    return {
        "ok":               True,
        "cancelled":        cancelled,
        "total_rows":       len(rows),
        "total_docs":       total_docs,
        "posted_docs":      posted_docs,
        "partial_docs":     partial_docs,
        "error_docs":       error_docs,
        "total_items":      total_items,
        "posted_items":     posted_items,
        "started_at":       batch_started_at.strftime("%d-%b-%Y %H:%M:%S"),
        "completed_at":     batch_completed_at.strftime("%d-%b-%Y %H:%M:%S"),
        "duration_seconds": duration_seconds,
    }


# ── Retry ─────────────────────────────────────────────────────────────────────

async def retry_qty_adj_doc(doc_id: str) -> dict:
    """Re-run the full pipeline for a single failed QTY adjustment doc."""
    import uuid as _uuid_mod
    from app.db.postgres import get_session
    from app.models.qty_adjustment_doc import QtyAdjustmentDoc
    from app.services.retailpro_auth import get_auth_session
    from app.db.settings_store import get_setting

    try:
        oid = _uuid_mod.UUID(doc_id)
    except ValueError:
        raise ValueError("Invalid document ID.")

    async with get_session() as session:
        doc = await session.get(QtyAdjustmentDoc, oid)

    if not doc:
        raise ValueError("Document not found.")
    if doc.status == "posted":
        raise ValueError("Document is already posted.")
    if not doc.raw_rows:
        raise ValueError("No raw CSV data stored for this document — cannot retry.")

    base_url = ((await get_setting("retailpro_base_url")) or "").rstrip("/")
    auth_session = await get_auth_session()
    oc = {
        "host":         (await get_setting("oracle_host"))         or "",
        "port":         int((await get_setting("oracle_port"))     or "1521"),
        "service_name": (await get_setting("oracle_service_name")) or "",
        "username":     (await get_setting("oracle_username"))     or "",
        "password":     (await get_setting("oracle_password"))     or "",
    }
    adj_reason_sid = (await get_setting("adj_reason_sid")) or None

    async with httpx.AsyncClient(timeout=120) as http:
        results = await _process_store_batch(
            store_code=doc.store_code or "",
            rows=doc.raw_rows,
            source_file=doc.source_file or "retry",
            base_url=base_url,
            auth_session=auth_session,
            http=http,
            oc=oc,
            store_sid_cache={},
            sbs_sid_cache={},
            item_info_cache={},
            item_qty_cache={},
            adj_reason_sid=adj_reason_sid,
            existing_doc_id=oid,
        )
    result = results[0] if results else {"status": "error", "error_message": "No result returned"}
    return result
