import time
import logging

from app.core.timezone import now_pkt
from app.db.postgres import get_session
from app.db.settings_store import get_setting
from app.models.activity_log import write_log
from app.models.system_config import SystemConfig
from app.services.ftp_service import (
    list_all_files,
    download_excel_file,
    move_ftp_file_to_processed,
)

logger = logging.getLogger(__name__)

_IM_EXTS = (".xlsx", ".csv")


async def _log_ftp_error(activity_type: str, detail: str, duration_ms: float = 0) -> None:
    """Write a failed ftp_poll entry to the Activity Log so errors are visible in the UI."""
    async with get_session() as session:
        async with session.begin():
            await write_log(
                session, activity_type=activity_type, status="failed",
                details=detail, duration_ms=duration_ms, metadata={},
            )


async def _poll_item_master(host: str, port: int, user: str, password: str,
                            protocol: str) -> tuple[int, int]:
    """
    Poll the Item Master import path and process every .xlsx and .csv file found.

    - Accepts both Excel (.xlsx) and CSV (.csv) — routed by file extension.
    - No filename keyword filtering: any supported file in the path is processed.
    - No seen-file deduplication: files are always picked up, so uploading a file
      with the same name as a previous batch will always be reprocessed.
    - After processing, the file is moved to {import_path}/processed/ with a timestamp
      suffix so the source folder stays clean for the next upload.

    Returns (files_processed_count, rows_processed_count).
    """
    import_path = (await get_setting("ftp_import_path", "/")) or "/"
    processed_path = import_path.rstrip("/") + "/processed"

    try:
        all_files = list_all_files(host, port, user, password, import_path, protocol)
    except Exception as exc:
        msg = f"[Item Master] {protocol.upper()} listing failed for path '{import_path}': {exc}"
        logger.error(msg)
        await _log_ftp_error("item_master", msg)
        return 0, 0

    # Keep only supported extensions; exclude anything inside a processed sub-folder
    all_files = [
        f for f in all_files
        if f.lower().endswith(_IM_EXTS) and "processed" not in f.lower()
    ]

    if not all_files:
        logger.info("[Item Master] No .xlsx or .csv files found in import path.")
        return 0, 0

    files_processed = 0
    im_processed = 0

    for filename in all_files:
        files_processed += 1
        file_start = time.monotonic()

        try:
            file_bytes = download_excel_file(filename, host, port, user, password, import_path, protocol)
        except Exception as exc:
            msg = f"[Item Master] Download failed for {filename}: {exc}"
            logger.error(msg)
            await _log_ftp_error("item_master", msg)
            continue

        try:
            import asyncio
            from app.services.item_master_service import process_excel_batch, process_csv_batch
            from app.services.email_service import send_batch_email
            # Unique batch key: filename + timestamp so re-uploads of the same
            # filename always produce a separate, distinct batch.
            batch_key = f"{filename}::{now_pkt().strftime('%Y%m%d_%H%M%S')}"
            if filename.lower().endswith(".csv"):
                result = await process_csv_batch(file_bytes, source_file=batch_key)
            else:
                result = await process_excel_batch(file_bytes, source_file=batch_key)

            im_processed += result.get("total", 0)
            summary = (
                f"Item Master {filename}: "
                f"total={result.get('total', 0)} "
                f"created={result.get('created', 0)} "
                f"updated={result.get('updated', 0)} "
                f"errors={result.get('errors', 0)}"
            )
            logger.info(summary)
            status_str = "success"
            asyncio.create_task(send_batch_email("item_master", batch_key, result))
        except Exception as exc:
            summary = f"Item Master processing failed for {filename}: {exc}"
            logger.error(summary)
            status_str = "failed"

        duration_ms = round((time.monotonic() - file_start) * 1000, 2)
        async with get_session() as session:
            async with session.begin():
                await write_log(
                    session, activity_type="item_master", status=status_str,
                    details=summary, duration_ms=duration_ms,
                    metadata={"filename": filename},
                )

        try:
            move_ftp_file_to_processed(filename, import_path, processed_path, host, port, user, password, protocol)
        except Exception as exc:
            logger.warning(f"[Item Master] Could not move {filename} to processed: {exc}")

    return files_processed, im_processed


async def _poll_qty_adjustment(host: str, port: int, user: str, password: str,
                               protocol: str) -> tuple[int, int]:
    """
    Poll the Qty Adjustment import path and process every .csv file found.
    Returns (files_processed_count, docs_processed_count).
    """
    import_path = (await get_setting("ftp_qty_adjust_import_path", "/")) or "/"
    processed_path = import_path.rstrip("/") + "/processed"

    try:
        all_files = list_all_files(host, port, user, password, import_path, protocol)
    except Exception as exc:
        msg = f"[QtyAdj] {protocol.upper()} listing failed for path '{import_path}': {exc}"
        logger.error(msg)
        await _log_ftp_error("qty_adjustment", msg)
        return 0, 0

    all_files = [
        f for f in all_files
        if f.lower().endswith(".csv") and "processed" not in f.lower()
    ]

    if not all_files:
        logger.info("[QtyAdj] No .csv files found in qty adjustment import path.")
        return 0, 0

    files_processed = 0
    docs_processed = 0

    for filename in all_files:
        files_processed += 1
        file_start = time.monotonic()
        status_str = "failed"
        summary = ""

        try:
            file_bytes = download_excel_file(filename, host, port, user, password, import_path, protocol)
        except Exception as exc:
            msg = f"[QtyAdj] Download failed for {filename}: {exc}"
            logger.error(msg)
            await _log_ftp_error("qty_adjustment", msg)
            continue

        try:
            import asyncio
            from app.services.qty_adjustment_service import process_qty_adjustment_csv
            from app.services.email_service import send_batch_email
            batch_key = f"{filename}::{now_pkt().strftime('%Y%m%d_%H%M%S')}"
            result = await process_qty_adjustment_csv(file_bytes, source_file=batch_key)
            docs_processed += result.get("total_docs", 0)
            summary = (
                f"QtyAdj {filename}: "
                f"docs={result.get('total_docs', 0)} "
                f"posted={result.get('posted_docs', 0)} "
                f"errors={result.get('error_docs', 0)} "
                f"items={result.get('total_items', 0)}"
            )
            logger.info(summary)
            status_str = "success"
            asyncio.create_task(send_batch_email("qty_adjustment", batch_key, result))
        except Exception as exc:
            summary = f"QtyAdj processing failed for {filename}: {exc}"
            logger.error(summary)

        duration_ms = round((time.monotonic() - file_start) * 1000, 2)
        async with get_session() as session:
            async with session.begin():
                await write_log(
                    session, activity_type="qty_adjustment", status=status_str,
                    details=summary, duration_ms=duration_ms,
                    metadata={"filename": filename},
                )

        try:
            move_ftp_file_to_processed(filename, import_path, processed_path, host, port, user, password, protocol)
        except Exception as exc:
            logger.warning(f"[QtyAdj] Could not move {filename} to processed: {exc}")

    return files_processed, docs_processed


async def _poll_price_adjustment(host: str, port: int, user: str, password: str,
                                 protocol: str) -> tuple[int, int]:
    """
    Poll the Price Adjustment import path and process every .csv file found.
    Returns (files_processed_count, docs_processed_count).
    """
    import_path = (await get_setting("ftp_price_adj_import_path", "/")) or "/"
    processed_path = import_path.rstrip("/") + "/processed"

    try:
        all_files = list_all_files(host, port, user, password, import_path, protocol)
    except Exception as exc:
        msg = f"[PriceAdj] {protocol.upper()} listing failed for path '{import_path}': {exc}"
        logger.error(msg)
        await _log_ftp_error("price_adjustment", msg)
        return 0, 0

    all_files = [
        f for f in all_files
        if f.lower().endswith(".csv") and "processed" not in f.lower()
    ]

    if not all_files:
        logger.info("[PriceAdj] No .csv files found in price adjustment import path.")
        return 0, 0

    files_processed = 0
    docs_processed = 0

    for filename in all_files:
        files_processed += 1
        file_start = time.monotonic()
        status_str = "failed"
        summary = ""

        try:
            file_bytes = download_excel_file(filename, host, port, user, password, import_path, protocol)
        except Exception as exc:
            msg = f"[PriceAdj] Download failed for {filename}: {exc}"
            logger.error(msg)
            await _log_ftp_error("price_adjustment", msg)
            continue

        try:
            import asyncio
            from app.services.price_adjustment_service import process_price_adjustment_csv
            from app.services.email_service import send_batch_email
            batch_key = f"{filename}::{now_pkt().strftime('%Y%m%d_%H%M%S')}"
            result = await process_price_adjustment_csv(file_bytes, source_file=batch_key)
            docs_processed += result.get("total_docs", 0)
            summary = (
                f"PriceAdj {filename}: "
                f"docs={result.get('total_docs', 0)} "
                f"posted={result.get('posted_docs', 0)} "
                f"errors={result.get('error_docs', 0)} "
                f"items={result.get('total_items', 0)}"
            )
            logger.info(summary)
            status_str = "success"
            asyncio.create_task(send_batch_email("price_adjustment", batch_key, result))
        except Exception as exc:
            summary = f"PriceAdj processing failed for {filename}: {exc}"
            logger.error(summary)

        duration_ms = round((time.monotonic() - file_start) * 1000, 2)
        async with get_session() as session:
            async with session.begin():
                await write_log(
                    session, activity_type="price_adjustment", status=status_str,
                    details=summary, duration_ms=duration_ms,
                    metadata={"filename": filename},
                )

        try:
            move_ftp_file_to_processed(filename, import_path, processed_path, host, port, user, password, protocol)
        except Exception as exc:
            logger.warning(f"[PriceAdj] Could not move {filename} to processed: {exc}")

    return files_processed, docs_processed


async def _poll_grn(host: str, port: int, user: str, password: str,
                    protocol: str) -> tuple[int, int]:
    """
    Poll the GRN import path and process every .csv file found.
    Returns (files_processed_count, docs_processed_count).
    """
    import_path = (await get_setting("ftp_grn_import_path", "/")) or "/"
    processed_path = import_path.rstrip("/") + "/processed"

    try:
        all_files = list_all_files(host, port, user, password, import_path, protocol)
    except Exception as exc:
        msg = f"[GRN] {protocol.upper()} listing failed for path '{import_path}': {exc}"
        logger.error(msg)
        await _log_ftp_error("grn", msg)
        return 0, 0

    all_files = [
        f for f in all_files
        if f.lower().endswith(".csv") and "processed" not in f.lower()
    ]

    if not all_files:
        logger.info("[GRN] No .csv files found in GRN import path.")
        return 0, 0

    files_processed = 0
    docs_processed = 0

    for filename in all_files:
        files_processed += 1
        file_start = time.monotonic()
        status_str = "failed"
        summary = ""

        try:
            file_bytes = download_excel_file(filename, host, port, user, password, import_path, protocol)
        except Exception as exc:
            msg = f"[GRN] Download failed for {filename}: {exc}"
            logger.error(msg)
            await _log_ftp_error("grn", msg)
            continue

        try:
            import asyncio
            from app.services.grn_service import process_grn_csv
            from app.services.email_service import send_batch_email
            batch_key = f"{filename}::{now_pkt().strftime('%Y%m%d_%H%M%S')}"
            result = await process_grn_csv(file_bytes, source_file=batch_key)
            docs_processed += result.get("total_docs", 0)
            summary = (
                f"GRN {filename}: "
                f"docs={result.get('total_docs', 0)} "
                f"posted={result.get('posted_docs', 0)} "
                f"errors={result.get('error_docs', 0)} "
                f"items={result.get('total_items', 0)}"
            )
            logger.info(summary)
            status_str = "success"
            asyncio.create_task(send_batch_email("grn", batch_key, result))
        except Exception as exc:
            summary = f"GRN processing failed for {filename}: {exc}"
            logger.error(summary)

        duration_ms = round((time.monotonic() - file_start) * 1000, 2)
        async with get_session() as session:
            async with session.begin():
                await write_log(
                    session, activity_type="grn", status=status_str,
                    details=summary, duration_ms=duration_ms,
                    metadata={"filename": filename},
                )

        try:
            move_ftp_file_to_processed(filename, import_path, processed_path, host, port, user, password, protocol)
        except Exception as exc:
            logger.warning(f"[GRN] Could not move {filename} to processed: {exc}")

    return files_processed, docs_processed


async def _poll_transfer_slip(host: str, port: int, user: str, password: str,
                              protocol: str) -> tuple[int, int]:
    """
    Poll the Transfer Slip import path and process every .csv file found.
    Returns (files_processed_count, docs_processed_count).
    """
    import_path = (await get_setting("ftp_transfers_import_path", "/")) or "/"
    processed_path = import_path.rstrip("/") + "/processed"

    try:
        all_files = list_all_files(host, port, user, password, import_path, protocol)
    except Exception as exc:
        msg = f"[TransferSlip] {protocol.upper()} listing failed for path '{import_path}': {exc}"
        logger.error(msg)
        await _log_ftp_error("transfer_slip", msg)
        return 0, 0

    all_files = [
        f for f in all_files
        if f.lower().endswith(".csv") and "processed" not in f.lower()
    ]

    if not all_files:
        logger.info("[TransferSlip] No .csv files found in transfer slip import path.")
        return 0, 0

    files_processed = 0
    docs_processed = 0

    for filename in all_files:
        files_processed += 1
        file_start = time.monotonic()
        status_str = "failed"
        summary = ""

        try:
            file_bytes = download_excel_file(filename, host, port, user, password, import_path, protocol)
        except Exception as exc:
            msg = f"[TransferSlip] Download failed for {filename}: {exc}"
            logger.error(msg)
            await _log_ftp_error("transfer_slip", msg)
            continue

        try:
            import asyncio
            from app.services.transfer_slip_service import process_transfer_slip_csv
            from app.services.email_service import send_batch_email
            batch_key = f"{filename}::{now_pkt().strftime('%Y%m%d_%H%M%S')}"
            result = await process_transfer_slip_csv(file_bytes, source_file=batch_key)
            docs_processed += result.get("total_docs", 0)
            summary = (
                f"TransferSlip {filename}: "
                f"docs={result.get('total_docs', 0)} "
                f"posted={result.get('posted_docs', 0)} "
                f"errors={result.get('error_docs', 0)} "
                f"items={result.get('total_items', 0)}"
            )
            logger.info(summary)
            status_str = "success"
            asyncio.create_task(send_batch_email("transfer_slip", batch_key, result))
        except Exception as exc:
            summary = f"TransferSlip processing failed for {filename}: {exc}"
            logger.error(summary)

        duration_ms = round((time.monotonic() - file_start) * 1000, 2)
        async with get_session() as session:
            async with session.begin():
                await write_log(
                    session, activity_type="transfer_slip", status=status_str,
                    details=summary, duration_ms=duration_ms,
                    metadata={"filename": filename},
                )

        try:
            move_ftp_file_to_processed(filename, import_path, processed_path, host, port, user, password, protocol)
        except Exception as exc:
            logger.warning(f"[TransferSlip] Could not move {filename} to processed: {exc}")

    return files_processed, docs_processed


async def poll_ftp_and_ingest():
    """
    APScheduler job: poll all configured FTP/SFTP import paths for new files.

    Routing logic
    ─────────────
    • Item Master import path      → .xlsx / .csv → item_master_service
    • Qty Adjustment import path   → .csv          → qty_adjustment_service
    • Price Adjustment import path → .csv          → price_adjustment_service
    • GRN import path              → .csv          → grn_service
    • Transfer Slip import path    → .csv          → transfer_slip_service

    Protocol is read from ftp_protocol setting ("ftp" or "sftp").
    Connection errors are written to the Activity Log so they appear in the UI.
    """
    job_start = time.monotonic()
    logger.info("FTP poll job started.")

    # ── Load FTP connection settings ─────────────────────────────────────────
    host     = await get_setting("ftp_host",     "localhost")
    port     = int(await get_setting("ftp_port", "21") or "21")
    user     = await get_setting("ftp_user",     "anonymous")
    password = (await get_setting("ftp_password", "")) or ""
    protocol = (await get_setting("ftp_protocol", "ftp")) or "ftp"

    async with get_session() as session:
        async with session.begin():
            await session.merge(
                SystemConfig(key="last_ftp_poll_start", value=now_pkt().isoformat())
            )

    new_files     = 0
    docs_inserted = 0
    im_processed  = 0

    # ── Poll Item Master import path ─────────────────────────────────────────
    im_new, im_rows = await _poll_item_master(host, port, user, password, protocol)
    new_files    += im_new
    im_processed += im_rows

    # ── Poll Qty Adjustment import path ──────────────────────────────────────
    qa_new, qa_docs = await _poll_qty_adjustment(host, port, user, password, protocol)
    new_files    += qa_new
    docs_inserted += qa_docs

    # ── Poll Price Adjustment import path ─────────────────────────────────────
    pa_new, pa_docs = await _poll_price_adjustment(host, port, user, password, protocol)
    new_files    += pa_new
    docs_inserted += pa_docs

    # ── Poll GRN import path ──────────────────────────────────────────────────
    grn_new, grn_docs = await _poll_grn(host, port, user, password, protocol)
    new_files    += grn_new
    docs_inserted += grn_docs

    # ── Poll Transfer Slip import path ────────────────────────────────────────
    ts_new, ts_docs = await _poll_transfer_slip(host, port, user, password, protocol)
    new_files    += ts_new
    docs_inserted += ts_docs

    # ── Final summary ────────────────────────────────────────────────────────
    total_duration = (time.monotonic() - job_start) * 1000
    summary = (
        f"Processed {new_files} new files — "
        f"{docs_inserted} Adj/GRN/TransferSlip docs, {im_processed} Item Master rows processed."
    )
    logger.info(f"FTP poll job done. {summary}")

    async with get_session() as session:
        async with session.begin():
            await write_log(
                session, activity_type="ftp_poll", status="success",
                details=summary, duration_ms=round(total_duration, 2),
                metadata={"new_files": new_files, "docs_inserted": docs_inserted,
                          "im_processed": im_processed, "protocol": protocol},
            )
            await session.merge(
                SystemConfig(key="last_ftp_poll_success", value=now_pkt().isoformat())
            )
