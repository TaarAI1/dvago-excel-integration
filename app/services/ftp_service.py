"""
FTP / SFTP service.

All public functions accept a `protocol` parameter ("ftp" or "sftp").
FTP  uses Python's built-in ftplib  (plain FTP, default port 21).
SFTP uses paramiko                  (SSH File Transfer Protocol, default port 22).
"""

import ftplib
import io
import os
import tempfile
import logging
from typing import List

logger = logging.getLogger(__name__)

_TIMEOUT = 60  # seconds — shared by both FTP and SFTP


# ── FTP helpers ───────────────────────────────────────────────────────────────

def _nlst_basenames(ftp: ftplib.FTP) -> list[str]:
    """
    Return bare filenames from the current FTP directory.
    Some FTP servers return full absolute paths from nlst(); this normalises
    them to basenames so downstream code always sees just "file.xlsx".
    """
    return [os.path.basename(f) for f in ftp.nlst()]


# ── SFTP helpers ──────────────────────────────────────────────────────────────

def _sftp_connect(host: str, port: int, user: str, password: str):
    """
    Open an SSH connection and return (SSHClient, SFTPClient).
    Caller must close both when done.
    """
    import paramiko
    client = paramiko.SSHClient()
    client.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    client.connect(
        hostname=host,
        port=port,
        username=user,
        password=password,
        timeout=_TIMEOUT,
        banner_timeout=_TIMEOUT,
        auth_timeout=_TIMEOUT,
        look_for_keys=False,
        allow_agent=False,
    )
    sftp = client.open_sftp()
    return client, sftp


def _sftp_basenames(sftp, path: str, exts: tuple) -> list[str]:
    """List bare filenames with given extensions from an SFTP path."""
    try:
        entries = sftp.listdir(path)
    except Exception:
        entries = sftp.listdir(".")
    return [e for e in entries if e.lower().endswith(exts)]


# ── Public API — each function dispatches on `protocol` ──────────────────────

def list_csv_files(host: str, port: int, user: str, password: str, path: str,
                   protocol: str = "ftp") -> List[str]:
    """Return list of .csv filenames in the given path."""
    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            files = _sftp_basenames(sftp, path, (".csv",))
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            files = [f for f in _nlst_basenames(ftp) if f.lower().endswith(".csv")]
    logger.debug(f"[{protocol.upper()}] listed {len(files)} CSV files in {path}")
    return files


def list_all_files(host: str, port: int, user: str, password: str, path: str,
                   protocol: str = "ftp") -> list[str]:
    """Return all .csv and .xlsx filenames in the given path."""
    _EXTS = (".csv", ".xlsx")
    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            files = _sftp_basenames(sftp, path, _EXTS)
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            files = [f for f in _nlst_basenames(ftp) if f.lower().endswith(_EXTS)]
    logger.debug(f"[{protocol.upper()}] listed {len(files)} importable files in {path}")
    return files


def list_excel_files(host: str, port: int, user: str, password: str, path: str,
                     protocol: str = "ftp") -> list[str]:
    """Return all .xlsx filenames in the given path."""
    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            files = _sftp_basenames(sftp, path, (".xlsx",))
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            files = [f for f in _nlst_basenames(ftp) if f.lower().endswith(".xlsx")]
    logger.debug(f"[{protocol.upper()}] listed {len(files)} Excel files in {path}")
    return files


def download_csv_file(filename: str, host: str, port: int, user: str, password: str,
                      path: str, protocol: str = "ftp") -> str:
    """
    Download a single CSV file to a temp file.
    Returns the local temp file path. Caller is responsible for deleting it.
    """
    filename = os.path.basename(filename)
    suffix = os.path.splitext(filename)[1] or ".csv"
    tmp = tempfile.NamedTemporaryFile(delete=False, suffix=suffix, prefix="ftp_")
    tmp_path = tmp.name
    tmp.close()

    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            remote = f"{path.rstrip('/')}/{filename}"
            sftp.get(remote, tmp_path)
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            with open(tmp_path, "wb") as f:
                ftp.retrbinary(f"RETR {filename}", f.write)

    logger.info(f"[{protocol.upper()}] Downloaded {filename} → {tmp_path}")
    return tmp_path


def download_excel_file(filename: str, host: str, port: int, user: str, password: str,
                        path: str, protocol: str = "ftp") -> bytes:
    """Download a single file from the server and return its raw bytes."""
    filename = os.path.basename(filename)
    buf = io.BytesIO()

    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            remote = f"{path.rstrip('/')}/{filename}"
            with sftp.open(remote, "rb") as f:
                buf.write(f.read())
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            ftp.retrbinary(f"RETR {filename}", buf.write)

    logger.info(f"[{protocol.upper()}] Downloaded {filename} ({buf.tell()} bytes)")
    return buf.getvalue()


def move_ftp_file_to_processed(
    filename: str,
    src_path: str,
    dst_path: str,
    host: str,
    port: int,
    user: str,
    password: str,
    protocol: str = "ftp",
) -> None:
    """
    Move a file on the server from src_path to dst_path.
    Creates dst_path directory if it does not exist.
    The file is renamed with a timestamp to avoid collisions.
    """
    from datetime import datetime as _dt, timezone as _tz, timedelta as _td
    _PKT = _tz(_td(hours=5))
    stamp = _dt.now(_PKT).strftime("%Y%m%d_%H%M%S")
    filename = os.path.basename(filename)
    base, ext = os.path.splitext(filename)
    dst_filename = f"{base}_{stamp}{ext}"

    src_full = f"{src_path.rstrip('/')}/{filename}"
    dst_full = f"{dst_path.rstrip('/')}/{dst_filename}"

    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            # Ensure destination directory exists
            try:
                sftp.stat(dst_path)
            except FileNotFoundError:
                sftp.mkdir(dst_path)
            sftp.rename(src_full, dst_full)
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            try:
                ftp.cwd(dst_path)
            except ftplib.error_perm:
                ftp.mkd(dst_path)
            ftp.rename(src_full, dst_full)

    logger.info(f"[{protocol.upper()}] Moved {src_full} → {dst_full}")


def test_ftp_connection(host: str, port: int, user: str, password: str,
                        protocol: str = "ftp") -> dict:
    """Test connection credentials. Returns {ok: bool, error: str|None, protocol: str}."""
    try:
        if protocol == "sftp":
            client, sftp = _sftp_connect(host, port, user, password)
            sftp.close()
            client.close()
        else:
            with ftplib.FTP() as ftp:
                ftp.connect(host, port, timeout=_TIMEOUT)
                ftp.login(user, password)
        return {"ok": True, "error": None, "protocol": protocol}
    except Exception as exc:
        return {"ok": False, "error": str(exc), "protocol": protocol}


def upload_file(
    content: bytes, filename: str, host: str, port: int, user: str, password: str,
    path: str, protocol: str = "ftp",
) -> None:
    """Upload bytes as a file to the server at the given path."""
    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            remote = f"{path.rstrip('/')}/{filename}"
            with sftp.open(remote, "wb") as f:
                f.write(content)
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            ftp.cwd(path)
            ftp.storbinary(f"STOR {filename}", io.BytesIO(content))
    logger.info(f"[{protocol.upper()}] Uploaded {filename} to {path}")


def _ensure_ftp_dir(ftp: ftplib.FTP, path: str) -> None:
    """Navigate to `path` on the FTP server, creating any missing directories."""
    parts = [p for p in path.replace("\\", "/").split("/") if p]
    current = ""
    for part in parts:
        current += f"/{part}"
        try:
            ftp.cwd(current)
        except ftplib.error_perm:
            ftp.mkd(current)
            ftp.cwd(current)


def _ensure_sftp_dir(sftp, path: str) -> None:
    """Navigate to `path` on the SFTP server, creating any missing directories."""
    import paramiko
    parts = [p for p in path.replace("\\", "/").split("/") if p]
    current = ""
    for part in parts:
        current += f"/{part}"
        try:
            sftp.stat(current)
        except FileNotFoundError:
            sftp.mkdir(current)


def upload_to_manual_export_subfolder(
    content: bytes,
    filename: str,
    base_path: str,
    module_folder: str,
    host: str,
    port: int,
    user: str,
    password: str,
    protocol: str = "ftp",
) -> None:
    """
    Upload `content` as `filename` into `{base_path}/{module_folder}/` on the server.
    Creates the target directory (and any intermediate directories) if they don't exist.
    """
    target_path = f"{base_path.rstrip('/')}/{module_folder}"

    if protocol == "sftp":
        client, sftp = _sftp_connect(host, port, user, password)
        try:
            _ensure_sftp_dir(sftp, target_path)
            remote = f"{target_path}/{filename}"
            with sftp.open(remote, "wb") as f:
                f.write(content)
        finally:
            sftp.close(); client.close()
    else:
        with ftplib.FTP() as ftp:
            ftp.connect(host, port, timeout=_TIMEOUT)
            ftp.login(user, password)
            _ensure_ftp_dir(ftp, target_path)
            ftp.storbinary(f"STOR {filename}", io.BytesIO(content))
    logger.info(f"[{protocol.upper()}] Saved manual import '{filename}' → {target_path}")


async def save_manual_import_to_ftp(
    content: bytes,
    filename: str,
    module_folder: str,
) -> None:
    """
    Async wrapper: reads FTP settings from the DB and uploads `content` to
    `{ftp_manual_export_path}/{module_folder}/{filename}`.
    Silently logs errors so a failed upload never breaks the import response.
    """
    import asyncio
    from app.db.settings_store import get_setting

    try:
        host       = (await get_setting("ftp_host"))               or ""
        port       = int((await get_setting("ftp_port"))           or "21")
        user       = (await get_setting("ftp_user"))               or "anonymous"
        password   = (await get_setting("ftp_password"))           or ""
        base_path  = (await get_setting("ftp_manual_export_path")) or "/exports"
        protocol   = (await get_setting("ftp_protocol"))           or "ftp"

        if not host:
            logger.warning("[%s manual export] ftp_host not configured — skipping upload.", protocol.upper())
            return

        await asyncio.to_thread(
            upload_to_manual_export_subfolder,
            content, filename, base_path, module_folder, host, port, user, password, protocol,
        )
    except Exception as exc:
        logger.warning("[FTP manual export] Upload failed for '%s/%s': %s", module_folder, filename, exc)
