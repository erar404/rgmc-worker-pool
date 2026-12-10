"""Compact Teams chat notifications via rgmc-it-bot — the chat counterpart to
send_mail.py's developer-alert emails. Same source data (so_import_worker.py's
_send_batch_notification/_send_unmatched_items_notification), posted to
rgmc-it-bot's webhook instead of/alongside SMTP, so a subscribed Teams channel
gets a compact card without needing to read an inbox. Fires in a daemon thread,
same as send_mail.py — never blocks the Pub/Sub callback, and any failure is
logged, never raised.
"""
import logging
import threading

import requests

import src.config as config

logger = logging.getLogger("bot_notify")


def _post(event: str, body: dict) -> None:
    if not config.RGMC_IT_BOT_URL:
        return
    try:
        resp = requests.post(
            f"{config.RGMC_IT_BOT_URL.rstrip('/')}/api/notify/{event}",
            json=body,
            headers={"x-api-key": config.RGMC_IT_BOT_API_KEY},
            timeout=15,
        )
        if resp.status_code >= 400:
            logger.error(f"bot_notify {event}: rgmc-it-bot returned {resp.status_code}: {resp.text[:300]}")
    except Exception as exc:
        logger.error(f"bot_notify {event}: failed to reach rgmc-it-bot: {exc}")


def _order_result(r: dict) -> dict:
    return {
        "po_ref": r.get("po_ref", ""),
        "order_no": r.get("order_no", ""),
        "customer_name": r.get("customer_name", ""),
        "branch_name": r.get("branch_name", ""),
        "resolution_tier": r.get("resolution_tier"),
        "lines_created": r.get("lines_created", 0),
        "lines_skipped": r.get("lines_skipped", 0),
        "from_buffer": bool(r.get("from_buffer")),
        "unmatched_items": r.get("unmatched_items") or [],
        # Whether this PO actually made it into MSSQL (IMS) this run — None/missing
        # means unknown (e.g. a buffered retry with no MSSQL-insert data recorded),
        # reported separately from the BC outcome below rather than conflated with it.
        "mssql_inserted": r.get("mssql_inserted"),
    }


def notify_po_batch(
    successes: list[dict],
    errors: list[dict],
    company: str,
    src_company: str,
    label: str = "POUL SO Import",
) -> None:
    """Teams counterpart to so_import_worker.py's _send_batch_notification — same
    successes/errors, routed to channels subscribed via `subscribe po-all|po-bc|po-buffer`.
    """
    if not successes and not errors:
        return
    body = {
        "event": "po.batch",
        "label": label,
        "company": company,
        "src_company": src_company,
        "successes": [_order_result(r) for r in successes],
        "errors": [
            {
                "po_ref": e.get("po_ref", ""), "error": e.get("error", ""), "attempt_count": e.get("attempt_count"),
                "mssql_inserted": e.get("mssql_inserted"),
            }
            for e in errors
        ],
    }
    threading.Thread(target=_post, args=("po-upload-batch", body), daemon=True).start()


def notify_bc_retrigger(
    companies: list[str],
    po_ref_numbers: list[str] | None,
    summary: dict,
    notify: dict | None,
    label: str = "POUL SO Import",
) -> None:
    """Teams notification for a "Retrigger BC only" action (Search/Handoff History
    tabs' per-PO and per-file buttons) — distinct from notify_po_batch above, which
    models a full upload run (CREATED/BUFFERED/IMS sections that don't fit "we just
    re-checked N already-known POs against BC"). summary is whichever of
    _run_sync_from_cloudsql's or _run_backfill_from_cloudsql's own summary dict was
    returned — passed through as-is rather than reshaped, so this stays correct if
    either shape changes.
    """
    body = {
        "event": "bc.retrigger",
        "label": label,
        "companies": companies,
        "po_ref_numbers": po_ref_numbers or [],
        "summary": summary,
        "requested_by": notify or {},
    }
    threading.Thread(target=_post, args=("bc-retrigger", body), daemon=True).start()


def notify_bridge_run(
    group_code: str,
    po_refs: list[str],
    elapsed_seconds: float,
    held_back_count: int = 0,
    excluded_count: int = 0,
) -> None:
    """Teams notification for an automated (method="triggered") BigQuery-bridge run
    that actually handed at least one PO off toward BC -- lists the PO refs affected
    and the total elapsed time (BigQuery fetch start -> this publish), the same two
    numbers an automated run has no other visibility for outside this app's own logs.
    A manual "Run Bridge Now" is already visible to whoever clicked it, so this is
    scoped to the automated path only -- see bigquery_bridge.py's own call site.

    Subscribe in Teams with `subscribe po-upload-trigger` (same "po-upload-*" naming
    as notify_po_batch's po-upload-batch / notify_po_unmatched's po-upload-unmatched
    above) -- rgmc-it-bot's own /api/notify/po-upload-trigger handler still needs to
    be built in that separate repo to actually render this.
    """
    if not po_refs:
        return
    body = {
        "event": "po.trigger",
        "group_code": group_code,
        "po_refs": po_refs,
        "elapsed_seconds": round(elapsed_seconds, 1),
        "held_back_count": held_back_count,
        "excluded_count": excluded_count,
    }
    threading.Thread(target=_post, args=("po-upload-trigger", body), daemon=True).start()


def notify_uploads_today(report: dict) -> None:
    """Teams counterpart to so_import_worker.py's daily upload check
    (_run_daily_upload_check / _send_daily_upload_check_notification) — same report,
    routed to channels subscribed via `subscribe po-uploads-today` (or `po-all`), a
    separate flag from notify_po_bc/notify_po_buffer since this is a once-a-day digest,
    not a per-run batch outcome.
    """
    body = {"event": "po.uploads_today", **report}
    threading.Thread(target=_post, args=("po-uploads-today", body), daemon=True).start()


def notify_po_unmatched(
    successes: list[dict],
    company: str,
    src_company: str,
    label: str = "POUL SO Import",
) -> None:
    """Teams counterpart to so_import_worker.py's _send_unmatched_items_notification."""
    flagged = [r for r in successes if r.get("unmatched_items")]
    if not flagged:
        return
    body = {
        "event": "po.unmatched",
        "label": label,
        "company": company,
        "src_company": src_company,
        "flagged": [_order_result(r) for r in flagged],
    }
    threading.Thread(target=_post, args=("po-upload-unmatched", body), daemon=True).start()
