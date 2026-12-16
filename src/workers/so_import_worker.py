"""Pub/Sub consumer for POUL Sales Order import messages.

Subscribes to PUBSUB_POUL_SO_SUBSCRIPTION. Each message is published by the GCP
BigQuery bridge after it successfully inserts customerpoul data for companies whose
name contains "SUNCOAST" or "SBIC".

Message format (JSON) — batch (current):
  {
    "type": "poul-so-import-batch",
    "orders": [
      { "header": { ...CustomerPOULBQ row fields... },
        "lines":  [ { ...CustomerPOULDetailBQ row fields... }, ... ] },
      ...
    ]
  }

Legacy single-order format is also accepted for backward compatibility:
  { "type": "poul-so-import", "header": {...}, "lines": [...] }

A third message type triggers a buffer-only retry pass, with no fresh orders — published
by gcp-api's POST /customerpoul/reprocess-buffer (manual "reprocess now" trigger):
  { "type": "poul-so-reprocess-buffer", "companies": ["SBIC", "MTC"] }
  "companies" is optional; omitted means every company in _ALL_BC_COMPANIES.

A fourth message type backfills lines onto orders whose BC header already exists but
whose Firestore buffer doc is gone (already deleted after a header-only success) —
published by gcp-api's POST /customerpoul/sync-inserted-orders:
  { "type": "poul-so-sync-from-cloudsql", "companies": [...], "create_by": "trigger" }
  For every CustomerPOUL row matching create_by (default "trigger" — the BigQuery
  bridge's automated inserts), finds the BC order by externalDocumentNo == poRefNumber,
  and adds whichever CustomerPOULDetailBQ lines aren't already on it. Any line that
  still can't be resolved (no BC item match, or BC rejects it) gets buffered with the
  order's so_number, same as a normal reprocess-buffer entry.

A fifth message type is the exact opposite skip condition of the fourth: it creates a
FRESH BC order (header + lines) for a CustomerPOUL row that was never inserted into BC
at all, skipping any row whose externalDocumentNo already matches an existing BC order
— published by gcp-api's POST /customerpoul/backfill-from-cloudsql:
  { "type": "poul-so-backfill-from-cloudsql", "companies": [...], "create_by": "trigger",
    "date_from": "2026-01-01", "date_to": "2026-01-31" }
  date_from/date_to (both optional) scope the CustomerPOUL rows considered to a
  createDate range (when the row was inserted into CustomerPOUL, not poDate, the
  original PO date from the source ERP). Any row that can't be fully resolved (no
  ship-to/customer/item match, or BC rejects it) is buffered via so_buffer, exactly
  like a normal inbound batch.

A sixth message type applies queued Ship-to Code fixes for Sales Orders that ALREADY
exist in BC (not buffered orders) — published by gcp-api's POST
/customerpoul/apply-shipto-fixes, after a human picks a ship-to candidate for one or
more orders on the /reconcile page's Missing Ship-To tab (queued instantly via
rgmc-bc-api's POST .../so-buffer/shipto-fixes, with no BC write at that point):
  { "type": "poul-so-shipto-patch-batch", "companies": ["SBIC"] }
  "companies" is optional; omitted means every company's pending fixes. Pulls every
  not-yet-applied doc from Firestore so_shipto_fixes_{env}, re-validates each against
  BC fresh (still Open, still submittedBy "SBIC AI Uploading", shipToCode still blank)
  immediately before PATCHing, and writes the outcome back onto the same doc.

A seventh message type cleans up + re-inserts every PO under one uploaded BigQuery
file_name (or an explicit po_ref_numbers list) — published by gcp-api's POST
/customerpoul/retrigger-file (the Upload Dashboard's Handoff History/Search tabs'
"Retrigger Handoff"/"Retrigger whole file" buttons). Moved off gcp-api's own request
path because a large file's BigQuery lookups can take several minutes:
  { "type": "poul-so-retrigger-file", "file_name": "portal/batch/.../x.json" }
  or: { "type": "poul-so-retrigger-file", "po_ref_numbers": ["PO123", "PO456"] }
  Calls rgmc-gcp-api's existing cleanup-staging/insert-from-bigquery endpoints per PO
  (see retrigger_client.py) and records each outcome into bridge_handoff_history_{env}
  via record_single_handoff, same as sbic-manual-trigger-page's own retrigger routes.

An eighth message type is a read-only daily audit, not a handoff action — published by
Cloud Scheduler (6am Asia/Manila) straight to this worker's own topic, no gcp-api
involved:
  { "type": "poul-so-uploads-today" }
  Reads every int_document_ai row extracted since yesterday 00:00 (Asia/Manila)
  through now, and for each BC-valid company (config.BC_HANDOFF_COMPANY_MAP) checks
  each PO ref against BC (externalDocumentNo) and, if missing there, the so_buffer
  Firestore collection — same three buckets (in BC / buffered / not yet processed at
  all) _enrich_document_ai_status and _enrich_buffer_status already compute for the
  Upload Dashboard's BigQuery Lookup tab, just run on a schedule instead of on demand.
  Companies with no BC company configured at all (e.g. MTC) are reported as their own
  "permanently pending by design" bucket, never counted as failures. Emails
  DEVELOPER_EMAIL (send_mail.notify_warning/notify_success) and posts a Teams card via
  bot_notify.notify_uploads_today — subscribe in Teams with `subscribe po-uploads-today`
  (or `po-all`).

Processing per batch message:
  1. Resolve BC company from the first order's companyName.
  2. Pre-fetch all BC ship-to addresses and item references ONCE for the batch.
  3. For each order: look up customer via ship-to address (by customerBranchLookUpCode code
     first, then customerBranchName), create SO header + lines.
  4. Send one consolidated email covering all orders in the batch.

On transient failure during pre-fetch: message.nack() for Pub/Sub redelivery.
On per-order permanent failure: logged + included in the batch email, processing continues.
"""
import json
import logging
import re
import time
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

from google.cloud import pubsub_v1

from src import config
from src.services import bc_client, gcp_api_client, sbic_db, shipto_fix_history, shipto_fixes, so_buffer, so_buffer_history, so_buffer_overrides, reprocess_status
from src.services.bc_direct_handoff import is_bc_valid_company
from src.services.bq_read import read_gbq_with_timeout
from src.services.bridge_handoff_history import update_bc_status, record_single_handoff
from src.services import retrigger_client
from src.services.send_mail import notify_error, notify_success, notify_warning
from src.services import bot_notify

logger = logging.getLogger("worker.so_import")

_TRANSIENT_SIGNALS = ("429", "502", "503", "timeout", "ConnectionError", "ReadTimeout")

# Bounded concurrency for _run_batch's per-order BC creation loop — 5 matches
# order_worker.py's own max_messages=5 bound ("to respect BC's semaphore"), the same
# BC-side concurrency limit already proven safe elsewhere in this repo. Confirmed live
# 2026-11-11: a 9-order batch's BC creation alone took ~25s processed one at a time.
_ORDER_CONCURRENCY = 5

# Maps source companyName keywords (upper-case, substring match) → BC company name.
# Checked in order; first match wins. Falls back to POUL_SO_BC_COMPANY / BC_COMPANY.
_COMPANY_MAP: list[tuple[str, str]] = [
    ("SUNCOAST", "SBIC"),
    ("SBIC", "SBIC"),
]

# BC company code -> CustomerPOUL.companyId on sbic_prod (MSSQL) — a clean numeric key,
# unlike companyName (free text, and _COMPANY_MAP above has no MTC entry at all). Used
# by the Cloud SQL backfill to scope its CustomerPOUL query to exactly the company
# selected on the /reconcile page's dropdown, instead of relying on companyName keyword
# matching after the fact.
_BC_COMPANY_ID_MAP: dict[str, int] = {"SBIC": 6, "MTC": 12}

# UOM rules: if the source unit_of_measurement contains any of these substrings
# (case-insensitive), treat the line as Piece/Pcs and use poQtyPcs / unitPricePcs.
_PCS_KEYWORDS = ("pcs", "piece", "pc/s")

# BC's actual registered Unit of Measure Code for this item family is "PAD/S" (with the
# slash) -- bare "PADS" is rejected the same way bare "PCS" was (see _uom_code).
_PADS_KEYWORDS = ("pads", "pad/s")


def _resolve_bc_company(src_company_name: str) -> str:
    upper = (src_company_name or "").upper()
    for keyword, bc_company in _COMPANY_MAP:
        if keyword in upper:
            return bc_company
    return config.POUL_SO_BC_COMPANY or config.BC_COMPANY


def _is_pcs(uom_raw: str) -> bool:
    lower = (uom_raw or "").lower().strip()
    return any(kw in lower for kw in _PCS_KEYWORDS)


def _is_pads(uom_raw: str) -> bool:
    lower = (uom_raw or "").lower().strip()
    return any(kw in lower for kw in _PADS_KEYWORDS)


def _uom_code(uom_raw: str) -> str:
    # BC's registered codes carry the slash ("PC/S", "PAD/S") -- a bare "PCS"/"PADS"
    # 400s with "Unit of Measure Code 'X' does not exist in 'Item Unit of Measure'".
    if _is_pcs(uom_raw):
        return "PC/S"
    if _is_pads(uom_raw):
        return "PAD/S"
    return "CS"


def _uom_override_key(item_no: str, uom_raw: str) -> str:
    """Matches rgmc-bc-api's so_buffer_service._uom_key_parts exactly — a uom
    override's key is "{itemNo}::{raw unit-of-measure text}" (not a flat raw-text key
    like sku/branch/customer) since the same raw UOM text can map to a different BC
    UOM code depending on the item."""
    return f"{(item_no or '').strip().upper()}::{(uom_raw or '').strip().upper()}"


def _safe_float(val) -> float:
    try:
        return float(val or 0)
    except (TypeError, ValueError):
        return 0.0


def _resolve_uom_field(line: dict, pcs: bool, pcs_key: str, std_key: str) -> float:
    """Picks the UOM-implied field first, falling back to the other field when that
    one is non-positive — CustomerPOULDetailBQ (Cloud SQL) can carry a line's real
    value in the "wrong" field relative to its own unitOfMeasurement label.

    Confirmed live 2026-10-02 (quantity) against CustomerPOULDetail (the clean,
    non-Document-AI table for the same PO): CustomerPOULDetailBQ had
    poQty=0/poQtyPcs=288/uom="Cases" for a line whose CustomerPOULDetail counterpart
    has the unambiguous poQty=288 (no uom/pcs split at all). Confirmed live again
    2026-12-07 (price) on PO 1290906: uom="Cases" with netPrice=0/netPricePcs=504 —
    same swap, different column. Traced as far as this repo can see: the swap is
    already present in BigQuery's int_document_ai_detail (Document AI's OCR
    extraction, built by a dbt model outside any of these repos), not introduced by
    rgmc-gcp-api's bridge, whose own column rename is a straightforward 1:1
    po_qty->poQty / po_qty_pcs->poQtyPcs (ditto price). Rejecting the line outright
    in that case would silently drop an otherwise fully- and correctly-linked line
    forever — this still trusts the UOM label for which unit code to submit (see
    _build_line_payload), just not which physical field the value landed in.
    """
    primary = _safe_float(line.get(pcs_key) if pcs else line.get(std_key))
    if primary > 0:
        return primary
    return _safe_float(line.get(std_key) if pcs else line.get(pcs_key))


def _resolve_line_qty(line: dict) -> float:
    """The real order quantity for one line — see _resolve_uom_field."""
    uom_raw = line.get("unitOfMeasurement") or ""
    pcs = _is_pcs(uom_raw)
    return _resolve_uom_field(line, pcs, "poQtyPcs", "poQty")


_SUBMITTED_BY = "SBIC AI Uploading"


def _build_header_payload(
    header: dict, customer_no: str, ship_to_code: str, location_code: str
) -> dict:
    payload: dict = {
        "sellToCustomerNo": customer_no,
        "externalDocumentNo": (header.get("poRefNumber") or "")[:35],
        "orderDate": header.get("poDate") or "",
        "postingDate": header.get("poDate") or "",
        "shipmentDate": header.get("deliveryDate") or "",
        # Requires RGMC_ERAR_AL's RGMCSalesOrderAPIv2.Page.al to publish
        # "promisedDeliveryDate" (added there, not yet deployed as of this commit) —
        # deploy that AL extension update before this reaches production, or every
        # header create 400s again (BC 400'd on this exact key until the field
        # existed on the page).
        "promisedDeliveryDate": header.get("cancellationDate") or "",
        "postingDescription": (header.get("remark") or "")[:100],
        "submittedBy": _SUBMITTED_BY,
    }
    if ship_to_code:
        payload["shipToCode"] = ship_to_code
    if location_code:
        payload["locationCode"] = location_code
    # Drop empty strings so BC uses its own defaults for omitted fields
    return {k: v for k, v in payload.items() if v}


def _build_line_payload(
    line: dict, item_no: str, location_code: str, line_no: int, uom_override_code: str | None = None
) -> dict:
    uom_raw: str = line.get("unitOfMeasurement") or ""
    pcs = _is_pcs(uom_raw)

    qty = _resolve_line_qty(line)
    # Net price (post-discount) is the real basis for what BC should charge — unit
    # price alone ignores whatever discount Document AI also extracted. Falls back to
    # unit price when net price is 0 (not every PO has a net price extracted).
    net_price = _resolve_uom_field(line, pcs, "netPricePcs", "netPrice")
    unit_price = net_price or _resolve_uom_field(line, pcs, "unitPricePcs", "unitPrice")
    # A saved /reconcile "Unit of Measure" override — a human confirming the actual BC
    # UOM Code for this item (looked up against BC's own Item Unit of Measure table) —
    # always wins over the blind CS/PCS keyword guess below. (Unlike this UOM override,
    # a saved SKU override is only a FALLBACK in _resolve_valid_lines, consulted when
    # neither customer_ref_map nor ref_map has a match for the SKU — see there.)
    uom_code = uom_override_code or _uom_code(uom_raw)

    # postingGroup used to be hardcoded here as "TRADE" — BC now rejects that as
    # "Control 'postingGroup' is read-only" on every line insert (confirmed live,
    # 2026-10-01). BC derives it on its own from the item/customer posting setup once
    # "number" is set, so it's no longer sent at all.
    #
    # lineNo (Rec."Line No." on RGMCSalesOrderLinesAPIv2, made Editable=true this
    # session) is now assigned explicitly by the caller rather than left to BC's own
    # auto-numbering — _create_order computes it deterministically (existing max + i *
    # 10000), matching standard BC line-number spacing without relying on BC's
    # auto-increment to behave correctly across the retry-on-409 loop below.
    payload: dict = {
        "lineType": "Item",
        "number": item_no,
        "lineNo": line_no,
        "unitOfMeasureCode": uom_code,
        "quantity": qty,
        "unitPrice": unit_price,
        "shipmentDate": line.get("deliveryDate") or "",
    }
    if location_code:
        payload["locationCode"] = location_code
    return {k: v for k, v in payload.items() if v != "" and v is not None}


_NO_SKU_KEY = "(no SKU code, no description)".upper()


def _resolve_valid_lines(
    po_ref: str, lines: list, ref_map: dict[str, str], inactive_skus: set[str] | None = None,
    customer_no: str | None = None, customer_ref_map: dict[tuple[str, str], str] | None = None,
) -> tuple[list[tuple[dict, str]], list[dict], list[dict], list[dict]]:
    """Pre-validate lines against ref_map without touching BC.

    Returns (resolved, skipped, dropped_inactive, dropped_duplicate):
      - resolved: [(line, item_no), ...] for lines with a known SKU, a matching item
        reference, and a positive quantity.
      - skipped: [{"sku", "description", "reason", "line"}, ...] for every line left
        out that might still become resolvable later — reason is "no_item_reference"
        (SKU itself is blank), "item_not_matched" (a SKU was given but no BC item
        reference matches it), or "non_positive_qty". "line" is the raw original line
        dict, kept so it can be re-buffered and retried (e.g. once a reconcile-page
        override resolves its SKU) instead of lost.
      - dropped_inactive: [{"sku", "description", "line"}, ...] for every line whose raw
        SKU (or description, if blank) matches a key saved on /reconcile's Inactive
        Items tab. These are deliberately excluded from both resolved AND skipped —
        never retried, never re-buffered, never counted toward unmatched_items —
        because marking a SKU inactive is a human's explicit "never resolve this"
        decision. Before this, that mark only ever changed what /reconcile displayed
        (dropped the group from the Items (SKU) tab's resolved/total counts); the
        worker itself had no idea and kept retrying the exact same unresolvable line
        forever, so an order could show "All links resolved — Items 0/0" while
        silently stuck in the buffer for weeks on a line marked inactive long ago.
      - dropped_duplicate: [{"sku", "description", "line"}, ...] for every line whose
        (resolved item_no, resolved quantity) pair exactly matches one already kept in
        `resolved` for this SAME po_ref/pass — i.e. the same SKU at the same quantity
        appearing more than once in one PO's detail rows (a known Document AI/upstream
        data-quality issue, not a legitimate repeat order). Both existing_item_nos
        checks in _create_order/_sync_order_from_cloudsql only ever compare against
        lines already in BC *before* this pass started — neither updates as new lines
        get created within the same pass, so two duplicate rows in the same source
        batch would otherwise both get POSTed, creating a visible duplicate line in
        BC. Dropped here, never retried (same treatment as dropped_inactive) — a
        second row at the SAME qty adds no information a human would want re-queued.
        A second row for the same SKU at a genuinely DIFFERENT quantity is NOT treated
        as a duplicate — only an exact (item_no, qty) repeat is.
    """
    resolved: list[tuple[dict, str]] = []
    skipped: list[dict] = []
    dropped_inactive: list[dict] = []
    dropped_duplicate: list[dict] = []
    seen_item_qty: set[tuple[str, float]] = set()
    inactive_skus = inactive_skus or set()
    for i, line in enumerate(lines, start=1):
        sku_raw: str = (line.get("customerSKUCode") or "").strip()
        sku: str = sku_raw.upper()
        desc: str = (line.get("customerSKUDesc") or "").strip()

        inactive_key = sku or (desc.upper() or _NO_SKU_KEY)
        if inactive_key in inactive_skus:
            logger.info(
                f"PO {po_ref} line {i}: {sku_raw or desc!r} is marked inactive on /reconcile — "
                f"dropping from this order, will never be retried"
            )
            dropped_inactive.append({"sku": sku_raw, "description": desc, "line": line})
            continue

        # A BC Item Reference match (referenceType="Customer", customerSKUCode ==
        # referenceNo) now wins first — it's a structured, auditable match straight off
        # BC's own master data. customer_ref_map (scoped to THIS order's own customer)
        # is checked before the flat ref_map — the same referenceNo can be a different
        # item for a different customer (see _build_ref_map), so the customer-scoped
        # match must win whenever one exists. A reconcile-page SKU link (resolvedItem —
        # the denormalized copy rgmc-bc-api's apply_resolution_to_buffer writes onto
        # this exact line when a human resolves its SKU group on /reconcile) is only
        # consulted as a fallback when neither ref map has anything for this SKU.
        item_no: str | None = None
        if sku:
            if customer_no and customer_ref_map:
                item_no = customer_ref_map.get((customer_no.strip().upper(), sku))
            if not item_no:
                item_no = ref_map.get(sku)
        if item_no:
            logger.info(f"PO {po_ref} line {i}: matched BC item reference → item={item_no!r}")
        else:
            resolved_item: dict = line.get("resolvedItem") or {}
            item_no = resolved_item.get("itemNo")
            if item_no:
                logger.info(f"PO {po_ref} line {i}: using reconcile-page SKU link → item={item_no!r}")
            elif not sku:
                logger.warning(f"PO {po_ref} line {i}: empty SKU — invalid")
                skipped.append({"sku": "", "description": desc, "reason": "no_item_reference", "line": line})
                continue
            else:
                logger.warning(
                    f"PO {po_ref} line {i}: SKU {sku!r} not found in item references — invalid"
                )
                skipped.append({"sku": sku_raw, "description": desc, "reason": "item_not_matched", "line": line})
                continue

        qty = _resolve_line_qty(line)
        if qty <= 0:
            logger.warning(f"PO {po_ref} line {i}: zero quantity — invalid")
            skipped.append({"sku": sku_raw, "description": desc, "reason": "non_positive_qty", "line": line})
            continue

        dup_key = (item_no, qty)
        if dup_key in seen_item_qty:
            logger.warning(
                f"PO {po_ref} line {i}: duplicate — item={item_no!r} qty={qty!r} already "
                f"resolved earlier in this same PO — dropping, will never be retried"
            )
            dropped_duplicate.append({"sku": sku_raw, "description": desc, "line": line})
            continue
        seen_item_qty.add(dup_key)

        resolved.append((line, item_no))
    return resolved, skipped, dropped_inactive, dropped_duplicate


def _apply_sku_overrides(lines: list, sku_overrides: dict[str, dict]) -> None:
    """Patch resolvedItem onto any line whose SKU (or description, if the SKU is
    blank) matches a saved SKU override — in place.

    Mirrors rgmc-bc-api's apply_resolution_to_buffer matching rule exactly (SKU code,
    or description when blank, case-insensitive) so a reconcile-page SKU link applies
    here too — needed because these lines came fresh from Cloud SQL
    (_sync_order_from_cloudsql), not from a buffer doc apply_resolution_to_buffer
    would already have patched.
    """
    if not sku_overrides:
        return
    for line in lines:
        sku = (line.get("customerSKUCode") or "").strip()
        match_key = (sku or (line.get("customerSKUDesc") or "").strip() or "(no SKU code, no description)").upper()
        resolved = sku_overrides.get(match_key)
        if resolved:
            line["resolvedItem"] = resolved


_ORDER_NOT_OPEN_RE = re.compile(r"Status must be equal to 'Open'.*?Current value is '([^']+)'")


def _order_status_lock_reason(bc_error_body) -> str | None:
    """If a line-create rejection is BC's "Status must be equal to 'Open'" guard, the
    order's header was changed (e.g. Released, Invoiced) in Business Central sometime
    after it was created here — every other line on this same order will be rejected
    identically, no matter how well-matched the item is, and no number of retries will
    ever change that; only a human changing the order's status back in BC can. Returns
    the BC-reported current status (e.g. "Released"), or None if this isn't that error.
    """
    try:
        message = (bc_error_body or {}).get("error", {}).get("message", "")
    except AttributeError:
        return None
    match = _ORDER_NOT_OPEN_RE.search(message)
    return match.group(1) if match else None


_INVALID_TABLE_RELATION_RE = re.compile(
    r"field (.+?) of table .+? contains a value \(([^)]+)\) that cannot be found in the related table \(([^)]+)\)"
)


def _describe_invalid_table_relation(bc_error_body, resolution_source: str) -> str | None:
    """If a sales-header-create rejection is BC's Internal_InvalidTableRelation (a
    field's value — most often Ship-to Code — doesn't exist in its related table FOR
    THE CUSTOMER THIS HEADER USES), returns a clear explanation naming the bad value,
    where it was resolved from, and where to fix it. Returns None if this isn't that
    error, so the caller falls back to BC's raw error body.

    This is almost always a stale/incorrect saved override, not a transient BC issue —
    e.g. a branch override on /reconcile whose shipToCode actually belongs to a
    DIFFERENT customer than its own customerNo (so "the ship-to exists in BC" is true,
    just not for this sell-to customer, which is exactly what BC's "related table"
    check is enforcing). Retrying changes nothing; only correcting the override does —
    the very next retry then succeeds automatically, since overrides are re-read fresh
    on every pass (no other buffer/history action is taken here, unlike
    _order_status_lock_reason's case — there's no reason to stop retrying something
    that self-heals the moment the override is fixed).
    """
    try:
        err = (bc_error_body or {}).get("error", {})
    except AttributeError:
        return None
    if err.get("code") != "Internal_InvalidTableRelation":
        return None
    match = _INVALID_TABLE_RELATION_RE.search(err.get("message", ""))
    if not match:
        return None
    field, bad_value, related_table = match.groups()
    return (
        f"{field} {bad_value!r} (from {resolution_source}) does not exist in {related_table!r} "
        f"for this order's customer in BC. This is a bad/stale saved override, not a transient "
        f"failure — it will keep failing every retry until the override is corrected (or deleted) "
        f"on /reconcile's Overrides tab; the next retry then succeeds automatically."
    )


def _describe_line_rejection(bc_error_body, item_no: str, resolution_source: str) -> str | None:
    """If a sales-LINE-create rejection is one BC reports deterministically for this
    exact item/value every time (not a transient BC issue), returns a clear,
    actionable message naming the item, where it was resolved from, and what's wrong.
    Returns None if this isn't a known-permanent rejection, so the caller falls back to
    BC's raw error body (same contract as _describe_invalid_table_relation).

    Covers two cases seen in practice:
      - Internal_InvalidTableRelation: some field on the line (most often Unit of
        Measure Code) has a value not configured for this item in BC — either a bad
        SKU override/source value, or a genuine gap in the item's BC setup.
      - Application_DialogException on the item number field: the resolved item_no
        (from a reconcile-page SKU override or a placeholder value) is not an actual
        item in BC at all.
    Neither self-heals on its own; retrying changes nothing until a human fixes the
    override on /reconcile or the item's setup in BC.
    """
    try:
        err = (bc_error_body or {}).get("error", {})
    except AttributeError:
        return None
    code = err.get("code")
    message = err.get("message", "")
    if code == "Internal_InvalidTableRelation":
        match = _INVALID_TABLE_RELATION_RE.search(message)
        if not match:
            return None
        field, bad_value, related_table = match.groups()
        return (
            f"item {item_no!r} (from {resolution_source}): {field} {bad_value!r} does not exist in "
            f"{related_table!r} in BC — not a transient failure; needs fixing on /reconcile's "
            f"Overrides tab or in this item's BC setup before this line can ever go through."
        )
    if code == "Application_DialogException" and err.get("target") == "number":
        return (
            f"item {item_no!r} (from {resolution_source}) is not a valid/existing item in BC — "
            f"not a transient failure; almost certainly a bad or placeholder SKU override on "
            f"/reconcile's Overrides tab that will keep failing every retry until corrected."
        )
    return None


def _uom_rejection_bad_code(bc_error_body) -> str | None:
    """If a line rejection is specifically BC's Internal_InvalidTableRelation on the
    Unit of Measure Code field, returns the bad UOM code value — used to tag the line
    (line["uomIssue"]) so /reconcile's Unit of Measure tab can group and resolve it,
    separately from _describe_line_rejection's human-readable message. Returns None
    for every other rejection shape (including an InvalidTableRelation on some other
    field, e.g. Ship-to Code)."""
    try:
        err = (bc_error_body or {}).get("error", {})
    except AttributeError:
        return None
    if err.get("code") != "Internal_InvalidTableRelation":
        return None
    match = _INVALID_TABLE_RELATION_RE.search(err.get("message", ""))
    if not match:
        return None
    field, bad_value, _related_table = match.groups()
    return bad_value if field.strip().lower() == "unit of measure code" else None


def _create_order(
    header: dict,
    lines: list,
    company: str,
    ship_to_by_code: dict[str, tuple[str, str]],
    ship_to_by_lookup_code: dict[str, tuple[str, str]],
    ref_map: dict[str, str],
    location_code: str,
    branch_overrides: dict[str, dict],
    customer_overrides: dict[str, dict],
    inactive_skus: set[str] | None = None,
    uom_overrides: dict[str, dict] | None = None,
    customer_ref_map: dict[tuple[str, str], str] | None = None,
    existing_so_number: str | None = None,
    ship_to_by_legacy_code: dict[str, tuple[str, str]] | None = None,
    branch_code_by_id: dict[int, str] | None = None,
    ship_to_by_customer: dict[str, list[tuple[str, str]]] | None = None,
    ai_lookup_name_map: dict[str, str] | None = None,
    ai_lookup_branch_map: dict[str, list[tuple[str, str]]] | None = None,
) -> dict:
    """Create (or resume) one BC Sales Order and return a result summary dict.

    ship_to_by_code / ship_to_by_lookup_code map upper-cased branch code / lookup code
    → (customer_no, ship_to_code) — both exact matches. ref_map is pre-fetched by the
    caller for the whole batch. There is deliberately no name-similarity/fuzzy fallback
    across the WHOLE customer base here — see the ship-to resolution cascade below for
    why (a 2026-10-22 production incident where fuzzy matching crossed two unrelated
    customers). ai_lookup_branch_map's fuzzy match (below, tried first) is narrower and
    safe from that failure mode specifically because it's scoped to ONE already-exact-
    matched customer's own ship-to list, never compared across customers.

    ai_lookup_name_map / ai_lookup_branch_map: see _build_ai_lookup_name_map /
    _build_ai_lookup_branch_map — pre-fetched by the caller for the whole batch, same
    as ref_map. Lets a PO whose customer/branch resolve via BC's own AI Lookup data
    skip the MSSQL Customer/CustomerBranch lookup entirely (bc_direct_handoff.py's
    _resolve_header) — tried FIRST, before the structured CustomerBranch-based match
    below, since it's the fastest/most direct path when it resolves.

    ship_to_by_legacy_code: upper-cased ship-to legacyCode → (customer_no, ship_to_code)
    — see _build_ship_to_maps. branch_code_by_id: customerBranchId → CustomerBranch's
    own customerBranchCode (the sbic_prod "Legacy Code"), pre-fetched by the caller for
    every branch ID in the batch. Both feed the structured CustomerBranch-based match
    tried before everything else below — see that tier's own comment.

    ship_to_by_customer: customer_no → every ship-to address BC has on file for that
    customer (see _build_ship_to_maps) — used only once a customer_no is already known
    (via a saved customer override or an automatic ship-to match that still left
    ship_to_code blank) but no branch/ship-to could be resolved at all, e.g. the
    uploaded PO's branch is null. When that customer has EXACTLY one ship-to address,
    there's nothing actually ambiguous left to guess at, so it's used directly instead
    of buffering — see the "single ship-to" fallback below. Confirmed need: PO
    4514866, customerBranchName null, customer already linked via a buffer override.

    branch_overrides / customer_overrides: so_buffer_overrides.fetch_branch_overrides()
    / fetch_customer_overrides() — every saved reconcile-page branch/customer link,
    keyed by raw upper-cased customerBranchName/customerName text (customer_overrides'
    keys may also be composite, "{customerName}::{customerBranchName}" — see this
    function's own "Customer lookup via Ship-to Address" section), fetched fresh by
    the caller for the whole batch (see that same section for why this is needed
    alongside header.resolvedShipTo).

    existing_so_number: when set, this PO's header was already created on a previous
    pass (recorded as so_buffer's `so_number`) — skip ship-to resolution and header
    creation entirely, look the order up by its number, and only attempt to add
    whichever lines are still outstanding. This is what lets a buffered order whose
    header succeeded but left some lines unmatched get *those specific lines* added
    later (e.g. once a reconcile-page override resolves the SKU) instead of either
    re-creating a duplicate header or losing the unresolved lines outright.

    When left unset (every fresh inbound order, and any buffered order whose doc was
    never stamped with a so_number), a fresh externalDocumentNo lookup runs before
    deciding to create a new header — the same defensive check
    _backfill_from_cloudsql/_sync_order_from_cloudsql already make — so an order
    created through some other path for this PO ref (a manual BC entry, backfill, the
    BigQuery-lookup manual-buffer-insert feature) is resumed instead of duplicated.

    Raises ValueError on permanent failures (bad data, BC rejects — e.g. no ship-to
    match, the header/lookup itself failing). The header is always created (or found)
    once a ship-to match is found / so_number resolves, regardless of how many lines
    resolve — an order is no longer all-or-nothing; a PO with zero resolvable lines
    still gets its header (and PO ref number) into BC, just with no lines attached.
    """
    po_ref: str = header.get("poRefNumber", "unknown")
    base_line_no = 0
    # Both set alongside customer_no/ship_to_code below, fresh-order path only — a
    # resumed order's customer/ship-to was already resolved on a previous pass, so
    # there's nothing new to report; stays None so the batch-notification email can
    # tell "resumed, no new resolution" apart from every fresh-resolution tier.
    resolution_source: str | None = None
    resolution_tier: str | None = None

    if not existing_so_number:
        # Defensive fresh check — the caller may not already know about an order
        # created through some OTHER path for this exact PO ref (a manual BC entry,
        # the backfill-from-cloudsql path, the manual-trigger page's BigQuery-lookup
        # buffer-insert feature, or simply a buffer doc that was never stamped with
        # so_number). Without this, a fresh inbound order — or ANY buffered order with
        # no recorded so_number, which _run_batch always treats as existing_so_number
        # None — would sail straight into creating a DUPLICATE Sales Order under the
        # same externalDocumentNo. Mirrors the identical check _backfill_from_cloudsql
        # (skips entirely) and _sync_order_from_cloudsql (backfills only missing
        # lines) already make before acting on a PO — this makes _create_order itself
        # just as safe regardless of which caller reaches it. Best-effort: a failed
        # check here falls back to the normal create-new-header path rather than
        # blocking the whole order on an unrelated BC outage.
        try:
            found_existing = bc_client.v2_find_sales_order_by_external_doc_no(po_ref, company)
        except Exception as e:
            found_existing = None
            logger.warning(f"PO {po_ref}: existing-order check failed ({e}) — proceeding as if none exists")
        if found_existing:
            existing_so_number = found_existing.get("number")
            logger.info(
                f"PO {po_ref}: found existing BC order {existing_so_number!r} via externalDocumentNo "
                f"check — resuming it instead of creating a new header"
            )

    existing_item_nos: set[str] = set()
    if existing_so_number:
        # Header already exists in BC from a previous pass — resume it instead of
        # resolving ship-to / creating a second header for the same PO.
        order_no = existing_so_number
        found = bc_client.v2_find_sales_order_by_number(order_no, company)
        if not found:
            raise ValueError(
                f"Could not find existing BC sales order {order_no!r} for PO {po_ref!r} "
                f"(company={company!r}) — buffering for retry"
            )
        order_id: str = found.get("id", "")
        # customer_no is normally set by the fresh-order resolution cascade below (the
        # `else` branch) — resuming an existing order skips that entirely, so it must be
        # set here too, or the _resolve_valid_lines call after this if/else (shared by
        # both branches) hits UnboundLocalError. Mirrors _sync_order_from_cloudsql's
        # identical read of an already-found order's own customer.
        customer_no: str = (found.get("sellToCustomerNo") or "").strip()
        # New lines must continue past whatever's already on the order — base_line_no
        # stays 0 (first new line gets 10000) only for a brand-new header below.
        existing_lines = bc_client.v2_list_sales_order_lines(order_id, company)
        base_line_no = max((l.get("lineNo") or 0 for l in existing_lines), default=0)
        # Same existing_item_nos check _sync_order_from_cloudsql already makes before
        # backfilling a line — resuming an order (whether via a recorded so_number or
        # the fresh externalDocumentNo fallback above) must not re-POST a line whose
        # item is already on it. Covers a raw SKU resolved via an exact ref_map match
        # AND one resolved via a saved reconcile-page override identically — both are
        # just (line, item_no) pairs by the time the line-creation loop below runs, so
        # one check here covers every line source this function is ever called with
        # (CustomerPOULDetail, int_document_ai_detail, or anywhere else).
        existing_item_nos = {l.get("number") for l in existing_lines if l.get("number")}
    else:
        # ── NEW: AI Lookup Names + AI Lookup Branch Name fast path, tried FIRST ──
        # Needs no MSSQL-resolved field on `header` at all (not even customerBranchId)
        # — only the raw int_document_ai text. Exact match on customer name against
        # BC's AI Lookup Names table; once that resolves a single customer, fuzzy
        # (substring, space-insensitive) match of customerBranchName against that
        # SAME customer's own ship-to aiLookupBranchName keywords. Scoping the fuzzy
        # match to one already-exact-matched customer is what keeps this safe from the
        # 2026-10-22 cross-customer incident documented below — it can never compare
        # branch text across two different customers' ship-tos. Zero or more-than-one
        # branch match here falls through to the rest of the cascade unchanged (not
        # buffered directly) — same treatment as never having matched at all.
        ai_lookup_match: tuple[str, str] | None = None
        ai_customer_no = (ai_lookup_name_map or {}).get((header.get("customerName") or "").strip().upper())
        if ai_customer_no:
            branch_text_norm = _normalize_lookup_text(header.get("customerBranchName"))
            branch_matches = [
                (code, name) for code, name in (ai_lookup_branch_map or {}).get(ai_customer_no, [])
                if branch_text_norm and _normalize_lookup_text(name) in branch_text_norm
            ]
            if len(branch_matches) == 1:
                ai_lookup_match = (ai_customer_no, branch_matches[0][0])

        # ── NEW: structured CustomerBranch-based match, tried first ────────────
        # Independent of any saved override: resolves this branch's CustomerBranch row
        # (sbic_prod, via customerBranchId — pre-fetched by the caller as
        # branch_code_by_id) to get its customerBranchCode ("Legacy Code"), and matches
        # that plus the branch's own customerBranchLookUpCode ("Lookup Code") against
        # BC ship-to's legacyCode/lookupCode fields (tableextension 50458). Only when
        # NEITHER resolves anything does this fall through to the entire existing
        # override/automatic-matching cascade below, unchanged.
        branch_id = header.get("customerBranchId")
        customer_branch_code = ((branch_code_by_id or {}).get(branch_id) or "").strip().upper()
        lookup_code_for_branch = (header.get("customerBranchLookUpCode") or "").strip().upper()
        structured_match = (
            (ship_to_by_legacy_code or {}).get(customer_branch_code) if customer_branch_code else None
        ) or (
            (ship_to_by_lookup_code or {}).get(lookup_code_for_branch) if lookup_code_for_branch else None
        )

        if ai_lookup_match:
            customer_no, ship_to_code = ai_lookup_match
            resolution_tier = "ai_lookup_names"
            resolution_source = (
                f"AI Lookup Names exact match for customer {header.get('customerName')!r} "
                f"(customerNo={customer_no!r}) + AI Lookup Branch Name fuzzy match for branch "
                f"{header.get('customerBranchName')!r} (shipTo={ship_to_code!r})"
            )
            logger.info(
                f"PO {po_ref}: using AI Lookup Names/Branch match → customer={customer_no!r} shipTo={ship_to_code!r}"
            )
        elif structured_match:
            customer_no, ship_to_code = structured_match
            resolution_tier = "customer_branch_match"
            resolution_source = (
                f"CustomerBranch-based matching for branch {header.get('customerBranchName')!r} "
                f"(legacyCode={customer_branch_code!r}, lookupCode={lookup_code_for_branch!r})"
            )
            logger.info(
                f"PO {po_ref}: using CustomerBranch match → customer={customer_no!r} shipTo={ship_to_code!r}"
            )
        else:
            # ── Customer lookup via Ship-to Address ───────────────────────────────
            # A reconcile-page link always wins over automatic matching. Two independent
            # sources feed resolved_ship_to/resolved_customer:
            #   1. branch_overrides / customer_overrides — the saved override, fetched
            #      fresh from so_buffer_overrides_{env} by the caller for this whole pass
            #      (so_buffer_overrides.fetch_branch_overrides/fetch_customer_overrides).
            #   2. header.resolvedShipTo / header.resolvedCustomer — denormalized copies
            #      rgmc-bc-api's apply_resolution_to_buffer writes directly onto a buffer
            #      doc at the moment a human resolves it on /reconcile.
            # #1 takes priority over #2 — a buffer doc's denormalized field is a one-time
            # patch applied only to the buffer_ids known at save time, so if a user later
            # re-links the same branch/customer text to a different value (the UI's
            # "Change…" action) while some buffer doc with the OLD patched value was missed
            # by that save (e.g. page wasn't refreshed, or the doc didn't exist/was
            # recreated after the first link), the doc keeps the stale value forever and
            # #2-first would silently keep routing to the wrong customer/ship-to on every
            # retry, with no error. #1 is always the current truth for that branch/customer
            # text (fetch_branch_overrides/fetch_customer_overrides re-read it fresh on
            # every pass — same self-healing pattern _apply_sku_overrides already uses for
            # SKU links), so it must win whenever it has a value. #2 only still matters as
            # a fallback for a buffer doc whose branch/customer text no longer has ANY
            # saved override (e.g. the override was deleted outright via /reconcile's
            # "unlink", but the doc was already patched beforehand).
            # resolvedShipTo (customerNo + shipToCode) takes priority since it pins the
            # exact ship-to; resolvedCustomer alone (no branch link saved) still lets the
            # order in with just a customer, no ship-to code.
            #
            # A "customer" override's key can also be scoped — "{name}::{branch}" or
            # "{name}::PO:{ref}" (see rgmc-bc-api's so_buffer_service._customer_key_parts)
            # — for a customer name BC has split across more than one Customer record, one
            # per branch/ship-to (a retail chain set up as a separate customer per store,
            # say) or, more rarely, one per individual PO when even two orders sharing the
            # same raw branch text turn out to need different customers (/reconcile's
            # Customers tab "Split…" action creates these). Checked most-specific first —
            # PO-scoped, then branch-scoped, then the flat name-only key — since each is a
            # more specific statement of truth than the last. See /reconcile's Overrides
            # tab, which labels a scoped override distinctly from a blanket one for the
            # same reason this matters here: applying a blanket link derived from just one
            # branch's (or PO's) resolution to every OTHER branch/PO sharing that customer
            # name would silently misroute them whenever they actually belong to a
            # different BC customer.
            #
            # A FLAT (name-only) customer override gets no such free pass, though — unlike
            # a branch override or a PO/branch-SCOPED customer override (both precise,
            # human-verified for this exact context), a flat override was saved against
            # whichever ONE branch happened to resolve it first, under a raw customer name
            # BC itself may have split across more than one real Customer record (confirmed
            # in production: "WALTERMART SUPERMARKET, INC." has multiple BC customers, each
            # with its own ship-to addresses — a flat override saved for one branch doesn't
            # verify it's also correct for a DIFFERENT branch sharing the identical name,
            # and blindly trusting it produced real ship-to/customer mismatches on orders
            # for branches it was never actually resolved against). So a flat override is
            # only ever a FALLBACK HINT below, cross-checked against this branch's own
            # automatic ship-to resolution — not trusted outright the way #1 and a scoped
            # #2 both still are.
            branch_key = (header.get("customerBranchName") or "").strip().upper()
            customer_key = (header.get("customerName") or "").strip().upper()
            po_scoped_key = f"{customer_key}::PO:{po_ref.strip().upper()}" if po_ref else None
            branch_scoped_key = f"{customer_key}::{branch_key}" if branch_key else None
            resolved_ship_to: dict = branch_overrides.get(branch_key) or header.get("resolvedShipTo") or {}

            # Track which tier resolved_customer actually came from — shipToCode (see
            # below) is only safe to reuse from a scoped match (po or branch), never the
            # flat one, since a FLAT override's shipToCode was captured for whichever ONE
            # branch/PO happened to save it and isn't necessarily correct for this header
            # too (the customer can be right for every branch sharing the name while still
            # having a different ship-to address per branch).
            customer_scope_used: str | None = None
            resolved_customer: dict = {}
            for scope_label, scoped_key in (("po", po_scoped_key), ("branch", branch_scoped_key)):
                if scoped_key and customer_overrides.get(scoped_key, {}).get("customerNo"):
                    customer_scope_used = scope_label
                    resolved_customer = customer_overrides[scoped_key]
                    break
            if not resolved_customer:
                resolved_customer = customer_overrides.get(customer_key) or header.get("resolvedCustomer") or {}

            if resolved_ship_to.get("customerNo"):
                customer_no = resolved_ship_to["customerNo"]
                ship_to_code = resolved_ship_to.get("shipToCode", "")
                resolution_tier = "branch_override"
                resolution_source = (
                    f"the saved branch override for {header.get('customerBranchName')!r} on /reconcile's "
                    f"Overrides tab (customerNo={customer_no!r}, shipToCode={ship_to_code!r})"
                )
                logger.info(f"PO {po_ref}: using reconcile-page branch link → customer={customer_no!r} shipTo={ship_to_code!r}")
            elif resolved_customer.get("customerNo") and customer_scope_used:
                # PO- or branch-SCOPED customer override — already precise for this exact
                # context (same trust level as a branch override), so no ship-to cross-
                # check needed; its shipToCode (reference metadata captured when this exact
                # link was saved) is safe to reuse directly, unlike a flat override's.
                customer_no = resolved_customer["customerNo"]
                ship_to_code = resolved_customer.get("shipToCode", "")
                scope_note = ", scoped to this PO" if customer_scope_used == "po" else f", scoped to branch {header.get('customerBranchName')!r}"
                resolution_tier = "customer_override"
                resolution_source = (
                    f"the saved customer override for {header.get('customerName')!r} on /reconcile's "
                    f"Overrides tab (customerNo={customer_no!r}, shipToCode={ship_to_code!r}{scope_note})"
                )
                if not ship_to_code:
                    # The override itself didn't carry a shipToCode (e.g. a customer-only
                    # link, never a branch link) — default to BC's one-and-only ship-to
                    # for this customer, if it has exactly one, instead of posting with no
                    # ship-to code at all.
                    single = _single_ship_to(ship_to_by_customer, customer_no)
                    if single:
                        ship_to_code, ship_to_name = single
                        resolution_tier = "customer_override_single_shipto"
                        resolution_source += f" — no shipToCode on the override; defaulted to this customer's only ship-to ({ship_to_code!r} {ship_to_name!r})"
                logger.info(f"PO {po_ref}: using reconcile-page customer link{scope_note} → customer={customer_no!r} shipTo={ship_to_code!r}")
            else:
                # No branch override, and no SCOPED customer override either — resolve
                # THIS branch's own ship-to first, before ever trusting a flat (name-only)
                # customer override (resolved_customer here, if it has a customerNo, is
                # necessarily flat — see the elif above). See the big comment block above
                # for why a flat override can't be trusted outright: BC sometimes splits
                # one raw customer name across more than one real Customer record, each
                # with its own ship-to addresses.
                branch_code: str = (header.get("customerBranchLookUpCode") or "").strip().upper()
                branch_name: str = (header.get("customerBranchName") or "").strip()

                # 1. Exact match on BC's own native ship-to code (fastest, most reliable where it
                #    happens to align — BC's code and SBIC's branch_code are usually different
                #    coding schemes entirely, e.g. "DS001-C001" vs "2001").
                # 2. Exact match on the ship-to's lookupCode field (tableextension 50458) — this
                #    is purpose-built to hold SBIC's own CustomerBranch.lookUpCode value, so once
                #    populated this is the reliable match for branch_code, not #1.
                #
                # NO fuzzy/name-similarity fallback here (removed 2026-10-22, see
                # _normalize_name's former caller _fuzzy_ship_to_lookup, deleted) — confirmed
                # in production that a SequenceMatcher ratio just above threshold can match two
                # totally unrelated customers whose branches happen to share a location name:
                # PO '14475399' ("6721 WALTERMART-SAN RAFAEL") fuzzy-matched a Puregold ship-to
                # ("312 PUREGOLD JR SAN RAFAEL", ratio=0.55) because both chains have a branch in
                # San Rafael — BC order SBSO265184 was created against Puregold's customer/ship-to
                # (PU003/PU003-S018) instead of Waltermart. Exact/structured matches (above, and
                # the CustomerBranch-based tier earlier in this function) are scoped to a single
                # real BC record and can't cross customers this way; buffering when neither
                # resolves (below) is the correct outcome once a branch's legacyCode/lookupCode
                # aren't populated in BC yet — not guessing via name similarity.
                ship_to_match = (
                    ship_to_by_code.get(branch_code)
                    or ship_to_by_lookup_code.get(branch_code)
                )
                flat_customer_no = (resolved_customer.get("customerNo") or "").strip() or None

                # Distinguishes the two raise sites below for /reconcile and the
                # buffered-order reason text — both used to say the same generic "No
                # ship-to address..." regardless of why. Checked in this order because a
                # blank customer name means there was never anything to look a customer
                # up against in the first place, which is the more fundamental gap of
                # the two. When neither condition holds (branch_code is populated but
                # just isn't registered in BC yet), no prefix is added — that's a real,
                # distinct 4th state and relabeling it "no lookup code" would be wrong.
                if not (header.get("customerName") or "").strip():
                    buffer_reason_prefix = f"Customer has no code on file for branch {branch_name!r} — "
                elif not branch_code:
                    buffer_reason_prefix = f"Branch has no lookup code on file for {branch_name!r} — "
                else:
                    buffer_reason_prefix = ""

                if ship_to_match:
                    customer_no, ship_to_code = ship_to_match
                    resolution_tier = "automatic_ship_to_match"
                    if flat_customer_no and flat_customer_no.upper() != customer_no.strip().upper():
                        # The exact ambiguity this whole branch exists to catch: a flat
                        # customer-name override disagrees with what THIS branch's own
                        # ship-to resolves to. The ship-to match wins — it's structurally
                        # scoped to one real BC customer, not a name-based guess that may
                        # have been saved against a different branch sharing this name.
                        logger.warning(
                            f"PO {po_ref}: flat customer override for {header.get('customerName')!r} points to "
                            f"{flat_customer_no!r}, but branch {branch_name!r}'s own ship-to resolves to "
                            f"{customer_no!r} instead — using the ship-to match, not the flat override (BC "
                            f"likely has more than one Customer record sharing this name)"
                        )
                        resolution_source = (
                            f"automatic ship-to matching for branch {branch_name!r} — overrides a flat "
                            f"customer override on /reconcile's Overrides tab that pointed to a different "
                            f"customer ({flat_customer_no!r})"
                        )
                    else:
                        resolution_source = f"automatic ship-to matching for branch {branch_name!r}" + (
                            " (confirms the saved flat customer override)" if flat_customer_no else " (no saved override)"
                        )
                    logger.info(f"PO {po_ref}: using ship-to match → customer={customer_no!r} shipTo={ship_to_code!r}")
                elif flat_customer_no and _single_ship_to(ship_to_by_customer, flat_customer_no):
                    # The flat override's own ambiguity concern (BC may have more than
                    # one Customer record sharing this name) is about the CUSTOMER
                    # resolution, not the ship-to — once flat_customer_no already picks
                    # one real BC customer, and THAT customer has only one ship-to
                    # address on file, there's nothing left to guess: use it. Covers a
                    # null/unresolvable branch on the uploaded PO once the customer has
                    # been linked via /reconcile (confirmed need: PO 4514866).
                    customer_no = flat_customer_no
                    ship_to_code, ship_to_name = _single_ship_to(ship_to_by_customer, flat_customer_no)
                    resolution_tier = "customer_override_single_shipto"
                    resolution_source = (
                        f"the saved (unscoped) customer override for {header.get('customerName')!r} on "
                        f"/reconcile's Overrides tab (customerNo={customer_no!r}) — branch/ship-to could not be "
                        f"resolved, but this customer has only one ship-to address in BC ({ship_to_code!r} "
                        f"{ship_to_name!r}), so it was used directly"
                    )
                    logger.info(
                        f"PO {po_ref}: branch unresolved, but flat customer override's customer={customer_no!r} "
                        f"has a single ship-to in BC → shipTo={ship_to_code!r}"
                    )
                elif flat_customer_no:
                    # Ship-to couldn't be resolved at all, and the only customer link on
                    # file is an unscoped (flat) override — buffer instead of guessing.
                    # Trusting the flat override here is exactly how a wrong-ship-to order
                    # slipped through before this check existed: an unscoped name-based
                    # link offers nothing to confirm it's correct for THIS branch. (If
                    # this customer had exactly one ship-to in BC, the branch above
                    # already used it — reaching here means it has none or more than one.)
                    raise ValueError(
                        f"{buffer_reason_prefix}No ship-to address in BC for branch code={branch_code!r} / name={branch_name!r} "
                        f"(company={company!r}) — not using the only customer link on file for "
                        f"{header.get('customerName')!r} because it's an unscoped (flat) override, and BC may "
                        f"have more than one Customer record sharing this name. Buffering instead of guessing; "
                        f"resolve a branch- or PO-scoped link on /reconcile's Overrides tab instead."
                    )
                else:
                    raise ValueError(
                        f"{buffer_reason_prefix}No ship-to address in BC for branch code={branch_code!r} / "
                        f"name={branch_name!r} (company={company!r})"
                    )

        header_payload = _build_header_payload(header, customer_no, ship_to_code, location_code)
        h_status, h_data = bc_client.v2_create_record("salesOrders", header_payload, company)
        if h_status not in (200, 201):
            clearer = _describe_invalid_table_relation(h_data, resolution_source)
            detail = f"— {clearer}" if clearer else f"(BC {h_status}): {h_data}"
            raise ValueError(f"SO header create failed for PO {po_ref!r} {detail}")
        order_id = h_data.get("id", "")
        order_no = h_data.get("number", order_id)

    # ── Pre-validate lines BEFORE touching BC ──────────────────────────────────
    # No longer all-or-nothing: an order with zero resolvable lines still gets its
    # header created in BC (so the PO ref number is visible there), just with no
    # lines — the invalid lines are reported as skipped rather than blocking the
    # whole PO from ever reaching BC.
    resolved_lines, skipped_lines, dropped_inactive, dropped_duplicate = _resolve_valid_lines(
        po_ref, lines, ref_map, inactive_skus, customer_no=customer_no, customer_ref_map=customer_ref_map,
    )
    unmatched_items: list[dict] = [
        {"sku": s["sku"], "description": s["description"], "reason": s["reason"]}
        for s in skipped_lines if s["reason"] in ("no_item_reference", "item_not_matched")
    ]
    if not resolved_lines:
        logger.warning(
            f"PO {po_ref!r}: all {len(lines)} line(s) invalid (missing SKU/item "
            f"reference or non-positive quantity) — creating header with no lines"
        )

    # ── Create Sales Order lines ──────────────────────────────────────────────
    # remaining_lines accumulates every line still not in BC after this pass — pre-
    # validation skips plus any that BC itself rejected — so the caller can re-buffer
    # exactly those (and only those) for a future retry.
    lines_created = 0
    lines_skipped = len(skipped_lines)
    lines_already_present = 0
    remaining_lines: list[dict] = [s["line"] for s in skipped_lines]
    order_locked_reason: str | None = None
    line_issues: list[str] = []
    next_line_no = base_line_no
    for line, item_no in resolved_lines:
        if item_no in existing_item_nos:
            # Already on the order from an earlier pass (or from whatever created it
            # before this run even found it via the fresh externalDocumentNo check) —
            # POSTing it again would create a duplicate line, not update one. Line
            # numbering intentionally only advances for lines actually submitted below,
            # same as _sync_order_from_cloudsql's equivalent loop.
            lines_already_present += 1
            continue
        if order_locked_reason:
            # Already confirmed this order's own status blocks every further line —
            # no BC call can possibly succeed for the rest, so just record them as not
            # added instead of repeating the same rejection line by line.
            remaining_lines.append(line)
            continue
        next_line_no += 10000
        uom_raw = line.get("unitOfMeasurement") or ""
        resolved_uom = (line.get("resolvedUom") or {}).get("uomCode") or (
            (uom_overrides or {}).get(_uom_override_key(item_no, uom_raw)) or {}
        ).get("uomCode")
        line_payload = _build_line_payload(line, item_no, location_code, next_line_no, uom_override_code=resolved_uom)
        created = False
        for attempt in range(4):
            lh, ld = bc_client.v2_create_record(
                f"salesOrders({order_id})/salesOrderLines", line_payload, company
            )
            if lh in (200, 201):
                lines_created += 1
                created = True
                break
            if lh == 409 and attempt < 3:
                time.sleep(0.5 * (attempt + 1))
                continue
            logger.error(
                f"PO {po_ref} item={item_no!r} failed after {attempt + 1} attempt(s) "
                f"(BC {lh}): {ld}"
            )
            lines_skipped += 1
            lock_reason = _order_status_lock_reason(ld)
            if lock_reason:
                order_locked_reason = lock_reason
                logger.warning(
                    f"PO {po_ref} → BC {order_no!r}: order status is {lock_reason!r} (not 'Open') — "
                    f"no further lines will be attempted; see order_locked_reason in the caller"
                )
            else:
                # Deliberately named distinctly from the order-level resolution_source
                # above (customer/ship-to) — this is a per-LINE item-resolution note for
                # the BC-rejection message only, and must never clobber the order-level
                # value still needed for the result dict this function returns.
                line_resolution_source = (
                    "reconcile-page SKU link"
                    if (line.get("resolvedItem") or {}).get("itemNo") == item_no
                    else "automatic item-reference matching"
                )
                clearer = _describe_line_rejection(ld, item_no, line_resolution_source)
                if clearer:
                    logger.error(f"PO {po_ref} line rejected by BC — {clearer}")
                    line_issues.append(clearer)
                bad_uom = _uom_rejection_bad_code(ld)
                if bad_uom:
                    line["uomIssue"] = {"itemNo": item_no, "rawUom": uom_raw, "badCode": bad_uom}
            break
        if not created:
            remaining_lines.append(line)

    attempted_lines = len(resolved_lines) - lines_already_present
    if lines_created == 0 and attempted_lines > 0 and not order_locked_reason:
        # All ATTEMPTED lines were nonetheless rejected by BC (e.g. bad posting group)
        # — distinct from lines_already_present, which were never attempted at all, not
        # rejected. No longer rolled back — the header (and PO ref number) stays in BC
        # with no lines, same as the zero-resolvable-lines case above.
        logger.warning(
            f"PO {po_ref} → BC {order_no!r}: 0/{attempted_lines} lines created "
            f"(all rejected by BC) — header kept with no lines"
        )

    logger.info(
        f"POUL SO {'resumed' if existing_so_number else 'created'} — PO {po_ref!r} → BC {order_no!r} "
        f"(lines_created={lines_created} lines_already_present={lines_already_present} "
        f"lines_skipped={lines_skipped} remaining={len(remaining_lines)})"
    )
    return {
        "po_ref": po_ref,
        "order_no": order_no,
        "so_number": order_no,
        "remaining_lines": remaining_lines,
        "lines_already_present": lines_already_present,
        "customer_name": header.get("customerName", ""),
        "branch_name": header.get("customerBranchName", ""),
        "resolution_tier": resolution_tier,
        "resolution_source": resolution_source,
        "po_date": header.get("poDate", ""),
        "delivery_date": header.get("deliveryDate", ""),
        "lines_created": lines_created,
        "lines_skipped": lines_skipped,
        "unmatched_items": unmatched_items,
        "order_locked_reason": order_locked_reason,
        "dropped_inactive_count": len(dropped_inactive),
        "dropped_duplicate_count": len(dropped_duplicate),
        "line_issues": line_issues,
    }


def _describe_unresolved_line(line: dict) -> str:
    resolved = line.get("resolvedItem") or {}
    item_no = resolved.get("itemNo")
    sku = line.get("customerSKUCode") or line.get("customerSKUDesc") or "(no SKU)"
    return f"{item_no} (SKU {sku})" if item_no else f"SKU {sku} (no BC item match)"


def _handle_order_locked(
    header: dict,
    lines: list,
    remaining_lines: list,
    company: str,
    so_number: str,
    lock_reason: str,
    buf_id: str | None,
    notify: dict | None,
    run_id: str | None,
) -> None:
    """A PO whose BC order can never accept more lines automatically (see
    _order_status_lock_reason — its status was changed to something other than 'Open'
    in BC after the header was created here, e.g. Released or Invoiced). Retrying this
    forever is pointless — only a human reopening the order in BC can ever fix it — so
    this removes the PO from the buffer for good (rather than endlessly re-buffering
    it, the previous behavior) and records the WHOLE order (every line, not just the
    unresolved ones) to so_buffer_history_{env} so there's a durable record of exactly
    which items never made it in. A human who later reopens the order in BC re-triggers
    this PO themselves via Sync/Backfill from Cloud SQL on /reconcile — same as every
    other buffer resolution path, deliberately never automatic.
    """
    po_ref = header.get("poRefNumber", "unknown")
    unresolved_desc = ", ".join(_describe_unresolved_line(line) for line in remaining_lines) or "(none)"
    detail = (
        f"BC order {so_number!r}'s status is {lock_reason!r} (not 'Open') — further lines cannot be "
        f"added automatically. Removed from the buffer; {len(remaining_lines)} item(s) never added to BC: "
        f"{unresolved_desc}. Reopen the order in BC, then use Sync/Backfill from Cloud SQL on /reconcile "
        f"to add them."
    )
    logger.warning(f"PO {po_ref!r} → BC {so_number!r}: {detail}")
    so_buffer_history.record_reconciliation(
        header, lines, company, "blocked_in_bc", notify,
        run_id=run_id, so_number=so_number, detail=detail,
    )
    if buf_id:
        so_buffer.delete_buffered_order(buf_id)


def _buffer_status_note(attempt_count: int | None) -> str:
    """Email-detail suffix for one failed order, from save_failed_order's return value.

    None means the failure never reached save_failed_order at all (e.g. backfill's
    existence check erroring out before an order was ever buffered) — distinct from
    0, which means the Firestore write itself failed (a real infra problem). Past
    so_buffer.MAX_ATTEMPTS the order is still kept (see save_failed_order's docstring
    — it's never dropped just for repeated failures), so this only changes the
    wording into a nudge to go resolve it on /reconcile, never the underlying data.
    """
    if attempt_count is None:
        return "  [not buffered — never attempted]"
    if attempt_count <= 0:
        return "  [NOT buffered — Firestore write failed, will not auto-retry]"
    if attempt_count > so_buffer.MAX_ATTEMPTS:
        return f"  [buffered for retry — failed {attempt_count}x, needs a manual link on /reconcile]"
    return "  [buffered for retry]"


_RESOLUTION_TIER_LABELS: dict[str | None, str] = {
    "customer_branch_match": "CustomerBranch match (structured, new)",
    "branch_override": "saved branch override",
    "customer_override": "saved customer override",
    "automatic_ship_to_match": "automatic ship-to match",
    None: "resumed order — no new resolution",
}


def _format_elapsed(seconds: float) -> str:
    seconds = max(0, int(seconds))
    minutes, seconds = divmod(seconds, 60)
    return f"{minutes}m {seconds}s" if minutes else f"{seconds}s"


def _elapsed_time_rundown(bq_fetch_start: str | None, mssql_handoff_end: str | None) -> str | None:
    """BigQuery-fetch -> MSSQL-handoff -> BC-handoff elapsed times for this batch, for
    the bottom of the batch email — bq_fetch_start/mssql_handoff_end come from
    bigquery_bridge.py's own run (see its __trigger_so_import), carried here on the
    Pub/Sub payload since that process publishes and moves on before BC creation (this
    function's own caller) ever happens, so it's the only place that can report all
    three timings together. None when either timestamp is missing (a manual
    reprocess-buffer/retrigger call has neither — nothing to report then).
    """
    if not bq_fetch_start or not mssql_handoff_end:
        return None
    try:
        fetch_dt = datetime.fromisoformat(bq_fetch_start)
        mssql_end_dt = datetime.fromisoformat(mssql_handoff_end)
    except ValueError:
        return None
    bc_end_dt = datetime.now()
    return (
        "Elapsed Time Rundown\n"
        f"  BigQuery Fetch Started : {fetch_dt.isoformat(timespec='seconds')}\n"
        f"  MSSQL Handoff Elapsed  : {_format_elapsed((mssql_end_dt - fetch_dt).total_seconds())}\n"
        f"  BC Handoff Elapsed     : {_format_elapsed((bc_end_dt - mssql_end_dt).total_seconds())}"
    )


def _send_batch_notification(
    successes: list[dict],
    errors: list[dict],
    company: str,
    src_company: str,
    label: str = "POUL SO Import",
    notify: dict | None = None,
    bq_fetch_start: str | None = None,
    mssql_handoff_end: str | None = None,
) -> None:
    """Send one consolidated email covering all orders in the batch.

    label distinguishes a manual reprocess-buffer trigger ("POUL SO Reprocess-Buffer")
    from a normal inbound-PO batch ("POUL SO Import") in the email subject/title, so the
    two are easy to tell apart in an inbox. notify (optional) is the employee who
    triggered a manual reprocess — also CC'd on this email when set.

    bq_fetch_start/mssql_handoff_end (optional, only set for a normal inbound-PO batch —
    see _run_batch) add an "Elapsed Time Rundown" to the bottom of the email — see
    _elapsed_time_rundown.
    """
    rundown = _elapsed_time_rundown(bq_fetch_start, mssql_handoff_end)
    extra_recipients = [notify["email"]] if notify and notify.get("email") else None
    context = f"company={company} src_company={src_company}"
    if notify:
        context += (
            f" requested_by={notify.get('name', '')} <{notify.get('email', '')}> "
            f"({notify.get('department', '')}, {notify.get('company', '')})"
        )

    if successes:
        count = len(successes)
        total_created = sum(r["lines_created"] for r in successes)
        total_skipped = sum(r["lines_skipped"] for r in successes)
        # Breakdown by which tier resolved each order's customer/ship-to — lets a
        # recipient see at a glance how much of this batch the new structured
        # CustomerBranch match (see so_import_worker.py's _create_order) is actually
        # handling vs. falling through to a saved override or the older automatic/fuzzy
        # ship-to match.
        tier_counts: dict[str | None, int] = {}
        for r in successes:
            tier_counts[r.get("resolution_tier")] = tier_counts.get(r.get("resolution_tier"), 0) + 1
        tier_summary = ", ".join(
            f"{_RESOLUTION_TIER_LABELS.get(tier, tier)}: {n}" for tier, n in tier_counts.items()
        )
        order_lines = []
        for r in successes:
            customer_str = r["customer_name"]
            if r["branch_name"]:
                customer_str += f" — {r['branch_name']}"
            tag = "  [retried from buffer]" if r.get("from_buffer") else ""
            tier_label = _RESOLUTION_TIER_LABELS.get(r.get("resolution_tier"), r.get("resolution_tier"))
            order_lines.append(
                f"  PO Ref        : {r['po_ref']}{tag}\n"
                f"  BC Order No.  : {r['order_no']}\n"
                f"  Customer      : {customer_str}\n"
                f"  Resolved Via  : {tier_label}\n"
                f"  PO Date       : {r['po_date']}\n"
                f"  Delivery Date : {r['delivery_date']}\n"
                f"  Lines Created : {r['lines_created']}  |  Lines Skipped : {r['lines_skipped']}"
            )
        detail = (
            f"Orders Created  : {count}\n"
            f"Total Lines In  : {total_created}\n"
            f"Total Skipped   : {total_skipped}\n"
            f"Resolved Via    : {tier_summary}\n"
            "\n\n"
            + "\n\n".join(order_lines)
        )
        if errors:
            detail += f"\n\nFailed Orders   : {len(errors)}\n"
            for e in errors:
                detail += f"  - {e['po_ref']}: {e['error']}{_buffer_status_note(e.get('attempt_count'))}\n"
        if rundown:
            detail += f"\n\n{rundown}"

        title = f"{label} — {count} order{'s' if count != 1 else ''} created"
        if errors:
            title += f", {len(errors)} failed"
        notify_success(module="poul_so_import", title=title, detail=detail, context=context, extra_recipients=extra_recipients)

    elif errors:
        detail = "\n".join(
            f"  - {e['po_ref']}: {e['error']}{_buffer_status_note(e.get('attempt_count'))}"
            for e in errors
        )
        if rundown:
            detail += f"\n\n{rundown}"
        notify_error(module="poul_so_import",
            title=f"{label} Failed — {len(errors)} order{'s' if len(errors) != 1 else ''}",
            detail=detail,
            context=context,
            extra_recipients=extra_recipients,
        )


def _send_unmatched_items_notification(
    successes: list[dict],
    company: str,
    src_company: str,
    label: str = "POUL SO Import",
    notify: dict | None = None,
) -> None:
    """Flag orders that were inserted into BC but left some lines out because their
    SKU had no matching item reference in BC (empty SKU or an unrecognized code —
    i.e. no data to match against), separate from the general success/failure email
    so these are easy to spot and reconcile (e.g. via the /reconcile page's SKU
    linking) even when the PO itself "succeeded". notify (optional) is the employee
    who triggered a manual reprocess — also CC'd on this email when set.
    """
    flagged = [r for r in successes if r.get("unmatched_items")]
    if not flagged:
        return

    extra_recipients = [notify["email"]] if notify and notify.get("email") else None
    context = f"company={company} src_company={src_company}"
    if notify:
        context += (
            f" requested_by={notify.get('name', '')} <{notify.get('email', '')}> "
            f"({notify.get('department', '')}, {notify.get('company', '')})"
        )
    total_unmatched = sum(len(r["unmatched_items"]) for r in flagged)
    order_lines = []
    for r in flagged:
        customer_str = r["customer_name"]
        if r["branch_name"]:
            customer_str += f" — {r['branch_name']}"
        item_lines = "\n".join(
            f"      - {('(no item reference)' if it.get('reason') == 'no_item_reference' else it['sku'])}"
            + (f" — {it['description']}" if it["description"] else "")
            for it in r["unmatched_items"]
        )
        order_lines.append(
            f"  PO Ref        : {r['po_ref']}\n"
            f"  BC Order No.  : {r['order_no']}\n"
            f"  Customer      : {customer_str}\n"
            f"  Unmatched ({len(r['unmatched_items'])}):\n{item_lines}"
        )
    detail = (
        f"Orders Inserted With Unmatched Items : {len(flagged)}\n"
        f"Total Unmatched Items                : {total_unmatched}\n"
        "\n\n"
        + "\n\n".join(order_lines)
    )
    count = len(flagged)
    notify_warning(module="poul_so_import", 
        title=f"{label} — {count} order{'s' if count != 1 else ''} inserted with unmatched items",
        detail=detail,
        context=context,
        extra_recipients=extra_recipients,
    )


# Distinct BC company codes _resolve_bc_company can produce — used when a
# poul-so-reprocess-buffer message doesn't name specific companies, so every
# company's buffer gets a retry pass.
_ALL_BC_COMPANIES: list[str] = sorted({bc_company for _, bc_company in _COMPANY_MAP})


_EMPTY_SUMMARY = {"orders_created": 0, "orders_failed": 0, "lines_created": 0, "lines_skipped": 0, "unmatched_items": 0}


def _sync_order_from_cloudsql(
    poul_header: dict,
    company: str,
    src_company: str,
    ref_map: dict[str, str],
    sku_overrides: dict[str, dict] | None = None,
    inactive_skus: set[str] | None = None,
    uom_overrides: dict[str, dict] | None = None,
    customer_ref_map: dict[tuple[str, str], str] | None = None,
) -> dict | None:
    """Backfill missing lines onto one BC sales order from Cloud SQL, using
    externalDocumentNo == poRefNumber to find it (not so_number/buffer state — this
    path is specifically for orders whose Firestore buffer doc is already gone).

    sku_overrides (from so_buffer_overrides.fetch_sku_item_overrides): a reconcile-page
    SKU link saved AFTER this order's header was already created in BC would otherwise
    never reach it — these lines come fresh from Cloud SQL, not a buffer doc
    apply_resolution_to_buffer could have already patched line.resolvedItem onto.

    Returns None if no BC order was ever created for this PO (nothing to sync — not
    an error, just out of scope for this pass). Otherwise returns a summary dict.
    Any line that can't be resolved against a BC item, or that BC itself rejects, is
    buffered via so_buffer with the order's so_number — the same mechanism a normal
    reprocess-buffer entry uses, so it shows up on the /reconcile page and a later
    pass resumes adding it via _create_order's existing_so_number path.
    """
    po_ref: str = poul_header.get("poRefNumber", "unknown")
    found = bc_client.v2_find_sales_order_by_external_doc_no(po_ref, company)
    if not found:
        return None
    order_id: str = found.get("id", "")
    order_no: str = found.get("number", order_id)
    customer_no: str = (found.get("sellToCustomerNo") or "").strip()

    existing_lines = bc_client.v2_list_sales_order_lines(order_id, company)
    existing_item_nos = {l.get("number") for l in existing_lines if l.get("number")}
    next_line_no = max((l.get("lineNo") or 0 for l in existing_lines), default=0)

    detail_rows = gcp_api_client.fetch_customerpouldetailbq(po_ref)
    _apply_sku_overrides(detail_rows, sku_overrides or {})
    resolved_lines, skipped_lines, dropped_inactive, dropped_duplicate = _resolve_valid_lines(
        po_ref, detail_rows, ref_map, inactive_skus, customer_no=customer_no, customer_ref_map=customer_ref_map,
    )

    lines_created = 0
    already_present = 0
    lines_skipped = len(skipped_lines)
    remaining_lines: list[dict] = [s["line"] for s in skipped_lines]
    order_locked_reason: str | None = None
    line_issues: list[str] = []

    for line, item_no in resolved_lines:
        if item_no in existing_item_nos:
            already_present += 1
            continue
        if order_locked_reason:
            remaining_lines.append(line)
            continue
        next_line_no += 10000
        uom_raw = line.get("unitOfMeasurement") or ""
        resolved_uom = (line.get("resolvedUom") or {}).get("uomCode") or (
            (uom_overrides or {}).get(_uom_override_key(item_no, uom_raw)) or {}
        ).get("uomCode")
        line_payload = _build_line_payload(
            line, item_no, config.POUL_SO_DEFAULT_LOCATION, next_line_no, uom_override_code=resolved_uom
        )
        created = False
        for attempt in range(4):
            lh, ld = bc_client.v2_create_record(
                f"salesOrders({order_id})/salesOrderLines", line_payload, company
            )
            if lh in (200, 201):
                lines_created += 1
                created = True
                break
            if lh == 409 and attempt < 3:
                time.sleep(0.5 * (attempt + 1))
                continue
            logger.error(
                f"Cloud SQL sync — PO {po_ref} item={item_no!r} failed after "
                f"{attempt + 1} attempt(s) (BC {lh}): {ld}"
            )
            lines_skipped += 1
            lock_reason = _order_status_lock_reason(ld)
            if lock_reason:
                order_locked_reason = lock_reason
                logger.warning(
                    f"Cloud SQL sync — PO {po_ref!r} → BC {order_no!r}: order status is "
                    f"{lock_reason!r} (not 'Open') — no further lines will be attempted"
                )
            else:
                resolution_source = (
                    "reconcile-page SKU link"
                    if (line.get("resolvedItem") or {}).get("itemNo") == item_no
                    else "automatic item-reference matching"
                )
                clearer = _describe_line_rejection(ld, item_no, resolution_source)
                if clearer:
                    logger.error(f"Cloud SQL sync — PO {po_ref!r} line rejected by BC — {clearer}")
                    line_issues.append(clearer)
                bad_uom = _uom_rejection_bad_code(ld)
                if bad_uom:
                    line["uomIssue"] = {"itemNo": item_no, "rawUom": uom_raw, "badCode": bad_uom}
            break
        if not created:
            remaining_lines.append(line)

    buf_id = so_buffer._doc_id(poul_header)
    if order_locked_reason:
        # Same reasoning as _create_order's equivalent branch — this order's own BC
        # status blocks every further line, so there's no point re-buffering it (which
        # save_failed_order would otherwise do here, since this path runs specifically
        # for orders whose buffer doc is already gone — it would recreate one that can
        # never succeed). Record the whole order to history instead.
        _handle_order_locked(
            poul_header, detail_rows, remaining_lines, company,
            order_no, order_locked_reason, buf_id, None, None,
        )
    elif remaining_lines:
        dropped_bits = []
        if dropped_inactive:
            dropped_bits.append(f"{len(dropped_inactive)} marked inactive on /reconcile")
        if dropped_duplicate:
            dropped_bits.append(f"{len(dropped_duplicate)} duplicate SKU+qty within this PO")
        dropped_note = f" ({', '.join(dropped_bits)} — never retried)" if dropped_bits else ""
        issues_note = f" — {'; '.join(line_issues)}" if line_issues else ""
        so_buffer.save_failed_order(
            poul_header, remaining_lines, company, src_company,
            f"Cloud SQL sync — order {order_no!r} still has {len(remaining_lines)} "
            f"unresolved line(s) (no BC item match or rejected by BC){dropped_note}{issues_note}",
            so_number=order_no,
        )
    elif so_buffer.get_buffered_order(buf_id):
        # Every line is now confirmed present in BC, and this exact PO is STILL
        # sitting in the buffer — this path never consults buffer state (it finds the
        # order by externalDocumentNo, not by buf_id, per this function's docstring),
        # so a PO that only got fully resolved via a Sync-from-Cloud-SQL run (as
        # opposed to Reprocess Buffer, whose own success path already cleans up —
        # see _run_batch) would otherwise sit in so_buffer forever with no code path
        # ever revisiting it, even though /reconcile's Buffer tab would show it as
        # fully linked. Clear it and move the record to history so it shows up there
        # instead, same as every other resolved-buffer-entry path.
        so_buffer.delete_buffered_order(buf_id)
        so_buffer_history.record_reconciliation(
            poul_header, detail_rows, company, "resolved", None,
            so_number=order_no,
            detail="Resolved via Sync from Cloud SQL — all lines confirmed present in BC.",
        )

    logger.info(
        f"POUL SO synced from Cloud SQL — PO {po_ref!r} → BC {order_no!r} "
        f"(added={lines_created} already_present={already_present} "
        f"skipped={lines_skipped})"
    )
    return {
        "po_ref": po_ref,
        "order_no": order_no,
        "lines_created": lines_created,
        "already_present": already_present,
        "lines_skipped": lines_skipped,
        "remaining_lines": len(remaining_lines),
        "dropped_inactive_count": len(dropped_inactive),
        "dropped_duplicate_count": len(dropped_duplicate),
    }


def _run_sync_from_cloudsql(
    companies: list[str],
    create_by: str,
    notify: dict | None = None,
    po_ref_numbers: list[str] | None = None,
) -> tuple[bool, dict]:
    """Handle a poul-so-sync-from-cloudsql message: for every CustomerPOUL row with
    the given create_by, find its BC order (by externalDocumentNo) and backfill
    whatever lines are missing from Cloud SQL's CustomerPOULDetailBQ.

    po_ref_numbers, when given, narrows the candidate set to exactly those PO refs —
    e.g. the manual-trigger page's BigQuery Lookup "Quick Align" action, which only
    wants this safe, already-existing-order-only backfill run for the one PO it's
    looking at, not every create_by='trigger' row company-wide. Everything else about
    this function (never creates a header, only backfills missing lines on an order
    that already exists) is unchanged.

    A PO is reported as exactly one of:
      - synced     — checked successfully (lines added and/or already present).
      - not_found  — no BC order exists for this PO's externalDocumentNo. Genuine.
      - errored    — the check itself failed (e.g. BC returned 503 after exhausting
        bc_client's own retries) and was never actually resolved either way. Kept
        strictly separate from not_found — conflating the two previously made a
        transient BC outage during a manual sync (2026-10-01) look identical to "these
        1000 POs have no BC order yet", which isn't true and isn't actionable the same
        way. Each PO gets one immediate retry before landing here, since the kind of
        blip that causes this is often already gone a few seconds later.

    Always returns (True, summary) — a per-company pre-fetch failure is logged and
    that company is skipped rather than failing the whole run, since this is an
    on-demand maintenance pass, not something Pub/Sub needs to retry redelivering.
    """
    extra_recipients = [notify["email"]] if notify and notify.get("email") else None
    requested_by = (
        f" requested_by={notify.get('name', '')} <{notify.get('email', '')}> "
        f"({notify.get('department', '')}, {notify.get('company', '')})"
        if notify else ""
    )

    headers = gcp_api_client.fetch_customerpoul_by_create_by(create_by)
    if po_ref_numbers:
        wanted_refs = set(po_ref_numbers)
        headers = [h for h in headers if h.get("poRefNumber") in wanted_refs]
    synced: list[dict] = []
    not_found: list[str] = []
    errored: list[dict] = []

    # Overrides aren't scoped per BC company (so_buffer_service.save_override keys
    # purely by raw SKU/branch/customer text), so one fetch covers every company below.
    # Optional resolution aids -- degrade to empty on failure, never abort the run.
    try:
        sku_overrides = so_buffer_overrides.fetch_sku_item_overrides()
    except Exception as e:
        logger.warning(f"POUL SO sync: fetch_sku_item_overrides failed — proceeding with no SKU overrides: {e}")
        sku_overrides = {}
    try:
        inactive_skus = so_buffer_overrides.fetch_inactive_skus()
    except Exception as e:
        logger.warning(f"POUL SO sync: fetch_inactive_skus failed — proceeding with no inactive-SKU exclusions: {e}")
        inactive_skus = set()
    try:
        uom_overrides = so_buffer_overrides.fetch_uom_overrides()
    except Exception as e:
        logger.warning(f"POUL SO sync: fetch_uom_overrides failed — proceeding with no UOM overrides: {e}")
        uom_overrides = {}

    for company in companies:
        try:
            item_refs = bc_client.fetch_item_references(company)
        except Exception as e:
            logger.error(f"POUL SO sync: pre-fetch item references failed (company={company!r}): {e}")
            continue
        ref_map, customer_ref_map = _build_ref_map(item_refs)

        company_headers = [h for h in headers if _resolve_bc_company(h.get("companyName", "")) == company]
        retry_headers: list[dict] = []
        for h in company_headers:
            po_ref = h.get("poRefNumber", "unknown")
            try:
                result = _sync_order_from_cloudsql(h, company, f"cloudsql-sync:{company}", ref_map, sku_overrides, inactive_skus, uom_overrides, customer_ref_map)
                if result is None:
                    not_found.append(po_ref)
                else:
                    synced.append(result)
            except Exception as e:
                logger.warning(f"Cloud SQL sync: PO {po_ref!r} errored, will retry once: {e}")
                retry_headers.append(h)

        # One retry per PO that raised above — gives a transient BC blip (the kind
        # that caused this fix) a second chance before it's reported as a real error,
        # since the rest of this company's pass has often given BC time to recover.
        for h in retry_headers:
            po_ref = h.get("poRefNumber", "unknown")
            try:
                result = _sync_order_from_cloudsql(h, company, f"cloudsql-sync:{company}", ref_map, sku_overrides, inactive_skus, uom_overrides, customer_ref_map)
                if result is None:
                    not_found.append(po_ref)
                else:
                    synced.append(result)
            except Exception as e:
                logger.error(f"Cloud SQL sync failed for PO {po_ref!r} (after retry): {e}")
                errored.append({"po_ref": po_ref, "error": str(e)})

    context = f"companies={companies} create_by={create_by!r} po_ref_numbers={po_ref_numbers or 'all'}{requested_by}"
    if synced or not_found or errored:
        detail_lines = [
            f"  PO Ref {r['po_ref']:<20} → BC {r['order_no']}: "
            f"+{r['lines_created']} added, {r['already_present']} already present, "
            f"{r['lines_skipped']} skipped"
            for r in synced
        ]
        if errored:
            detail_lines.append("")
            detail_lines.append(f"Could not be checked due to an error (NOT necessarily missing from BC — retry this sync) — {len(errored)} PO(s):")
            detail_lines.extend(f"  - {e['po_ref']}: {e['error']}" for e in errored)
        if not_found:
            detail_lines.append("")
            detail_lines.append(f"No matching BC order found for {len(not_found)} PO(s):")
            detail_lines.extend(f"  - {ref}" for ref in not_found)
        title = f"POUL SO Cloud SQL Sync — {len(synced)} order(s) checked"
        if not_found:
            title += f", {len(not_found)} not found in BC"
        if errored:
            title += f", {len(errored)} errored"
        notify_success(module="poul_so_import", title=title, detail="\n".join(detail_lines), context=context, extra_recipients=extra_recipients)
    else:
        notify_success(module="poul_so_import", 
            title="POUL SO Cloud SQL Sync — nothing to sync",
            detail=f"No CustomerPOUL rows found with create_by={create_by!r}.",
            context=context,
            extra_recipients=extra_recipients,
        )

    summary = {
        "orders_synced": len(synced),
        "orders_not_found": len(not_found),
        "orders_errored": len(errored),
        "lines_created": sum(r["lines_created"] for r in synced),
        "lines_skipped": sum(r["lines_skipped"] for r in synced),
    }
    return True, summary


def _run_shipto_fixes_batch(companies: list[str] | None, notify: dict | None = None, run_id: str | None = None) -> tuple[bool, dict]:
    """Handle a poul-so-shipto-patch-batch message: apply every pending Ship-to Code fix
    queued from the /reconcile page's Missing Ship-To tab (rgmc-bc-api's POST
    .../so-buffer/shipto-fixes) — PATCHes each named Sales Order's Ship-to Code in BC.

    Re-fetches each order fresh by its own order_id (BC SystemId, direct OData key
    access via bc_client.v2_get_sales_order_by_id) — never by po_ref/externalDocumentNo,
    which is NOT guaranteed unique per Sales Order (multiple SOs can share one PO ref,
    e.g. a split/resubmitted order); looking it up that way and patching whichever
    record came back first risked silently mutating a completely different order than
    the one actually queued. Re-checks status still Open, submittedBy still
    _SUBMITTED_BY, shipToCode still blank, and the ship-to's owning customer still
    matches, rather than trusting the queued snapshot — a fix can go stale between being
    queued on /reconcile and this batch actually running. A stale fix is left in the
    queue, marked with why, rather than silently dropped or force-applied.

    Every attempt (applied, already_resolved, skipped, or failed) is also appended to
    shipto_fix_history — so_shipto_fixes_{env} only ever holds ONE doc per order_id
    (reused across retries), so that append-only log is the only place a human can
    search by PO ref/order number afterward to see what ship-to was actually applied,
    when, and by whom — e.g. to find and correct a wrong link. already_resolved is
    distinct from applied: the order already had a Ship-to Code set by the time this
    ran (some other way, not this fix) — the goal was still met, so it's cleared from
    the pending queue the same as a real success, just recorded under its own outcome
    so an audit later can tell the two apart.

    Always returns (True, summary) — a per-fix failure is recorded on that fix's own
    Firestore doc (so it stays visible/queued for the next Apply run) rather than
    failing the whole batch.
    """
    extra_recipients = [notify["email"]] if notify and notify.get("email") else None
    requested_by = (
        f" requested_by={notify.get('name', '')} <{notify.get('email', '')}> "
        f"({notify.get('department', '')}, {notify.get('company', '')})"
        if notify else ""
    )

    pending = shipto_fixes.fetch_pending(companies)
    applied: list[dict] = []
    already_resolved: list[dict] = []
    skipped: list[dict] = []
    failed: list[dict] = []

    for fix in pending:
        fix_id = fix.get("id")
        company = fix.get("company")
        order_id = fix.get("order_id")
        order_no = fix.get("order_no") or fix_id
        ship_to_code = fix.get("ship_to_code")
        try:
            # By order_id (BC SystemId), NOT by po_ref/externalDocumentNo — a PO ref is
            # not guaranteed unique per Sales Order (multiple SOs can share one, e.g. a
            # split/resubmitted order), so looking it up by po_ref and taking the first
            # match could silently fetch — and then PATCH — a completely different
            # order than the one this fix was actually queued for.
            order = bc_client.v2_get_sales_order_by_id(order_id, company) if order_id else None
            if not order:
                reason = "Order no longer found in BC"
                skipped.append({"order_no": order_no, "reason": reason})
                shipto_fixes.mark_failed(fix_id, reason)
                shipto_fix_history.record_attempt(fix, "skipped", run_id=run_id, detail=reason)
                continue
            if order.get("shipToCode"):
                # The order's own goal — having a Ship-to Code — is already met, just not
                # by this fix (set another way: a different queued fix for the same
                # order, a direct BC edit, etc.). This is NOT a failure to keep retrying:
                # mark_applied (not mark_failed) clears it from the pending queue — it
                # would never leave the Missing Ship-To search results again anyway,
                # since that search itself filters on shipToCode being blank — and
                # "already_resolved" is a distinct history outcome from "applied" so an
                # audit later can tell "we patched this" from "this turned out to already
                # be fine", instead of both looking identical, or this looking like an
                # unresolved "skipped" problem that still needs attention.
                reason = f"Already has Ship-to Code {order['shipToCode']!r} — goal already met, not by this fix"
                already_resolved.append({"order_no": order_no, "ship_to_code": order["shipToCode"]})
                shipto_fixes.mark_applied(fix_id)
                shipto_fix_history.record_attempt(fix, "already_resolved", run_id=run_id, detail=reason)
                continue
            if order.get("status") != "Open" or order.get("submittedBy") != _SUBMITTED_BY:
                reason = f"No longer eligible (status={order.get('status')!r}, submittedBy={order.get('submittedBy')!r}) — skipped"
                skipped.append({"order_no": order_no, "reason": reason})
                shipto_fixes.mark_failed(fix_id, reason)
                shipto_fix_history.record_attempt(fix, "skipped", run_id=run_id, detail=reason)
                continue
            # BC's Ship-to Address table is scoped per customer — patching in a ship-to
            # that belongs to a different customer than the order's own sellToCustomerNo
            # is guaranteed to 404 (Internal_InvalidTableRelation). The queue-time caller
            # already rejects an obvious mismatch; this is the defense-in-depth check for
            # a fix queued before that validation existed, queued via a caller that
            # skipped it, or one the order's customer changed under since.
            ship_to_customer_no = (fix.get("ship_to_customer_no") or "").strip().upper()
            order_customer_no = (order.get("sellToCustomerNo") or "").strip().upper()
            if ship_to_customer_no and ship_to_customer_no != order_customer_no:
                reason = f"Ship-to {ship_to_code!r} belongs to customer {fix.get('ship_to_customer_no')!r}, not this order's {order.get('sellToCustomerNo')!r} — skipped"
                skipped.append({"order_no": order_no, "reason": reason})
                shipto_fixes.mark_failed(fix_id, reason)
                shipto_fix_history.record_attempt(fix, "skipped", run_id=run_id, detail=reason)
                continue
            status_code, body = bc_client.v2_patch_record("salesOrders", order["id"], {"shipToCode": ship_to_code}, company)
            if status_code not in (200, 201):
                raise RuntimeError(f"BC returned {status_code}: {body}")
            shipto_fixes.mark_applied(fix_id)
            applied.append({"order_no": order.get("number") or order_no, "ship_to_code": ship_to_code})
            shipto_fix_history.record_attempt(fix, "applied", run_id=run_id)
        except Exception as exc:
            logger.error(f"POUL SO shipto-fix: {order_no!r} failed: {exc}")
            failed.append({"order_no": order_no, "error": str(exc)})
            shipto_fixes.mark_failed(fix_id, str(exc))
            shipto_fix_history.record_attempt(fix, "failed", run_id=run_id, detail=str(exc))

    context = f"companies={companies or 'all'}{requested_by}"
    if applied or already_resolved or skipped or failed:
        detail_lines = [f"  {a['order_no']} -> ship-to {a['ship_to_code']}" for a in applied]
        if already_resolved:
            detail_lines.append("")
            detail_lines.append(f"Already resolved another way (goal met, just not by this fix) — {len(already_resolved)}:")
            detail_lines.extend(f"  - {a['order_no']}: now has ship-to {a['ship_to_code']}" for a in already_resolved)
        if skipped:
            detail_lines.append("")
            detail_lines.append(f"Skipped (no longer eligible) — {len(skipped)}:")
            detail_lines.extend(f"  - {s['order_no']}: {s['reason']}" for s in skipped)
        if failed:
            detail_lines.append("")
            detail_lines.append(f"Failed — {len(failed)}:")
            detail_lines.extend(f"  - {f['order_no']}: {f['error']}" for f in failed)
        title = f"POUL SO Ship-to Fixes — {len(applied)} order(s) updated"
        if already_resolved:
            title += f", {len(already_resolved)} already resolved another way"
        if skipped:
            title += f", {len(skipped)} skipped"
        if failed:
            title += f", {len(failed)} failed"
        notify_success(module="poul_so_import", title=title, detail="\n".join(detail_lines), context=context, extra_recipients=extra_recipients)
    else:
        notify_success(module="poul_so_import", 
            title="POUL SO Ship-to Fixes — nothing queued",
            detail="No pending Ship-to Code fixes found.",
            context=context, extra_recipients=extra_recipients,
        )

    summary = {
        "fixes_applied": len(applied),
        "fixes_already_resolved": len(already_resolved),
        "fixes_skipped": len(skipped),
        "fixes_failed": len(failed),
    }
    return True, summary


def _run_backfill_from_cloudsql(
    companies: list[str],
    create_by: str,
    date_from: str | None = None,
    date_to: str | None = None,
    notify: dict | None = None,
    po_ref_numbers: list[str] | None = None,
) -> tuple[bool, dict]:
    """Handle a poul-so-backfill-from-cloudsql message: for every CustomerPOUL row
    matching create_by (and, if given, within [date_from, date_to] on createDate —
    when the row was inserted into CustomerPOUL, not poDate), create
    a FRESH BC sales order (header + lines) from CustomerPOUL/CustomerPOULDetailBQ —
    unless a BC order already exists for that PO's externalDocumentNo, in which case
    it's skipped untouched. This is the exact opposite skip condition from
    _sync_order_from_cloudsql, which only acts when the order already exists.

    Reuses _create_order directly (existing_so_number=None, same as a fresh inbound
    PO) so every already-fixed resolution path applies here too: a reconcile-page
    branch/customer/SKU link wins over automatic matching, a partially-resolved order
    still gets its header created, and anything left over is buffered via so_buffer —
    same Firestore mechanism every other import path uses, so it shows up on
    /reconcile for manual reconciliation instead of silently failing.

    Always returns (True, summary) — a per-company pre-fetch failure is logged and
    that company is skipped rather than failing the whole run, since this is an
    on-demand maintenance pass, not something Pub/Sub needs to retry redelivering.
    """
    location_code: str = config.POUL_SO_DEFAULT_LOCATION

    # Overrides aren't scoped per BC company (so_buffer_service.save_override keys
    # purely by raw SKU/branch/customer text), so one fetch covers every company below.
    # Each is an OPTIONAL resolution aid -- _create_order falls through to automatic
    # matching when one is unavailable -- so a failed fetch here must degrade to
    # empty, never abort this whole run the way bc_direct_handoff.py's caller
    # silently swallows an uncaught exception with no automatic retry (the same
    # single-point-of-failure class the live aiLookupNames 403 exposed elsewhere).
    try:
        sku_overrides = so_buffer_overrides.fetch_sku_item_overrides()
    except Exception as e:
        logger.warning(f"POUL SO backfill: fetch_sku_item_overrides failed — proceeding with no SKU overrides: {e}")
        sku_overrides = {}
    try:
        inactive_skus = so_buffer_overrides.fetch_inactive_skus()
    except Exception as e:
        logger.warning(f"POUL SO backfill: fetch_inactive_skus failed — proceeding with no inactive-SKU exclusions: {e}")
        inactive_skus = set()
    try:
        branch_overrides = so_buffer_overrides.fetch_branch_overrides()
    except Exception as e:
        logger.warning(f"POUL SO backfill: fetch_branch_overrides failed — proceeding with no branch overrides: {e}")
        branch_overrides = {}
    try:
        customer_overrides = so_buffer_overrides.fetch_customer_overrides()
    except Exception as e:
        logger.warning(f"POUL SO backfill: fetch_customer_overrides failed — proceeding with no customer overrides: {e}")
        customer_overrides = {}
    try:
        uom_overrides = so_buffer_overrides.fetch_uom_overrides()
    except Exception as e:
        logger.warning(f"POUL SO backfill: fetch_uom_overrides failed — proceeding with no UOM overrides: {e}")
        uom_overrides = {}

    successes: list[dict] = []
    errors: list[dict] = []
    skipped_existing: list[str] = []

    for company in companies:
        try:
            ship_tos = bc_client.fetch_ship_to_addresses(company)
            item_refs = bc_client.fetch_item_references(company)
        except Exception as e:
            logger.error(f"POUL SO backfill: pre-fetch failed (company={company!r}): {e}")
            continue
        # AI Lookup Names is an optional fast-path tier (see _create_order) -- a
        # failure here (e.g. BC's custom API not yet permissioned for this endpoint)
        # must never abort the whole backfill the way ship_tos/item_refs above do.
        try:
            ai_lookup_names = bc_client.fetch_ai_lookup_names(company)
        except Exception as e:
            logger.warning(
                f"POUL SO backfill: fetch_ai_lookup_names failed (company={company!r}) — "
                f"disabling the AI Lookup Names tier for this company: {e}"
            )
            ai_lookup_names = []
        ship_to_by_code, ship_to_by_lookup_code, ship_to_by_legacy_code, ship_to_by_customer = _build_ship_to_maps(ship_tos)
        ref_map, customer_ref_map = _build_ref_map(item_refs)
        ai_lookup_name_map = _build_ai_lookup_name_map(ai_lookup_names)
        ai_lookup_branch_map = _build_ai_lookup_branch_map(ship_tos)

        # Scope the CustomerPOUL query itself to this company's companyId (SBIC=6,
        # MTC=12 on sbic_prod) rather than fetching every createBy row once and
        # filtering by companyName keyword after the fact — companyId is a clean,
        # unambiguous key (and _COMPANY_MAP above has no MTC entry at all, so the
        # keyword approach would silently misroute or drop MTC rows here).
        company_id = _BC_COMPANY_ID_MAP.get(company)
        if company_id is None:
            logger.warning(f"POUL SO backfill: no companyId mapping for BC company {company!r} — skipping")
            continue
        company_headers = gcp_api_client.fetch_customerpoul_by_create_by(
            create_by, date_from=date_from, date_to=date_to, company_id=company_id,
            po_ref_numbers=po_ref_numbers,
        )
        # customerBranchId is already on each CustomerPOUL row fetched above — batch-
        # fetch every unique branch's CustomerBranch row (customerBranchCode) once for
        # the whole company instead of per order (see _create_order's new structured
        # CustomerBranch-based match tier).
        branch_ids = {h.get("customerBranchId") for h in company_headers if h.get("customerBranchId") is not None}
        branch_rows = gcp_api_client.fetch_customer_branches(list(branch_ids))
        branch_code_by_id = {
            bid: (row.get("customerBranchCode") or "").strip() for bid, row in branch_rows.items()
        }
        for h in company_headers:
            po_ref = h.get("poRefNumber", "unknown")
            # Fetched before the existence check (not after, as before) so a failure in
            # that check can still buffer this order with real lines attached -- a
            # transient BC blip here used to drop the PO silently (no buffer, no BC
            # order, no automatic retry path, since this function is the only thing
            # that ever attempts a bc_direct_handoff-inserted row).
            lines = gcp_api_client.fetch_customerpouldetailbq(po_ref)
            try:
                if bc_client.v2_find_sales_order_by_external_doc_no(po_ref, company):
                    skipped_existing.append(po_ref)
                    continue
            except Exception as e:
                logger.error(f"POUL SO backfill: existence check failed for PO {po_ref!r}: {e}")
                attempt_count = so_buffer.save_failed_order(h, lines, company, f"cloudsql-backfill:{company}", str(e))
                errors.append({"po_ref": po_ref, "error": str(e), "attempt_count": attempt_count})
                continue

            _apply_sku_overrides(lines, sku_overrides)
            try:
                result = _create_order(
                    h, lines, company,
                    ship_to_by_code, ship_to_by_lookup_code,
                    ref_map, location_code, branch_overrides, customer_overrides,
                    inactive_skus=inactive_skus, uom_overrides=uom_overrides, customer_ref_map=customer_ref_map,
                    existing_so_number=None,
                    ship_to_by_legacy_code=ship_to_by_legacy_code, branch_code_by_id=branch_code_by_id,
                    ship_to_by_customer=ship_to_by_customer,
                    ai_lookup_name_map=ai_lookup_name_map, ai_lookup_branch_map=ai_lookup_branch_map,
                )
                result["from_buffer"] = False
                successes.append(result)
                if result.get("order_locked_reason"):
                    # Freshly-created header got Released/Invoiced/etc. in BC before
                    # its lines could all be added — no retry will ever succeed; never
                    # buffer it, just record the whole order to history (buf_id is
                    # None here, backfill never reads from the buffer in the first
                    # place, so there's nothing to delete).
                    _handle_order_locked(
                        h, lines, result["remaining_lines"], company,
                        result["so_number"], result["order_locked_reason"],
                        None, notify, None,
                    )
                elif result["remaining_lines"]:
                    dropped_note = (
                        f" ({result['dropped_inactive_count']} inactive + {result.get('dropped_duplicate_count', 0)} duplicate line(s) excluded, never retried)"
                        if result.get("dropped_inactive_count") or result.get("dropped_duplicate_count") else ""
                    )
                    issues_note = (
                        f" — {'; '.join(result['line_issues'])}" if result.get("line_issues") else ""
                    )
                    so_buffer.save_failed_order(
                        h, result["remaining_lines"], company, f"cloudsql-backfill:{company}",
                        f"Backfill — header {result['so_number']!r} created — "
                        f"{len(result['remaining_lines'])} line(s) still unresolved "
                        f"(no BC item match or rejected by BC){dropped_note}{issues_note}",
                        so_number=result["so_number"],
                    )
            except Exception as e:
                err_str = str(e)
                if isinstance(e, ValueError):
                    logger.error(f"POUL SO backfill permanent failure — PO {po_ref!r}: {e}")
                else:
                    logger.error(f"POUL SO backfill error — PO {po_ref!r}: {e}")
                attempt_count = so_buffer.save_failed_order(h, lines, company, f"cloudsql-backfill:{company}", err_str)
                errors.append({"po_ref": po_ref, "error": err_str, "attempt_count": attempt_count})

    # No email/IT-bot notifications from this path — this handler is the hourly
    # customerpoul-backfill-held-back Cloud Scheduler job (every 2h, 7am-8pm
    # weekdays), which runs whether or not there's anything to do and is safe to run
    # repeatedly (skips any PO that already has a BC order) by design, so a routine
    # run's "nothing to backfill"/"N already in BC" result was pure noise next to the
    # real upload (_run_batch) and bridge-handoff (bigquery_bridge.py's __notify)
    # notifications, which are untouched. A genuine failure here still isn't silent —
    # it's buffered via so_buffer.save_failed_order above, visible on /reconcile.
    summary = {
        "orders_created": len(successes),
        "orders_failed": len(errors),
        "orders_skipped_existing": len(skipped_existing),
        "lines_created": sum(r["lines_created"] for r in successes),
        "lines_skipped": sum(r["lines_skipped"] for r in successes),
        "unmatched_items": sum(len(r.get("unmatched_items") or []) for r in successes),
    }
    return True, summary


def _build_ship_to_maps(ship_tos: list) -> tuple[dict, dict, dict, dict]:
    """ship_to_by_code / ship_to_by_lookup_code / ship_to_by_legacy_code, each mapping
    an upper-cased key to (customer_no, ship_to_code) — shared by every handler that
    resolves a PO's customer branch against BC's ship-to addresses. All three are exact
    matches; there is deliberately no name-similarity map here (see _create_order's
    ship-to resolution cascade for why a fuzzy fallback was removed 2026-10-22).

    ship_to_by_code: exact upper-cased BC ship-to code.
    ship_to_by_lookup_code: exact upper-cased lookupCode (tableextension 50458 — SBIC's
      own CustomerBranch.lookUpCode, manually populated in BC).
    ship_to_by_legacy_code: exact upper-cased legacyCode (same tableextension 50458 —
      SBIC's own CustomerBranch.customerBranchCode, also manually populated in BC).
    ship_to_by_customer: every ship-to address grouped by customerNumber (unfiltered —
      built from the exact same already-fetched ship_tos list, no extra BC call) — lets
      _create_order's resolution cascade default to a customer's ONE ship-to address
      when a PO's branch/ship-to couldn't be resolved at all (e.g. a null branch on the
      uploaded PO) but the customer itself has already been resolved/linked and BC only
      has a single ship-to on file for it, so there's nothing genuinely ambiguous left
      to guess at.
    """
    ship_to_by_code: dict[str, tuple[str, str]] = {}
    ship_to_by_lookup_code: dict[str, tuple[str, str]] = {}
    ship_to_by_legacy_code: dict[str, tuple[str, str]] = {}
    ship_to_by_customer: dict[str, list[tuple[str, str]]] = {}
    for st in ship_tos:
        cust_no = st.get("customerNumber") or ""
        st_code = (st.get("code") or "").strip()
        st_lookup_code = (st.get("lookupCode") or "").strip()
        st_legacy_code = (st.get("legacyCode") or "").strip()
        st_name = (st.get("name") or "").strip()
        if not cust_no or not st_code:
            continue
        ship_to_by_code[st_code.upper()] = (cust_no, st_code)
        if st_lookup_code:
            ship_to_by_lookup_code[st_lookup_code.upper()] = (cust_no, st_code)
        if st_legacy_code:
            ship_to_by_legacy_code[st_legacy_code.upper()] = (cust_no, st_code)
        ship_to_by_customer.setdefault(cust_no, []).append((st_code, st_name))
    return ship_to_by_code, ship_to_by_lookup_code, ship_to_by_legacy_code, ship_to_by_customer


def _single_ship_to(ship_to_by_customer: dict[str, list[tuple[str, str]]] | None, customer_no: str) -> tuple[str, str] | None:
    """(ship_to_code, ship_to_name) if `customer_no` has EXACTLY one ship-to address on
    file in BC, else None — used by _create_order's resolution cascade as a safe
    default once a customer is already resolved but no branch/ship-to could be, since
    there's nothing genuinely ambiguous left to guess at with only one address to pick
    from. Two-or-more addresses for the same customer still buffers rather than
    guessing which one — that IS ambiguous."""
    if not ship_to_by_customer or not customer_no:
        return None
    candidates = ship_to_by_customer.get(customer_no) or []
    return candidates[0] if len(candidates) == 1 else None


def _build_ref_map(item_refs: list) -> tuple[dict[str, str], dict[tuple[str, str], str]]:
    """Returns (flat_map, customer_ref_map), both keyed off BC's Item Reference table
    (page 50349), filtered to referenceType="Customer" only — that table also carries
    Item/Variant/Bar Code/Vendor reference rows, any of which could share a referenceNo
    value with an unrelated item's customer SKU code and silently resolve a line to the
    wrong item if left unfiltered.

    flat_map: upper-cased referenceNo → itemNo, but ONLY for a referenceNo every
    Customer-type row agrees on one single itemNo for. customer_ref_map: upper-cased
    (referenceTypeNo, referenceNo) → itemNo for every row, referenceTypeNo being the BC
    customer number this specific reference is scoped to.

    The split exists because the SAME barcode/customerSKUCode can legitimately resolve
    to a DIFFERENT item for two different customers (confirmed live 2026-12-09:
    referenceNo "4806506520839" is itemNo VB01VA02 "VBOOST APPLE" for customer LA002 but
    VB01VT01 "VBOOST ICED APPLE TEA" for customer ME009) — the old flat-only map just
    silently kept whichever row came last in BC's response, which produced a real wrong-
    item order for Lawson Philippines (LA002) on PO LPO-01591951. _resolve_valid_lines
    now checks customer_ref_map (scoped to the order's own customer) first and only
    falls back to flat_map when nothing matches there — a referenceNo genuinely
    ambiguous across customers is dropped from flat_map entirely rather than guessed at,
    the same "don't guess, fall through instead" rule _build_ai_lookup_name_map uses."""
    customer_rows = [
        r for r in item_refs
        if r.get("itemNo") and r.get("referenceNo")
        and (r.get("referenceType") or "").strip().lower() == "customer"
    ]
    by_ref: dict[str, set[str]] = {}
    customer_ref_map: dict[tuple[str, str], str] = {}
    for r in customer_rows:
        ref_no = r["referenceNo"].upper()
        item_no = r["itemNo"]
        by_ref.setdefault(ref_no, set()).add(item_no)
        cust_no = (r.get("referenceTypeNo") or "").strip().upper()
        if cust_no:
            customer_ref_map[(cust_no, ref_no)] = item_no
    flat_map = {ref_no: next(iter(item_nos)) for ref_no, item_nos in by_ref.items() if len(item_nos) == 1}
    return flat_map, customer_ref_map


def _normalize_lookup_text(value: str | None) -> str:
    """Upper-cased, with literal space characters stripped — the EXACT same
    comparison bc_direct_handoff.py's own non-numeric CustomerBranch.lookUpCode match
    uses (REPLACE(:code, ' ', '') LIKE '%' + REPLACE(lookUpCode, ' ', '') + '%'), so an
    AI Lookup Branch Name keyword is matched with the identical search logic — not a
    separately-invented one — just applied to a different (BC-side) field."""
    return (value or "").strip().upper().replace(" ", "")


def _build_ai_lookup_name_map(ai_lookup_names: list) -> dict[str, str]:
    """Upper-cased exact customer name → customerNumber, used for the AI Lookup Names
    fast-path tier in _create_order (tried before any MSSQL-resolved branch/customer
    data is needed at all).

    A name that maps to more than one DISTINCT customerNumber is dropped from the map
    entirely rather than picking one arbitrarily — same "don't guess, fall through
    instead" philosophy _build_ship_to_maps and the rest of this module's resolution
    cascade already apply to every other ambiguous case."""
    by_name: dict[str, set[str]] = {}
    for r in ai_lookup_names:
        name = (r.get("name") or "").strip().upper()
        customer_no = (r.get("customerNumber") or "").strip()
        if name and customer_no:
            by_name.setdefault(name, set()).add(customer_no)
    return {name: next(iter(nos)) for name, nos in by_name.items() if len(nos) == 1}


def _build_ai_lookup_branch_map(ship_tos: list) -> dict[str, list[tuple[str, str]]]:
    """customerNumber → [(shipToCode, aiLookupBranchName), ...] for every ship-to
    address that has a non-blank aiLookupBranchName (tableextension adding this column
    directly to Ship-to Address — see rgmc_ai_lookup_branch_name_v2_routes.py's own
    2026-11-11 note that the old separate AI Lookup Branch Name table is no longer
    written to). Scoped per-customer so the fuzzy match below it never compares branch
    text across two different customers' ship-tos."""
    by_customer: dict[str, list[tuple[str, str]]] = {}
    for st in ship_tos:
        cust_no = (st.get("customerNumber") or "").strip()
        st_code = (st.get("code") or "").strip()
        ai_branch_name = (st.get("aiLookupBranchName") or "").strip()
        if cust_no and st_code and ai_branch_name:
            by_customer.setdefault(cust_no, []).append((st_code, ai_branch_name))
    return by_customer


def _process_one_order(
    order_item: dict, company: str, src_company: str,
    ship_to_by_code, ship_to_by_lookup_code, ref_map, location_code,
    branch_overrides, customer_overrides, inactive_skus, uom_overrides,
    ship_to_by_legacy_code, branch_code_by_id, ship_to_by_customer,
    notify: dict | None, run_id: str | None, record_history: bool,
    ai_lookup_name_map=None, ai_lookup_branch_map=None, customer_ref_map=None,
) -> dict:
    """One order's full BC-creation + buffer/status/history bookkeeping — factored
    out of _run_batch's main loop so a ThreadPoolExecutor can run orders concurrently
    (see _ORDER_CONCURRENCY) instead of one BC round trip at a time, which confirmed
    live made a 9-order batch's BC creation alone take ~25s processed serially.

    Mirrors the original inline loop's control flow exactly, including appending a
    locked order's result under "success" before skipping its buffer/status/history
    steps — an order whose own BC status (Released, Invoiced, ...) blocks any further
    lines no retry can fix, but still belongs in the batch email's success list the
    same way it always has.

    Every side effect here (so_buffer save/delete, update_bc_status,
    so_buffer_history.record_reconciliation) is scoped to this order's own po_ref/
    buf_id — never touches another order's data, so concurrent calls across orders in
    the same batch don't race each other.
    """
    buf_id: str | None = order_item["_buf_id"]
    header: dict = order_item["header"]
    lines: list = order_item["lines"]
    so_number: str | None = order_item.get("so_number")
    po_ref: str = header.get("poRefNumber", "unknown")
    try:
        result = _create_order(
            header, lines, company,
            ship_to_by_code, ship_to_by_lookup_code,
            ref_map, location_code, branch_overrides, customer_overrides,
            inactive_skus=inactive_skus, uom_overrides=uom_overrides, customer_ref_map=customer_ref_map,
            existing_so_number=so_number,
            ship_to_by_legacy_code=ship_to_by_legacy_code, branch_code_by_id=branch_code_by_id,
            ship_to_by_customer=ship_to_by_customer,
            ai_lookup_name_map=ai_lookup_name_map, ai_lookup_branch_map=ai_lookup_branch_map,
        )
        result["from_buffer"] = buf_id is not None
        result["mssql_inserted"] = order_item.get("mssql_inserted")
        if result.get("order_locked_reason"):
            _handle_order_locked(
                header, lines, result["remaining_lines"], company,
                result["so_number"], result["order_locked_reason"],
                buf_id, notify, run_id,
            )
            update_bc_status(po_ref, "error", so_number=result["so_number"], error=result["order_locked_reason"])
            return {"kind": "success", "result": result}

        dropped_note = (
            f" ({result['dropped_inactive_count']} inactive + {result.get('dropped_duplicate_count', 0)} duplicate line(s) excluded, never retried)"
            if result.get("dropped_inactive_count") or result.get("dropped_duplicate_count") else ""
        )
        if result["remaining_lines"]:
            # Header exists in BC but some lines still aren't — keep (or create) the
            # buffer doc with just those lines and the so_number, so a future pass
            # resumes this exact order instead of re-creating its header or losing
            # the unresolved lines. Applies whether this order came from the buffer
            # or was a fresh inbound PO that partially succeeded.
            issues_note = (
                f" — {'; '.join(result['line_issues'])}" if result.get("line_issues") else ""
            )
            so_buffer.save_failed_order(
                header, result["remaining_lines"], company, src_company,
                f"Header {result['so_number']!r} created — "
                f"{len(result['remaining_lines'])} line(s) still unresolved "
                f"(no BC item match or rejected by BC){dropped_note}{issues_note}",
                so_number=result["so_number"],
            )
            outcome = "still_buffered"
            update_bc_status(po_ref, "buffered", so_number=result["so_number"])
        else:
            if buf_id:
                so_buffer.delete_buffered_order(buf_id)
            outcome = "resolved"
            update_bc_status(po_ref, "created", so_number=result["so_number"])
        if record_history:
            so_buffer_history.record_reconciliation(
                header, lines, company, outcome, notify,
                run_id=run_id, so_number=result.get("so_number"),
                detail=f"Resolved{dropped_note}" if outcome == "resolved" and dropped_note else None,
            )
        return {"kind": "success", "result": result}
    except Exception as e:
        err_str = str(e)
        if isinstance(e, ValueError):
            logger.error(f"POUL SO permanent failure — PO {po_ref!r}: {e}")
        else:
            logger.error(f"POUL SO error — PO {po_ref!r}: {e}")
        attempt_count = so_buffer.save_failed_order(
            header, lines, company, src_company, err_str, so_number=so_number
        )
        update_bc_status(po_ref, "error", so_number=so_number, error=err_str)
        if record_history:
            so_buffer_history.record_reconciliation(
                header, lines, company, "failed", notify,
                run_id=run_id, so_number=so_number, detail=err_str,
            )
        return {
            "kind": "error",
            "error_entry": {
                "po_ref": po_ref, "error": err_str, "attempt_count": attempt_count,
                "mssql_inserted": order_item.get("mssql_inserted"),
            },
        }


def _run_batch(
    company: str,
    src_company: str,
    fresh_orders: list[dict],
    label: str = "POUL SO Import",
    notify: dict | None = None,
    record_history: bool = False,
    run_id: str | None = None,
    method: str = "manual",
    bq_fetch_start: str | None = None,
    mssql_handoff_end: str | None = None,
) -> tuple[bool, dict]:
    """Process fresh_orders plus anything buffered for `company`.

    Used both by normal batch delivery (fresh_orders from the inbound message) and by
    a poul-so-reprocess-buffer trigger (fresh_orders=[], buffer-only retry pass).

    method ("manual" or "triggered", default "manual") is the bridge run's own trigger
    type — "triggered" means the automated Eventarc-driven run, never a human action.
    Only the Teams/it-bot notification is suppressed for it (see bot_notify.* calls
    below); the email alert is unaffected. Every caller except the normal
    poul-so-import-batch handler is inherently human-initiated (reprocess-buffer,
    retrigger, sync/backfill) and never passes this, so it defaults to "manual."

    label is used verbatim in every email this call can send (pre-fetch failure, empty
    buffer, and the final batch result), so a manual reprocess trigger's outcome is
    always visible by mail and clearly distinguishable from a normal inbound-PO import.

    notify is the employee who triggered a manual reprocess from the reconcile page
    (None for normal inbound-PO batches) — {"name", "company", "department", "email"}.
    When set, every email this call sends is also delivered to notify["email"].

    record_history (True only for the poul-so-reprocess-buffer caller) appends one
    so_buffer_history_{env} record per PO processed here — header, lines, outcome,
    `notify`, and the current timestamp — so a PO's buffer reconciliation is still
    visible after the fact even once its so_buffer_{env} doc is deleted. Never set for
    normal inbound-PO batches, which have no triggering user to record. run_id (the
    same id reprocess_status tracks this run under) is carried onto each record so
    every PO reconciled by one reprocess-buffer run can be correlated back to it.

    Returns (ok, summary). ok is False only on a transient pre-fetch failure (caller
    should nack and redeliver); True otherwise (caller should ack — including when
    there was simply nothing to do). summary feeds reprocess_status's run tracking —
    it's _EMPTY_SUMMARY when ok is False, since nothing was actually processed yet.
    """
    extra_recipients = [notify["email"]] if notify and notify.get("email") else None
    requested_by = (
        f" requested_by={notify.get('name', '')} <{notify.get('email', '')}> "
        f"({notify.get('department', '')}, {notify.get('company', '')})"
        if notify else ""
    )
    # ── Pre-fetch shared BC data once for the whole batch ─────────────────────
    try:
        ship_tos = bc_client.fetch_ship_to_addresses(company)
        item_refs = bc_client.fetch_item_references(company)
    except Exception as e:
        err_str = str(e)
        logger.error(f"POUL SO pre-fetch failed (company={company!r}): {e}")
        if any(sig in err_str for sig in _TRANSIENT_SIGNALS):
            return False, dict(_EMPTY_SUMMARY)
        notify_error(module="poul_so_import",
            title=f"{label} Error — BC pre-fetch failed",
            detail=err_str,
            context=f"company={company} src_company={src_company}{requested_by}",
            extra_recipients=extra_recipients,
        )
        return True, dict(_EMPTY_SUMMARY)

    # AI Lookup Names is an optional fast-path tier (see _create_order) -- a failure
    # here (e.g. BC's custom API not yet permissioned for this endpoint, the live
    # 403 that motivated this split) must never abort the whole batch the way
    # ship_tos/item_refs above do. It degrades to an empty map instead, same as
    # "customer not found in AI Lookup Names" -- every caller already falls through
    # to the existing resolution cascade unchanged.
    try:
        ai_lookup_names = bc_client.fetch_ai_lookup_names(company)
    except Exception as e:
        logger.warning(
            f"POUL SO: fetch_ai_lookup_names failed (company={company!r}) — "
            f"disabling the AI Lookup Names tier for this batch: {e}"
        )
        ai_lookup_names = []

    ship_to_by_code, ship_to_by_lookup_code, ship_to_by_legacy_code, ship_to_by_customer = _build_ship_to_maps(ship_tos)
    ref_map, customer_ref_map = _build_ref_map(item_refs)
    ai_lookup_name_map = _build_ai_lookup_name_map(ai_lookup_names)
    ai_lookup_branch_map = _build_ai_lookup_branch_map(ship_tos)
    location_code: str = config.POUL_SO_DEFAULT_LOCATION

    # ── Merge fresh orders with any previously buffered (failed) orders ───────
    # Each item: {"header": ..., "lines": ..., "_buf_id": str|None, "so_number": str|None}
    # so_number carries forward a header already created in BC on a previous pass
    # (see _create_order's existing_so_number) — always None for fresh orders.
    all_orders: list[dict] = [
        {
            "header": o.get("header", {}), "lines": o.get("lines", []), "_buf_id": None, "so_number": None,
            "mssql_inserted": o.get("mssql_inserted"),
        }
        for o in fresh_orders
    ]
    # Whole-PO exclusion (coarser than the per-line inactive_skus filter further
    # below, which only ever drops individual lines from an order that's still
    # otherwise retried) -- a PO marked inactive on /reconcile (e.g. one whose true
    # origin is MTC, which has no BC company configured at all) is dropped here,
    # before it ever re-enters _create_order/BC at all, same "never retried, never
    # re-buffered" treatment an inactive SKU line already gets.
    try:
        inactive_pos = so_buffer_overrides.fetch_inactive_pos()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_inactive_pos failed — proceeding with no inactive-PO exclusions: {e}")
        inactive_pos = set()
    for buf_doc_id, buf_data in so_buffer.get_buffered_orders(company):
        po_ref = (buf_data.get("header") or {}).get("poRefNumber", "")
        if po_ref.strip().upper() in inactive_pos:
            logger.info(f"POUL SO: PO {po_ref!r} is marked inactive on /reconcile — skipping, will never be retried")
            continue
        all_orders.append({
            "header": buf_data.get("header", {}),
            "lines": buf_data.get("lines", []),
            "_buf_id": buf_doc_id,
            "so_number": buf_data.get("so_number"),
        })

    # De-dupe by po_ref_number BEFORE any concurrent processing below. fresh_orders
    # and the buffer can legitimately both carry the SAME PO ref at once (e.g. this
    # exact PO arrives again as a fresh inbound message while an earlier failed
    # attempt for it is still sitting in the buffer). _create_order's own
    # existing-order check (the externalDocumentNo lookup under "Defensive fresh
    # check" above) only protects against two SEPARATE _run_batch calls racing each
    # other — Pub/Sub delivers one message at a time to this worker (FlowControl
    # max_messages=1), so that can't happen. It does NOT protect against two entries
    # for the same po_ref inside ONE _run_batch call: both would hit the
    # ThreadPoolExecutor below on separate threads, both could run that same
    # existing-order check at the same instant, both see "no order yet", and both
    # create a duplicate header. Keep exactly one entry per po_ref — the buffered one
    # if there is one (it may carry a resolved override a bare fresh message
    # wouldn't), else the fresh one.
    _seen_po_refs: dict[str, int] = {}
    _deduped_orders: list[dict] = []
    for order_item in all_orders:
        po_ref = order_item["header"].get("poRefNumber")
        if po_ref and po_ref in _seen_po_refs:
            existing_idx = _seen_po_refs[po_ref]
            if order_item.get("_buf_id") and not _deduped_orders[existing_idx].get("_buf_id"):
                _deduped_orders[existing_idx] = order_item
            continue
        if po_ref:
            _seen_po_refs[po_ref] = len(_deduped_orders)
        _deduped_orders.append(order_item)
    all_orders = _deduped_orders

    # customerBranchId never travels through the BigQuery bridge's Pub/Sub message
    # (mappings_bridge.py only ever maps customerBranchName/customerBranchLookUpCode,
    # never the numeric FK) — resolved here directly from that raw customerName/
    # customerBranchName text via sbic_db.resolve_customer_id/resolve_branch, which
    # replicate sbic_prod's own tr_CustomerPOBQ trigger (Customer -> CustomerBranch
    # matching, including its hardcoded per-customer branch overrides) over a direct
    # MSSQL connection — no CustomerPOUL round trip through rgmc-gcp-api needed just to
    # recover a customerBranchId that _create_order's structured-match tier immediately
    # throws away anyway (it only ever reads customerBranchCode/lookUpCode). Customer/
    # CustomerBranch rows are fetched fresh once per pass, same as every override fetch
    # above — never cached stale from a previous run.
    # Every fetch below this point is an OPTIONAL resolution aid (structured branch
    # match, saved overrides) -- _create_order already falls through to its other
    # tiers when one is unavailable. None of them may abort the whole batch the way
    # ship_tos/item_refs above do (the live 403 that motivated splitting out
    # fetch_ai_lookup_names applies equally here: an unguarded Firestore/MSSQL read
    # failing here used to kill every PO in this run, with bc_direct_handoff.py's own
    # caller swallowing the resulting exception and never retrying automatically).
    try:
        active_customers = sbic_db.fetch_active_customers()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_active_customers failed — skipping the structured CustomerBranch match tier: {e}")
        active_customers = []
    customer_id_by_order: dict[int, int] = {}
    seen_customer_ids: set[int] = set()
    for i, order_item in enumerate(all_orders):
        header = order_item["header"]
        customer_id = sbic_db.resolve_customer_id(header.get("customerName", ""), active_customers)
        if customer_id is not None:
            customer_id_by_order[i] = customer_id
            seen_customer_ids.add(customer_id)
    try:
        all_branches = sbic_db.fetch_customer_branches(list(seen_customer_ids)) if seen_customer_ids else []
    except Exception as e:
        logger.warning(f"POUL SO: fetch_customer_branches failed — skipping the structured CustomerBranch match tier: {e}")
        all_branches = []
    branch_code_by_id: dict[int, str] = {}
    for i, order_item in enumerate(all_orders):
        customer_id = customer_id_by_order.get(i)
        if customer_id is None:
            continue
        header = order_item["header"]
        resolved = sbic_db.resolve_branch(customer_id, header.get("customerBranchName", ""), all_branches)
        if resolved["customerBranchId"] is not None:
            header["customerBranchId"] = resolved["customerBranchId"]
            branch_code_by_id[resolved["customerBranchId"]] = resolved["customerBranchCode"]
            if resolved["lookUpCode"]:
                header.setdefault("customerBranchLookUpCode", resolved["lookUpCode"])

    # A buffered order's lines normally already carry resolvedItem (apply_resolution_to_buffer
    # patches it on save), but a fresh inbound order never does, and a buffer doc saved before
    # its SKU was linked only gets patched if the override is re-saved against its exact
    # buffer_id. Re-applying every current SKU/branch/customer override here, by raw text
    # rather than relying on that prior patch, covers both gaps — a linked item/branch/
    # customer takes effect whether the order is still being linked up or has already
    # reached BC once (branch/customer are read inside _create_order, below).
    try:
        sku_overrides = so_buffer_overrides.fetch_sku_item_overrides()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_sku_item_overrides failed — proceeding with no SKU overrides: {e}")
        sku_overrides = {}
    try:
        inactive_skus = so_buffer_overrides.fetch_inactive_skus()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_inactive_skus failed — proceeding with no inactive-SKU exclusions: {e}")
        inactive_skus = set()
    try:
        branch_overrides = so_buffer_overrides.fetch_branch_overrides()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_branch_overrides failed — proceeding with no branch overrides: {e}")
        branch_overrides = {}
    try:
        customer_overrides = so_buffer_overrides.fetch_customer_overrides()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_customer_overrides failed — proceeding with no customer overrides: {e}")
        customer_overrides = {}
    try:
        uom_overrides = so_buffer_overrides.fetch_uom_overrides()
    except Exception as e:
        logger.warning(f"POUL SO: fetch_uom_overrides failed — proceeding with no UOM overrides: {e}")
        uom_overrides = {}
    for order_item in all_orders:
        _apply_sku_overrides(order_item["lines"], sku_overrides)

    if not all_orders:
        logger.info(f"POUL SO: nothing to do for company={company!r} (no fresh orders, empty buffer)")
        notify_success(module="poul_so_import", 
            title=f"{label} — {company}: nothing to retry",
            detail=f"Firestore buffer for company={company!r} is empty; no orders were reprocessed.",
            context=f"company={company} src_company={src_company}{requested_by}",
            extra_recipients=extra_recipients,
        )
        return True, dict(_EMPTY_SUMMARY)

    # ── Process every order (fresh + buffered) ─────────────────────────────────
    # Bounded concurrency (_ORDER_CONCURRENCY), not one BC round trip at a time — see
    # _process_one_order's own docstring. executor.map preserves all_orders' order in
    # its returned results even though execution itself is concurrent, so successes/
    # errors still come out in the same order this loop always produced them in.
    successes: list[dict] = []
    errors: list[dict] = []

    with ThreadPoolExecutor(max_workers=_ORDER_CONCURRENCY) as executor:
        outcomes = list(executor.map(
            lambda order_item: _process_one_order(
                order_item, company, src_company,
                ship_to_by_code, ship_to_by_lookup_code, ref_map, location_code,
                branch_overrides, customer_overrides, inactive_skus, uom_overrides,
                ship_to_by_legacy_code, branch_code_by_id, ship_to_by_customer,
                notify, run_id, record_history,
                ai_lookup_name_map, ai_lookup_branch_map, customer_ref_map,
            ),
            all_orders,
        ))
    for outcome in outcomes:
        if outcome["kind"] == "success":
            successes.append(outcome["result"])
        else:
            errors.append(outcome["error_entry"])

    # ── Send one consolidated email, plus a separate flag for unmatched items ──
    _send_batch_notification(
        successes, errors, company, src_company, label=label, notify=notify,
        bq_fetch_start=bq_fetch_start, mssql_handoff_end=mssql_handoff_end,
    )
    _send_unmatched_items_notification(successes, company, src_company, label=label, notify=notify)
    # Teams/it-bot stays silent for an automated (method="triggered") run — the email
    # above is still sent either way. Every other caller of _run_batch is inherently
    # human-initiated and defaults method="manual", so it always notifies.
    if method != "triggered":
        bot_notify.notify_po_batch(successes, errors, company, src_company, label=label)
        bot_notify.notify_po_unmatched(successes, company, src_company, label=label)
    summary = {
        "orders_created": len(successes),
        "orders_failed": len(errors),
        "lines_created": sum(r["lines_created"] for r in successes),
        "lines_skipped": sum(r["lines_skipped"] for r in successes),
        "unmatched_items": sum(len(r.get("unmatched_items") or []) for r in successes),
    }
    return True, summary


def _run_retrigger_file(
    file_name: str | None, po_ref_numbers: list[str] | None, run_id: str | None = None,
) -> tuple[bool, dict]:
    """Handle a poul-so-retrigger-file message: cleanup-staging + re-insert every PO
    under one BigQuery file_name (or an explicit po_ref_numbers list) into
    CustomerPOULBQ/CustomerPOULDetailBQ, retrying the AFTER INSERT trigger's promotion
    for each — same per-PO logic as sbic-manual-trigger-page's own
    _cleanup_and_reinsert_po/retrigger-mssql-batch route, moved here specifically so a
    slow, many-PO BigQuery lookup never has to race an HTTP request deadline again
    (confirmed live, 2026-10-29, that a 100+-PO file can take several minutes).

    Always returns (True, summary) — one PO's failure never fails the whole run, AND a
    failure in the initial BigQuery lookups below (file-to-po_refs resolution, or the
    header/detail fetch) is also reported and acked here rather than left to crash and
    nack. Confirmed live 2026-11-06: a BigQuery read that can't finish inside Cloud
    Run's own request timeout (independent of how slow the underlying dbt view is —
    see bigquery_bridge.py's __get_bigquery_data docstring) fails the SAME way on every
    redelivery, so letting it nack previously caused an infinite Pub/Sub redelivery
    loop (15+ attempts over 33 minutes, one run) hammering that already-overloaded view
    until the subscription's dead-letter policy finally discarded it five attempts in.
    Acking with a clear error instead means a human has to re-run it manually, but
    nothing else in this repo generates an automatic, unattended retry loop against a
    read that's known not to be transient.
    """
    if po_ref_numbers:
        po_refs = sorted(set(po_ref_numbers))
    else:
        try:
            po_refs = retrigger_client.resolve_po_refs_by_file(file_name or "")
        except Exception as exc:
            logger.error(f"POUL SO retrigger-file: resolve_po_refs_by_file failed for file_name={file_name!r}: {exc}")
            notify_error(module="poul_so_import",
                title=f"POUL SO Retrigger File — BigQuery lookup failed (run {run_id or 'unknown'})",
                detail=f"Could not resolve PO refs for file_name={file_name!r}: {exc}\n\nAcknowledged (not retried) "
                       f"to avoid an infinite Pub/Sub redelivery loop against a read that will fail the same way "
                       f"every time — re-run this retrigger manually once rgmc-gcp-api/BigQuery recovers.",
                context=f"file_name={file_name!r} run_id={run_id!r}",
            )
            return True, {"total": 0, "ok_count": 0, "error_count": 1, "results": [
                {"po_ref": None, "status": "error", "trigger_status": None,
                 "detail": f"Could not resolve PO refs for this file: {exc}"},
            ]}
    if not po_refs:
        return True, {"total": 0, "ok_count": 0, "error_count": 0, "results": []}

    try:
        headers, details = retrigger_client.fetch_headers_and_details(po_refs)
    except Exception as exc:
        logger.error(f"POUL SO retrigger-file: fetch_headers_and_details failed for {len(po_refs)} po_ref(s): {exc}")
        notify_error(module="poul_so_import",
            title=f"POUL SO Retrigger File — BigQuery lookup failed (run {run_id or 'unknown'}, {len(po_refs)} PO ref(s))",
            detail=f"{exc}\n\nAcknowledged (not retried) to avoid an infinite Pub/Sub redelivery loop against a "
                   f"read that will fail the same way every time — re-run this retrigger manually once "
                   f"rgmc-gcp-api/BigQuery recovers.",
            context=f"file_name={file_name!r} po_ref_numbers={po_ref_numbers or 'n/a'} run_id={run_id!r}",
        )
        return True, {
            "total": len(po_refs), "ok_count": 0, "error_count": len(po_refs),
            "results": [
                {"po_ref": r, "status": "error", "trigger_status": None,
                 "detail": f"BigQuery lookup for this batch failed: {exc}"}
                for r in po_refs
            ],
        }
    headers_by_ref = retrigger_client.merge_duplicate_headers(headers, details)

    results: list[dict] = []
    successful_refs_by_company: dict[str, list[str]] = {}
    for po_ref in po_refs:
        header = headers_by_ref.get(po_ref)
        if not header:
            results.append({
                "po_ref": po_ref, "status": "error", "trigger_status": None,
                "detail": "No current BigQuery int_document_ai row found for this PO ref.",
            })
            continue
        po_details = [d for d in details if d.get("po_ref_number") == po_ref]
        this_file_name = header.get("file_name") or file_name

        # tr_CustomerPOBQ (the AFTER INSERT trigger that promotes CustomerPOULBQ rows
        # into CustomerPOUL) scans every poStatus='NEW' row across the whole table, not
        # just this insert's own row — so a genuinely unrelated, concurrently-inserted
        # row (the automated bridge isn't locked against a manual retrigger for the same
        # po_ref — see bridge_run_lock.py's own docstring: "A manual trigger always
        # bypasses this; only the automated path is gated") hitting the trigger's final
        # INSERT at the same moment can abort the whole transaction and take a
        # perfectly valid PO down with it (confirmed live 2026-11-11: PO407026110401891
        # came back "not_promoted" with a clean re-insert, MSSQL state showed zero rows
        # in both staging and promoted afterward). A short bounded retry turns that
        # transient contention into a self-healing no-op instead of a result a human has
        # to notice and manually re-run.
        retry_delays_s = (5, 15)
        cleanup_or_insert_error = None
        mssql_status = error_detail = trigger_status = None
        for attempt, delay in enumerate((0,) + retry_delays_s):
            if delay:
                time.sleep(delay)
            try:
                retrigger_client.cleanup_staging(po_ref)
            except Exception as exc:
                cleanup_or_insert_error = f"Cleanup failed: {exc}"
                break

            try:
                status_code, body = retrigger_client.insert_from_bigquery(header, po_details, po_ref)
            except Exception as exc:
                cleanup_or_insert_error = f"Insert failed: {exc}"
                break

            mssql_status = "inserted" if status_code == 200 and body.get("status") == "success" else "error"
            error_detail = None if mssql_status == "inserted" else (body.get("message") or f"HTTP {status_code}")
            trigger_status = retrigger_client.check_promoted(po_ref) if mssql_status == "inserted" else "unknown"
            if trigger_status != "not_promoted" or attempt == len(retry_delays_s):
                break
            logger.warning(f"POUL SO retrigger-file: po_ref={po_ref!r} not_promoted on attempt {attempt + 1}, retrying")

        if cleanup_or_insert_error:
            results.append({"po_ref": po_ref, "status": "error", "trigger_status": None, "detail": cleanup_or_insert_error})
            continue

        record_single_handoff(
            po_ref_number=po_ref, file_name=this_file_name, group_code="customerpoul",
            method="worker-retrigger-file", mssql_status=mssql_status,
            trigger_status=trigger_status, error=error_detail,
        )

        if mssql_status != "inserted":
            po_status = "error"
        elif trigger_status == "not_promoted":
            po_status = "not_promoted"
        else:
            po_status = "success"
        results.append({
            "po_ref": po_ref, "status": po_status, "trigger_status": trigger_status,
            "detail": error_detail or (
                "Inserted and promoted." if trigger_status == "promoted" else
                "Inserted — trigger promotion status unknown." if trigger_status == "unknown" else
                "Re-inserted successfully."
            ),
        })
        if po_status == "success":
            company = _resolve_bc_company(header.get("company_name"))
            if company:
                successful_refs_by_company.setdefault(company, []).append(po_ref)

    summary = {
        "total": len(results),
        "ok_count": sum(1 for r in results if r["status"] == "success"),
        "error_count": sum(1 for r in results if r["status"] in ("error", "not_promoted")),
        "results": results,
    }

    # Automatic follow-up: now that these refs are correctly in MSSQL, make sure BC
    # reflects them too, instead of leaving that to a separate human-triggered Cloud SQL
    # Sync/Backfill click. Reuses the existing, already-correct logic as-is: sync first
    # (backfills missing lines onto any order that already exists), then backfill
    # (creates a fresh order for any ref that still has none) — both scoped to exactly
    # the refs this run just promoted, via po_ref_numbers, never the company's full
    # create_by='trigger' backlog.
    for company, refs in successful_refs_by_company.items():
        try:
            _run_sync_from_cloudsql([company], create_by="trigger", po_ref_numbers=refs)
        except Exception as exc:
            logger.error(
                f"POUL SO retrigger-file: follow-up sync-from-cloudsql failed "
                f"(company={company!r}, refs={refs}): {exc}"
            )
        try:
            _run_backfill_from_cloudsql([company], create_by="trigger", po_ref_numbers=refs)
        except Exception as exc:
            logger.error(
                f"POUL SO retrigger-file: follow-up backfill-from-cloudsql failed "
                f"(company={company!r}, refs={refs}): {exc}"
            )

    return True, summary


_DAILY_CHECK_BC_FILTER_CHUNK = 50  # OData $filter OR-chain batch size — see _run_daily_upload_check


def _run_daily_upload_check() -> dict:
    """int_document_ai rows extracted since yesterday 00:00 (Asia/Manila) through now,
    cross-checked against BC (externalDocumentNo) and, for anything missing there, the
    so_buffer Firestore collection. Same three-bucket shape (in BC / buffered / not yet
    processed at all) sbic-manual-trigger-page's own BigQuery Lookup tab computes via
    _enrich_document_ai_status/_enrich_buffer_status — this just runs it on a schedule
    instead of on demand, so a stuck PO is caught the next morning instead of only when
    someone happens to search for it.

    shortcut: created_at is compared as a naive '%Y-%m-%d %H:%M:%S' string, same as
    every other int_document_ai read in bigquery_bridge.py — if that column is ever
    confirmed to be UTC rather than already Manila-local, shift window_start/now by
    Manila's UTC+8 offset. Not correcting for this now: the window already overlaps
    the prior run by a full day, so a PO near the midnight boundary is still caught by
    the next day's run even if missed by this one.
    """
    manila_tz = ZoneInfo("Asia/Manila")
    now = datetime.now(manila_tz)
    window_start = (now - timedelta(days=1)).replace(hour=0, minute=0, second=0, microsecond=0)

    query = (
        "SELECT po_ref_number, company_name, customer_name, created_at "
        f"FROM `{config.BIGQUERY_DATASET_ID}.int_document_ai` "
        f"WHERE created_at >= '{window_start.strftime('%Y-%m-%d %H:%M:%S')}'"
    )
    df = read_gbq_with_timeout(query, project_id=config.BIGQUERY_PROJECT_ID, dialect="standard", timeout=300)
    rows = df.to_dict("records")

    by_company: dict[str, list[dict]] = {}
    for r in rows:
        by_company.setdefault(r.get("company_name") or "(blank)", []).append(r)

    company_results = []
    for company_name, company_rows in by_company.items():
        po_refs = sorted({r["po_ref_number"] for r in company_rows if r.get("po_ref_number")})
        customer_by_ref = {r["po_ref_number"]: r.get("customer_name", "") for r in company_rows}

        if not is_bc_valid_company(company_name):
            # No BC company configured for this source company (e.g. MTC) — every ref
            # is permanently stuck at bc_status "pending" by design, not a failure.
            company_results.append({
                "company_name": company_name, "bc_company": None, "total": len(po_refs),
                "in_bc": 0, "buffered": 0, "not_yet_processed": len(po_refs),
                "buffered_pos": [], "not_yet_processed_pos": [],
            })
            continue

        bc_company = _resolve_bc_company(company_name)

        in_bc_refs: set[str] = set()
        for i in range(0, len(po_refs), _DAILY_CHECK_BC_FILTER_CHUNK):
            chunk = po_refs[i:i + _DAILY_CHECK_BC_FILTER_CHUNK]
            safe_refs = [r.replace("'", "''") for r in chunk]
            odata_filter = " or ".join(f"externalDocumentNo eq '{r}'" for r in safe_refs)
            try:
                records = bc_client.v2_list_records_by_filter("salesOrders", odata_filter, bc_company)
                in_bc_refs.update(rec.get("externalDocumentNo") for rec in records if rec.get("externalDocumentNo"))
            except Exception as exc:
                logger.warning(f"daily upload check: BC existence check failed for {company_name!r} chunk: {exc}")

        buffer_by_ref = {
            (data.get("header") or {}).get("poRefNumber"): data
            for _, data in so_buffer.get_buffered_orders(bc_company)
        }

        in_bc_pos = []
        buffered_pos = []
        not_yet_processed_pos = []
        for ref in po_refs:
            if ref in in_bc_refs:
                in_bc_pos.append({"po_ref": ref, "customer_name": customer_by_ref.get(ref, "")})
                continue
            doc = buffer_by_ref.get(ref)
            if doc:
                buffered_pos.append({
                    "po_ref": ref,
                    "customer_name": customer_by_ref.get(ref, ""),
                    "last_error": doc.get("last_error") or "(no error recorded)",
                })
            else:
                not_yet_processed_pos.append(ref)

        company_results.append({
            "company_name": company_name, "bc_company": bc_company, "total": len(po_refs),
            "in_bc": len(po_refs) - len(buffered_pos) - len(not_yet_processed_pos),
            "buffered": len(buffered_pos), "not_yet_processed": len(not_yet_processed_pos),
            "in_bc_pos": in_bc_pos, "buffered_pos": buffered_pos, "not_yet_processed_pos": not_yet_processed_pos,
        })

    return {
        "date_from": window_start.isoformat(), "date_to": now.isoformat(),
        "companies": company_results,
    }


def _send_daily_upload_check_notification(report: dict) -> None:
    """Email (send_mail) + Teams card (bot_notify) for one _run_daily_upload_check
    result. Uses send_mail's '-----\\nTITLE\\n-----' section convention (_render_detail)
    so BUFFERED/NOT YET PROCESSED per company render as their own bordered blocks
    instead of one giant <pre> blob."""
    companies = report["companies"]
    bc_companies = [c for c in companies if c["bc_company"]]
    needs_attention = any(c["buffered"] or c["not_yet_processed"] for c in bc_companies)

    summary_lines = [f"Window: {report['date_from']} to {report['date_to']}", ""]
    for c in companies:
        if c["bc_company"] is None:
            summary_lines.append(
                f"{c['company_name']}: {c['total']} PO(s) — no BC company configured, permanently pending by design."
            )
        else:
            summary_lines.append(
                f"{c['company_name']} ({c['bc_company']}): {c['total']} total — "
                f"{c['in_bc']} in BC, {c['buffered']} buffered, {c['not_yet_processed']} not yet processed."
            )

    detail_parts = ["\n".join(summary_lines)]
    for c in bc_companies:
        if c["in_bc_pos"]:
            body = "\n".join(f"{p['po_ref']} ({p['customer_name']})" for p in c["in_bc_pos"])
            detail_parts.append(f"-----\nIN BC — {c['company_name']}\n-----\n{body}")
        if c["buffered_pos"]:
            body = "\n".join(f"{p['po_ref']} ({p['customer_name']}): {p['last_error']}" for p in c["buffered_pos"])
            detail_parts.append(f"-----\nBUFFERED — {c['company_name']}\n-----\n{body}")
        if c["not_yet_processed_pos"]:
            body = "\n".join(c["not_yet_processed_pos"])
            detail_parts.append(f"-----\nNOT YET PROCESSED — {c['company_name']}\n-----\n{body}")

    detail = "\n\n".join(detail_parts)
    title = f"POUL SO Daily Upload Check — {report['date_to'][:10]}"
    if needs_attention:
        notify_warning(module="poul_so_import", title=title, detail=detail)
    else:
        notify_success(module="poul_so_import", title=title, detail=detail)
    bot_notify.notify_uploads_today(report)


def _process(message: pubsub_v1.subscriber.message.Message) -> None:
    # ── Parse ─────────────────────────────────────────────────────────────────
    try:
        data = json.loads(message.data.decode("utf-8"))
    except Exception as e:
        logger.error(f"POUL SO message decode failed: {e} — dropping poison pill")
        message.ack()
        return

    msg_type = data.get("type", "")

    if msg_type == "poul-so-reprocess-buffer":
        # Manual trigger (published by gcp-api) — buffer-only retry pass, no fresh orders.
        # "notify" (optional) is the employee who triggered this from the reconcile page —
        # {"name", "company", "department", "email"} — CC'd on the result emails below.
        # "run_id" (optional) is what the /reconcile page polls (via rgmc-bc-api reading
        # Firestore reprocess_runs_{env}) to show ongoing/done/error instead of only
        # inferring progress from watching the buffered-order count.
        companies: list[str] = data.get("companies") or _ALL_BC_COMPANIES
        notify: dict | None = data.get("notify") or None
        run_id: str | None = data.get("run_id") or None
        logger.info(
            f"POUL SO: reprocess-buffer triggered for companies={companies} "
            f"notify={notify} run_id={run_id!r}"
        )
        reprocess_status.start_run(run_id, companies=companies, notify=notify)

        all_ok = True
        run_summary = dict(_EMPTY_SUMMARY)
        try:
            for company in companies:
                ok, summary = _run_batch(
                    company,
                    src_company=f"manual-reprocess:{company}",
                    fresh_orders=[],
                    label="POUL SO Reprocess-Buffer",
                    notify=notify,
                    record_history=True,
                    run_id=run_id,
                )
                if not ok:
                    all_ok = False
                else:
                    for k in run_summary:
                        run_summary[k] += summary.get(k, 0)
        except Exception as exc:
            logger.error(f"POUL SO: reprocess-buffer run {run_id!r} crashed: {exc}")
            reprocess_status.finish_run(run_id, status="error", summary=run_summary, error=str(exc))
            notify_error(module="poul_so_import",
                title=f"POUL SO Reprocess-Buffer — hard error (run {run_id or 'unknown'})",
                detail=str(exc),
                context=f"companies={companies} notify={notify}",
            )
            message.nack()
            return

        if all_ok:
            reprocess_status.finish_run(run_id, status="done", summary=run_summary)
            message.ack()
        else:
            # Transient pre-fetch failure — Pub/Sub will redeliver this same run_id, so
            # leave the Firestore doc at "processing" rather than finalizing it here.
            message.nack()
        return

    if msg_type == "poul-so-sync-from-cloudsql":
        # Manual trigger (published by gcp-api) — backfills lines onto BC orders whose
        # Firestore buffer doc is already gone, using Cloud SQL as the source of truth.
        companies = data.get("companies") or _ALL_BC_COMPANIES
        create_by = data.get("create_by") or "trigger"
        po_ref_numbers = data.get("po_ref_numbers") or None
        notify = data.get("notify") or None
        run_id = data.get("run_id") or None
        logger.info(
            f"POUL SO: Cloud SQL sync triggered for companies={companies} "
            f"create_by={create_by!r} po_ref_numbers={po_ref_numbers or 'all'} notify={notify} run_id={run_id!r}"
        )
        reprocess_status.start_run(run_id, companies=companies, notify=notify)
        try:
            ok, summary = _run_sync_from_cloudsql(companies, create_by, notify=notify, po_ref_numbers=po_ref_numbers)
        except Exception as exc:
            logger.error(f"POUL SO: Cloud SQL sync run {run_id!r} crashed: {exc}")
            reprocess_status.finish_run(run_id, status="error", summary={}, error=str(exc))
            notify_error(module="poul_so_import",
                title=f"POUL SO Cloud SQL Sync — hard error (run {run_id or 'unknown'})",
                detail=str(exc),
                context=f"companies={companies} create_by={create_by!r} notify={notify}",
            )
            message.nack()
            return
        if ok:
            reprocess_status.finish_run(run_id, status="done", summary=summary)
            if create_by == "trigger-bc-only":
                bot_notify.notify_bc_retrigger(companies, po_ref_numbers, summary, notify, label="Retrigger BC only")
            message.ack()
        else:
            message.nack()
        return

    if msg_type == "poul-so-backfill-from-cloudsql":
        # Manual trigger (published by gcp-api) — creates fresh BC orders for
        # CustomerPOUL rows never inserted into BC at all, optionally date-ranged.
        companies = data.get("companies") or _ALL_BC_COMPANIES
        create_by = data.get("create_by") or "trigger"
        date_from = data.get("date_from") or None
        date_to = data.get("date_to") or None
        po_ref_numbers = data.get("po_ref_numbers") or None
        notify = data.get("notify") or None
        run_id = data.get("run_id") or None
        logger.info(
            f"POUL SO: Cloud SQL backfill triggered for companies={companies} "
            f"create_by={create_by!r} date_from={date_from!r} date_to={date_to!r} "
            f"po_ref_numbers={po_ref_numbers or 'all'} notify={notify} run_id={run_id!r}"
        )
        reprocess_status.start_run(run_id, companies=companies, notify=notify)
        try:
            ok, summary = _run_backfill_from_cloudsql(
                companies, create_by, date_from, date_to, notify=notify, po_ref_numbers=po_ref_numbers,
            )
        except Exception as exc:
            logger.error(f"POUL SO: Cloud SQL backfill run {run_id!r} crashed: {exc}")
            reprocess_status.finish_run(run_id, status="error", summary={}, error=str(exc))
            notify_error(module="poul_so_import",
                title=f"POUL SO Cloud SQL Backfill — hard error (run {run_id or 'unknown'})",
                detail=str(exc),
                context=f"companies={companies} create_by={create_by!r} date_from={date_from!r} date_to={date_to!r} po_ref_numbers={po_ref_numbers or 'all'} notify={notify}",
            )
            message.nack()
            return
        if ok:
            reprocess_status.finish_run(run_id, status="done", summary=summary)
            if create_by == "trigger-bc-only":
                bot_notify.notify_bc_retrigger(companies, po_ref_numbers, summary, notify, label="Retrigger BC only")
            message.ack()
        else:
            message.nack()
        return

    if msg_type == "poul-so-retrigger-file":
        # Manual trigger (published by gcp-api) — the Upload Dashboard's "Retrigger
        # Handoff (cleanup & re-insert all)" / "Retrigger whole file" buttons, moved
        # here off gcp-api's own request path (confirmed live, 2026-10-29, that this
        # can take several minutes for a large file).
        file_name = data.get("file_name") or None
        po_ref_numbers = data.get("po_ref_numbers") or None
        notify = data.get("notify") or None
        run_id = data.get("run_id") or None
        logger.info(
            f"POUL SO: retrigger-file triggered for file_name={file_name!r} "
            f"po_ref_numbers={po_ref_numbers or 'n/a'} notify={notify} run_id={run_id!r}"
        )
        reprocess_status.start_run(run_id, companies=[], notify=notify)
        try:
            ok, summary = _run_retrigger_file(file_name, po_ref_numbers, run_id=run_id)
        except Exception as exc:
            logger.error(f"POUL SO: retrigger-file run {run_id!r} crashed: {exc}")
            reprocess_status.finish_run(run_id, status="error", summary={}, error=str(exc))
            notify_error(module="poul_so_import",
                title=f"POUL SO Retrigger File — hard error (run {run_id or 'unknown'})",
                detail=str(exc),
                context=f"file_name={file_name!r} po_ref_numbers={po_ref_numbers or 'n/a'} notify={notify}",
            )
            message.nack()
            return
        if ok:
            reprocess_status.finish_run(run_id, status="done", summary=summary)
            message.ack()
        else:
            message.nack()
        return

    if msg_type == "poul-so-shipto-patch-batch":
        # Manual trigger (published by gcp-api) — applies every pending Ship-to Code fix
        # queued from the /reconcile page's Missing Ship-To tab.
        companies = data.get("companies") or None  # None = every company's pending fixes
        notify = data.get("notify") or None
        run_id = data.get("run_id") or None
        logger.info(
            f"POUL SO: ship-to fixes batch triggered for companies={companies or 'all'} "
            f"notify={notify} run_id={run_id!r}"
        )
        reprocess_status.start_run(run_id, companies=companies or ["all"], notify=notify)
        try:
            ok, summary = _run_shipto_fixes_batch(companies, notify=notify, run_id=run_id)
        except Exception as exc:
            logger.error(f"POUL SO: ship-to fixes batch run {run_id!r} crashed: {exc}")
            reprocess_status.finish_run(run_id, status="error", summary={}, error=str(exc))
            notify_error(module="poul_so_import",
                title=f"POUL SO Ship-To Fixes Batch — hard error (run {run_id or 'unknown'})",
                detail=str(exc),
                context=f"companies={companies or 'all'} notify={notify}",
            )
            message.nack()
            return
        if ok:
            reprocess_status.finish_run(run_id, status="done", summary=summary)
            message.ack()
        else:
            message.nack()
        return

    if msg_type == "poul-so-uploads-today":
        # Read-only daily audit (Cloud Scheduler, 6am Asia/Manila) — never nacks for
        # redelivery on a per-company check failure, only on a hard crash before any
        # report could be sent at all, same as every other handler's crash path.
        logger.info("POUL SO: daily upload check triggered")
        try:
            report = _run_daily_upload_check()
            _send_daily_upload_check_notification(report)
        except Exception as exc:
            logger.error(f"POUL SO: daily upload check crashed: {exc}")
            notify_error(module="poul_so_import", title="POUL SO Daily Upload Check — hard error", detail=str(exc))
            message.nack()
            return
        message.ack()
        return

    if msg_type == "poul-so-import-batch":
        orders: list[dict] = data.get("orders", [])
        method: str = data.get("method", "manual")
        bq_fetch_start = data.get("bq_fetch_start")
        mssql_handoff_end = data.get("mssql_handoff_end")
    elif msg_type == "poul-so-import" and "header" in data:
        # Legacy single-order format — wrap for uniform handling
        orders = [{"header": data["header"], "lines": data.get("lines", [])}]
        method = "manual"
        bq_fetch_start = mssql_handoff_end = None
    else:
        logger.warning(f"POUL SO worker: unexpected message type {msg_type!r} — dropping")
        message.ack()
        return

    if not orders:
        logger.warning("POUL SO worker: empty orders list — dropping")
        message.ack()
        return

    # ── Resolve BC company from first order ───────────────────────────────────
    first_header: dict = orders[0].get("header", {})
    src_company: str = first_header.get("companyName", "")
    company: str = _resolve_bc_company(src_company)

    try:
        ok, _ = _run_batch(
            company, src_company, orders, method=method,
            bq_fetch_start=bq_fetch_start, mssql_handoff_end=mssql_handoff_end,
        )
    except Exception as exc:
        # _run_batch only guards its own BC pre-fetch and each per-PO create
        # individually — anything else (e.g. sbic_db's direct-MSSQL resolution, map
        # building, override fetches) previously propagated out of this function
        # entirely uncaught: no ack/nack, no alert, the message just vanished from
        # view. Catch it here so a hard error always reaches someone and the
        # message gets redelivered instead of silently disappearing.
        logger.error(f"POUL SO: batch for company={company!r} crashed: {exc}")
        notify_error(module="poul_so_import",
            title=f"POUL SO Import — hard error ({company})",
            detail=str(exc),
            context=f"company={company} src_company={src_company!r} orders={len(orders)}",
        )
        message.nack()
        return

    if ok:
        message.ack()
    else:
        message.nack()


def start() -> pubsub_v1.subscriber.futures.StreamingPullFuture:
    """Start the POUL SO import Pub/Sub subscriber and return the future."""
    subscriber = pubsub_v1.SubscriberClient()
    subscription_path = subscriber.subscription_path(
        config.GCP_PROJECT_ID,
        config.PUBSUB_POUL_SO_SUBSCRIPTION,
    )
    # max_messages=1: each message is now a full batch; no need for concurrency here
    flow_control = pubsub_v1.types.FlowControl(max_messages=1)
    future = subscriber.subscribe(
        subscription_path,
        callback=_process,
        flow_control=flow_control,
    )
    logger.info(f"POUL SO import worker subscribed to {subscription_path}")
    return future
