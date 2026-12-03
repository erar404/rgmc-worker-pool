"""BigQuery to MSSQL Bridge — ported from rgmc-gcp-api's src/routers/bigquery_bridge.py
for src/workers/bigquery_bridge_worker.py.

This used to run inline inside rgmc-gcp-api's own HTTP routes (/handoff/runbridge/,
/customerpoul/runbridge/[/onlinesalespo/], /customerra/runbridge/), tying up a Cloud
Run request/instance for however long the BigQuery read + MSSQL write + SO-import
publish took. Those routes now just publish a {"group_code", "method"} message (see
rgmc-gcp-api's src/services/bridge_trigger.py) and this worker does the real work,
pulled one at a time (flow_control=FlowControl(max_messages=1) in
bigquery_bridge_worker.py) instead of racing on MSSQL under concurrent HTTP requests.

Kept logic-identical to the source other than:
  - config.* names uppercased to match this repo's convention (BIGQUERY_PROJECT_ID etc).
  - send_mail.send_mail(..., category=) calls replaced with this repo's own
    notify_error/notify_success (src/services/send_mail.py) — same two outcomes
    (error vs. everything-else), different email-sending API.
  - DbConn() takes no db_name — this worker only ever touches MSSQL_DATABASE
    (sbic_prod), unlike rgmc-gcp-api's DbConn, which serves several internal databases.
  - insert_selected_records (the BigQuery Lookup tab's manual, caller-scoped insert)
    is NOT ported — that one stays inline in rgmc-gcp-api, since it's a small,
    explicitly-picked set of rows, not the heavy "everything new since the last run"
    pull this module exists to get off that service's request path.

If rgmc-gcp-api's own copy of this file changes (new column, new group_code, a bug
fix), mirror the change here too — these are two independent copies, not a shared
package, same as other business logic already duplicated across these repos (e.g.
the SUNCOAST/SBIC company-keyword map in CustomerPOUL.py and so_import_worker.py).
"""
import json
import math
import re
import time
from datetime import timedelta, datetime

import pandas
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

import src.mappings_bridge as mappings
from src import config
from src.db.dbconn import DbConn
from src.services.bc_direct_handoff import run_direct_bc_handoff, is_bc_valid_company
from src.services.bq_read import read_gbq_with_timeout
from src.services.send_mail import notify_error, notify_success, notify_warning
from src.services.bridge_handoff_history import record_handoff


class BigqueryBridge(object):
    def __init__(self, logger, method="manual", group_code='customerpoul'):
        self.__dbconn = DbConn(logger)
        self.__mssql_engine = self.__dbconn.main()
        self.__logger = logger
        self.__last_run_timestamp = None
        self.__last_run_timestamp_detail = None
        self.__table_version = config.BQ_TABLE_VERSION
        self.__method = method
        self.__log_body = "BigQuery Bridge Execution Log ({} Run): {}".format(self.__method, datetime.now().isoformat())
        self.__bq_fetch_start: datetime | None = None
        self.__group_code = group_code
        self.__dup_header_keys: list[str] = []
        self.__dup_detail_keys: list[str] = []
        self.__dataset_id = "{}.{}".format(config.BIGQUERY_PROJECT_ID,
            mappings.bigquery_dataset_mappings[self.__table_version].get(group_code, 'sbic_int'))

    def __log(self, message, level="info"):
        if level == "info":
            self.__logger.info(message)
        elif level == "error":
            self.__logger.error(message)
        elif level == "warning":
            self.__logger.warning(message)
        self.__log_body += "\n{}: {}".format(level.upper(), message)

    def __log_section(self, content: str) -> None:
        """Append a pre-formatted block verbatim to both Cloud Run logs and the email body."""
        self.__logger.info(content)
        self.__log_body += f"\n{content}"

    def __notify(self, category: str) -> None:
        title = f"BigQuery Bridge {'Error' if category == 'ERROR' else 'Complete'} — {self.__group_code}"
        context = f"method={self.__method}"
        elapsed_seconds = (
            (datetime.now() - self.__bq_fetch_start).total_seconds() if self.__bq_fetch_start else None
        )
        if category == "ERROR":
            notify_error(
                module="bigquery_bridge", title=title, detail=self.__log_body, context=context,
                elapsed_seconds=elapsed_seconds,
            )
        else:
            notify_success(
                module="bigquery_bridge", title=title, detail=self.__log_body, context=context,
                elapsed_seconds=elapsed_seconds,
            )

    def __get_last_run_timestamp(self):
        """Get the last run timestamp from MSSQL table."""
        max_retries = 3
        retry_delay = 5

        for attempt in range(max_retries):
            try:
                with self.__mssql_engine.connect() as connection:
                    if self.__group_code == 'customerpoul':
                        result = connection.execute(
                            text("SELECT MAX(createdAt) FROM CustomerPOULBQ")
                        )
                        self.__last_run_timestamp = result.scalar()
                        if self.__last_run_timestamp:
                            self.__last_run_timestamp = self.__last_run_timestamp + timedelta(seconds=1)  # Add 1 second to avoid fetching the last record again
                        self.__log(f"Last run timestamp (in UTC): {self.__last_run_timestamp}", level="info")

                        result = connection.execute(
                            text("SELECT MAX(createdAt) FROM CustomerPOULDetailBQ")
                        )
                        self.__last_run_timestamp_detail = result.scalar()
                        if self.__last_run_timestamp_detail:
                            self.__last_run_timestamp_detail = self.__last_run_timestamp_detail + timedelta(seconds=1)
                        elif self.__last_run_timestamp:
                            # CustomerPOULDetailBQ has no rows right now (e.g. after a
                            # cleanup-staging run leaves it empty) — MAX(createdAt) comes
                            # back NULL, which __get_bigquery_data reads as "no watermark,
                            # don't filter at all": an unbounded SELECT * over
                            # int_document_ai_detail's entire history. Confirmed live
                            # (2026-10-29) that this unbounded fetch is what times out at
                            # the 60s BigQuery read cap. Falling back to the header
                            # table's own watermark keeps the detail fetch bounded to
                            # "new since the last run" instead of "everything ever".
                            self.__last_run_timestamp_detail = self.__last_run_timestamp
                    elif self.__group_code == 'customerra':
                        result = connection.execute(
                            text("SELECT MAX(createdAt) FROM CustomerRABQ")
                        )
                        self.__last_run_timestamp = result.scalar()

                        if self.__last_run_timestamp:
                            self.__last_run_timestamp = self.__last_run_timestamp + timedelta(seconds=1)
                        self.__log(f"Last run timestamp for CustomerRA (in UTC): {self.__last_run_timestamp}", level="info")

                        result = connection.execute(
                            text("SELECT MAX(createdAt) FROM customerRADetailBQ")
                        )
                        self.__last_run_timestamp_detail = result.scalar()

                        if self.__last_run_timestamp_detail:
                            self.__last_run_timestamp_detail = self.__last_run_timestamp_detail + timedelta(seconds=1)
                        elif self.__last_run_timestamp:
                            # Same fallback as the customerpoul branch above — see its
                            # comment.
                            self.__last_run_timestamp_detail = self.__last_run_timestamp
                return
            except Exception as e:
                if attempt < max_retries - 1:
                    self.__log(f"Connection attempt {attempt + 1} failed: {e}. Retrying in {retry_delay}s...", level="warning")
                    time.sleep(retry_delay)
                    self.__mssql_engine = self.__dbconn.get_mssql_engine()
                else:
                    self.__log(f"Error fetching last run timestamp: {e}", level="error")
                    self.__notify("ERROR")
                    return {"status": "error", "message": str(e)}

    def __get_bigquery_data(self, table_name):
        """Get data from BigQuery based on the last run timestamp.

        timeout=300, not the 60s module default (first raised to 120 earlier today,
        which still wasn't enough — see below). Confirmed live (2026-10-29):
        int_document_ai/int_document_ai_detail are dbt VIEWS, not materialized
        tables, and int_document_ai_detail's definition applies FIRST_VALUE() OVER
        (... ROWS BETWEEN UNBOUNDED PRECEDING AND UNBOUNDED FOLLOWING) window
        functions plus a QUALIFY ROW_NUMBER() dedup — BigQuery cannot push our
        `WHERE created_at > X` filter into a view like that, so EVERY read here
        re-executes the full transformation over ALL historical staging data before
        filtering, regardless of how little is actually new. This cost only grows as
        more documents accumulate, and no timeout value fixes it durably — this is a
        stopgap to buy time, not a real fix. The real fix is materializing these
        views as (ideally incremental) dbt tables, which is outside this repo and
        rgmc-gcp-api entirely — it lives in the separate dbt project built by the
        dbt-github CI service account. Flag to whoever owns that project.
        """
        try:
            if table_name == 'DocumentAIBQ':
                query = "SELECT * FROM `{}.int_document_ai`".format(config.BIGQUERY_DATASET_ID)

                if self.__last_run_timestamp:
                    query += f" WHERE created_at  > '{self.__last_run_timestamp}'"

                df = read_gbq_with_timeout(
                    query,
                    project_id=config.BIGQUERY_PROJECT_ID,
                    dialect='standard',
                    timeout=300,
                )
                self.__log(f"Fetched {len(df)} records from BigQuery.", level="info")
                return df
            elif table_name == 'DocumentAIDetailBQ':
                query = "SELECT * FROM `{}.int_document_ai_detail`".format(config.BIGQUERY_DATASET_ID)

                if self.__last_run_timestamp_detail:
                    query += f" WHERE created_at  > '{self.__last_run_timestamp_detail}'"

                df = read_gbq_with_timeout(
                    query,
                    project_id=config.BIGQUERY_PROJECT_ID,
                    dialect='standard',
                    timeout=300,
                )
                self.__log(f"Fetched {len(df)} records from BigQuery.", level="info")
                return df

            elif table_name == 'document_ai_ra':
                query = "SELECT * FROM `{}.marts_document_ai_ra`".format(self.__dataset_id)

                if self.__last_run_timestamp:
                    query += f" WHERE created_at  > '{self.__last_run_timestamp}'"

                df = read_gbq_with_timeout(
                    query,
                    project_id=config.BIGQUERY_PROJECT_ID,
                    dialect='standard',
                    timeout=300,
                )
                self.__log(f"Fetched {len(df)} records from BigQuery.", level="info")
                return df
            elif table_name == 'document_ai_ra_detail':
                query = "SELECT * FROM `{}.marts_document_ai_ra_detail`".format(self.__dataset_id)

                if self.__last_run_timestamp_detail:
                    query += f" WHERE created_at  > '{self.__last_run_timestamp_detail}'"

                df = read_gbq_with_timeout(
                    query,
                    project_id=config.BIGQUERY_PROJECT_ID,
                    dialect='standard',
                    timeout=300,
                )
                self.__log(f"Fetched {len(df)} records from BigQuery.", level="info")
                return df
            elif table_name == 'int_online_sales_data':
                query = "SELECT * FROM `{}.int_online_sales_data`".format(self.__dataset_id)

                if self.__last_run_timestamp:
                    query += f" WHERE createdAt  > '{self.__last_run_timestamp}'"

                df = read_gbq_with_timeout(
                    query,
                    project_id=config.BIGQUERY_PROJECT_ID,
                    dialect='standard',
                    timeout=300,
                )
                self.__log(f"Fetched {len(df)} records from BigQuery.", level="info")
                return df
        except Exception as e:
            self.__log(f"Error fetching data from BigQuery: {e}", level="error")
            self.__notify("ERROR")
            return {"status": "error", "message": str(e)}

    def __rename_columns(self, table_name, df):
        """Rename columns based on the mapping."""
        table_name = table_name.lower()
        column_mapping = mappings.table_mappings[self.__table_version].get(table_name, {})
        ignore_cols = mappings.ignore_columns.get(self.__table_version, {}).get(table_name, [])
        column_defaults = mappings.column_defaults.get(self.__table_version, {}).get(table_name, {})
        requirements_cols = mappings.required_columns.get(self.__table_version, {}).get(table_name, [])
        date_cols = mappings.date_columns.get(self.__table_version, {}).get(table_name, [])
        money_cols = mappings.money_columns.get(self.__table_version, {}).get(table_name, [])

        if not column_mapping:
            self.__log(f"No column mapping found for table: {table_name}", level="warning")
            return df

        if ignore_cols:
            df.drop(columns=ignore_cols, inplace=True)
            self.__log(f"Removed Columns for {table_name}", level="info")

        if requirements_cols:
            len_before = len(df)
            self.__log('Removing Duplicates for table: {}'.format(table_name), level="info")
            df.drop_duplicates(requirements_cols, keep='first', inplace=True)
            self.__log('Removed {} duplicate rows for table: {}'.format(len_before - len(df), table_name), level="info")

        for key, val in column_defaults.items():
            df[key] = df[key].mask(df[key].isnull(), val)

        df['customer_name'] = df['customer_name'].astype(str).str.encode('utf-8')

        for money_col in money_cols:
            if money_col in df.columns:
                df[money_col] = pandas.to_numeric(df[money_col], errors='coerce').fillna(0)

        for date_col in date_cols:
            if date_col in df.columns:
                df[date_col] = pandas.to_datetime(df[date_col],
                                                  errors="coerce",
                                                  format='mixed',
                                                  yearfirst=True,
                                                  dayfirst=True,
                                                  utc=True)
                df[date_col] = df[date_col].dt.strftime("%Y-%m-%d")

        return df.rename(columns=column_mapping)

    def __trigger_so_import(
        self, header_table: pandas.DataFrame, detail_table: pandas.DataFrame,
        mssql_status_by_ref: dict | None = None,
        bq_fetch_start: datetime | None = None, mssql_handoff_end: datetime | None = None,
    ):
        """Publish one Pub/Sub message per POUL order whose companyName contains SUNCOAST or
        SBIC — the only companies this pipeline is allowed to insert into Business Central.
        Any other company (e.g. Manila Taste Curators / MTC, which has no BC company code
        configured) is deliberately excluded here, not just left unmapped downstream.

        Also holds back (does not publish) any SUNCOAST/SBIC order whose poRefNumber has
        zero matching rows in this run's detail_table — see rgmc-gcp-api's handoff.md for
        the "Held back (0 line items extracted yet)" incident this guards against,
        including the automated retry (customerpoul-backfill-held-back Cloud Scheduler
        job) that now picks these up once their lines actually land in BigQuery.

        Caller contract: header_table/detail_table must be the FULL set BigQuery handed
        back this run (see __insert_dataframes's full_header_table/full_detail_table),
        not whatever remains after duplicate-key rows were pruned for the MSSQL insert —
        a po_ref whose detail rows already exist in MSSQL (re-served by BigQuery past its
        own watermark, a known upstream issue) still has its lines here, so it's correctly
        NOT held back just because nothing new needed inserting for it this run. The
        genuine "header landed, detail hasn't arrived yet" race is unaffected by this —
        that po_ref still legitimately has zero rows in ANY run's fetch and is still held
        back exactly as before.

        mssql_status_by_ref (optional): {poRefNumber: bool} — whether this run actually
        has the PO sitting in MSSQL (CustomerPOUL), from __insert_dataframes's own
        __verify_trigger_promotion result plus its already-existing (duplicate-skip) key
        list. Carried onto each published order as "mssql_inserted" so the downstream
        Teams/it-bot notification can report IMS (MSSQL) status separately from the BC
        outcome instead of only ever showing whether BC accepted the order.
        """
        sep = "-" * 55

        try:
            from google.cloud import pubsub_v1
        except ImportError:
            self.__log_section(
                f"\n{sep}\nSO IMPORT TRIGGER\n{sep}\n"
                f"  Status : SKIPPED — google-cloud-pubsub not installed\n{sep}"
            )
            return

        topic = config.PUBSUB_POUL_SO_TOPIC
        if not topic:
            self.__log_section(
                f"\n{sep}\nSO IMPORT TRIGGER\n{sep}\n"
                f"  Status : SKIPPED — PUBSUB_POUL_SO_TOPIC not configured\n{sep}"
            )
            return

        company_upper = header_table['companyName'].astype(str).str.upper()
        mask = company_upper.str.contains('SUNCOAST|SBIC', na=False)
        filtered = header_table[mask]
        excluded = header_table[~mask]

        if filtered.empty:
            excluded_summary = (
                ", ".join(sorted(excluded['companyName'].astype(str).unique()))
                if not excluded.empty else "(none)"
            )
            self.__log_section(
                f"\n{sep}\nSO IMPORT TRIGGER\n{sep}\n"
                f"  Status   : SKIPPED — no SUNCOAST / SBIC orders in batch\n"
                f"  Excluded : {len(excluded)} order(s) from non-SBIC compan(ies): {excluded_summary}\n{sep}"
            )
            return

        def _serializable(val):
            if isinstance(val, bytes):
                return val.decode('utf-8', errors='replace')
            if isinstance(val, float) and math.isnan(val):
                return None
            if hasattr(val, 'isoformat'):
                return val.isoformat()
            return val

        publisher = pubsub_v1.PublisherClient()
        topic_path = publisher.topic_path(config.BIGQUERY_PROJECT_ID, topic)

        orders = []
        published_refs: list[tuple[str, str]] = []
        held_back_refs: list[tuple[str, str]] = []
        for _, hrow in filtered.iterrows():
            header_dict = {k: _serializable(v) for k, v in hrow.to_dict().items()}
            po_ref = str(hrow.get('poRefNumber', '(unknown)'))
            company_name = str(hrow.get('companyName', ''))

            detail_mask = detail_table['poRefNumber'] == hrow.get('poRefNumber', '')

            lines = [
                {k: _serializable(v) for k, v in row.items()}
                for row in detail_table[detail_mask].to_dict(orient='records')
            ]

            if not lines:
                held_back_refs.append((po_ref, company_name))
                continue

            orders.append({
                "header": header_dict, "lines": lines,
                "mssql_inserted": (mssql_status_by_ref or {}).get(po_ref),
            })
            published_refs.append((po_ref, company_name))

        trigger_lines = [f"\n{sep}", "SO IMPORT TRIGGER", sep]

        if not excluded.empty:
            excluded_summary = ", ".join(sorted(excluded['companyName'].astype(str).unique()))
            trigger_lines.append(f"  Excluded (non-SBIC/Suncoast) : {len(excluded)} order(s) — {excluded_summary}")

        if held_back_refs:
            trigger_lines.append(
                f"  Held back (0 line items extracted yet) : {len(held_back_refs)} order(s) — "
                f"NOT inserted into BC; re-run once CustomerPOULDetail has lines for these refs"
            )
            for po_ref, co in held_back_refs:
                trigger_lines.append(f"    - {po_ref}  [{co}]")
            # Dedicated alert, separate from the run's own success/error email — a
            # genuine "header landed, detail hasn't arrived yet" hold-back should
            # self-heal on the next customerpoul-backfill-held-back Cloud Scheduler
            # pass (every 2h, business hours, Mon-Fri), but that's still up to ~2
            # hours (or until Monday, overnight/weekend) of a real PO sitting
            # unactioned with nothing surfacing it outside this run's own log —
            # see the 2026-10-22 incident where this went unnoticed for a new
            # Waltermart upload. Fires every time, not just once, so held-back POs
            # stay visible until they clear — cheap and harmless if the same refs
            # repeat across runs.
            notify_warning(
                module="bigquery_bridge",
                title=f"BigQuery Bridge — {len(held_back_refs)} order(s) held back (0 lines yet)",
                detail=(
                    f"group_code={self.__group_code} method={self.__method}\n\n"
                    + "\n".join(f"  - {po_ref}  [{co}]" for po_ref, co in held_back_refs)
                    + "\n\nThese will auto-retry via the customerpoul-backfill-held-back "
                    "Cloud Scheduler job (every 2h, Mon-Fri 7am-7pm PHT) once "
                    "CustomerPOULDetail has lines for them — or trigger "
                    "POST /customerpoul/backfill-from-cloudsql?companies=SBIC manually "
                    "to retry immediately."
                ),
                context=f"group_code={self.__group_code} method={self.__method}",
            )

        if not orders:
            trigger_lines.append(f"  Status : SKIPPED — every SBIC/Suncoast order in this batch was held back")
            trigger_lines.append(sep)
            self.__log_section("\n".join(trigger_lines))
            return

        # Publish ONE batch message containing all orders. method ("manual"/"triggered")
        # lets so_import_worker.py's _run_batch suppress the Teams/it-bot notification for
        # an automated run (method="triggered") while still sending it for a human-
        # initiated one — email alerts are unaffected either way.
        # bq_fetch_start/mssql_handoff_end let so_import_worker.py report the full
        # BigQuery-fetch -> MSSQL-handoff -> BC-handoff elapsed-time rundown once BC
        # creation finishes (this process never sees that — it only publishes and
        # moves on) — see so_import_worker.py's _send_batch_notification.
        payload = {
            "type": "poul-so-import-batch", "orders": orders, "method": self.__method,
            "bq_fetch_start": bq_fetch_start.isoformat() if bq_fetch_start else None,
            "mssql_handoff_end": mssql_handoff_end.isoformat() if mssql_handoff_end else None,
        }
        publisher.publish(topic_path, json.dumps(payload).encode('utf-8'))

        # IT-bot (Teams) notification for this automated run specifically -- the POs
        # it just handed off and how long the whole BigQuery-fetch -> this publish
        # pass took. Scoped to method="triggered" only: a manual "Run Bridge Now" is
        # already visible to whoever clicked it in the manual-trigger page, so this
        # fills the gap that's otherwise visible only in this app's own logs.
        if self.__method == 'triggered' and bq_fetch_start:
            from src.services import bot_notify
            bot_notify.notify_bridge_run(
                self.__group_code,
                [po_ref for po_ref, _ in published_refs],
                (datetime.now() - bq_fetch_start).total_seconds(),
                held_back_count=len(held_back_refs),
                excluded_count=len(excluded),
            )

        trigger_lines += [
            f"  Status : TRIGGERED",
            f"  Topic  : {topic}",
            f"  Sent   : 1 batch message ({len(published_refs)} order(s))",
        ]
        for po_ref, co in published_refs:
            trigger_lines.append(f"    - {po_ref}  [{co}]")
        trigger_lines.append(sep)
        self.__log_section("\n".join(trigger_lines))

    def __extract_duplicate_key(self, error_message: str):
        """
        Extracts the duplicate key value from a SQL IntegrityError message.

        Returns:
            tuple: (key1, key2, ...) if found
            None: if no duplicate key found
        """
        pattern = r"The duplicate key value is \((.*?)\)"
        match = re.search(pattern, error_message)

        if not match:
            return None

        values = [v.strip() for v in match.group(1).split(",")]

        return values

    def __build_summary(
        self,
        header_table: pandas.DataFrame,
        detail_table: pandas.DataFrame,
        main_key: str,
        header_tbl_name: str,
        detail_tbl_name: str,
    ) -> str:
        sep = "-" * 55
        lines = [f"\n{sep}", "INSERT SUMMARY", sep]

        h_keys = (
            header_table[main_key].astype(str).tolist()
            if main_key in header_table.columns else []
        )
        lines.append(f"  Inserted  {header_tbl_name:<30}: {len(h_keys)}")
        for k in h_keys:
            lines.append(f"            - {k}")

        d_unique = (
            detail_table[main_key].astype(str).unique().tolist()
            if main_key in detail_table.columns else []
        )
        lines.append(f"  Inserted  {detail_tbl_name:<30}: {len(detail_table)}  ({len(d_unique)} unique PO refs)")

        lines += [f"\n{sep}", "DUPLICATES SKIPPED", sep]
        lines.append(f"  {header_tbl_name:<40}: {len(self.__dup_header_keys)}")
        for k in self.__dup_header_keys:
            lines.append(f"    - {k}")
        lines.append(f"  {detail_tbl_name:<40}: {len(self.__dup_detail_keys)}")
        for k in self.__dup_detail_keys:
            lines.append(f"    - {k}")

        lines.append(sep)
        return "\n".join(lines)

    def __build_direct_handoff_summary(self, result: dict) -> str:
        """Same dash-bracketed section format __build_summary's INSERT SUMMARY/
        DUPLICATES SKIPPED use, for run_direct_bc_handoff's own result -- separates
        "landed in CustomerPOUL (MSSQL)" from "actually reached Business Central"
        instead of dumping the raw {"status", "message", "inserted", "sweep_summary"}
        dict as one unreadable line (send_mail.py's own section renderer then turns
        this into a labeled card, same as every other section here).

        sweep_summary (not a per-ref list -- see run_direct_bc_handoff's own
        docstring) covers both this run's own new rows AND any straggler from a
        recent prior run that still had no BC order, since the function now always
        re-sweeps recent create_by=bc_direct_handoff history instead of only ever
        attempting this run's own batch."""
        sep = "-" * 55
        inserted = result.get("inserted", [])
        sweep = result.get("sweep_summary") or {}
        lines = [f"\n{sep}", "DIRECT BC HANDOFF", sep]
        lines.append(f"  Inserted into CustomerPOUL (MSSQL) : {len(inserted)}")
        for ref in inserted:
            lines.append(f"    - {ref}")
        lines.append(
            f"  BC sweep (this run + recent stragglers) : "
            f"created={sweep.get('orders_created', 0)} "
            f"already_in_bc={sweep.get('orders_skipped_existing', 0)} "
            f"failed={sweep.get('orders_failed', 0)}"
        )
        lines.append(sep)
        return "\n".join(lines)

    def __format_onlinesalespo_data(self, df):
        """Format Online Sales PO data to match MSSQL schema."""
        detail_dict = df.to_dict(orient='records')
        porefnumber_list = []
        header_list = []
        detail_list = []
        lineindex = 0

        for record in detail_dict:
            porefnumber = record.get('poRefNumber')
            if porefnumber and porefnumber not in porefnumber_list:
                temp_header_dict = {
                    'po_ref_number': record.get('poRefNumber'),
                    'customer_name': record.get('customerName'),
                    'customer_branch_name': record.get('customerBranchName', ''),
                    'company_name': record.get('companyName', ''),
                    'created_at': record.get('createdAt', '{}'.format(datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])),
                    'po_date': record.get('poDate', '1900-01-01'),
                    'delivery_date': record.get('deliveryDate', '1900-01-01'),
                    'cancellation_date': record.get('cancellationDate', '1900-01-01'),
                    'total_gross_amount': record.get('totalGrossAmount', 0),
                    'total_discount': record.get('totalDiscount', 0),
                    'total_discount_percent': record.get('totalDiscountPercent', 0),
                    'file_name': record.get('fileName', ''),
                    'total_net_amount': record.get('totalNetAmount', 0),
                    'total_quantity': record.get('totalQuantity', 0),
                    'remark': record.get('remark'),
                    'poStatus': record.get('poStatus', 'NEW'),
                    'poRefNumberPrimary': record.get('poRefNumberPrimary', ''),
                    'poRefNumberCount': record.get('poRefNumberCount', ''),
                    'customerSKUCode': '',
                    'customerSKUDesc': '',
                    'poQty': record.get('poQty', 0),
                    'poQtyPcs': record.get('poQtyPcs', 0),
                    'unitPrice': record.get('unitPrice', 0),
                    'unitPricePcs': record.get('unitPricePcs', 0),
                    'netPrice': record.get('netPrice', 0),
                }
                porefnumber_list.append(porefnumber)
                header_list.append(temp_header_dict)
                lineindex = 0

            temp_detail_dict = {
                'po_ref_number': record.get('poRefNumber'),
                'customer_name': record.get('customerName'),
                'customer_branch_name': record.get('customerBranchName', ''),
                'customer_sku_code': record.get('customerSKUCode'),
                'customer_sku_desc': record.get('customerSKUDesc'),
                'created_at': record.get('createdAt', '{}'.format(datetime.now().strftime("%Y-%m-%d %H:%M:%S.%f")[:-3])),
                'po_date': record.get('poDate', '1900-01-01'),
                'delivery_date': record.get('deliveryDate', '1900-01-01'),
                'po_qty': record.get('poQty', 0),
                'unit_price': record.get('unitPrice', 0),
                'unit_amount': record.get('unitAmount', 0),
                'net_price': record.get('netPrice', 0),
                'line_index': lineindex,
                'unit_price_pcs': record.get('unitPricePcs', 0),
                'net_price_pcs': record.get('netPricePcs', 0),
                'po_qty_pcs': record.get('poQtyPcs', 0),
                'unit_of_measurement': record.get('unitOfMeasurement', ''),
                'discount_percent': record.get('discountPercent', 0),
                'file_name': record.get('fileName', ''),
                'page_index': record.get('pageIndex', 0),
                'netAmount': record.get('netAmount', 0),
            }
            detail_list.append(temp_detail_dict)
            lineindex += 1

        header_df = pandas.DataFrame(header_list)
        detail_df = pandas.DataFrame(detail_list)

        return header_df, detail_df

    def __merge_duplicate_po_refs(
        self, header_table: pandas.DataFrame, detail_table: pandas.DataFrame,
    ) -> pandas.DataFrame:
        """Collapses multiple header_table rows sharing the same poRefNumber down to one
        each, so neither the MSSQL insert nor __trigger_so_import ever acts on more than
        one header per PO ref in a single run.

        Confirmed live 2026-11-05/06: the same PO can land in int_document_ai more than
        once under a different companyName (a "SUNCOAST BRANDS" ghost-tag row with zero
        matching detail lines, alongside the real "MANILA TASTE CURATORS VENTURES" row
        with real lines) — harmless that time only because the ghost had no items to
        trigger on. so_import_worker.py's own retrigger-file handler was found to have
        the same unmerged-duplicate exposure, but worse: its po_ref-keyed dict silently
        keeps whichever duplicate happens to sort last, which is the OLDEST one given
        that endpoint's `created_at DESC` ordering — the wrong row, not the best one.

        Tie-break, most-preferred first: companyName resolves to a BC-postable company
        (contains SUNCOAST/SBIC — same keyword check __trigger_so_import's own mask
        uses), has >=1 matching row in detail_table, has a non-blank companyName at
        all (even if not BC-routable — keeps this tier instead of dropping it when
        BC-routability was added), latest createdAt.

        BC-routability deliberately outranks "has items": confirmed live 2026-11-06
        that a po_ref's duplicate rows can split exactly this way — a BC-routable
        "SUNCOAST BRANDS" header with zero of its own matching detail rows, alongside a
        "MANILA TASTE CURATORS VENTURES" header (MTC has no BC company configured, so
        it can never reach BC at all) that DOES have the real detail rows. Picking the
        BC-routable header here is safe even though it looks item-less: detail_table is
        matched by poRefNumber independently of which header wins (see
        __trigger_so_import's own detail_mask), so the real lines still attach
        regardless of which duplicate header is kept — this only decides which
        companyName/company attribution the resulting order gets.
        """
        if header_table.empty or 'poRefNumber' not in header_table.columns:
            return header_table
        if not header_table['poRefNumber'].duplicated().any():
            return header_table

        detail_refs = (
            set(detail_table['poRefNumber'])
            if not detail_table.empty and 'poRefNumber' in detail_table.columns
            else set()
        )

        def _score(row):
            company_upper = str(row.get('companyName') or '').upper()
            is_bc_routable = ('SUNCOAST' in company_upper) or ('SBIC' in company_upper)
            has_items = row['poRefNumber'] in detail_refs
            has_company = bool(company_upper.strip())
            return (is_bc_routable, has_items, has_company, row.get('createdAt'))

        keep_indices = []
        for ref, group in header_table.groupby('poRefNumber', sort=False):
            if len(group) == 1:
                keep_indices.append(group.index[0])
                continue
            best_idx = sorted(group.index, key=lambda i: _score(group.loc[i]))[-1]
            self.__log(
                f"Merged {len(group)} duplicate header row(s) for poRefNumber={ref!r} "
                f"(companyName values seen: {sorted(set(group['companyName'].astype(str)))}) "
                f"-> kept the best match, dropped {len(group) - 1}.",
                level="warning",
            )
            keep_indices.append(best_idx)

        return header_table.loc[sorted(keep_indices)].reset_index(drop=True)

    def main(self):
        """Bigquery Bridge Main Function."""
        self.__log("BigQuery to MSSQL Bridge initialized.", level="info")
        self.__get_last_run_timestamp()
        self.__log(f"Last run timestamp obtained: {self.__last_run_timestamp}", level="info")

        self.__log("Fetching data from BigQuery...", level="info")
        self.__bq_fetch_start = bq_fetch_start = datetime.now()
        variable_mapping = mappings.variable_mappings[self.__table_version].get(self.__group_code, {})
        bq_header_table_name = variable_mapping.get('bq_header_name', 'DocumentAIBQ')
        bq_detail_table_name = variable_mapping.get('bq_detail_name', 'DocumentAIDetailBQ')

        mssql_header_table_name = variable_mapping.get('mssql_header_name', 'CustomerPOULBQ')
        mssql_detail_table_name = variable_mapping.get('mssql_detail_name', 'CustomerPOULDetailBQ')
        main_key = variable_mapping.get('main_key', 'poRefNumber')

        if self.__group_code in ('customerpoul', 'customerra'):
            header_table = self.__get_bigquery_data(bq_header_table_name)
            detail_table = self.__get_bigquery_data(bq_detail_table_name)

        elif self.__group_code == 'onlinesalespo':
            self.__log("Processing data from online sales bigquery table...", level="info")
            bq_table = self.__get_bigquery_data('int_online_sales_data')
            header_table, detail_table = self.__format_onlinesalespo_data(bq_table)

        # __get_bigquery_data returns {"status": "error", ...} (having already called
        # __notify("ERROR") itself) instead of raising on a BigQuery fetch failure --
        # if only ONE of header/detail fails, the other is still a real, non-empty
        # DataFrame, so the old "both empty" early-return below never triggered and
        # this sailed into __rename_columns with a dict, crashing on
        # df.drop(...)/df.drop_duplicates(...) with an opaque "'dict' object has no
        # attribute 'drop'" -- a second, more confusing alert for a fetch failure
        # already reported once. Confirmed live 2026-10-28 (group_code=customerpoul,
        # method=triggered). Bail out immediately instead, with the fetch's own error.
        for table in (header_table, detail_table):
            if not isinstance(table, pandas.DataFrame):
                return table if isinstance(table, dict) else {"status": "error", "message": "BigQuery fetch failed"}

        header_empty = header_table.empty
        detail_empty = detail_table.empty
        if header_empty and detail_empty:
            self.__log("No data fetched from BigQuery. Exiting process.", level="info")
            return {"status": "success", "message": "No new data to process."}

        self.__log("Renaming columns to match MSSQL schema...", level="info")
        header_table = self.__rename_columns(mssql_header_table_name.lower(), header_table)
        detail_table = self.__rename_columns(mssql_detail_table_name.lower(), detail_table)

        header_table = self.__merge_duplicate_po_refs(header_table, detail_table)

        # Direct BigQuery -> CustomerPOUL/BC handoff, independent of CustomerPOULBQ and
        # its tr_CustomerPOBQ trigger -- see bc_direct_handoff.py's own module docstring
        # for why this exists. Runs on the SAME fetched-and-cleaned header_table/
        # detail_table, on the SAME connection as the CustomerPOULBQ insert below, right
        # before that insert (so a PO can reach BC even if the trigger-based path that
        # follows rolls back or stalls on an unrelated row). customerpoul only -- the
        # other group_codes (customerra, onlinesalespo) don't have a BC-postable
        # equivalent of this path. Caught here, not left to propagate: a failure in this
        # still-new path must never block __insert_dataframes's own, separately-working
        # CustomerPOULBQ path from running.
        if self.__group_code == 'customerpoul':
            try:
                direct_handoff_result = run_direct_bc_handoff(self.__mssql_engine, header_table, detail_table)
                self.__log_section(self.__build_direct_handoff_summary(direct_handoff_result))
            except Exception as e:
                self.__log(f"Direct BC handoff failed (non-fatal — CustomerPOULBQ insert still proceeds): {e}", level="error")
                self.__notify("ERROR")

            # Exclude every BC-valid company (config.BC_HANDOFF_COMPANY_MAP's
            # bc_valid=True entries, e.g. SUNCOAST/SBIC) from the CustomerPOULBQ/
            # tr_CustomerPOBQ path below entirely -- run_direct_bc_handoff above
            # already fully owns these rows (promote + send to BC), regardless of
            # whether that run just succeeded or failed. The old, trigger-dependent
            # path is left to handle only the companies that still rely on it (e.g.
            # MTC), shrinking tr_CustomerPOBQ's own table-wide rescan blast radius and
            # stopping it from ever touching rows the direct path already owns.
            bc_valid_mask = header_table['companyName'].astype(str).apply(is_bc_valid_company)
            if bc_valid_mask.any():
                excluded_keys = set(zip(
                    header_table.loc[bc_valid_mask, 'poRefNumber'].astype(str),
                    header_table.loc[bc_valid_mask, 'customerName'].astype(str),
                ))
                self.__log(
                    f"Excluding {int(bc_valid_mask.sum())} BC-valid-company header row(s) from the "
                    f"CustomerPOULBQ path (already handled by the direct BC handoff above): "
                    f"{sorted(k[0] for k in excluded_keys)}",
                    level="info",
                )
                header_table = header_table[~bc_valid_mask]
                detail_keys = list(zip(detail_table['poRefNumber'].astype(str), detail_table['customerName'].astype(str)))
                detail_table = detail_table[[key not in excluded_keys for key in detail_keys]]

        return self.__insert_dataframes(
            header_table, detail_table, mssql_header_table_name, mssql_detail_table_name,
            main_key, trigger_so_import=(self.__group_code == 'customerpoul'),
            bq_fetch_start=bq_fetch_start,
        )

    def __header_key_columns(self, mssql_header_table_name: str) -> list[str]:
        """The MSSQL column names (resolved via mappings_bridge, same as
        __drop_already_inserted below — never hardcoded) that identify one row in
        mssql_header_table_name: (poRefNumber, customerName) for customerpoulbq,
        (raRefNumber, customerName) for customerrabq, etc. This is exactly the pair
        tr_CustomerPOBQ's own join uses (Detail.poRefNumber = Header.poRefNumber AND
        Detail.customerName = Header.customerName) — a po_ref alone is NOT unique
        across customers (see merge_duplicate_headers's own "ghost-tag" duplicate-
        header docstring: the same po_ref can legitimately have two unrelated header
        rows under different customerName values), so matching on po_ref alone both
        risks misclassifying a genuine orphan and, worse, risks the cleanup below
        deleting a different customer's still-valid, already-matched detail rows that
        merely share the same po_ref_number.
        """
        key_cols_raw = mappings.required_columns[self.__table_version].get(mssql_header_table_name.lower(), [])
        table_mapping = mappings.table_mappings[self.__table_version].get(mssql_header_table_name.lower(), {})
        return [table_mapping.get(c, c) for c in key_cols_raw]

    def __orphaned_detail_keys(
        self, mssql_detail_table_name: str, mssql_header_table_name: str,
        main_key: str, main_values: list[str], header_key_cols: list[str],
    ) -> list[tuple[str, ...]]:
        """Every (header_key_cols) tuple, among this run's incoming batch, with at
        least one EXISTING row in mssql_detail_table_name but zero rows in
        mssql_header_table_name matching on ALL of header_key_cols — a detail-only
        orphan left behind by some earlier insert whose detail rows landed but whose
        header row never did (the header-conflict branch in __insert_dataframes's
        retry loop re-runs the whole connection block, including detail_table.to_sql,
        without first re-pruning detail_table — a second insert attempt for the same
        po_ref can leave exactly this shape behind). An orphan like this silently
        blocks the po_ref from ever promoting: __drop_already_inserted below would see
        its existing detail rows as "already in MSSQL" and exclude them from every
        future insert, with no header ever landing to let the trigger promote it.

        main_key/main_values only narrow the candidate rows scanned (cheap, bounded to
        this batch, never a full-table scan) — header_key_cols is what actually decides
        a match, so a po_ref shared by two different customers is judged correctly.
        """
        if not main_values or not header_key_cols:
            return []
        params = {f"v{i}": v for i, v in enumerate(main_values)}
        placeholders = ", ".join(f":{k}" for k in params)
        select_cols = ", ".join(f"d.[{c}]" for c in header_key_cols)
        match_cols = " AND ".join(f"h.[{c}] = d.[{c}]" for c in header_key_cols)
        query = text(
            f"SELECT DISTINCT {select_cols} FROM [{mssql_detail_table_name}] d "
            f"WHERE d.[{main_key}] IN ({placeholders}) "
            f"AND NOT EXISTS (SELECT 1 FROM [{mssql_header_table_name}] h WHERE {match_cols})"
        )
        with self.__mssql_engine.connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return sorted({tuple(str(v) for v in row) for row in rows if all(v is not None for v in row)})

    def __cleanup_orphaned_detail_rows(
        self, detail_table: pandas.DataFrame, mssql_detail_table_name: str,
        mssql_header_table_name: str, main_key: str,
    ) -> None:
        """Deletes mssql_detail_table_name rows for any (poRefNumber, customerName,
        ...) key in this run's incoming batch that's a detail-only orphan (see
        __orphaned_detail_keys) — clearing them before __drop_already_inserted's own
        existing-key check runs lets this run's genuinely-new insert for that po_ref go
        through normally instead of being silently excluded as "already in MSSQL"
        forever. The DELETE below matches on the exact same header_key_cols tuple the
        orphan was found by (never po_ref_number alone), so a different customer's
        detail rows sharing the same po_ref are never touched. Logged so a human can
        see exactly which PO refs needed this.
        """
        if detail_table.empty or main_key not in detail_table.columns:
            return
        full_header_key_cols = self.__header_key_columns(mssql_header_table_name)
        header_key_cols = [c for c in full_header_key_cols if c in detail_table.columns]
        # Bail out rather than silently degrade to a po_ref-only match (unsafe — see
        # __header_key_columns) if any expected header key column is missing from this
        # run's own detail_table (should never happen in practice; cheap to guard).
        if main_key not in header_key_cols or len(header_key_cols) != len(full_header_key_cols):
            if len(full_header_key_cols) > 1:
                self.__log(
                    f"__cleanup_orphaned_detail_rows: skipping — expected header key columns "
                    f"{full_header_key_cols} not fully present in detail_table (have {list(detail_table.columns)})",
                    level="warning",
                )
            return
        main_values = sorted(set(detail_table[main_key].astype(str)))
        orphan_keys = self.__orphaned_detail_keys(
            mssql_detail_table_name, mssql_header_table_name, main_key, main_values, header_key_cols,
        )
        if not orphan_keys:
            return
        where_clauses = []
        params = {}
        for i, key_tuple in enumerate(orphan_keys):
            group_params = {f"{col}_{i}": val for col, val in zip(header_key_cols, key_tuple)}
            params.update(group_params)
            where_clauses.append(
                "(" + " AND ".join(f"[{col}] = :{col}_{i}" for col in header_key_cols) + ")"
            )
        with self.__mssql_engine.begin() as connection:
            connection.execute(
                text(f"DELETE FROM [{mssql_detail_table_name}] WHERE {' OR '.join(where_clauses)}"),
                params,
            )
        po_ref_idx = header_key_cols.index(main_key)
        cleaned_po_refs = sorted({key_tuple[po_ref_idx] for key_tuple in orphan_keys})
        sep = "-" * 55
        self.__log_section(
            f"\n{sep}\nORPHANED DETAIL CLEANUP\n{sep}\n"
            f"  Found {len(orphan_keys)} {header_key_cols} combination(s) with existing "
            f"{mssql_detail_table_name} row(s) but no matching {mssql_header_table_name} row — "
            f"cleaned up and reprocessing this run:\n"
            + "\n".join(f"    - {dict(zip(header_key_cols, key_tuple))}" for key_tuple in orphan_keys)
            + f"\n{sep}"
        )
        self.__log(
            f"Cleaned up {len(orphan_keys)} orphaned {mssql_detail_table_name} row(s) with no "
            f"corresponding {mssql_header_table_name} row — reprocessing this run (PO refs: {cleaned_po_refs}): "
            f"{orphan_keys}",
            level="warning",
        )

    def __existing_key_rows(
        self, mssql_table_name: str, key_cols: list[str], main_key: str, main_values: list[str],
    ) -> set[tuple[str, ...]]:
        """One query returning every (key_cols) tuple already in mssql_table_name among
        these main_key values — scoped to this batch, never a full-table scan.
        """
        if not main_values:
            return set()
        cols_sql = ", ".join(f"[{c}]" for c in key_cols)
        params = {f"v{i}": v for i, v in enumerate(main_values)}
        placeholders = ", ".join(f":{k}" for k in params)
        query = text(f"SELECT {cols_sql} FROM [{mssql_table_name}] WHERE [{main_key}] IN ({placeholders})")
        with self.__mssql_engine.connect() as connection:
            rows = connection.execute(query, params).fetchall()
        return {tuple("" if v is None else str(v) for v in row) for row in rows}

    def __drop_already_inserted(
        self, df: pandas.DataFrame, mssql_table_name: str, main_key: str, is_detail: bool,
    ) -> pandas.DataFrame:
        """Filter out rows whose composite key already exists in mssql_table_name —
        one bulk pre-check instead of discovering each one via a separate
        IntegrityError + retry.

        A batch re-served by BigQuery past its own watermark (a known upstream issue)
        can be almost entirely duplicates; retrying the WHOLE remaining table once per
        individual duplicate turned one bridge run into hundreds of serial round trips
        on 2026-10-22, delaying that same batch's genuinely new rows (a PO upload)
        behind a mountain of already-known dupes for so long __trigger_so_import never
        even got reached — the actual new POs sat fully resolved in MSSQL but never
        attempted against BC until a human manually ran the Cloud SQL backfill.

        Uses the real composite unique key (not just main_key) so a PO with some
        genuinely-new sibling lines and some already-inserted ones only drops the
        already-inserted lines, not the whole PO's rows — main_key alone (the old
        per-conflict retry's filter) would have dropped every line for that PO.
        """
        key_cols_raw = mappings.required_columns[self.__table_version].get(mssql_table_name.lower(), [])
        table_mapping = mappings.table_mappings[self.__table_version].get(mssql_table_name.lower(), {})
        key_cols = [table_mapping.get(c, c) for c in key_cols_raw]
        key_cols = [c for c in key_cols if c in df.columns]
        if df.empty or not key_cols or main_key not in df.columns:
            return df

        main_values = sorted(set(df[main_key].astype(str)))
        existing = self.__existing_key_rows(mssql_table_name, key_cols, main_key, main_values)
        if not existing:
            return df

        key_tuples = df[key_cols].astype(str).apply(tuple, axis=1)
        is_dup = key_tuples.isin(existing)
        if not is_dup.any():
            return df

        dup_refs = sorted(set(df.loc[is_dup, main_key].astype(str)))
        (self.__dup_detail_keys if is_detail else self.__dup_header_keys).extend(dup_refs)
        self.__log(
            f"Pre-check: {int(is_dup.sum())} row(s) already exist in {mssql_table_name} "
            f"(by {key_cols}) — excluding from insert ({len(dup_refs)} PO ref(s)).",
            level="warning",
        )
        return df[~is_dup]

    def __group_by_file(
        self, df: pandas.DataFrame, main_key: str, po_to_file: dict[str, str] | None = None,
    ) -> dict[str, list[str]]:
        """Group df's main_key values by source filename, for the handoff-history
        record — df's own 'fileName' column when present (header tables carry it),
        else po_to_file (a po_ref -> fileName lookup built from the header table, for
        a detail table that doesn't carry fileName itself — see ignore_columns in
        mappings_bridge.py). Falls back to one "(unknown file)" bucket when neither
        is available, rather than failing.
        """
        if df.empty or main_key not in df.columns:
            return {}
        grouped: dict[str, list[str]] = {}
        if "fileName" in df.columns:
            file_col = df["fileName"].fillna("(unknown file)").astype(str)
            file_col = file_col.where(file_col.str.strip() != "", "(unknown file)")
            for file_name, refs in df.groupby(file_col)[main_key].unique().items():
                grouped.setdefault(str(file_name), []).extend(sorted(set(str(r) for r in refs)))
            return {k: sorted(set(v)) for k, v in grouped.items()}
        for ref in sorted(set(df[main_key].astype(str))):
            file_name = (po_to_file or {}).get(ref) or "(unknown file)"
            grouped.setdefault(file_name, []).append(ref)
        return grouped

    # Staging table (CustomerPOULBQ/CustomerRABQ) -> the table its own AFTER INSERT
    # trigger promotes matching rows into. A to_sql() insert into the staging table
    # only confirms THAT write succeeded -- the trigger runs server-side with no
    # return value telling this code what it actually did, so a silently-failing or
    # partially-failing trigger would previously still be reported as a clean
    # "inserted" handoff. Keyed on the staging table name (not group_code) since
    # onlinesalespo writes to the same CustomerPOULBQ staging table as customerpoul.
    _PROMOTED_TABLE_BY_STAGING_TABLE = {
        "customerpoulbq": "CustomerPOUL",
        "customerrabq": "CustomerRA",
    }

    def __verify_trigger_promotion(
        self, header_table: pandas.DataFrame, mssql_header_table_name: str, main_key: str,
    ) -> dict[str, bool]:
        """One bulk SELECT confirming which of header_table's just-inserted po_refs the
        staging table's AFTER INSERT trigger actually promoted into the real table BC
        import and everything else reads from — the handoff history's trigger_status.

        Returns {} (meaning "unknown" to every caller) for an unmapped staging table or
        a verification-query failure — a failed check must never be reported as either
        a successful or a failed promotion, since neither is actually known.
        """
        promoted_table = self._PROMOTED_TABLE_BY_STAGING_TABLE.get(mssql_header_table_name.lower())
        if not promoted_table or header_table.empty or main_key not in header_table.columns:
            return {}
        refs = sorted(set(header_table[main_key].astype(str)))
        params = {f"v{i}": v for i, v in enumerate(refs)}
        placeholders = ", ".join(f":{k}" for k in params)
        query = text(f"SELECT DISTINCT [{main_key}] FROM [{promoted_table}] WHERE [{main_key}] IN ({placeholders})")
        try:
            with self.__mssql_engine.connect() as connection:
                rows = connection.execute(query, params).fetchall()
        except Exception as e:
            self.__log(f"Trigger-promotion verification query against {promoted_table} failed: {e}", level="warning")
            return {}
        promoted_refs = {str(row[0]) for row in rows}
        return {ref: (ref in promoted_refs) for ref in refs}

    def __insert_dataframes(self, header_table, detail_table, mssql_header_table_name,
                             mssql_detail_table_name, main_key, trigger_so_import=True,
                             bq_fetch_start=None):
        """Insert header_table/detail_table into their MSSQL staging tables — detail
        FIRST, header SECOND (an AFTER INSERT trigger on the header table promotes
        matching rows into CustomerPOUL/CustomerPOULDetail, so the detail rows it joins
        against must already exist by the time the header insert fires it). Retries
        once per duplicate-key IntegrityError, dropping just the offending row and
        trying again, same as main()'s original inline loop.

        header_table/detail_table get progressively pruned below as the retry loop
        drops whichever po_ref hit a duplicate-key conflict — that pruned, end-state
        table is correct for the MSSQL insert (only genuinely-new rows should be
        written), but it is NOT what __trigger_so_import should see: a po_ref whose
        detail rows turned out to already exist in MSSQL (re-served by a BigQuery
        source whose watermark doesn't exclude already-ingested rows — a known,
        separate upstream issue) would otherwise look identical to a po_ref that
        genuinely has zero lines, and get misreported as "held back" even though it's
        already fully synced to BC. full_header_table/full_detail_table are the
        unpruned snapshot of everything BigQuery actually handed us this run — the
        "accepted" data — so __trigger_so_import's company filter and line-matching
        always run against the same data this run accepted from BigQuery, independent
        of which rows the MSSQL-insert retry below had to skip as duplicates. Safe
        even when a po_ref is re-triggered after already reaching BC: _create_order
        looks up the existing order by externalDocumentNo first and only backfills
        missing lines, never a duplicate header.
        """
        full_header_table = header_table
        full_detail_table = detail_table

        # Clean up any detail-only orphan for a po_ref in this batch BEFORE the
        # existing-key check below — otherwise it would see the orphan's stale detail
        # rows as "already in MSSQL" and exclude this run's genuinely-new ones too,
        # leaving the po_ref stuck with no header forever.
        self.__cleanup_orphaned_detail_rows(detail_table, mssql_detail_table_name, mssql_header_table_name, main_key)

        # Bulk pre-check BEFORE the first insert attempt — detail first, same ordering
        # as the insert itself (see docstring). Replaces discovering duplicates one
        # IntegrityError at a time; the retry loop below still exists as a fallback
        # for anything a race condition slips past this check with (rare), but it is
        # no longer the primary mechanism, which is what made a heavily-duplicated
        # batch so slow before.
        detail_table = self.__drop_already_inserted(detail_table, mssql_detail_table_name, main_key, is_detail=True)
        header_table = self.__drop_already_inserted(header_table, mssql_header_table_name, main_key, is_detail=False)

        continue_execution = True
        while continue_execution:
            try:
                bq_inserted = False
                self.__log("Attempting to insert data into MSSQL. Total Records - {}: {}, {}: {}".format(mssql_header_table_name,
                                                                                                         len(header_table),
                                                                                                         mssql_detail_table_name,
                                                                                                         len(detail_table)),
                                                                                                         level="info")
                with self.__mssql_engine.connect() as connection:
                    uldetail_bq = detail_table.to_sql(
                        name=mssql_detail_table_name,
                        con=connection,
                        if_exists='append',
                        chunksize=50,
                        index=False
                    )
                    bq_inserted = True
                    ul_bq = header_table.to_sql(
                        name=mssql_header_table_name,
                        con=connection,
                        if_exists='append',
                        schema='dbo',
                        index=False,
                        chunksize=50,
                        method='multi'
                    )
                continue_execution = False
                self.__log("Data inserted successfully into MSSQL.", level="info")
                promoted_map = self.__verify_trigger_promotion(header_table, mssql_header_table_name, main_key)
                mssql_handoff_end = datetime.now()
                if trigger_so_import:
                    mssql_status_by_ref = {ref: True for ref in self.__dup_header_keys}
                    mssql_status_by_ref.update(promoted_map)
                    self.__trigger_so_import(
                        full_header_table, full_detail_table, mssql_status_by_ref,
                        bq_fetch_start=bq_fetch_start, mssql_handoff_end=mssql_handoff_end,
                    )
                self.__log("Inserted Records - {}: {}, {}: {}".format(mssql_header_table_name,
                                                                      ul_bq,
                                                                      mssql_detail_table_name,
                                                                      uldetail_bq),
                                                                      level="info")
            except IntegrityError as ie:
                duplicate_keys = self.__extract_duplicate_key(str(ie))
                if duplicate_keys:
                    if not bq_inserted:
                        requirements_cols = mappings.required_columns[self.__table_version].get(mssql_detail_table_name.lower(), [])
                        self.__log(f"Duplicate entries found in {mssql_detail_table_name} ({requirements_cols}): {duplicate_keys}. Skipping insertion for these records.", level="warning")
                        self.__dup_detail_keys.append(str(duplicate_keys[0]))
                        detail_table = detail_table[detail_table[main_key] != duplicate_keys[0]]
                    else:
                        requirements_cols = mappings.required_columns[self.__table_version].get(mssql_header_table_name.lower(), [])
                        self.__log(f"Duplicate entries found in {mssql_header_table_name} ({requirements_cols}): {duplicate_keys}. Skipping insertion for these records.", level="warning")
                        self.__dup_header_keys.append(str(duplicate_keys[0]))
                        header_table = header_table[header_table[main_key] != duplicate_keys[0]]
                else:
                    self.__log(f"IntegrityError encountered: {ie}", level="error")
                    self.__notify("ERROR")
                    record_handoff(
                        self.__group_code, self.__method, "error",
                        self.__group_by_file(header_table, main_key),
                        error=str(ie),
                    )
                    return {"status": "error", "message": str(ie)}
            except Exception as e:
                self.__log(f"Error inserting data into MSSQL: {e}", level="error")
                self.__notify("ERROR")
                record_handoff(
                    self.__group_code, self.__method, "error",
                    self.__group_by_file(header_table, main_key),
                    error=str(e),
                )
                return {"status": "error", "message": str(e)}

        self.__log_section(self.__build_summary(
            header_table, detail_table, main_key,
            mssql_header_table_name, mssql_detail_table_name,
        ))

        record_handoff(
            self.__group_code, self.__method, "inserted",
            self.__group_by_file(header_table, main_key),
            trigger_results=promoted_map,
        )

        total_inserted = len(header_table) + len(detail_table)
        if total_inserted > 0:
            self.__notify("INFO")
        else:
            self.__log("No new entries inserted into target tables. Skipping email notification.", level="info")
        return {
            "status": "success",
            "message": "Data transfer from BigQuery to MSSQL completed successfully.",
            "details": {"header_records": len(header_table),
                        "detail_records": len(detail_table)}}
