# routers/kds_display.py
from collections import defaultdict
from datetime import date, datetime
from typing import Dict, Final, List, Optional, Tuple
from sqlalchemy import delete, select
from master_management.models import TransactionDiscountEntryPOSBilling
from pos_central.models import TransactionHeader, TransactionHeaderPosBilling, TransactionPaymentEntryPosBilling, TransactionSalesEntryPosBilling


from dispatcher.services.mfr import mark_food_ready
from fastapi import APIRouter, BackgroundTasks, Depends, HTTPException, Query, status
import pytz
from sqlalchemy import case, false, func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from config.database import get_app_db
from pos_central.kds_helpers import get_first_active_till_user
from pos_central.models import (
    TransactionHeaderDisplay,
    TransactionSalesDisplay,
    TransactionSalesEntry,
)
from pos_central.payments import auto_cashout, send_order_message
from pos_central.schema import (
    KdsBumpRequest,
    KdsTicket,
    KdsTicketRead,
    KdsTicketWithNote,
    KdsTicketsWithDbTime,
    PaymentRequestSchema,
    TicketStatus,
    TransactionHeaderDisplayRead,
    TransactionSalesDisplayRead,
    TransactionSalesDisplayWithNote,
)
from access_management.local_authentication import check_permissions, get_current_user, get_dispatcher_user_from_token, get_manager_user, get_notes, reset_tills_and_sessions
from pos_central.get_transaction_routers import build_order_summaries
from pos_central.helper import get_billing_date, insert_display_log
from sqlalchemy.exc import SQLAlchemyError
import re
import logging
# from pos_central.template_helpers import get_void_line_blocks

# ← your existing helper


router = APIRouter(prefix="/kds", tags=["KDS"])

DISPATCHER_CHANNELS: Final[set[str]] = {"SWIGGY", "ZOMATO", "MPIN-DEL", "WEB-DELIVERY"}

NON_DISPATCHER_CHANNELS: Final[set[str]] = {"DINE-IN", "TAKEAWAY", "WEB DINE-IN", "WEB-TAKE", "KIOSK-DI", "KIOSK-TA"}

DRIVE_THRU_CHANNELS: Final[set[str]] = {"DRIVE-THRU",}

_SPACE_RE = re.compile(r"\s+")

logger = logging.getLogger(__name__)


def _canon(value: str | None) -> str:
    """
    Normalise a status / channel value so that
    * case          → upper
    * tabs/multiple → single space
    * whitespace    → stripped
    """
    if not value:
        return ""
    return _SPACE_RE.sub(" ", value.strip()).upper()


@router.get(
    "/sales-today",
    response_model=List[KdsTicketWithNote],
    summary="Grouped KDS tickets for today (with notes & header info)",
)
async def get_kds_sales_today(
    db: AsyncSession = Depends(get_app_db),
):
    today = date.today()
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # ── Pull both header + line fields in one query ───────────────
    stmt = (
        select(
            TransactionSalesDisplay,  # 0: line
            TransactionHeaderDisplay.billing_end_date,  # 1
            TransactionHeaderDisplay.billing_end_time,  # 2
            TransactionHeaderDisplay.employee_code,  # 3
            TransactionHeaderDisplay.employee_name,  # 4
        )
        .join(
            TransactionHeaderDisplay,
            TransactionHeaderDisplay.unique_number
            == TransactionSalesDisplay.unique_number,
        )
        .where(
            # TransactionHeaderDisplay.presenter_bump_time.is_(None),
            TransactionHeaderDisplay.status == "PRESENTER",
            TransactionHeaderDisplay.billing_end_date == billing_date,
        )
        .order_by(
            TransactionHeaderDisplay.billing_end_time.desc(),
            TransactionSalesDisplay.line_no,
        )
    )

    result = await db.execute(stmt)

    # ── Group rows by unique_number ───────────────────────────────
    grouped: dict[str, dict] = defaultdict(
        lambda: {
            "employee_code": None,
            "employee_name": None,
            "billing_end_date": None,
            "billing_end_time": None,
            "sales_lines": [],
        }
    )

    for sales, end_date, end_time, emp_code, emp_name in result.all():
        grp = grouped[sales.unique_number]
        grp["billing_end_date"] = end_date
        grp["billing_end_time"] = end_time
        grp["employee_code"] = emp_code
        grp["employee_name"] = emp_name
        grp["sales_lines"].append(sales)

    if not grouped:
        return []

    # ── Attach notes in a single hit ──────────────────────────────
    unique_numbers = list(grouped.keys())
    global_notes, line_notes, _ = await get_notes(unique_numbers, [], db)

    # ── Build response list ───────────────────────────────────────
    tickets: List[KdsTicketWithNote] = []
    for uniq, data in grouped.items():
        lines_with_notes = [
            TransactionSalesDisplayWithNote(
                **line.__dict__,  # ORM fields → Pydantic
                line_note=line_notes.get((line.unique_number, line.line_no)),
            )
            for line in data["sales_lines"]
        ]

        tickets.append(
            KdsTicketWithNote(
                unique_number=uniq,
                employee_code=data["employee_code"],
                employee_name=data["employee_name"],
                billing_end_date=data["billing_end_date"],
                billing_end_time=data["billing_end_time"],
                global_note=global_notes.get(uniq),
                sales_lines=lines_with_notes,
            )
        )

    tickets.sort(key=lambda t: t.billing_end_time)
    return tickets


# @router.get(
#     "/sales-today-updated",
#     response_model=List[KdsTicket],
#     summary="KDS tickets for today (deals, notes, store_code preserved)",
# )
# async def get_kds_sales_today_updated(
#     db: AsyncSession = Depends(get_app_db),
# ):
#     today = date.today()

#     # 1️⃣  headers (filter + meta) -----------------------------------------
#     hdr_stmt = (
#         select(
#             TransactionHeaderDisplay.unique_number,
#             TransactionHeaderDisplay.employee_code,
#             TransactionHeaderDisplay.employee_name,
#             TransactionHeaderDisplay.billing_end_date,
#             TransactionHeaderDisplay.billing_end_time,
#         )
#         .where(
#             # TransactionHeaderDisplay.kds_bump_time.is_(None),
#             TransactionHeaderDisplay.status == "KDS",
#             TransactionHeaderDisplay.billing_end_date == today,
#         )
#         .order_by(TransactionHeaderDisplay.billing_end_time.desc())
#     )
#     hdr_rows = await db.execute(hdr_stmt)
#     headers = hdr_rows.fetchall()


SENTINEL_1900 = datetime(1900, 1, 1)

@router.get(
    "/sales-today-updated",
    response_model=KdsTicketsWithDbTime,
    summary="Tickets for today (deals, notes, store_code preserved) — filter by status and source",
)
async def get_kds_sales_today_updated(
    transaction_no: Optional[str] = Query(
        None,
        alias="transaction_no",
        description="Optional unique_number to fetch a single ticket",
    ),
    source: str = Query(
        default="supply",
        description="Source of tickets: supply, kds_dispatcher, or kds_drive_thru",
    ),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Returns *today’s* tickets in the specified queue.

    * For supply → `kds_bump_time IS NULL or 1900-01-01`
    * For delivery → `kds_dispatcher_bump_time IS NULL or 1900-01-01`
    * For drive-thru → `kds_drive_thru_bump_time IS NULL or 1900-01-01`
    """
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # 1️⃣ headers (filter + meta) ------------------------------------------
    if source == "kds_supply":
        hdr_stmt = (
            select(
                TransactionHeaderDisplay.unique_number,
                TransactionHeaderDisplay.employee_code,
                TransactionHeaderDisplay.channel,
                TransactionHeaderDisplay.bill_no,
                TransactionHeaderDisplay.employee_name,
                TransactionHeaderDisplay.billing_end_date,
                TransactionHeaderDisplay.billing_end_time,
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.kds_dispatcher_bump_time,
                TransactionHeaderDisplay.kds_drive_thru_bump_time,
                TransactionHeaderDisplay.system_date,
                TransactionHeaderDisplay.is_voided,
            )
            .where(
                TransactionHeaderDisplay.billing_end_date == billing_date,
                or_(
                    TransactionHeaderDisplay.kds_bump_time.is_(None),
                    TransactionHeaderDisplay.kds_bump_time == SENTINEL_1900,
                ),
            )
        )
    elif source == "kds_delivery":
        hdr_stmt = (
            select(
                TransactionHeaderDisplay.unique_number,
                TransactionHeaderDisplay.employee_code,
                TransactionHeaderDisplay.channel,
                TransactionHeaderDisplay.bill_no,
                TransactionHeaderDisplay.employee_name,
                TransactionHeaderDisplay.billing_end_date,
                TransactionHeaderDisplay.billing_end_time,
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.kds_dispatcher_bump_time,
                TransactionHeaderDisplay.kds_drive_thru_bump_time,
                TransactionHeaderDisplay.system_date,
                TransactionHeaderDisplay.is_voided,
            )
            .where(
                TransactionHeaderDisplay.billing_end_date == billing_date,
                or_(
                    TransactionHeaderDisplay.kds_dispatcher_bump_time.is_(None),
                    TransactionHeaderDisplay.kds_dispatcher_bump_time == SENTINEL_1900,
                ),
                TransactionHeaderDisplay.channel.in_(DISPATCHER_CHANNELS),
            )
        )
    elif source == "kds_drive_thru":
        hdr_stmt = (
            select(
                TransactionHeaderDisplay.unique_number,
                TransactionHeaderDisplay.employee_code,
                TransactionHeaderDisplay.channel,
                TransactionHeaderDisplay.bill_no,
                TransactionHeaderDisplay.employee_name,
                TransactionHeaderDisplay.billing_end_date,
                TransactionHeaderDisplay.billing_end_time,
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.kds_dispatcher_bump_time,
                TransactionHeaderDisplay.kds_drive_thru_bump_time,
                TransactionHeaderDisplay.system_date,
                TransactionHeaderDisplay.is_voided,
            )
            .where(
                TransactionHeaderDisplay.billing_end_date == billing_date,
                or_(
                    TransactionHeaderDisplay.kds_drive_thru_bump_time.is_(None),
                    TransactionHeaderDisplay.kds_drive_thru_bump_time == SENTINEL_1900,
                ),
                TransactionHeaderDisplay.channel.in_(DRIVE_THRU_CHANNELS),
            )
        )
    else:
        raise HTTPException(
            status_code=400,
            detail=f"Invalid source '{source}', must be one of: kds_supply, kds_delivery, kds_drive_thru",
        )

    # If single ticket requested, override filter
    if transaction_no:
        hdr_stmt = (
            select(
                TransactionHeaderDisplay.unique_number,
                TransactionHeaderDisplay.employee_code,
                TransactionHeaderDisplay.channel,
                TransactionHeaderDisplay.bill_no,
                TransactionHeaderDisplay.employee_name,
                TransactionHeaderDisplay.billing_end_date,
                TransactionHeaderDisplay.billing_end_time,
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.kds_dispatcher_bump_time,
                TransactionHeaderDisplay.kds_drive_thru_bump_time,
                TransactionHeaderDisplay.system_date,
                TransactionHeaderDisplay.is_voided,
            )
            .where(
                TransactionHeaderDisplay.billing_end_date == billing_date,
                TransactionHeaderDisplay.unique_number == transaction_no,
            )
        )

    # Order by newest first
    hdr_stmt = hdr_stmt.order_by(
        TransactionHeaderDisplay.system_date.desc(),
        TransactionHeaderDisplay.billing_end_time.desc(),
    )

    hdr_rows = await db.execute(hdr_stmt)
    headers = hdr_rows.fetchall()

    # DB server current time
    row = await db.execute(text("SELECT SYSDATETIMEOFFSET() AS [db_now]"))
    db_now = row.scalar()

    if not headers:
        return KdsTicketsWithDbTime(db_server_time=db_now, tickets=[])

    uniq_numbers = [h.unique_number for h in headers]

    # 2️⃣ bulk-fetch *sales* rows for all tickets --------------------------
    sales_stmt = (
        select(TransactionSalesDisplay)
        .where(TransactionSalesDisplay.unique_number.in_(uniq_numbers))
        .order_by(
            TransactionSalesDisplay.unique_number,
            TransactionSalesDisplay.line_no,
            TransactionSalesDisplay.billing_time,
        )
    )
    sales_rows = (await db.execute(sales_stmt)).scalars().all()

    # 3️⃣ build order summaries
    summaries = await build_order_summaries(sales_rows, db)

    # 4️⃣ notes
    global_notes, line_notes, _ = await get_notes(uniq_numbers, [], db)

    # 5️⃣ attach notes
    for uniq, objs in summaries.items():
        deal_item_notes: Dict[Tuple[str, int], List[str]] = defaultdict(list)

        for obj in objs:
            ln = obj.get("line_no")
            if ln is None:
                continue

            note = line_notes.get((uniq, ln))
            if not note:
                continue

            if not obj.get("deal_no"):  # loose item / addon
                obj["line_note"] = note
            else:  # part of a deal → stash for later hoisting
                deal_item_notes[(obj["deal_no"], obj.get("deal_line_no"))].append(note)

        # hoist to deal header
        for obj in objs:
            if obj.get("deal_no") and "items" in obj:  # header
                key = (obj["deal_no"], obj.get("deal_line_no"))
                notes = deal_item_notes.get(key)
                if notes:
                    obj["line_note"] = "; ".join(notes)

    # 6️⃣ build tickets
    tickets: List[KdsTicket] = []
    hdr_map = {h.unique_number: h for h in headers}

    for uniq in uniq_numbers:
        hdr = hdr_map[uniq]
        tickets.append(
            KdsTicket(
                unique_number=uniq,
                employee_code=hdr.employee_code,
                employee_name=hdr.employee_name,
                channel=hdr.channel,
                bill_no=hdr.bill_no,
                kds_bump_time=hdr.kds_bump_time,
                billing_end_date=hdr.billing_end_date,
                billing_end_time=hdr.billing_end_time,
                system_date=hdr.system_date,
                is_voided=hdr.is_voided,
                kds_dispatcher_bump_time=hdr.kds_dispatcher_bump_time,
                kds_drive_thru_bump_time=hdr.kds_drive_thru_bump_time,
                global_note=global_notes.get(uniq),
                sales_lines=summaries.get(uniq, []),
            )
        )
    try:
        dispatcher_login = await get_dispatcher_user_from_token(db)
    except HTTPException as exc:
        if exc.status_code == 401:
            dispatcher_login = None
        else:
            raise

    user_id = dispatcher_login[0] if dispatcher_login else None
    user_name = dispatcher_login[1] if dispatcher_login else "Cashier not assigned."

    return KdsTicketsWithDbTime(db_server_time=db_now, user_id = user_id, user_name = user_name, tickets=tickets)


# @router.post(
#     "/bump",
#     status_code=200,
#     summary="Advance a ticket from KDS → PRESENTER → CLOSED",
# )
# async def bump_ticket(
#     payload: KdsBumpRequest,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     * **1st call** → status `KDS` → `PRESENTER`, record *kds_bump_time*.
#     * **2nd call** → status `PRESENTER` → `CLOSED`, record *presenter_bump_time*.
#     * **3rd+**    → status already `CLOSED` → HTTP 400 “Order already closed”.
#     """
#     txn = payload.transaction_no

#     # ① Fetch the header row (FOR UPDATE so no race)
#     stmt = (
#         select(TransactionHeaderDisplay)
#         .where(TransactionHeaderDisplay.unique_number == txn)
#         .with_for_update()
#     )
#     header = (await db.execute(stmt)).scalar_one_or_none()

#     if not header:
#         raise HTTPException(status_code=404, detail="Transaction not found")

#     now_t = datetime.now(pytz.timezone("Asia/Kolkata"))

#     match header.status:
#         case "KDS":
#             if header.channel in DISPATCHER_CHANNELS:
#                 header.status = "DISPATCHER KDS"
#             elif header.channel == "DRIVE-THRU":
#                 header.status = "DRIVE THRU KDS"
#             else:
#                 header.status = "PRESENTER"
#             if header.kds_bump_time is None:  # ← NEW guard
#                 header.kds_bump_time = now_t  #   set only once
#             await db.commit()
#             return {"detail": f"Moved to {header.status}"}
#         case "PRESENTER":
#             header.status = "ORDER READY"
#             if header.presenter_bump_time is None:  # ← NEW guard
#                 header.presenter_bump_time = now_t
#             await db.commit()
#             return {"detail": "Moved to ORDER READY"}
#         case "ORDER READY":
#             header.status = "CLOSED"
#             if header.order_ready_bump_time is None:  # ← NEW guard
#                 header.order_ready_bump_time = now_t
#             await db.commit()
#             return {"detail": "Moved to CLOSED"}
#         case "CLOSED":
#             raise HTTPException(
#                 status_code=status.HTTP_400_BAD_REQUEST,
#                 detail="Order already closed",
#             )
#         case _:
#             raise HTTPException(
#                 status_code=500,
#                 detail=f"Unexpected status value {header.status!r}",
#             )


# @router.post(
#     "/bump",
#     status_code=200,
#     summary="Advance a ticket from KDS → PRESENTER → CLOSED",
# )
# async def bump_ticket(
#     payload: KdsBumpRequest,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     * 1st call → KDS‑family → PRESENTER‑family, record kds_bump_time
#     * 2nd call → PRESENTER‑family → ORDER READY, record presenter_bump_time
#     * 3rd call → ORDER READY → CLOSED, record order_ready_bump_time
#     * 4th+     → CLOSED → 400
#     """
#     txn = payload.transaction_no

#     # ── ① lock the row ────────────────────────────────────────────────
#     stmt = (
#         select(TransactionHeaderDisplay)
#         .where(TransactionHeaderDisplay.unique_number == txn)
#         .with_for_update()
#     )
#     header = (await db.execute(stmt)).scalar_one_or_none()
#     if not header:
#         raise HTTPException(404, detail="Transaction not found")

#     now_t = datetime.now(pytz.timezone("Asia/Kolkata"))
#     status_cur = _canon(header.status)
#     channel_cur = _canon(header.channel)

#     # ── ② decide the next state & timestamp field ─────────────────────
#     try:
#         if status_cur == "KDS":
#             # dispatch / drive‑thru get their own “KDS” flavours
#             if channel_cur in DISPATCHER_CHANNELS:
#                 header.status = "DISPATCHER KDS"
#             elif channel_cur == "DRIVE-THRU":
#                 header.status = "DRIVE THRU KDS"
#             else:
#                 header.status = "PRESENTER"
#             if header.kds_bump_time is None:
#                 header.kds_bump_time = now_t

#         # group every “between KDS and ORDER READY” value together
#         elif status_cur in {"DISPATCHER KDS", "DRIVE THRU KDS", "PRESENTER"}:
#             header.status = "ORDER READY"
#             if header.presenter_bump_time is None:
#                 header.presenter_bump_time = now_t

#         elif status_cur == "ORDER READY":
#             header.status = "CLOSED"
#             if header.order_ready_bump_time is None:
#                 header.order_ready_bump_time = now_t

#         elif status_cur == "CLOSED":
#             raise HTTPException(
#                 status.HTTP_400_BAD_REQUEST, detail="Order already closed"
#             )

#         else:
#             raise HTTPException(
#                 500, detail=f"Unexpected status value {header.status!r}"
#             )

#         # ── ③ persist & reply ─────────────────────────────────────────
#         await db.commit()
#         return {"detail": f"Moved to {header.status}"}

#     except SQLAlchemyError:
#         await db.rollback()
#         raise


# @router.post(
#     "/bump",
#     status_code=200,
#     summary="Advance a ticket from KDS → PRESENTER → CLOSED",
# )
# async def bump_ticket(
#     payload: KdsBumpRequest,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     * 1st call → KDS‑family → PRESENTER‑family, record kds_bump_time
#     * 2nd call → PRESENTER‑family → ORDER READY, record presenter_bump_time
#     * 3rd call → ORDER READY → CLOSED, record order_ready_bump_time
#     * 4th+     → CLOSED → 400
#     """
#     txn = payload.transaction_no
#     source = payload.source

#     # ── ① lock the row ────────────────────────────────────────────────
#     stmt = (
#         select(TransactionHeaderDisplay)
#         .where(TransactionHeaderDisplay.unique_number == txn)
#         .with_for_update()
#     )
#     header = (await db.execute(stmt)).scalar_one_or_none()
#     if not header:
#         raise HTTPException(404, detail="Transaction not found")

#     now_t = datetime.now(pytz.timezone("Asia/Kolkata"))
#     status_cur = _canon(header.status)
#     channel_cur = _canon(header.channel)

#     # ── ② decide the next state & timestamp field ─────────────────────
#     try:
#         if status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_SUPPLY":
            
#             # dispatch / drive‑thru get their own “KDS” flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"
#             header.kds_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#             # if header.kds_bump_time is None:
#             #     header.kds_bump_time = now_t

#         elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DELIVERY":
#             # header.status = "PRESENTER"
#             # dispatch / drive‑thru get their own “KDS” flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"
#             try:
#                 await mark_food_ready(header.channel, header.unique_number, db)
#             except Exception as e:
#                 raise HTTPException(
#                 400, detail=f"MFR failed. {str(e)}"
#             )
#             header.kds_dispatcher_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#         elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DRIVE_THRU":
#             # header.status = "PRESENTER"
#             # dispatch / drive‑thru get their own “KDS” flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"

#             header.kds_drive_thru_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#         elif status_cur in ["KDS", "PRESENTER"] and source.upper() == "PRESENTER":
#             # dispatch / drive‑thru get their own “KDS” flavours
#             if channel_cur not in DISPATCHER_CHANNELS and channel_cur not in DRIVE_THRU_CHANNELS:
#                 header.status = "ORDER READY"

#             # if header.kds_bump_time is None:
#             #     header.kds_bump_time = now_t
#                 header.presenter_bump_time = now_t
#                 await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

#                 if channel_cur in ["WEB DINE-IN", "WEB-TAKE", "KIOSK-DI", "KIOSK-TA"]:
#                     try:
                     
#                         row = (await db.execute(select(TransactionHeader).where(TransactionHeader.transaction_number == txn))).scalar_one_or_none()
#                         if row:
#                             print("Order already exists in TransactionHeader as this was unpaid kiosk or web order.")
#                         else:
#                             data = PaymentRequestSchema(
#                                 unique_no=txn,
#                                 tender_id=1,
#                                 tender_name="Cash",
#                                 payment_amount=0.0,
#                             )
#                             with db.no_autoflush:
#                                 resolved_user = await get_first_active_till_user(db)
#                                 if not resolved_user:
#                                     raise HTTPException(status_code=400, detail="No active till user found")
#                                 result = await auto_cashout(db, data, resolved_user, is_change_back=False)
#                             print(result)
#                     except HTTPException:
#                         # preserve original status & detail (e.g., 400 from helper)
#                         raise
#                     except SQLAlchemyError as e:
#                         # unexpected DB issue
#                         raise HTTPException(status_code=500, detail=f"Database error during auto cashout: {e}")
#                     except Exception as e:
#                         # any other bug -> 500
#                         raise HTTPException(status_code=500, detail=f"Auto cashout failed: {e}")


#             # if header.presenter_bump_time is None:
#             #     header.presenter_bump_time = now_t

#         # group every “between KDS and ORDER READY” value together
#         elif status_cur == "ORDER READY" and source.upper() in ["PRESENTER"]:
#             header.status = "CLOSED"
#             # if header.order_ready_bump_time is None:
#             #     header.order_ready_bump_time = now_t
#             header.order_ready_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

#         elif status_cur == "CLOSED" and source.upper() in ["PRESENTER"]:
#             raise HTTPException(
#                 status.HTTP_400_BAD_REQUEST, detail="Order already closed"
#             )

#         else:
#             raise HTTPException(
#                 500, detail=f"Unexpected status value {header.status!r}"
#             )

#         # ── ③ persist & reply ─────────────────────────────────────────
#         await db.commit()
#         return {"detail": f"Moved to {header.status}"}

#     except SQLAlchemyError:
#         await db.rollback()
#         raise
async def cleanup_temp_tables_after_cashout(
    db: AsyncSession,
    unique_number: str,
    commit: bool = True
) -> bool:
    """
    Delete all temp table entries for a transaction after auto_cashout succeeds.
    
    This ensures that temp tables are cleaned up when auto_cashout is called
    directly (e.g., from /bump endpoint) without going through the middleware.
    
    Args:
        db: AsyncSession - Database session
        unique_number: str - Transaction unique number
        commit: bool - Whether to commit after delete (default: True)
    
    Returns:
        bool - True if cleanup succeeded, False otherwise
    
    Example:
        # After successful auto_cashout:
        result = await auto_cashout(db, data, user, background_tasks)
        
        # Clean up temp tables:
        cleanup_success = await cleanup_temp_tables_after_cashout(db, unique_number)
        
        if not cleanup_success:
            logger.warning("Temp table cleanup failed, but transaction completed")
    """
    try:
        logger.info(f"[CLEANUP_TEMP] Starting cleanup for {unique_number}")
        
        # Delete from temp payment entries
        payment_result = await db.execute(
            delete(TransactionPaymentEntryPosBilling).where(
                TransactionPaymentEntryPosBilling.unique_number == unique_number
            )
        )
        payments_deleted = payment_result.rowcount
        
        # Delete from temp sales entries
        sales_result = await db.execute(
            delete(TransactionSalesEntryPosBilling).where(
                TransactionSalesEntryPosBilling.unique_number == unique_number
            )
        )
        sales_deleted = sales_result.rowcount
        
        # Delete from temp discount entries
        discount_result = await db.execute(
            delete(TransactionDiscountEntryPOSBilling).where(
                TransactionDiscountEntryPOSBilling.unique_number == unique_number
            )
        )
        discounts_deleted = discount_result.rowcount
        
        # Delete from temp header
        header_result = await db.execute(
            delete(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == unique_number
            )
        )
        headers_deleted = header_result.rowcount
        
        # Commit if requested
        if commit:
            await db.commit()
        
        logger.info(
            f"[CLEANUP_TEMP] ✓ Cleanup successful for {unique_number}: "
            f"payments={payments_deleted}, sales={sales_deleted}, "
            f"discounts={discounts_deleted}, headers={headers_deleted}"
        )
        
        return True
        
    except Exception as e:
        logger.error(
            f"[CLEANUP_TEMP] Cleanup failed for {unique_number}: "
            f"{type(e).__name__}: {str(e)}",
            exc_info=True
        )
        
        if commit:
            try:
                await db.rollback()
            except Exception as rollback_error:
                logger.error(
                    f"[CLEANUP_TEMP] Rollback failed: {rollback_error}"
                )
        
        return False


async def cleanup_temp_tables_safe(
    db: AsyncSession,
    unique_number: str
) -> None:
    """
    Safe wrapper that logs but doesn't raise exceptions.
    
    Use this when you want to attempt cleanup but don't want failures
    to affect the main transaction flow.
    
    Args:
        db: AsyncSession - Database session
        unique_number: str - Transaction unique number
    
    Example:
        # After successful auto_cashout:
        result = await auto_cashout(db, data, user, background_tasks)
        
        # Safe cleanup (won't raise exceptions):
        await cleanup_temp_tables_safe(db, unique_number)
        
        # Continue with response...
        return result
    """
    try:
        await cleanup_temp_tables_after_cashout(db, unique_number, commit=True)
    except Exception as e:
        logger.warning(
            f"[CLEANUP_TEMP] Safe cleanup failed for {unique_number}, "
            f"but continuing: {e}"
        )
        # Don't raise - just log and continue


# @router.post(
#     "/bump",
#     status_code=200,
#     summary="Advance a ticket from KDS → PRESENTER → CLOSED",
# )
# async def bump_ticket(
#     payload: KdsBumpRequest,
#     db: AsyncSession = Depends(get_app_db),
#     background_tasks: BackgroundTasks = BackgroundTasks(),
# ):
#     """
#     * 1st call → KDS‑family → PRESENTER‑family, record kds_bump_time
#     * 2nd call → PRESENTER‑family → ORDER READY, record presenter_bump_time
#     * 3rd call → ORDER READY → CLOSED, record order_ready_bump_time
#     * 4th+     → CLOSED → 400
#     """
#     txn = payload.transaction_no
#     source = payload.source

#     # ── ① lock the row ────────────────────────────────────────────────
#     stmt = (
#         select(TransactionHeaderDisplay)
#         .where(TransactionHeaderDisplay.unique_number == txn)
#         .with_for_update()
#     )
#     header = (await db.execute(stmt)).scalar_one_or_none()
#     if not header:
#         raise HTTPException(404, detail="Transaction not found")

#     now_t = datetime.now(pytz.timezone("Asia/Kolkata"))
#     status_cur = _canon(header.status)
#     channel_cur = _canon(header.channel)

#     # ── ② decide the next state & timestamp field ─────────────────────
#     try:
#         if status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_SUPPLY":
            
#             # dispatch / drive‑thru get their own "KDS" flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"
#             header.kds_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#             # if header.kds_bump_time is None:
#             #     header.kds_bump_time = now_t

#         elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DELIVERY":
#             # header.status = "PRESENTER"
#             # dispatch / drive‑thru get their own "KDS" flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"
#             try:
#                 await mark_food_ready(header.channel, header.unique_number, db)
#             except Exception as e:
#                 raise HTTPException(
#                 400, detail=f"MFR failed. {str(e)}"
#             )
#             header.kds_dispatcher_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#         elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DRIVE_THRU":
#             # header.status = "PRESENTER"
#             # dispatch / drive‑thru get their own "KDS" flavours
#             # if channel_cur not in DISPATCHER_CHANNELS:
#             #     header.status = "ORDER READY"

#             header.kds_drive_thru_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
#         elif status_cur in ["KDS", "PRESENTER"] and source.upper() == "PRESENTER":
#             # dispatch / drive‑thru get their own "KDS" flavours
#             if channel_cur not in DISPATCHER_CHANNELS and channel_cur not in DRIVE_THRU_CHANNELS:
#                 header.status = "ORDER READY"

#             # if header.kds_bump_time is None:
#             #     header.kds_bump_time = now_t
#                 header.presenter_bump_time = now_t
#                 await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

#                 # Commit the bump_time update first
#                 await db.commit()

#                 # Now call send_order_message for all channels
#                 try:
#                     await send_order_message(unique_number=txn, message_type='Order Ready', db=db)
                    
#                 except Exception as e:
#                     print(f"Error in send_order_message: {type(e).__name__} -> {str(e)}")

                

#                 if channel_cur in ["WEB DINE-IN", "WEB-TAKE", "KIOSK-DI", "KIOSK-TA"]:
#                     try:
                     
#                         row = (await db.execute(select(TransactionHeader).where(TransactionHeader.transaction_number == txn))).scalar_one_or_none()
#                         if row:
#                             print("Order already exists in TransactionHeader as this was unpaid kiosk or web order.")
#                         else:
#                             data = PaymentRequestSchema(
#                                 unique_no=txn,
#                                 tender_id=1,
#                                 tender_name="Cash",
#                                 payment_amount=0.0,
#                             )
#                             with db.no_autoflush:
#                                 resolved_user = await get_first_active_till_user(db)
#                                 if not resolved_user:
#                                     raise HTTPException(status_code=400, detail="No active till user found")
#                                 result = await auto_cashout(db, data, resolved_user, background_tasks, is_change_back=False)
#                                 print(result)
#                             if result != "SUCCESS":
#                                 raise HTTPException(status_code=500, detail="Failed to close payment")
#                             try:
#                                 cleanup_success = await cleanup_temp_tables_after_cashout(
#                                         db=db,
#                                         unique_number=txn,
#                                         commit=True  # Commit the cleanup
#                                     )
                                    
#                                 if cleanup_success:
#                                     logger.info(f"[BUMP] Temp tables cleaned for {txn}")
#                                 else:
#                                     logger.warning(f"[BUMP] Temp table cleanup failed for {txn}, but transaction completed")
#                             except Exception as cleanup_error:
#                                     # Log but don't fail the entire transaction
#                                     logger.error(
#                                         f"[BUMP] Temp table cleanup error for {txn}: {cleanup_error}",
#                                         exc_info=True
#                                     )


#                     except HTTPException:
#                         # preserve original status & detail (e.g., 400 from helper)
#                         raise
#                     except SQLAlchemyError as e:
#                         # unexpected DB issue
#                         raise HTTPException(status_code=500, detail=f"Database error during auto cashout: {e}")
#                     except Exception as e:
#                         # any other bug -> 500
#                         raise HTTPException(status_code=500, detail=f"Auto cashout failed: {e}")


#             # if header.presenter_bump_time is None:
#             #     header.presenter_bump_time = now_t

#         # group every "between KDS and ORDER READY" value together
#         elif status_cur == "ORDER READY" and source.upper() in ["PRESENTER"]:
#             header.status = "CLOSED"
#             # if header.order_ready_bump_time is None:
#             #     header.order_ready_bump_time = now_t
#             header.order_ready_bump_time = now_t
#             await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

#         elif status_cur == "CLOSED" and source.upper() in ["PRESENTER"]:
#             raise HTTPException(
#                 status.HTTP_400_BAD_REQUEST, detail="Order already closed"
#             )

#         else:
#             raise HTTPException(
#                 500, detail=f"Unexpected status value {header.status!r}"
#             )

#         # ── ③ persist & reply ─────────────────────────────────────────
#         await db.commit()
#         return {"detail": f"Moved to {header.status}"}

#     except SQLAlchemyError:
#         await db.rollback()
#         raise

@router.post(
    "/bump",
    status_code=200,
    summary="Advance a ticket from KDS → PRESENTER → CLOSED",
)
async def bump_ticket(
    payload: KdsBumpRequest,
    db: AsyncSession = Depends(get_app_db),
    background_tasks: BackgroundTasks = BackgroundTasks(),
):
    """
    * 1st call → KDS‑family → PRESENTER‑family, record kds_bump_time
    * 2nd call → PRESENTER‑family → ORDER READY, record presenter_bump_time
    * 3rd call → ORDER READY → CLOSED, record order_ready_bump_time
    * 4th+     → CLOSED → 400
    """
    txn = payload.transaction_no
    source = payload.source

    # ── ① lock the row ────────────────────────────────────────────────
    stmt = (
        select(TransactionHeaderDisplay)
        .where(TransactionHeaderDisplay.unique_number == txn)
        .with_for_update()
    )
    header = (await db.execute(stmt)).scalar_one_or_none()
    if not header:
        raise HTTPException(404, detail="Transaction not found")

    now_t = datetime.now(pytz.timezone("Asia/Kolkata"))
    status_cur = _canon(header.status)
    channel_cur = _canon(header.channel)

    # ── ② decide the next state & timestamp field ─────────────────────
    try:
        if status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_SUPPLY":
            
            # dispatch / drive‑thru get their own "KDS" flavours
            # if channel_cur not in DISPATCHER_CHANNELS:
            #     header.status = "ORDER READY"
            header.kds_bump_time = now_t
            await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
            # if header.kds_bump_time is None:
            #     header.kds_bump_time = now_t

        elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DELIVERY":
            # header.status = "PRESENTER"
            # dispatch / drive‑thru get their own "KDS" flavours
            # if channel_cur not in DISPATCHER_CHANNELS:
            #     header.status = "ORDER READY"
            try:
                await mark_food_ready(header.channel, header.unique_number, db)
            except Exception as e:
                raise HTTPException(
                400, detail=f"MFR failed. {str(e)}"
            )
            header.kds_dispatcher_bump_time = now_t
            await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
        elif status_cur in ["KDS", "PRESENTER", "ORDER READY", "CLOSED"] and source.upper() == "KDS_DRIVE_THRU":
            # header.status = "PRESENTER"
            # dispatch / drive‑thru get their own "KDS" flavours
            # if channel_cur not in DISPATCHER_CHANNELS:
            #     header.status = "ORDER READY"

            header.kds_drive_thru_bump_time = now_t
            await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)
        elif status_cur in ["KDS", "PRESENTER"] and source.upper() == "PRESENTER":
            # dispatch / drive‑thru get their own "KDS" flavours
            if channel_cur not in DISPATCHER_CHANNELS and channel_cur not in DRIVE_THRU_CHANNELS:
                header.status = "ORDER READY"

            # if header.kds_bump_time is None:
            #     header.kds_bump_time = now_t
                header.presenter_bump_time = now_t
                await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

                # Commit the bump_time update first
                await db.commit()

                # Now call send_order_message for all channels
                try:
                    await send_order_message(unique_number=txn, message_type='Order Ready', db=db)
                    
                except Exception as e:
                    print(f"Error in send_order_message: {type(e).__name__} -> {str(e)}")

                

                if channel_cur in ["WEB DINE-IN", "WEB-TAKE", "KIOSK-DI", "KIOSK-TA"]:
                    try:
                     
                        row = (await db.execute(select(TransactionHeader).where(TransactionHeader.transaction_number == txn))).scalar_one_or_none()
                        if row:
                            print("Order already exists in TransactionHeader as this was unpaid kiosk or web order.")
                        else:
                            data = PaymentRequestSchema(
                                unique_no=txn,
                                tender_id=1,
                                tender_name="Cash",
                                payment_amount=0.0,
                            )
                            with db.no_autoflush:
                                resolved_user = await get_first_active_till_user(db)
                                if not resolved_user:
                                    raise HTTPException(status_code=400, detail="No active till user found")
                                
                                # Call auto_cashout - returns a dict, not "SUCCESS"
                                result = await auto_cashout(db, data, resolved_user, background_tasks, is_change_back=False)
                                print(result)
                                
                                # ═══════════════════════════════════════════════════════════════
                                # If auto_cashout succeeds (doesn't raise exception), cleanup temp tables
                                # ═══════════════════════════════════════════════════════════════
                                try:
                                    cleanup_success = await cleanup_temp_tables_after_cashout(
                                        db=db,
                                        unique_number=txn,
                                        commit=False  # ✅ Don't commit here - will commit at the end
                                    )
                                    
                                    if cleanup_success:
                                        logger.info(f"[BUMP] Temp tables cleaned for {txn}")
                                    else:
                                        logger.warning(f"[BUMP] Temp table cleanup failed for {txn}, but transaction completed")
                                        
                                except Exception as cleanup_error:
                                    # Log but don't fail the entire transaction
                                    logger.error(
                                        f"[BUMP] Temp table cleanup error for {txn}: {cleanup_error}",
                                        exc_info=True
                                    )
                                    # Transaction still succeeded, just cleanup failed
                                # ═══════════════════════════════════════════════════════════════


                    except HTTPException:
                        # preserve original status & detail (e.g., 400 from helper)
                        raise
                    except SQLAlchemyError as e:
                        # unexpected DB issue
                        raise HTTPException(status_code=500, detail=f"Database error during auto cashout: {e}")
                    except Exception as e:
                        # any other bug -> 500
                        raise HTTPException(status_code=500, detail=f"Auto cashout failed: {e}")


            # if header.presenter_bump_time is None:
            #     header.presenter_bump_time = now_t

        # group every "between KDS and ORDER READY" value together
        elif status_cur == "ORDER READY" and source.upper() in ["PRESENTER"]:
            header.status = "CLOSED"
            # if header.order_ready_bump_time is None:
            #     header.order_ready_bump_time = now_t
            header.order_ready_bump_time = now_t
            await insert_display_log(unique_number=txn, source=source.upper(), action="Bump", db=db)

        elif status_cur == "CLOSED" and source.upper() in ["PRESENTER"]:
            raise HTTPException(
                status.HTTP_400_BAD_REQUEST, detail="Order already closed"
            )

        else:
            raise HTTPException(
                500, detail=f"Unexpected status value {header.status!r}"
            )

        # ── ③ persist & reply ─────────────────────────────────────────
        await db.commit()
        return {"detail": f"Moved to {header.status}"}

    except SQLAlchemyError:
        await db.rollback()
        raise

    

@router.get(
    "/sales-today-presenter-recall",
    response_model=List[TransactionHeaderDisplayRead],
    summary="Headers awaiting presenter bump (today only)",
)
async def get_presenter_pending(
    db: AsyncSession = Depends(get_app_db),
    source: str = Query(
        default="supply",
        description="Source of tickets: supply, kds_dispatcher, or kds_drive_thru",
    ),
):
    """
    Return every `TransactionHeaderDisplay` row where

    * **billing_end_date** is **today** (server date)
    * **presenter_bump_time** is NULL (i.e. ticket hasn't reached presenter)
    """
    today = date.today()
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    if source == "kds_supply":
        stmt = (
        select(TransactionHeaderDisplay)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.kds_bump_time.is_not(None),
        )
        .order_by(TransactionHeaderDisplay.kds_bump_time.desc())  # oldest → newest
    )
    elif source == "kds_delivery":
        stmt = (
        select(TransactionHeaderDisplay)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.kds_dispatcher_bump_time.is_not(None),
        )
        .order_by(TransactionHeaderDisplay.kds_bump_time.desc()) )

    elif source == "kds_drive_thru":
        stmt = (
        select(TransactionHeaderDisplay)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.kds_drive_thru_bump_time.is_not(None),
        )
        .order_by(TransactionHeaderDisplay.kds_bump_time.desc()) )

    result = await db.execute(stmt)
    rows = result.scalars().all()

    return rows


@router.get(
    "/sales-today-order-ready",
    response_model=List[TransactionHeaderDisplayRead],
    summary="Headers awaiting presenter bump (today only)",
)
async def get_(
    db: AsyncSession = Depends(get_app_db),
):
    """
    Return every `TransactionHeaderDisplay` row where

    * **billing_end_date** is **today** (server date)
    * **presenter_bump_time** is NULL (i.e. ticket hasn't reached presenter)
    """
    today = date.today()
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    stmt = (
        select(TransactionHeaderDisplay)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.status == "ORDER READY",
            # TransactionHeaderDisplay.presenter_bump_time.is_(None),
            TransactionHeaderDisplay.channel.notin_(DISPATCHER_CHANNELS),
            TransactionHeaderDisplay.channel.notin_(DRIVE_THRU_CHANNELS),
        )
        .order_by(
            TransactionHeaderDisplay.presenter_bump_time.desc()
        )  # oldest → newest
    )

    result = await db.execute(stmt)
    rows = result.scalars().all()

    return rows


@router.post(
    "/revert-to-kds",
    status_code=200,
    summary="Move ticket status PRESENTER → KDS (no time change)",
)
async def revert_ticket_to_kds(
    payload: KdsBumpRequest,
    db: AsyncSession = Depends(get_app_db),
):
    """
    * Works **only** if the header's current status is `PRESENTER`.
    * Sets status back to `KDS`.
    * **Does not** touch `kds_bump_time` or `presenter_bump_time`.
    * If status is already `KDS` → 400.
    * If status is `CLOSED` → 400 (cannot reopen closed orders).
    """
    txn = payload.transaction_no
    source = payload.source.upper()
    # fetch & lock row
    stmt = (
        select(TransactionHeaderDisplay)
        .where(TransactionHeaderDisplay.unique_number == txn)
        .with_for_update()
    )
    header = (await db.execute(stmt)).scalar_one_or_none()

    if not header:
        raise HTTPException(404, detail="Transaction not found")
    
    if source == "PRESENTER":
        match header.status:
            case "PRESENTER":
                header.status = "KDS"
                header.kds_bump_time=None
                await insert_display_log(unique_number=txn, source=source, action="Recall", db=db)
                await db.commit()
                return {"detail": "Status reverted to KDS"}
            case "KDS":
                raise HTTPException(
                    status_code=400,
                    detail=f"Status already in KDS",
                )
            case "ORDER READY":
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Ticket is in ORDER_READY status",
                )
            case "CLOSED":
                raise HTTPException(
                    status_code=status.HTTP_400_BAD_REQUEST,
                    detail="Cannot reopen a CLOSED ticket",
                )
            case _:
                raise HTTPException(
                    status_code=500,
                    detail=f"Unexpected status value {header.status!r}",
                )
    if source == "KDS_SUPPLY":
        header.kds_bump_time=None
        await insert_display_log(unique_number=txn, source=source, action="Recall", db=db)
        await db.commit()
        return {"detail": "Status recalled"}
    elif source == "KDS_DELIVERY":
        header.kds_dispatcher_bump_time=None
        await insert_display_log(unique_number=txn, source=source, action="Recall", db=db)
        await db.commit()
        return {"detail": "Status recalled"}
    elif source == "KDS_DRIVE_THRU":
        header.kds_drive_thru_bump_time=None
        await insert_display_log(unique_number=txn, source=source, action="Recall", db=db)
        await db.commit()
        return {"detail": "Status recalled"}

# @router.post(
#     "/revert-to-presenter",
#     status_code=200,
#     summary="Move ticket status PRESENTER → KDS (no time change)",
# )
# async def revert_ticket_to_presenter(
#     payload: KdsBumpRequest,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     * Works **only** if the header's current status is `PRESENTER`.
#     * Sets status back to `KDS`.
#     * **Does not** touch `kds_bump_time` or `presenter_bump_time`.
#     * If status is already `KDS` → 400.
#     * If status is `CLOSED` → 400 (cannot reopen closed orders).
#     """
#     txn = payload.transaction_no

#     # fetch & lock row
#     stmt = (
#         select(TransactionHeaderDisplay)
#         .where(TransactionHeaderDisplay.unique_number == txn)
#         .with_for_update()
#     )
#     header = (await db.execute(stmt)).scalar_one_or_none()

#     if not header:
#         raise HTTPException(404, detail="Transaction not found")

#     match header.status:
#         case "ORDER READY":
#             header.status = "PRESENTER"
#             await db.commit()
#             return {"detail": "Status reverted to PRESENTER"}
#         case "PRESENTER":
#             raise HTTPException(
#                 status_code=status.HTTP_400_BAD_REQUEST,
#                 detail="Ticket is already in PRESENTER",
#             )
#         case "KDS":
#             raise HTTPException(
#                 status_code=status.HTTP_400_BAD_REQUEST,
#                 detail="Ticket is in KDS",
#             )
#         case _:
#             raise HTTPException(
#                 status_code=500,
#                 detail=f"Unexpected status value {header.status!r}",
#             )


@router.get(
    "/sales-today-cds",
    response_model=Dict[str, List[str]],  # {"preparing": [...], "ready": [...]}
    summary="Bill-nos for CDS screen (today only)",
)
async def get_cds_entries(
    db: AsyncSession = Depends(get_app_db),
):
    today = date.today()
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # 1️⃣ PREPARING  (KDS or PRESENTER)  -----------------------------------

    preparing_stmt = (
        select(TransactionHeaderDisplay.bill_no)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.status.in_(("KDS", "PRESENTER")),
            TransactionHeaderDisplay.channel.notin_(DISPATCHER_CHANNELS),
            TransactionHeaderDisplay.channel.notin_(DRIVE_THRU_CHANNELS),
            TransactionHeaderDisplay.presenter_bump_time.is_(None),
            TransactionHeaderDisplay.order_ready_bump_time.is_(None),  # NEW
            TransactionHeaderDisplay.is_voided == false(),
            # TransactionHeaderDisplay.kds_bump_time.is_(None),
        )
        # COALESCE picks kds_bump_time when it exists, otherwise billing_end_time
        .order_by(
            func.coalesce(
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.billing_end_time,
            ).desc()
        )
        .limit(8)
    )
    preparing_bills = (await db.execute(preparing_stmt)).scalars().all()

    # 2️⃣ READY  (ORDER READY)  -------------------------------------------
    ready_stmt = (
        select(TransactionHeaderDisplay.bill_no)
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.status == "ORDER READY",
            # or_(  # ← either bump column has a value
            #     TransactionHeaderDisplay.kds_bump_time.isnot(None),
            #     TransactionHeaderDisplay.presenter_bump_time.isnot(None),
            # ),
            # TransactionHeaderDisplay.kds_bump_time.isnot(None),
            TransactionHeaderDisplay.presenter_bump_time.isnot(None),  # NEW
            TransactionHeaderDisplay.order_ready_bump_time.is_(None),
            TransactionHeaderDisplay.channel.notin_(DISPATCHER_CHANNELS),
            TransactionHeaderDisplay.channel.notin_(DRIVE_THRU_CHANNELS),
            TransactionHeaderDisplay.is_voided == false(),
        )
        .order_by(TransactionHeaderDisplay.presenter_bump_time.desc())
        .limit(8)  # old → new
    )
    ready_bills = (await db.execute(ready_stmt)).scalars().all()

    return {"preparing": preparing_bills, "ready": ready_bills}


@router.get(
    "/sales-today-presenter",
    # response_model=List[KdsTicket],
    response_model=KdsTicketsWithDbTime,
    summary="Tickets for today (deals, notes, store_code preserved) — filter by status",
)
async def get_presenter_entries(
    db: AsyncSession = Depends(get_app_db),
):
    today = date.today()
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # 1️⃣ PREPARING  (KDS or PRESENTER)  -----------------------------------

    hdr_stmt = (
        select(
            TransactionHeaderDisplay.unique_number,
            TransactionHeaderDisplay.employee_code,
            TransactionHeaderDisplay.channel,
            TransactionHeaderDisplay.bill_no,
            TransactionHeaderDisplay.employee_name,
            TransactionHeaderDisplay.billing_end_date,
            TransactionHeaderDisplay.billing_end_time,
            TransactionHeaderDisplay.kds_bump_time,
            TransactionHeaderDisplay.kds_dispatcher_bump_time,
            TransactionHeaderDisplay.kds_drive_thru_bump_time,
            TransactionHeaderDisplay.system_date,
            TransactionHeaderDisplay.is_voided,
        )
        .where(
            TransactionHeaderDisplay.billing_end_date == billing_date,
            TransactionHeaderDisplay.status.in_(("KDS", "PRESENTER")),
            # TransactionHeaderDisplay.kds_bump_time.is_(None),
            TransactionHeaderDisplay.presenter_bump_time.is_(None),  # NEW
            TransactionHeaderDisplay.order_ready_bump_time.is_(None),
            TransactionHeaderDisplay.channel.notin_(DISPATCHER_CHANNELS),
            TransactionHeaderDisplay.channel.notin_(DRIVE_THRU_CHANNELS),
        )
        # COALESCE picks kds_bump_time when it exists, otherwise billing_end_time
        .order_by(
            TransactionHeaderDisplay.system_date.desc(),
            func.coalesce(
                TransactionHeaderDisplay.kds_bump_time,
                TransactionHeaderDisplay.billing_end_time,
            ).desc()
        )
    )

#     hdr_stmt = (
#     select(
#         TransactionHeaderDisplay.unique_number,
#         TransactionHeaderDisplay.employee_code,
#         TransactionHeaderDisplay.channel,
#         TransactionHeaderDisplay.bill_no,
#         TransactionHeaderDisplay.employee_name,
#         TransactionHeaderDisplay.billing_end_date,
#         TransactionHeaderDisplay.billing_end_time,          # time
#         TransactionHeaderDisplay.kds_bump_time,             # datetime
#         TransactionHeaderDisplay.kds_dispatcher_bump_time,  # datetime
#         TransactionHeaderDisplay.kds_drive_thru_bump_time,  # datetime
#         TransactionHeaderDisplay.system_date,               # datetime
#         TransactionHeaderDisplay.is_voided,
#     )
#     .where(
#         TransactionHeaderDisplay.billing_end_date == billing_date,
#         TransactionHeaderDisplay.status.in_(("KDS", "PRESENTER")),
#         TransactionHeaderDisplay.presenter_bump_time.is_(None),
#         TransactionHeaderDisplay.order_ready_bump_time.is_(None),
#         TransactionHeaderDisplay.channel.notin_(DISPATCHER_CHANNELS),
#         TransactionHeaderDisplay.channel.notin_(DRIVE_THRU_CHANNELS),
#     )
#     .order_by(
#         TransactionHeaderDisplay.system_date.desc(),
#         # rows with a bump first (0), then without (1)
#         case(
#             (TransactionHeaderDisplay.kds_bump_time.is_(None), 1),
#             else_=0,
#         ),
#         # among bumped → newest bump first
#         TransactionHeaderDisplay.kds_bump_time.desc(),
#         # among unbumped → latest billing_end_time first
#         TransactionHeaderDisplay.billing_end_time.desc(),
#     )
# )

    hdr_rows = await db.execute(hdr_stmt)
    headers = hdr_rows.fetchall()
    row = await db.execute(text("SELECT SYSDATETIMEOFFSET() AS [db_now]"))
    db_now = row.scalar()  # Python datetime with tzinfo from SQL Server

    if not headers:
        return KdsTicketsWithDbTime(db_server_time=db_now, tickets=[])

    uniq_numbers = [h.unique_number for h in headers]

    # 2️⃣  bulk-fetch *sales* rows for all tickets -------------------------
    sales_stmt = (
        select(TransactionSalesDisplay)
        .where(TransactionSalesDisplay.unique_number.in_(uniq_numbers))
        .order_by(
            TransactionSalesDisplay.unique_number,
            TransactionSalesDisplay.line_no,
            TransactionSalesDisplay.billing_time,
        )
    )
    sales_rows = (await db.execute(sales_stmt)).scalars().all()

    # 3️⃣  build order summaries  ------------------------------------------
    summaries = await build_order_summaries(sales_rows, db)
    # → dict[unique_number] = list[dict]

    # 4️⃣  notes -----------------------------------------------------------
    global_notes, line_notes, _ = await get_notes(uniq_numbers, [], db)

    # 5️⃣  attach notes  ---------------------------------------------------
    for uniq, objs in summaries.items():
        # collect notes for deal_items so we can hoist them
        deal_item_notes: Dict[Tuple[str, int], List[str]] = defaultdict(list)

        for obj in objs:
            ln = obj.get("line_no")
            if ln is None:
                continue

            note = line_notes.get((uniq, ln))
            if not note:
                continue

            # normal item or addon → attach directly
            if not obj.get("deal_no"):  # loose item / addon
                obj["line_note"] = note
            else:
                # part of a deal → stash for later hoisting
                deal_item_notes[(obj["deal_no"], obj.get("deal_line_no"))].append(note)

        # hoist to deal header
        for obj in objs:
            if obj.get("deal_no") and "items" in obj:  # header
                key = (obj["deal_no"], obj.get("deal_line_no"))
                notes = deal_item_notes.get(key)
                if notes:
                    obj["line_note"] = "; ".join(notes)

    # 6️⃣  build tickets  --------------------------------------------------
    tickets: List[KdsTicket] = []
    hdr_map = {h.unique_number: h for h in headers}

    for uniq in uniq_numbers:
        hdr = hdr_map[uniq]
        tickets.append(
            KdsTicket(
                unique_number=uniq,
                employee_code=hdr.employee_code,
                employee_name=hdr.employee_name,
                channel=hdr.channel,
                bill_no=hdr.bill_no,
                kds_bump_time=hdr.kds_bump_time,
                kds_dispatcher_bump_time=hdr.kds_dispatcher_bump_time,
                kds_drive_thru_bump_time=hdr.kds_drive_thru_bump_time,
                billing_end_date=hdr.billing_end_date,
                billing_end_time=hdr.billing_end_time,
                system_date=hdr.system_date,
                is_voided=hdr.is_voided,
                global_note=global_notes.get(uniq),
                sales_lines=summaries.get(uniq, []),
            )
        )

    # 2️⃣ READY  (ORDER READY)  -------------------------------------------
    # ready_stmt = (
    #     select(TransactionHeaderDisplay.bill_no)
    #     .where(
    #         TransactionHeaderDisplay.billing_end_date == billing_date,
    #         TransactionHeaderDisplay.status == "ORDER READY",
    #         TransactionHeaderDisplay.kds_bump_time.isnot(None),
    #         TransactionHeaderDisplay.presenter_bump_time.isnot(None),  # NEW
    #         TransactionHeaderDisplay.order_ready_bump_time.is_(None),
    #     )
    #     .order_by(TransactionHeaderDisplay.presenter_bump_time.desc())
    #     .limit(8)  # old → new
    # )
    # ready_bills = (await db.execute(ready_stmt)).scalars().all()

    # row = await db.execute(text("SELECT SYSDATETIMEOFFSET() AS [db_now]"))
    # db_now = row.scalar()  # Python datetime with tzinfo from SQL Server
    return KdsTicketsWithDbTime(db_server_time=db_now, tickets=tickets)


@router.get(
    "/test-endpoint",
    # response_model=List[KdsTicket],
    summary="Tickets for today (deals, notes, store_code preserved) — filter by status",
    # dependencies=[Depends(check_permissions)]
)
async def get_dispatcher_kds_entries(
    db: AsyncSession = Depends(get_app_db),
    # current_user: dict = Depends(get_current_user),
    # manager_user: dict = Depends(get_manager_user),
):
    # today = date.today()
    # bill_date_obj = await get_billing_date(db)
    # billing_date = bill_date_obj["billing_date"]
    


    # make_inactive_result = await reset_tills_and_sessions(db, debug=True)
    # await db.commit()

    # from passlib.context import CryptContext
    # pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
    # x = pwd_context.hash("pass@123")

    # return x

    x = await get_dispatcher_user_from_token(db)

    return x


    # try:
    #     print(manager_user)
    #     result = await get_void_line_blocks(db, current_user, manager_user)
    #     return result
    # except Exception as e:
    #     print(str(e))


    # try:
    #     txn = "6417ZA030925130946738"
    #     data = PaymentRequestSchema(
    #     unique_no=txn,
    #     tender_id=1,          # can be anything; ignored if is_change_back=False and no change
    #     tender_name="Cash",   # same as above
    #     payment_amount=0.0    # ignored by auto_cashout
    #     )

    #     resolved_user = await get_first_active_till_user(db)
    #     print(resolved_user)

    #     # is_change_back=False = do NOT try to forfeit change; avoids any TenderMaster lookups
    #     result = await auto_cashout(db, data, resolved_user, is_change_back=False)
    #     print(result)
    #     return result
    # except Exception as e:
    #     print(str(e))
    #     pass

