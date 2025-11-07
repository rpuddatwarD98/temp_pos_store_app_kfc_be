# routers/transactions.py
from datetime import date, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import Annotated, Any, Dict, Iterable, List, Optional, Set, Tuple, Union

from fastapi import APIRouter, BackgroundTasks, Body, Depends, HTTPException, Header, Query, status
from pydantic import BaseModel, Field
import pytz
from sqlalchemy import (
    String,
    and_,
    case,
    column,
    distinct,
    exists,
    func,
    literal,
    literal_column,
    or_,
    select,
    true,
    update,
    values,
)
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi.encoders import jsonable_encoder

# your Depends-based session factory

from dispatcher.models import OrderServStagHeader
from pos_central.schema import (
    ApplyRefundRequest,
    ApplyRefundResponse,
    PaymentModeOut,
    RefundLineOut,
    RefundRequest,
    RefundResponse,
    TransactionHeaderOut,
    TransactionHeaderPosBillingSchema,
)
from config.database import get_app_db
from pos_central.models import (
    TillStatus,
    TransactionHeader,
    TransactionHeaderPosBilling,
    TransactionPaymentEntry,
    TransactionPaymentEntryPosBilling,
    TransactionReasonLog,
    TransactionSalesEntry,
    TransactionSalesEntryPosBilling,
)  # the SQLAlchemy model shown above
from pydantic import TypeAdapter
from collections import defaultdict

from master_management.models import ChannelMaster, DealHeader, StoreMaster, TenderMaster
from access_management.local_authentication import check_permissions, get_current_user
from pos_central.refund_helpers import (
    clone_as_refund,
    create_new_transaction_header,
    fetch_original_groups,
    gen_unique_txn,
    group_changes,
    is_cash,
    neg,
    next_bill_no,
    next_receipt_no,
    normalise_payment_mode,
    q2,
    scale,
)
from pos_central.services import create_transaction_header
from config.enum import GLOBAL_VARIABLES
from pos_central.template_helpers import refund_receipt_block_handler
from pos_central.helper import get_billing_date
# from pos_central.payments import close_kiosk_transaction
import logging

router = APIRouter(prefix="/transactions", tags=["transactions"])


# Tender names that disqualify a sale from refund eligibility
NON_REFUNDABLE_TENDERS = [
    "Advance Voucher",
    # add others here, e.g. "Gift Voucher", "Promo XYZ"
]

KIOSK_CHANNELS: Tuple[str, str] = ("KIOSK-DI", "KIOSK-TA", "WEB-TAKE", "WEB DINE-IN")



# Helper: safe int parsing from mixed/dirty DB values
def _to_int_or_none(v):
    if v is None:
        return None
    if isinstance(v, int):
        return v
    if isinstance(v, (float, Decimal)):
        try:
            return int(v)
        except Exception:
            return None
    s = str(v).strip()
    if s in ("", "0"):
        return None
    try:
        return int(s)
    except Exception:
        return None

# Helper: treat "", " ", "0", None as no value
def _has_value(v):
    if v is None:
        return False
    return str(v).strip() not in ("", "0")

# Helper: normalize to "HH:MM:SS" without needing datetime.time type
def _time_str(v):
    """
    Accepts datetime, date/time-like objects (with .strftime), or strings.
    Returns "HH:MM:SS" best-effort, falling back to "00:00:00".
    """
    if v is None:
        return "00:00:00"

    # Exact datetime → format time part
    if isinstance(v, datetime):
        return v.strftime("%H:%M:%S")

    # If it quacks like a time/date and supports strftime
    try:
        return v.strftime("%H:%M:%S")
    except Exception:
        pass

    # String-ish fallback
    s = str(v).strip()
    if not s:
        return "00:00:00"

    # Remove fractional seconds / timezone / trailing junk if present
    s = s.split('.')[0]          # drop .microseconds
    s = s.replace('Z', '')
    s = s.split('+')[0]          # drop +HH:MM
    s = s.split('-')[0] if ':' in s.split('-')[0] else s  # naive trim of -HH:MM tz
    s = s.split()[-1] if ' ' in s else s                  # keep last token if datetime string

    parts = s.split(':')
    if len(parts) == 2:
        h, m = parts
        return f"{h.zfill(2)}:{m.zfill(2)}:00"
    if len(parts) >= 3:
        h, m, sec = parts[0], parts[1], parts[2]
        return f"{h.zfill(2)}:{m.zfill(2)}:{sec.zfill(2)}"

    return "00:00:00"

def mask_alternate(s: str | None) -> str | None:
    """
    Show the 1st char of each word, then mask every even-positioned char
    within that word (i.e., positions 2, 4, 6... using 1-based indexing).
    Whitespace is preserved and resets the sequence.
    """
    if not s:
        return None

    out = []
    pos_in_word = 0  # 0-based; resets on whitespace

    for ch in s:
        if ch.isspace():
            out.append(ch)
            pos_in_word = 0  # restart for the next word (e.g., last name)
        else:
            # 1st char visible, then mask 2nd, 4th, 6th... → mask when pos_in_word % 2 == 1
            out.append('*' if (pos_in_word % 2 == 1) else ch)
            pos_in_word += 1

    return ''.join(out)

def mask_phone_keep_last4(s: str | None) -> str | None:
    if not s:
        return None
    tail = s[-4:] if len(s) >= 4 else s
    head_len = max(len(s) - len(tail), 0)
    return ('*' * head_len) + tail
# @router.get(
#     "/get-transactions",
#     summary="List/search by tx-no / channel / payment_mode for THIS device only",
# )
# async def get_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     channel: Optional[str] = Query(None),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case-insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     page: int = Query(1, ge=1),
#     page_size: int = Query(5, ge=1, le=200),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     if mac_id is None:
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     # ── payment aggregation subquery ────────────────────────────────
#     pay_sub = (
#         select(
#             TransactionPaymentEntry.unique_number.label("txn_id"),
#             func.count().label("cnt"),
#             func.min(TransactionPaymentEntry.tender_name).label("single_name"),
#         )
#         .group_by(TransactionPaymentEntry.unique_number)
#         .subquery()
#     )

#     # ── CASE expression → payment_mode column ───────────────────────
#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, literal("Multi")),
#     )

#     # ── base query (header + derived column) ────────────────────────
#     base_stmt = (
#         select(TransactionHeader, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeader.transaction_number,
#             isouter=True,
#         )
#         .where(
#             TransactionHeader.status != "voided",
#             # TransactionHeader.mac_id == mac_id,  # Enable if device-specific
#         )
#     )

#     # ── optional filters ─────────────────────────────────────────────
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeader.transaction_number.ilike(f"%{transaction_no}%")
#         )
#     if channel:
#         base_stmt = base_stmt.where(TransactionHeader.channel.ilike(f"%{channel}%"))
#     if payment_mode:
#         if payment_mode.lower() == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
#         else:
#             base_stmt = base_stmt.where(
#                 (pay_sub.c.cnt == 1) & pay_sub.c.single_name.ilike(f"%{payment_mode}%")
#             )

#     # ── total count ─────────────────────────────────────────────────
#     count_stmt = select(func.count()).select_from(base_stmt.subquery())
#     total_rows = await db.execute(count_stmt)
#     total = total_rows.scalar_one()

#     # ── apply pagination ────────────────────────────────────────────
#     offset = (page - 1) * page_size
#     paged_stmt = (
#         base_stmt.order_by(TransactionHeader.billing_end_date.desc())
#         .offset(offset)
#         .limit(page_size)
#     )
#     rows = await db.execute(paged_stmt)

#     # ── build results ───────────────────────────────────────────────
#     results = []
#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(hdr, from_attributes=True)
#         dto.payment_mode = pay_mode
#         results.append(dto)

#     # ── calculate pagination meta ───────────────────────────────────
#     total_pages = (total + page_size - 1) // page_size
#     has_next = page < total_pages

#     return {
#         "data": results,
#         "total": total,
#         "page": page,
#         "page_size": page_size,
#         "total_pages": total_pages,
#         "has_next": has_next,
#     }


# @router.get(
#     "/get-transactions",
#     summary="List/search by tx-no / channel / payment_mode for THIS device only",
# )
# async def get_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     channel: Optional[str] = Query(None),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case-insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     page: int = Query(1, ge=1),
#     page_size: int = Query(100, ge=1, le=200),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     if mac_id is None:
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     # # ── payment aggregation sub-query ───────────────────────────────
#     # pay_sub = (
#     #     select(
#     #         TransactionPaymentEntry.unique_number.label("txn_id"),
#     #         func.count().label("cnt"),
#     #         func.min(TransactionPaymentEntry.tender_name).label("single_name"),
#     #     )
#     #     .group_by(TransactionPaymentEntry.unique_number)
#     #     .subquery()
#     # )

#     # payment_mode_col = case(
#     #     (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#     #     (pay_sub.c.cnt > 1, literal("Multi")),
#     # )
#     forfeit_rows = await db.scalars(
#         select(TenderMaster.tender_name).where(
#             TenderMaster.forfeit.is_not(None),
#             TenderMaster.forfeit != "",  # ignore blank strings
#         )
#     )
#     # normalise to lowercase for ilike matching
#     forfeit_names = [n.lower() for n in forfeit_rows if n]

#     # combine with static list (also lowercase)
#     exclusion_names = [n.lower() for n in NON_REFUNDABLE_TENDERS] + forfeit_names
#     if exclusion_names:  # guard in case the list is empty
#         nr_conditions = [
#             func.lower(TransactionPaymentEntry.tender_name).ilike(f"%{name}%")
#             for name in exclusion_names
#         ]
#     else:
#         nr_conditions = []

#     EXCLUDE = "%change returned%"  # case-insensitive match

#     pay_sub = (
#         select(
#             TransactionPaymentEntry.unique_number.label("txn_id"),
#             # ① count unique tender names (after filtering) ------------
#             func.count(distinct(TransactionPaymentEntry.tender_name)).label("cnt"),
#             # ② an arbitrary single name when only one remains ---------
#             func.min(TransactionPaymentEntry.tender_name).label("single_name"),
#             # ③ the raw list we’ll normalise in Python -----------------
#             func.string_agg(
#                 TransactionPaymentEntry.tender_name,
#                 literal_column("', '"),  # separator must be a literal
#             ).label("all_names"),
#         )
#         .where(~func.lower(TransactionPaymentEntry.tender_name).ilike(EXCLUDE))
#         .group_by(TransactionPaymentEntry.unique_number)
#         .subquery()
#     )

#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, pay_sub.c.all_names),
#     )

#     # ── base statement (without pagination) ─────────────────────────
#     base_stmt = (
#         select(TransactionHeader, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeader.transaction_number,
#             isouter=True,
#         )
#         .where(TransactionHeader.status != "voided")
#         # .where(TransactionHeader.mac_id == mac_id)        # enable if device-specific
#     )

#     # optional filters
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeader.transaction_number.ilike(f"%{transaction_no}%")
#         )
#     if channel:
#         base_stmt = base_stmt.where(TransactionHeader.channel.ilike(f"%{channel}%"))
#     if payment_mode:
#         low = payment_mode.lower()

#         if low == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)  # unchanged
#         else:
#             base_stmt = base_stmt.where(
#                 func.lower(pay_sub.c.all_names).ilike(f"%{low}%")  # << only change
#             )

#     # ── gather filter-key values BEFORE we paginate ────────────────
#     filter_rows = await db.execute(
#         base_stmt.with_only_columns(
#             TransactionHeader.channel,
#             payment_mode_col.label("payment_mode"),
#         )
#     )
#     channels: set[str] = set()
#     pay_modes: set[str] = set()
#     for ch, pm in filter_rows.all():
#         if ch:
#             channels.add(ch)
#         if pm:
#             # 1️⃣ canonicalise & clean  (removes dups + 'Change Returned')
#             norm = normalise_payment_mode(pm)  # e.g. "Cash, Offline CC"
#             if not norm:
#                 continue

#             # 2️⃣ split into individual tender names and add each to the set
#             for name in (n.strip() for n in norm.split(",")):
#                 if name:  # safety check
#                     pay_modes.add(name)

#     # ── total count for pagination meta ────────────────────────────
#     total = (
#         await db.execute(select(func.count()).select_from(base_stmt.subquery()))
#     ).scalar_one()

#     # ── apply pagination ───────────────────────────────────────────
#     offset = (page - 1) * page_size
#     paged_stmt = (
#         base_stmt.order_by(
#             TransactionHeader.billing_end_date.desc(),
#             TransactionHeader.billing_end_time.desc(),
#         )
#         .offset(offset)
#         .limit(page_size)
#     )
#     rows = await db.execute(paged_stmt)

#     # ── build row payloads ─────────────────────────────────────────
#     from datetime import datetime
#     import pytz

#     today = datetime.now(pytz.timezone("Asia/Kolkata")).date()

#     results = []
#     # ── grab all unique_numbers that have been refunded ───────────────
#     refunded_numbers_rows = await db.execute(
#         select(TransactionHeader.retrieved_from_receipt_number).where(
#             TransactionHeader.is_refund == true(),  # = 1
#             TransactionHeader.retrieved_from_receipt_number.is_not(None),
#         )
#     )
#     already_refunded: set[str] = set(refunded_numbers_rows.scalars().all())

#     # ── ①  collect txns that used a Birthday Voucher ──────────────────
#     # bv_rows = await db.execute(
#     #     select(TransactionPaymentEntry.unique_number)
#     #     .where(
#     #         func.lower(TransactionPaymentEntry.tender_name).ilike("%birthday voucher%")
#     #     )
#     #     .distinct()
#     # )
#     # birthday_voucher_numbers: set[str] = set(bv_rows.scalars().all())
#     # ── ①  collect txns that used ANY non-refundable tender ───────────
#     nr_conditions = [
#         func.lower(TransactionPaymentEntry.tender_name).ilike(f"%{name.lower()}%")
#         for name in NON_REFUNDABLE_TENDERS
#     ]
#     if nr_conditions:
#         nr_rows = await db.execute(
#             select(TransactionPaymentEntry.unique_number)
#             .where(or_(*nr_conditions))
#             .distinct()
#         )
#         non_refundable_numbers: set[str] = set(nr_rows.scalars().all())
#     else:
#         non_refundable_numbers = set()
#     nr_rows = await db.execute(
#         select(TransactionPaymentEntry.unique_number)
#         .where(or_(*nr_conditions))
#         .distinct()
#     )
#     non_refundable_numbers: set[str] = set(nr_rows.scalars().all())
#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(
#             hdr, from_attributes=True
#         ).model_dump()
#         dto["payment_mode"] = normalise_payment_mode(pay_mode)

#         dto["is_refundable"] = (
#             hdr.billing_end_date == today
#             and hdr.status.lower() == "sales"
#             and hdr.payment is not None
#             and hdr.payment > 0
#             and hdr.transaction_number not in already_refunded
#             and hdr.transaction_number not in non_refundable_numbers
#             # 🚫  plus the original rule that the row itself must NOT be a refund record
#             and not (hdr.retrieved_from_receipt_number is not None and hdr.is_refund)
#         )

#         results.append(dto)

#     total_pages = (total + page_size - 1) // page_size

#     return {
#         "data": results,
#         "total": total,
#         "page": page,
#         "page_size": page_size,
#         "total_pages": total_pages,
#         "has_next": page < total_pages,
#         "filter_keys": [
#             {"channel": sorted(channels)},
#             {"payment_mode": sorted(pay_modes)},
#         ],
#     }


# @router.get(
#     "/get-transactions",
#     summary="List/search by tx-no / channel / payment_mode for THIS device only",
# )
# async def get_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     receipt_no: Optional[str] = Query(None, alias="receipt_no"),
#     bill_no: Optional[str] = Query(None, alias="bill_no"),
#     channel: Optional[str] = Query(None),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case-insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     page: int = Query(1, ge=1),
#     page_size: int = Query(5, ge=1, le=200),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     bill_date_obj = await get_billing_date(db)
#     billing_date = bill_date_obj["billing_date"]
#     # if isinstance(billing_date, datetime):
#     #     billing_date = billing_date.date()

#     # Fetch one row to compare
#     # sample_row = await db.execute(
#     #     select(TransactionHeader.billing_start_date)
#     #     .order_by(TransactionHeader.billing_start_date.desc())
#     #     .limit(1)
#     # )
#     # sample_date = sample_row.scalar()

#     # logging.warning(
#     #     "DEBUG: Comparing billing_start_date=%s (from DB) with billing_date=%s (from helper)",
#     #     sample_date,
#     #     billing_date,
#     # )
#     if mac_id is None:
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     # ── 0️⃣  build “non-refundable” tender list (static + TenderMaster.forfeit) ──
#     forfeit_rows = await db.scalars(
#         select(TenderMaster.tender_name).where(
#             TenderMaster.forfeit.is_not(None),
#             TenderMaster.forfeit != "",
#         )
#     )
#     forfeit_names = [n.lower() for n in forfeit_rows if n]
#     exclusion_names = set(n.lower() for n in NON_REFUNDABLE_TENDERS) | set(
#         forfeit_names
#     )

#     if exclusion_names:
#         nr_conditions = [
#             func.lower(TransactionPaymentEntry.tender_name).ilike(f"%{name}%")
#             for name in exclusion_names
#         ]
#         nr_rows = await db.execute(
#             select(TransactionPaymentEntry.unique_number)
#             .where(or_(*nr_conditions))
#             .distinct()
#         )
#         non_refundable_numbers: set[str] = set(nr_rows.scalars().all())
#     else:
#         non_refundable_numbers = set()

#     # ── payment aggregation sub-query (ignore “Change Returned”) ───────────────
#     EXCLUDE = "%change returned%"
#     pay_sub = (
#         select(
#             TransactionPaymentEntry.unique_number.label("txn_id"),
#             func.count(distinct(TransactionPaymentEntry.tender_name)).label("cnt"),
#             func.min(TransactionPaymentEntry.tender_name).label("single_name"),
#             func.string_agg(
#                 TransactionPaymentEntry.tender_name,
#                 literal_column("', '"),
#             ).label("all_names"),
#         )
#         .where(~func.lower(TransactionPaymentEntry.tender_name).ilike(EXCLUDE))
#         .group_by(TransactionPaymentEntry.unique_number)
#         .subquery()
#     )

#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, pay_sub.c.all_names),
#     )

#     # ── base statement (without pagination) ───────────────────────────────────
#     base_stmt = (
#         select(TransactionHeader, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeader.transaction_number,
#             isouter=True,
#         )
#         .where(TransactionHeader.status != "voided",
#             TransactionHeader.billing_start_date == billing_date
#         ))
#         # .where(TransactionHeader.mac_id == mac_id)  # enable for device-specific
    


#     # optional filters ---------------------------------------------------------
#     if bill_no:  # ← added
#         base_stmt = base_stmt.where(TransactionHeader.bill_no.ilike(f"%{bill_no}%"))
#     if receipt_no:  # ← added
#         base_stmt = base_stmt.where(TransactionHeader.receipt_no.ilike(f"%{receipt_no}%"))
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeader.transaction_number.ilike(f"%{transaction_no}%")
#         )
#         print(base_stmt)
#     if channel:
#         base_stmt = base_stmt.where(TransactionHeader.channel.ilike(f"%{channel}%"))
#     if payment_mode:
#         low = payment_mode.lower()
#         if low == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
#         else:
#             base_stmt = base_stmt.where(
#                 func.lower(pay_sub.c.all_names).ilike(f"%{low}%")
#             )

#     # ── gather filter-key values BEFORE pagination ----------------------------
#     filter_rows = await db.execute(
#         base_stmt.with_only_columns(
#             TransactionHeader.channel,
#             payment_mode_col.label("payment_mode"),
#         )
#     )
#     channels: set[str] = set()
#     pay_modes: set[str] = set()
#     for ch, pm in filter_rows.all():
#         if ch:
#             channels.add(ch)
#         if pm:
#             norm = normalise_payment_mode(pm)  # removes dups + 'Change Returned'
#             if not norm:
#                 continue
#             for name in (n.strip() for n in norm.split(",")):
#                 if name:
#                     pay_modes.add(name)

#     # ── total count for pagination meta ---------------------------------------
#     total = (
#         await db.execute(select(func.count()).select_from(base_stmt.subquery()))
#     ).scalar_one()

#     # ── apply pagination -------------------------------------------------------
#     offset = (page - 1) * page_size
#     paged_stmt = (
#         base_stmt.order_by(
#             TransactionHeader.billing_end_date.desc(),
#             TransactionHeader.billing_end_time.desc(),
#         )
#         .offset(offset)
#         .limit(page_size)
#     )
#     rows = await db.execute(paged_stmt)

#     # ── build row payloads -----------------------------------------------------
#     from datetime import datetime
#     import pytz
#     import logging

#     # Send our debug output to the console.
#     logging.basicConfig(level=logging.DEBUG)

#     today = datetime.now(pytz.timezone("Asia/Kolkata")).date()

#     # refunded numbers ---------------------------------------------------------
#     # refunded_numbers_rows = await db.execute(
#     #     select(TransactionHeader.retrieved_from_receipt_number).where(
#     #         TransactionHeader.is_refund == true(),
#     #         TransactionHeader.retrieved_from_receipt_number.is_not(None),
#     #     )
#     # )
#     # already_refunded: set[str] = set(refunded_numbers_rows.scalars().all())
#     refunded_pairs_rows = await db.execute(
#         select(
#             TransactionHeader.retrieved_from_receipt_number,
#             TransactionHeader.billing_end_date,
#         ).where(
#             TransactionHeader.is_refund == true(),
#             TransactionHeader.retrieved_from_receipt_number.is_not(None),
#         )
#     )
#     already_refunded: set[tuple[str, date]] = {
#         (r, d) for r, d in refunded_pairs_rows.all() if r and d
#     }

#     results = []
#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(
#             hdr, from_attributes=True
#         ).model_dump()
#         dto["payment_mode"] = normalise_payment_mode(pay_mode)
#         key = (hdr.receipt_no, hdr.billing_end_date)

#         checks: dict[str, bool] = {
#             "same_day": hdr.billing_end_date == billing_date,
#             "status_sales": hdr.status.lower() == "sales",
#             "has_payment": hdr.payment is not None and hdr.payment > 0,
#             "not_already_refunded": key not in already_refunded,
#             "not_non_refundable_tender": hdr.transaction_number
#             not in non_refundable_numbers,
#             "not_refund_receipt": not (
#                 hdr.retrieved_from_receipt_number is not None and hdr.is_refund
#             ),
#         }

#         is_refundable = all(checks.values())

#         # ➕ NEW key carrying the reason (empty if refundable) ------------------
#         if is_refundable:
#             dto["refund_reason"] = ""
#         else:
#             failing_reasons = [name for name, ok in checks.items() if not ok]
#             dto["refund_reason"] = ", ".join(failing_reasons)

#         # existing boolean flag remains exactly the same -----------------------
#         dto["is_refundable"] = is_refundable
#         results.append(dto)

#         # 🔊 DEBUG output -------------------------------------------------------
#         logging.debug(
#             "Txn %s refundability=%s | failures=%s",
#             hdr.transaction_number,
#             is_refundable,
#             dto["refund_reason"] or "None",
#         )

#     total_pages = (total + page_size - 1) // page_size

#     return {
#         "data": results,
#         "total": total,
#         "page": page,
#         "page_size": page_size,
#         "total_pages": total_pages,
#         "has_next": page < total_pages,
#         "filter_keys": [
#             {"channel": sorted(channels)},
#             {"payment_mode": sorted(pay_modes)},
#         ],
#     }



@router.get(
    "/get-transactions",
    summary="List/search by tx-no / channel / payment_mode for THIS device only",
)
async def get_transactions(
    transaction_no: Optional[str] = Query(None, alias="transaction_no"),
    receipt_no: Optional[str] = Query(None, alias="receipt_no"),
    bill_no: Optional[str] = Query(None, alias="bill_no"),
    channel: Optional[str] = Query(None, description="Comma-separated channels like DINE-IN,TAKEAWAY,KIOSK"),
    payment_mode: Optional[str] = Query(
        None, description="Tender name (partial, case-insensitive) or 'Multi'"
    ),
    mac_id: Optional[str] = Header(None, alias="Mac-Id"),
    page: int = Query(1, ge=1),
    page_size: int = Query(5, ge=1, le=200),
    db: AsyncSession = Depends(get_app_db),
):
    bill_date_obj = await get_billing_date(db)
    billing_date: date = bill_date_obj["billing_date"]

    if mac_id is None:
        raise HTTPException(400, detail="Missing Mac-Id header")

    channels: list[str] = []
    if channel:
        channels = [c.strip() for c in channel.split(",") if c.strip()]
    
    print("channels", channels)

    # ── 0️⃣ Build “non-refundable” tender list (static + TenderMaster.forfeit) ──
    forfeit_rows = await db.scalars(
        select(TenderMaster.tender_name).where(
            TenderMaster.forfeit.is_not(None),
            TenderMaster.forfeit != "",
        )
    )
    forfeit_names = [n.lower() for n in forfeit_rows if n]
    exclusion_names = set(n.lower() for n in NON_REFUNDABLE_TENDERS) | set(forfeit_names)

    if exclusion_names:
        nr_conditions = [
            func.lower(TransactionPaymentEntry.tender_name).ilike(f"%{name}%")
            for name in exclusion_names
        ]
        nr_rows = await db.execute(
            select(TransactionPaymentEntry.unique_number)
            .where(or_(*nr_conditions))
            .distinct()
        )
        non_refundable_numbers: set[str] = set(nr_rows.scalars().all())
    else:
        non_refundable_numbers = set()

    # ── 0️⃣➕ NEW: Build “non-refundable” channel set (ChannelMaster.Refundable = 0) ──
    ch_rows = await db.scalars(
        select(ChannelMaster.channel_code).where(ChannelMaster.is_refundable == literal(0))
    )
    non_refundable_channels: set[str] = { (c or "").strip().lower() for c in ch_rows.all() }

    # ── payment aggregation sub-query (ignore “Change Returned”) ───────────────
    EXCLUDE = "%change returned%"
    pay_sub = (
        select(
            TransactionPaymentEntry.unique_number.label("txn_id"),
            func.count(func.distinct(TransactionPaymentEntry.tender_name)).label("cnt"),
            func.min(TransactionPaymentEntry.tender_name).label("single_name"),
            func.string_agg(
                TransactionPaymentEntry.tender_name,
                literal_column("', '"),
            ).label("all_names"),
        )
        .where(~func.lower(TransactionPaymentEntry.tender_name).ilike(EXCLUDE))
        .group_by(TransactionPaymentEntry.unique_number)
        .subquery()
    )

    payment_mode_col = case(
        (pay_sub.c.cnt == 1, pay_sub.c.single_name),
        (pay_sub.c.cnt > 1, pay_sub.c.all_names),
    )

    # ── base statement (without pagination) ───────────────────────────────────
    base_stmt = (
        select(TransactionHeader, payment_mode_col.label("payment_mode"))
        .join(
            pay_sub,
            pay_sub.c.txn_id == TransactionHeader.transaction_number,
            isouter=True,
        )
        .where(
            TransactionHeader.status != "voided",
            TransactionHeader.billing_start_date == billing_date,
            # TransactionHeader.mac_id == mac_id,  # enable if you want device-specific
        )
    )

    # optional filters ---------------------------------------------------------
    # if bill_no:
    #     base_stmt = base_stmt.where(TransactionHeader.bill_no.ilike(f"%{bill_no}%"))
    if receipt_no:
        base_stmt = base_stmt.where(
            or_(
                TransactionHeader.receipt_no.ilike(f"%{receipt_no}%"),
                TransactionHeader.bill_no.ilike(f"%{receipt_no}%"),
            )
        )
    if transaction_no:
        base_stmt = base_stmt.where(
            TransactionHeader.transaction_number.ilike(f"%{transaction_no}%")
        )
    if channel:
        base_stmt = base_stmt.where(TransactionHeader.channel.in_(channels))
    if payment_mode:
        payment_modes = [pm.strip().lower() for pm in payment_mode.split(",") if pm.strip()]
    
        if "multi" in payment_modes:
            base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
        else:
            conditions = [
                func.lower(pay_sub.c.all_names).ilike(f"%{pm}%")
                for pm in payment_modes
            ]
            base_stmt = base_stmt.where(or_(*conditions))

    # ── gather filter-key values BEFORE pagination ----------------------------
    filter_rows = await db.execute(
        base_stmt.with_only_columns(
            TransactionHeader.channel,
            payment_mode_col.label("payment_mode"),
        )
    )
    channels: set[str] = set()
    pay_modes: set[str] = set()
    for ch, pm in filter_rows.all():
        if ch:
            channels.add(ch)
        if pm:
            norm = normalise_payment_mode(pm)  # removes dups + 'Change Returned'
            if not norm:
                continue
            for name in (n.strip() for n in norm.split(",")):
                if name:
                    pay_modes.add(name)

    # ── total count for pagination meta ---------------------------------------
    total = (
        await db.execute(select(func.count()).select_from(base_stmt.subquery()))
    ).scalar_one()

    # ── apply pagination -------------------------------------------------------
    offset = (page - 1) * page_size
    paged_stmt = (
        base_stmt.order_by(
            TransactionHeader.billing_end_date.desc(),
            TransactionHeader.billing_end_time.desc(),
        )
        .offset(offset)
        .limit(page_size)
    )
    rows = await db.execute(paged_stmt)

    # ── build row payloads -----------------------------------------------------
    logging.basicConfig(level=logging.DEBUG)
    logging.debug(
        "Non-refundable tenders: %s | Non-refundable channels: %s",
        sorted(exclusion_names) if exclusion_names else [],
        sorted(non_refundable_channels),
    )

    # pairs of (receipt_no, billing_end_date) that are already refunded
    refunded_pairs_rows = await db.execute(
        select(
            TransactionHeader.retrieved_from_receipt_number,
            TransactionHeader.billing_end_date,
        ).where(
            TransactionHeader.is_refund == True,  # true()
            TransactionHeader.retrieved_from_receipt_number.is_not(None),
        )
    )
    already_refunded: set[tuple[str, date]] = {
        (r, d) for r, d in refunded_pairs_rows.all() if r and d
    }

    results = []
    for hdr, pay_mode in rows.all():
        dto = TransactionHeaderOut.model_validate(
            hdr, from_attributes=True
        ).model_dump()
        dto["payment_mode"] = normalise_payment_mode(pay_mode)
        key = (hdr.receipt_no, hdr.billing_end_date)

        # ── NEW: channel refundability check ----------------------------------
        channel_code_norm = (hdr.channel or "").strip().lower()
        channel_is_non_refundable = channel_code_norm in non_refundable_channels

        checks: dict[str, bool] = {
            "same_day": hdr.billing_end_date == billing_date,
            "status_sales": hdr.status.lower() == "sales",
            "has_payment": hdr.payment is not None and hdr.payment > 0,
            "not_already_refunded": key not in already_refunded,
            "not_non_refundable_tender": hdr.transaction_number not in non_refundable_numbers,
            "not_refund_receipt": not (
                hdr.retrieved_from_receipt_number is not None and hdr.is_refund
            ),
            # NEW: pass only if channel is NOT in the non-refundable list
            "not_non_refundable_channel": not channel_is_non_refundable,
        }

        is_refundable = all(checks.values())

        # reason text -----------------------------------------------------------
        if is_refundable:
            dto["refund_reason"] = ""
        else:
            failing_reasons = [name for name, ok in checks.items() if not ok]
            dto["refund_reason"] = ", ".join(failing_reasons)

        # flag -----------------------------------------------------------------
        dto["is_refundable"] = is_refundable
        results.append(dto)

        # 🔊 DEBUG output -------------------------------------------------------
        if channel_is_non_refundable:
            logging.debug(
                "Txn %s marked NON-REFUNDABLE due to channel '%s' flagged Refundable=0 in ChannelMaster.",
                hdr.transaction_number, hdr.channel
            )
        logging.debug(
            "Txn %s refundability=%s | failures=%s",
            hdr.transaction_number,
            is_refundable,
            dto["refund_reason"] or "None",
        )

    total_pages = (total + page_size - 1) // page_size

    return {
        "data": results,
        "total": total,
        "page": page,
        "page_size": page_size,
        "total_pages": total_pages,
        "has_next": page < total_pages,
        "filter_keys": [
            {"channel": sorted(channels)},
            {"payment_mode": sorted(pay_modes)},
        ],
    }

# @router.get(
#     "/get-transactions",
#     summary="List/search by tx-no / channel / payment_mode for THIS device only",
# )
# async def get_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     receipt_no: Optional[str] = Query(None, alias="receipt_no"),
#     bill_no: Optional[str] = Query(None, alias="bill_no"),
#     channel: Optional[str] = Query(None),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case-insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     page: int = Query(1, ge=1),
#     page_size: int = Query(5, ge=1, le=200),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     from datetime import datetime, date
#     import pytz

#     bill_date_obj = await get_billing_date(db)
#     billing_date = bill_date_obj["billing_date"]

#     if mac_id is None:
#         print("[get-transactions] ❌ Missing Mac-Id header")
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     print(
#         f"[get-transactions] ▶️ params | txn={transaction_no} "
#         f"| bill_no={bill_no} | receipt_no={receipt_no} "
#         f"| channel={channel} | payment_mode={payment_mode} "
#         f"| page={page} | size={page_size} | business_date={billing_date}"
#     )

#     # ── 0️⃣ Build “non-refundable” tender list (static + TenderMaster.forfeit) ──
#     forfeit_rows = await db.scalars(
#         select(TenderMaster.tender_name).where(
#             TenderMaster.forfeit.is_not(None),
#             TenderMaster.forfeit != "",
#         )
#     )
#     forfeit_names = [n.lower() for n in forfeit_rows if n]
#     exclusion_names = set(n.lower() for n in NON_REFUNDABLE_TENDERS) | set(forfeit_names)
#     print(f"[get-transactions] non-refundable tender names = {sorted(exclusion_names)}")

#     if exclusion_names:
#         nr_conditions = [
#             func.lower(TransactionPaymentEntry.tender_name).ilike(f"%{name}%")
#             for name in exclusion_names
#         ]
#         nr_rows = await db.execute(
#             select(TransactionPaymentEntry.unique_number)
#             .where(or_(*nr_conditions))
#             .distinct()
#         )
#         non_refundable_numbers: set[str] = set(nr_rows.scalars().all())
#     else:
#         non_refundable_numbers = set()
#     print(f"[get-transactions] non_refundable_numbers count = {len(non_refundable_numbers)}")

#     # ── payment aggregation sub-query (ignore “Change Returned”) ───────────────
#     EXCLUDE = "%change returned%"
#     pay_sub = (
#         select(
#             TransactionPaymentEntry.unique_number.label("txn_id"),
#             func.count(distinct(TransactionPaymentEntry.tender_name)).label("cnt"),
#             func.min(TransactionPaymentEntry.tender_name).label("single_name"),
#             func.string_agg(
#                 TransactionPaymentEntry.tender_name,
#                 literal_column("', '"),
#             ).label("all_names"),
#         )
#         .where(~func.lower(TransactionPaymentEntry.tender_name).ilike(EXCLUDE))
#         .group_by(TransactionPaymentEntry.unique_number)
#         .subquery()
#     )

#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, pay_sub.c.all_names),
#     )

#     # ── base statement (without pagination) ───────────────────────────────────
#     base_stmt = (
#         select(TransactionHeader, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeader.transaction_number,
#             isouter=True,
#         )
#         .where(
#             TransactionHeader.status != "voided",
#             TransactionHeader.billing_start_date == billing_date,
#         )
#     )
#     if bill_no:
#         base_stmt = base_stmt.where(TransactionHeader.bill_no.ilike(f"%{bill_no}%"))
#     if receipt_no:
#         base_stmt = base_stmt.where(TransactionHeader.receipt_no.ilike(f"%{receipt_no}%"))
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeader.transaction_number.ilike(f"%{transaction_no}%")
#         )
#     if channel:
#         base_stmt = base_stmt.where(TransactionHeader.channel.ilike(f"%{channel}%"))
#     if payment_mode:
#         low = payment_mode.lower()
#         if low == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
#         else:
#             base_stmt = base_stmt.where(func.lower(pay_sub.c.all_names).ilike(f"%{low}%"))

#     # --- DEBUG: show compiled SQL with literal values, if possible ------------
#     try:
#         dialect = getattr(getattr(db, "bind", None), "dialect", None)
#         if dialect is None:
#             from sqlalchemy.dialects import mssql
#             dialect = mssql.dialect()
#         sql_text = base_stmt.compile(dialect=dialect, compile_kwargs={"literal_binds": True})
#         print(f"[get-transactions] SQL(base_stmt) = {sql_text}")
#     except Exception as e:
#         print(f"[get-transactions] SQL compile failed: {e}")

#     # --- DEBUG: explain why the specific txn would fail filters ----------------
#     if transaction_no:
#         hdr = (
#             await db.execute(
#                 select(TransactionHeader).where(
#                     TransactionHeader.transaction_number == transaction_no
#                 )
#             )
#         ).scalar_one_or_none()

#         if hdr is None:
#             print(f"[get-transactions] txn={transaction_no} ❌ not found in header at all")
#         else:
#             status_ok = (hdr.status or "").lower() != "voided"
#             date_ok = hdr.billing_start_date == billing_date

#             if channel is not None:
#                 channel_ok = (hdr.channel is not None) and (
#                     channel.lower() in hdr.channel.lower()
#                 )
#             else:
#                 channel_ok = True

#             if bill_no is not None:
#                 bill_ok = (hdr.bill_no is not None) and (
#                     bill_no.lower() in hdr.bill_no.lower()
#                 )
#             else:
#                 bill_ok = True

#             if receipt_no is not None:
#                 rcpt_ok = (hdr.receipt_no is not None) and (
#                     receipt_no.lower() in hdr.receipt_no.lower()
#                 )
#             else:
#                 rcpt_ok = True

#             pay_names_q = await db.scalars(
#                 select(TransactionPaymentEntry.tender_name).where(
#                     TransactionPaymentEntry.unique_number == hdr.transaction_number,
#                     ~func.lower(TransactionPaymentEntry.tender_name).ilike(EXCLUDE),
#                 )
#             )
#             names = [n for n in pay_names_q if n]
#             distinct_cnt = len({n.lower() for n in names})
#             if payment_mode:
#                 low = payment_mode.lower()
#                 if low == "multi":
#                     pm_ok = distinct_cnt > 1
#                 else:
#                     all_names = ", ".join(names) if names else ""
#                     pm_ok = bool(all_names) and (low in all_names.lower())
#             else:
#                 pm_ok = True

#             failed = []
#             if not status_ok:
#                 failed.append("status_is_voided")
#             if not date_ok:
#                 failed.append("billing_start_date_mismatch")
#             if not channel_ok:
#                 failed.append("channel_filter_mismatch")
#             if not bill_ok:
#                 failed.append("bill_no_filter_mismatch_or_null")
#             if not rcpt_ok:
#                 failed.append("receipt_no_filter_mismatch_or_null")
#             if not pm_ok:
#                 failed.append("payment_mode_filter_mismatch")

#             print(
#                 f"[get-transactions] txn={transaction_no} "
#                 f"| exists=True | status_ok={status_ok} | date_ok={date_ok} "
#                 f"| channel_ok={channel_ok} | bill_ok={bill_ok} | rcpt_ok={rcpt_ok} "
#                 f"| pay_ok={pm_ok} | reasons={failed or 'None'} "
#                 f"| payments={names} | distinct_cnt={distinct_cnt} "
#                 f"| hdr.status={hdr.status} | hdr.channel={hdr.channel} "
#                 f"| hdr.bill_no={hdr.bill_no} | hdr.receipt_no={hdr.receipt_no} "
#                 f"| hdr.billing_start_date={hdr.billing_start_date}"
#             )

#     # ── gather filter-key values BEFORE pagination ----------------------------
#     filter_rows = await db.execute(
#         base_stmt.with_only_columns(
#             TransactionHeader.channel,
#             payment_mode_col.label("payment_mode"),
#         )
#     )
#     channels: set[str] = set()
#     pay_modes: set[str] = set()
#     for ch, pm in filter_rows.all():
#         if ch:
#             channels.add(ch)
#         if pm:
#             norm = normalise_payment_mode(pm)  # removes dups + 'Change Returned'
#             if not norm:
#                 continue
#             for name in (n.strip() for n in norm.split(",")):
#                 if name:
#                     pay_modes.add(name)
#     print(
#         f"[get-transactions] filter_keys | channels={sorted(channels)} "
#         f"| payment_modes={sorted(pay_modes)}"
#     )

#     # ── total count for pagination meta ---------------------------------------
#     total = (await db.execute(select(func.count()).select_from(base_stmt.subquery()))).scalar_one()
#     print(f"[get-transactions] total matching rows (pre-page) = {total}")

#     # ── apply pagination -------------------------------------------------------
#     offset = (page - 1) * page_size
#     paged_stmt = (
#         base_stmt.order_by(
#             TransactionHeader.billing_end_date.desc(),
#             TransactionHeader.billing_end_time.desc(),
#         )
#         .offset(offset)
#         .limit(page_size)
#     )
#     print(f"[get-transactions] paging | page={page} size={page_size} offset={offset}")

#     rows = await db.execute(paged_stmt)

#     # ── build row payloads -----------------------------------------------------
#     today = datetime.now(pytz.timezone("Asia/Kolkata")).date()

#     refunded_pairs_rows = await db.execute(
#         select(
#             TransactionHeader.retrieved_from_receipt_number,
#             TransactionHeader.billing_end_date,
#         ).where(
#             TransactionHeader.is_refund == true(),
#             TransactionHeader.retrieved_from_receipt_number.is_not(None),
#         )
#     )
#     already_refunded: set[tuple[str, date]] = {
#         (r, d) for r, d in refunded_pairs_rows.all() if r and d
#     }
#     print(f"[get-transactions] already_refunded count = {len(already_refunded)}")

#     results = []
#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(hdr, from_attributes=True).model_dump()
#         dto["payment_mode"] = normalise_payment_mode(pay_mode)
#         key = (hdr.receipt_no, hdr.billing_end_date)

#         checks: dict[str, bool] = {
#             "same_day": hdr.billing_end_date == billing_date,
#             "status_sales": hdr.status.lower() == "sales",
#             "has_payment": hdr.payment is not None and hdr.payment > 0,
#             "not_already_refunded": key not in already_refunded,
#             "not_non_refundable_tender": hdr.transaction_number not in non_refundable_numbers,
#             "not_refund_receipt": not (
#                 hdr.retrieved_from_receipt_number is not None and hdr.is_refund
#             ),
#         }
#         is_refundable = all(checks.values())
#         dto["refund_reason"] = "" if is_refundable else ", ".join([k for k, ok in checks.items() if not ok])
#         dto["is_refundable"] = is_refundable
#         results.append(dto)

#         print(
#             f"[get-transactions] row txn={hdr.transaction_number} | refundable={is_refundable} "
#             f"| fail_reasons={dto['refund_reason'] or 'None'} | pay_mode={dto['payment_mode']}"
#         )

#     total_pages = (total + page_size - 1) // page_size

#     resp = {
#         "data": results,
#         "total": total,
#         "page": page,
#         "page_size": page_size,
#         "total_pages": total_pages,
#         "has_next": page < total_pages,
#         "filter_keys": [
#             {"channel": sorted(channels)},
#             {"payment_mode": sorted(pay_modes)},
#         ],
#     }
#     print(
#         f"[get-transactions] ✅ done | returned={len(results)} "
#         f"| page/total_pages={page}/{total_pages} | has_next={resp['has_next']}"
#     )
#     return resp


# @router.get(
#     "/get-kiosk-transactions",
#     summary="Kiosk DI / Kiosk TA: list‑search by tx‑no / payment_mode for THIS device only",
# )
# async def get_kiosk_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     bill_no: Optional[str] = Query(None, alias="bill_no"),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case‑insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     page: int = Query(1, ge=1),
#     page_size: int = Query(5, ge=1, le=200),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     if mac_id is None:
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     # ── 0️⃣  build non‑refundable tender list ────────────────────────────────
#     forfeit_rows = await db.scalars(
#         select(TenderMaster.tender_name).where(
#             TenderMaster.forfeit.is_not(None),
#             TenderMaster.forfeit != "",
#         )
#     )
#     exclusion_names: Set[str] = {
#         *(n.lower() for n in NON_REFUNDABLE_TENDERS),
#         *(n.lower() for n in forfeit_rows if n),
#     }

#     if exclusion_names:
#         nr_conditions = [
#             func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(f"%{name}%")
#             for name in exclusion_names
#         ]
#         nr_rows = await db.execute(
#             select(TransactionPaymentEntryPosBilling.unique_number)
#             .where(or_(*nr_conditions))
#             .distinct()
#         )
#         non_refundable_numbers: Set[str] = set(nr_rows.scalars().all())
#     else:
#         non_refundable_numbers = set()

#     # ── payment aggregation sub‑query (ignore “Change Returned”) ─────────────
#     EXCLUDE = "%change returned%"
#     pay_sub = (
#         select(
#             TransactionPaymentEntryPosBilling.unique_number.label("txn_id"),
#             func.count(distinct(TransactionPaymentEntryPosBilling.tender_name)).label(
#                 "cnt"
#             ),
#             func.min(TransactionPaymentEntryPosBilling.tender_name).label(
#                 "single_name"
#             ),
#             func.string_agg(
#                 TransactionPaymentEntryPosBilling.tender_name,
#                 literal_column("', '"),
#             ).label("all_names"),
#         )
#         .where(
#             ~func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(EXCLUDE)
#         )
#         .group_by(TransactionPaymentEntryPosBilling.unique_number)
#         .subquery()
#     )

#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, pay_sub.c.all_names),
#     )

#     # ── base statement (without pagination) ─────────────────────────────────
#     base_stmt = (
#         select(TransactionHeaderPosBilling, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeaderPosBilling.transaction_number,
#             isouter=True,
#         )
#         .where(
#             TransactionHeaderPosBilling.status != "voided",
#             TransactionHeaderPosBilling.channel.in_(KIOSK_CHANNELS),  # ← kiosk only
#             # .where(TransactionHeaderPosBilling.mac_id == mac_id)     # enable if needed
#         )
#     )

#     # Optional filters ───────────────────────────────────────────────────────
#     if bill_no:
#         base_stmt = base_stmt.where(
#             TransactionHeaderPosBilling.bill_no.ilike(f"%{bill_no}%")
#         )
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeaderPosBilling.transaction_number.ilike(f"%{transaction_no}%")
#         )
#     if payment_mode:
#         low = payment_mode.lower()
#         if low == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
#         else:
#             base_stmt = base_stmt.where(
#                 func.lower(pay_sub.c.all_names).ilike(f"%{low}%")
#             )

#     # ── collect filter‑key values BEFORE pagination ─────────────────────────
#     filter_rows = await db.execute(
#         base_stmt.with_only_columns(
#             TransactionHeaderPosBilling.channel,
#             payment_mode_col.label("payment_mode"),
#         )
#     )
#     channels: Set[str] = set()
#     pay_modes: Set[str] = set()
#     for ch, pm in filter_rows.all():
#         if ch:
#             channels.add(ch)
#         if pm:
#             norm = normalise_payment_mode(pm)
#             if not norm:
#                 continue
#             for name in (n.strip() for n in norm.split(",")):
#                 if name:
#                     pay_modes.add(name)

#     # ── total count for pagination meta ─────────────────────────────────────
#     total = (
#         await db.execute(select(func.count()).select_from(base_stmt.subquery()))
#     ).scalar_one()

#     # ── apply pagination ────────────────────────────────────────────────────
#     offset = (page - 1) * page_size
#     paged_stmt = (
#         base_stmt.order_by(
#             TransactionHeaderPosBilling.billing_end_date.desc(),
#             TransactionHeaderPosBilling.billing_end_time.desc(),
#         )
#         .offset(offset)
#         .limit(page_size)
#     )
#     rows = await db.execute(paged_stmt)

#     # ── refund tracking sets ────────────────────────────────────────────────
#     refunded_pairs_rows = await db.execute(
#         select(
#             TransactionHeader.retrieved_from_receipt_number,
#             TransactionHeader.billing_end_date,
#         ).where(
#             TransactionHeader.is_refund == true(),
#             TransactionHeader.retrieved_from_receipt_number.is_not(None),
#         )
#     )
#     already_refunded: Set[Tuple[str, date]] = {
#         (r, d) for r, d in refunded_pairs_rows.all() if r and d
#     }

#     # ── build row payloads ──────────────────────────────────────────────────
#     today = datetime.now(pytz.timezone("Asia/Kolkata")).date()
#     results: List[Dict[str, Any]] = []

#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(
#             hdr, from_attributes=True
#         ).model_dump()
#         dto["payment_mode"] = normalise_payment_mode(pay_mode)

#         key = (hdr.receipt_no, hdr.billing_end_date)
#         dto["is_refundable"] = (
#             hdr.billing_end_date == today
#             and hdr.status.lower() == "sales"
#             and hdr.payment is not None
#             and hdr.payment > 0
#             and key not in already_refunded
#             and hdr.transaction_number not in non_refundable_numbers
#             and not (hdr.retrieved_from_receipt_number is not None and hdr.is_refund)
#         )
#         results.append(dto)

#     total_pages = (total + page_size - 1) // page_size

#     return {
#         "data": results,
#         "total": total,
#         "page": page,
#         "page_size": page_size,
#         "total_pages": total_pages,
#         "has_next": page < total_pages,
#         "filter_keys": [
#             {"channel": sorted(channels)},  # will always be the two kiosk values
#             {"payment_mode": sorted(pay_modes)},
#         ],
#     }


@router.get(
    "/get-kiosk-transactions",
    summary="Kiosk DI / Kiosk TA: list‑search by tx‑no / payment_mode for THIS device only",
)
async def get_kiosk_transactions(
    channel: str = Query(None, alias="channel"),
    transaction_no: Optional[str] = Query(None, alias="transaction_no"),
    receipt_no: Optional[str] = Query(None, alias="receipt_no"),
    # bill_no: Optional[str] = Query(None, alias="bill_no"),
    bill_no: Annotated[
    Optional[str],
    Query(alias="bill_no", min_length=1, pattern=r".*\S.*")
] = None,
    payment_mode: Optional[str] = Query(
        None, description="Tender name (partial, case‑insensitive) or 'Multi'"
    ),
    mac_id: Optional[str] = Header(None, alias="Mac-Id"),
    db: AsyncSession = Depends(get_app_db),  # 🞆 page + page_size gone
):
    # ── NEW: determine “default” business day ────────────────────────────────
    # bill_date_obj = await get_billing_date(db)
    # billing_date = bill_date_obj["billing_date"]

    # After getting billing_date
    # channel=channel
    if not channel:
        raise HTTPException(400, detail="Channel parameter is required")

    if channel.upper() not in KIOSK_CHANNELS:
        raise HTTPException(400, detail="Incorrect Channel requested")

    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]
    if isinstance(billing_date, datetime):
        billing_date = billing_date.date()

    # Fetch one row to compare
    sample_row = await db.execute(
        select(TransactionHeaderPosBilling.billing_start_date)
        .order_by(TransactionHeaderPosBilling.billing_start_date.desc())
        .limit(1)
    )
    sample_date = sample_row.scalar()

    logging.warning(
        "DEBUG: Comparing billing_start_date=%s (from DB) with billing_date=%s (from helper)",
        sample_date,
        billing_date,
    )

    if mac_id is None:
        raise HTTPException(400, detail="Missing Mac-Id header")

    # ── 0️⃣  build non‑refundable tender list ────────────────────────────────
    forfeit_rows = await db.scalars(
        select(TenderMaster.tender_name).where(
            TenderMaster.forfeit.is_not(None),
            TenderMaster.forfeit != "",
        )
    )
    exclusion_names: Set[str] = {
        *(n.lower() for n in NON_REFUNDABLE_TENDERS),
        *(n.lower() for n in forfeit_rows if n),
    }

    if exclusion_names:
        nr_conditions = [
            func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(f"%{name}%")
            for name in exclusion_names
        ]
        nr_rows = await db.execute(
            select(TransactionPaymentEntryPosBilling.unique_number)
            .where(or_(*nr_conditions))
            .distinct()
        )
        non_refundable_numbers: Set[str] = set(nr_rows.scalars().all())
    else:
        non_refundable_numbers = set()

    # ── payment aggregation sub‑query (ignore “Change Returned”) ─────────────
    EXCLUDE = "%change returned%"
    pay_sub = (
        select(
            TransactionPaymentEntryPosBilling.unique_number.label("txn_id"),
            func.count(distinct(TransactionPaymentEntryPosBilling.tender_name)).label(
                "cnt"
            ),
            func.min(TransactionPaymentEntryPosBilling.tender_name).label(
                "single_name"
            ),
            func.string_agg(
                TransactionPaymentEntryPosBilling.tender_name,
                literal_column("', '"),
            ).label("all_names"),
        )
        .where(
            ~func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(EXCLUDE)
        )
        .group_by(TransactionPaymentEntryPosBilling.unique_number)
        .subquery()
    )

    payment_mode_col = case(
        (pay_sub.c.cnt == 1, pay_sub.c.single_name),
        (pay_sub.c.cnt > 1, pay_sub.c.all_names),
    )

    # ── base statement (no pagination, just ordering) ───────────────────────
    base_stmt = (
        select(TransactionHeaderPosBilling, payment_mode_col.label("payment_mode"))
        .join(
            pay_sub,
            pay_sub.c.txn_id == TransactionHeaderPosBilling.transaction_number,
            isouter=True,
        )
        .where(
            TransactionHeaderPosBilling.status != "voided",
            TransactionHeaderPosBilling.channel == channel,
            TransactionHeaderPosBilling.billing_start_date == billing_date  # kiosk only
            # .where(TransactionHeaderPosBilling.mac_id == mac_id)     # enable if needed
        )
    )

    # ── Day filter: apply only when bill_no is absent ───────────────────────
    # if bill_no is None:  # ← “if and only if” bill_no controls the scope
    #     base_stmt = base_stmt.where(
    #         TransactionHeaderPosBilling.billing_start_date == billing_date
    #     )

    # Optional filters ───────────────────────────────────────────────────────
    if bill_no:
        base_stmt = base_stmt.where(
            TransactionHeaderPosBilling.bill_no.ilike(f"%{bill_no}%")
        )
    if receipt_no:
        base_stmt = base_stmt.where(
            TransactionHeaderPosBilling.receipt_no.ilike(f"%{receipt_no}%")
        )
    if transaction_no:
        base_stmt = base_stmt.where(
            TransactionHeaderPosBilling.transaction_number.ilike(f"%{transaction_no}%")
        )
    if payment_mode:
        low = payment_mode.lower()
        if low == "multi":
            base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
        else:
            base_stmt = base_stmt.where(
                func.lower(pay_sub.c.all_names).ilike(f"%{low}%")
            )

    # ── collect filter‑key values (same as before) ──────────────────────────
    filter_rows = await db.execute(
        base_stmt.with_only_columns(
            TransactionHeaderPosBilling.channel,
            payment_mode_col.label("payment_mode"),
        )
    )
    channels: Set[str] = set()
    pay_modes: Set[str] = set()
    for ch, pm in filter_rows.all():
        if ch:
            channels.add(ch)
        if pm:
            norm = normalise_payment_mode(pm)
            if not norm:
                continue
            for name in (n.strip() for n in norm.split(",")):
                if name:
                    pay_modes.add(name)

    # ── execute final query (ALL rows, ordered) ────────────────────────────
    if bill_no is not None:
        # bill search ⇒ show latest bills first across ALL days
        order_cols = [
            TransactionHeaderPosBilling.billing_start_date.desc(),
            TransactionHeaderPosBilling.billing_start_time.desc(),
        ]
    else:
        # default listing ⇒ single‑day view, latest ➜ earliest within the day
        order_cols = [TransactionHeaderPosBilling.billing_start_time.desc()]

    full_stmt = base_stmt.order_by(*order_cols)
    rows = await db.execute(full_stmt)


    # NEW*******************************************************
    # Cache fetched rows once
    all_rows = rows.all()

    WEB_CHANNELS: set[str] = {"WEB-TAKE", "WEB DINE-IN"}

    # Collect (unique_number, receipt_no) pairs only for WEB channels
    web_pairs: list[tuple[str, str]] = []
    for hdr, _pm in all_rows:
        if hdr.channel in WEB_CHANNELS and hdr.transaction_number and hdr.receipt_no:
            web_pairs.append((hdr.transaction_number, hdr.receipt_no))

    # Build a map: (unique_number, external_order_id) -> (first_name, last_name, phone)
    order_serv_map: dict[tuple[str, str], tuple[str | None, str | None, str | None]] = {}

    if web_pairs:
        # Create a SQL VALUES table to JOIN on (SQL Server-compatible)
        vals = values(
            column("unique_number", String(50)),
            column("external_order_id", String(18)),
        ).data(web_pairs).alias("v")

        stag_q = (
            select(
                OrderServStagHeader.unique_number,
                OrderServStagHeader.external_order_id,
                OrderServStagHeader.first_name,
                OrderServStagHeader.last_name,
                OrderServStagHeader.cust_phone_no,
            )
            .select_from(OrderServStagHeader)
            .join(
                vals,
                and_(
                    OrderServStagHeader.unique_number == vals.c.unique_number,
                    OrderServStagHeader.external_order_id == vals.c.external_order_id,
                )
            )
        )
        stag_rows = await db.execute(stag_q)
        for u, ext, first, last, phone in stag_rows.all():
            order_serv_map[(u, ext)] = (first, last, phone)

    # ── refund tracking sets (unchanged) ────────────────────────────────────
    refunded_pairs_rows = await db.execute(
        select(
            TransactionHeader.retrieved_from_receipt_number,
            TransactionHeader.billing_end_date,
        ).where(
            TransactionHeader.is_refund == true(),
            TransactionHeader.retrieved_from_receipt_number.is_not(None),
        )
    )
    already_refunded: Set[Tuple[str, date]] = {
        (r, d) for r, d in refunded_pairs_rows.all() if r and d
    }

    # ── build response list ────────────────────────────────────────────────
    today = datetime.now(pytz.timezone("Asia/Kolkata")).date()
    results: List[Dict[str, Any]] = []

    for hdr, pay_mode in all_rows:
        dto = TransactionHeaderOut.model_validate(hdr, from_attributes=True).model_dump()
        dto["payment_mode"] = normalise_payment_mode(pay_mode)

        key = (hdr.receipt_no, hdr.billing_end_date)
        dto["is_refundable"] = (
            hdr.billing_end_date == today
            and hdr.status.lower() == "sales"
            and hdr.payment is not None
            and hdr.payment > 0
            and key not in already_refunded
            and hdr.transaction_number not in non_refundable_numbers
        )

        # Always include the keys; fill only for WEB channels
        # dto["customer_name"] = None
        # dto["customer_phone"] = None

        # if hdr.channel in WEB_CHANNELS:
        #     lookup_key = (hdr.transaction_number, hdr.receipt_no)
        #     first, last, phone = order_serv_map.get(lookup_key, (None, None, None))
        #     raw_name = f"{(first or '').strip()} {(last or '').strip()}".strip() or None
        #     dto["customer_name"] = mask_alternate(raw_name) if raw_name else None
        #     dto["customer_phone"] = mask_phone_keep_last4(phone) if phone else None

        dto["customer_name"] = "-"
        dto["customer_phone"] = "-"

        if hdr.channel in WEB_CHANNELS:
            lookup_key = (hdr.transaction_number, hdr.receipt_no)
            first, last, phone = order_serv_map.get(lookup_key, (None, None, None))

            raw_name = f"{(first or '').strip()} {(last or '').strip()}".strip() or None

            masked_name = mask_alternate(raw_name) if raw_name else None
            masked_phone = mask_phone_keep_last4(phone) if phone else None

            # If either is None/empty, show "-"
            dto["customer_name"] = masked_name or "-"
            dto["customer_phone"] = masked_phone or "-"

        results.append(dto)

    return {
        "data": results,
        "filter_keys": [
            {"channel": sorted(channels)},
            {"payment_mode": sorted(pay_modes)},
        ],
    }


# logger = logging.getLogger(__name__)  # configure elsewhere (e.g. at app start)


# # ─────────────────────────────────────────────────────────────────────────────
# @router.get(
#     "/get-kiosk-transactions",
#     summary="Kiosk DI / Kiosk TA: list‑search by tx‑no / payment_mode for THIS device only",
# )
# async def get_kiosk_transactions(
#     transaction_no: Optional[str] = Query(None, alias="transaction_no"),
#     bill_no: Optional[str] = Query(None, alias="bill_no"),
#     payment_mode: Optional[str] = Query(
#         None, description="Tender name (partial, case‑insensitive) or 'Multi'"
#     ),
#     mac_id: Optional[str] = Header(None, alias="Mac-Id"),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     # ── 1️⃣  business‑day value (once!) ─────────────────────────────────────
#     bill_date_obj = await get_billing_date(db)
#     billing_date = bill_date_obj["billing_date"]
#     if isinstance(billing_date, datetime):
#         billing_date = billing_date.date()

#     logger.warning("DEBUG: helper returned billing_date = %s", billing_date)

#     # ── 2️⃣  quick row counts to locate the choke‑point ─────────────────────
#     #   A: rows for that date, no other filters
#     row_cnt_date = await db.scalar(
#         select(func.count())
#         .select_from(TransactionHeaderPosBilling)
#         .where(TransactionHeaderPosBilling.billing_start_date == billing_date)
#     )
#     logger.warning(
#         "DEBUG A → rows with billing_start_date == %s : %s", billing_date, row_cnt_date
#     )

#     #   distinct channels present that day
#     chan_row = await db.execute(
#         select(TransactionHeaderPosBilling.channel)
#         .where(TransactionHeaderPosBilling.billing_start_date == billing_date)
#         .distinct()
#     )
#     logger.warning("DEBUG channels on %s → %s", billing_date, chan_row.scalars().all())

#     #   B: rows for that date + kiosk channels
#     upper_channels = tuple(ch.upper() for ch in KIOSK_CHANNELS)
#     row_cnt_date_kiosk = await db.scalar(
#         select(func.count())
#         .select_from(TransactionHeaderPosBilling)
#         .where(
#             TransactionHeaderPosBilling.billing_start_date == billing_date,
#             func.upper(TransactionHeaderPosBilling.channel).in_(upper_channels),
#         )
#     )
#     logger.warning("DEBUG B → rows date+channel filter : %s", row_cnt_date_kiosk)

#     #   C: rows for that date + kiosk channels + status!='voided'
#     row_cnt_full_filter = await db.scalar(
#         select(func.count())
#         .select_from(TransactionHeaderPosBilling)
#         .where(
#             TransactionHeaderPosBilling.billing_start_date == billing_date,
#             func.upper(TransactionHeaderPosBilling.channel).in_(upper_channels),
#             TransactionHeaderPosBilling.status != "voided",
#         )
#     )
#     logger.warning("DEBUG C → rows after status!='voided' : %s", row_cnt_full_filter)

#     # ── 3️⃣  request‑level validations ─────────────────────────────────────
#     if mac_id is None:
#         raise HTTPException(400, detail="Missing Mac-Id header")

#     # ── 4️⃣  build non‑refundable tender set (unchanged) ────────────────────
#     forfeit_rows = await db.scalars(
#         select(TenderMaster.tender_name).where(
#             TenderMaster.forfeit.is_not(None),
#             TenderMaster.forfeit != "",
#         )
#     )
#     exclusion_names: Set[str] = {
#         *(n.lower() for n in NON_REFUNDABLE_TENDERS),
#         *(n.lower() for n in forfeit_rows if n),
#     }

#     if exclusion_names:
#         nr_conditions = [
#             func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(f"%{name}%")
#             for name in exclusion_names
#         ]
#         nr_rows = await db.execute(
#             select(TransactionPaymentEntryPosBilling.unique_number)
#             .where(or_(*nr_conditions))
#             .distinct()
#         )
#         non_refundable_numbers: Set[str] = set(nr_rows.scalars().all())
#     else:
#         non_refundable_numbers = set()

#     # ── 5️⃣  payment‑mode aggregation subquery (unchanged) ──────────────────
#     EXCLUDE = "%change returned%"
#     pay_sub = (
#         select(
#             TransactionPaymentEntryPosBilling.unique_number.label("txn_id"),
#             func.count(distinct(TransactionPaymentEntryPosBilling.tender_name)).label(
#                 "cnt"
#             ),
#             func.min(TransactionPaymentEntryPosBilling.tender_name).label(
#                 "single_name"
#             ),
#             func.string_agg(
#                 TransactionPaymentEntryPosBilling.tender_name,
#                 literal_column("', '"),
#             ).label("all_names"),
#         )
#         .where(
#             ~func.lower(TransactionPaymentEntryPosBilling.tender_name).ilike(EXCLUDE)
#         )
#         .group_by(TransactionPaymentEntryPosBilling.unique_number)
#         .subquery()
#     )

#     payment_mode_col = case(
#         (pay_sub.c.cnt == 1, pay_sub.c.single_name),
#         (pay_sub.c.cnt > 1, pay_sub.c.all_names),
#     )

#     # ── 6️⃣  base query (status & kiosk filter made case‑insensitive) ───────
#     base_stmt = (
#         select(TransactionHeaderPosBilling, payment_mode_col.label("payment_mode"))
#         .join(
#             pay_sub,
#             pay_sub.c.txn_id == TransactionHeaderPosBilling.transaction_number,
#             isouter=True,
#         )
#         .where(
#             TransactionHeaderPosBilling.status != "voided",
#             func.upper(TransactionHeaderPosBilling.channel).in_(upper_channels),
#         )
#     )

#     # ── 7️⃣  date filter only when bill_no absent ───────────────────────────
#     if bill_no is None:
#         base_stmt = base_stmt.where(
#             TransactionHeaderPosBilling.billing_start_date == billing_date
#         )

#     # ── 8️⃣  optional filters ------------------------------------------------
#     if bill_no:
#         base_stmt = base_stmt.where(
#             TransactionHeaderPosBilling.bill_no.ilike(f"%{bill_no}%")
#         )
#     if transaction_no:
#         base_stmt = base_stmt.where(
#             TransactionHeaderPosBilling.transaction_number.ilike(f"%{transaction_no}%")
#         )
#     if payment_mode:
#         low = payment_mode.lower()
#         if low == "multi":
#             base_stmt = base_stmt.where(pay_sub.c.cnt > 1)
#         else:
#             base_stmt = base_stmt.where(
#                 func.lower(pay_sub.c.all_names).ilike(f"%{low}%")
#             )

#     #   DEBUG D: how many rows survive *all* filters before ordering
#     debug_d = await db.scalar(select(func.count()).select_from(base_stmt.subquery()))
#     logger.warning("DEBUG D → rows after all filters (pre‑order) : %s", debug_d)

#     # ── 9️⃣  ordering --------------------------------------------------------
#     if bill_no is not None:
#         order_cols = [
#             TransactionHeaderPosBilling.billing_start_date.desc(),
#             TransactionHeaderPosBilling.billing_start_time.desc(),
#         ]
#     else:
#         order_cols = [TransactionHeaderPosBilling.billing_start_time.desc()]

#     rows = await db.execute(base_stmt.order_by(*order_cols))

#     # ── 🔟  refund‑tracking + DTO build (unchanged) --------------------------
#     refunded_pairs_rows = await db.execute(
#         select(
#             TransactionHeader.retrieved_from_receipt_number,
#             TransactionHeader.billing_end_date,
#         ).where(
#             TransactionHeader.is_refund == true(),
#             TransactionHeader.retrieved_from_receipt_number.is_not(None),
#         )
#     )
#     already_refunded: Set[Tuple[str, date]] = {
#         (r, d) for r, d in refunded_pairs_rows.all() if r and d
#     }

#     today = datetime.now(pytz.timezone("Asia/Kolkata")).date()
#     results: List[Dict[str, Any]] = []

#     for hdr, pay_mode in rows.all():
#         dto = TransactionHeaderOut.model_validate(
#             hdr, from_attributes=True
#         ).model_dump()
#         dto["payment_mode"] = normalise_payment_mode(pay_mode)

#         key = (hdr.receipt_no, hdr.billing_end_date)
#         dto["is_refundable"] = (
#             hdr.billing_end_date == today
#             and hdr.status.lower() == "sales"
#             and hdr.payment is not None
#             and hdr.payment > 0
#             and key not in already_refunded
#             and hdr.transaction_number not in non_refundable_numbers
#             # and not (hdr.retrieved_from_receipt_number is not None and hdr.is_refund)
#         )
#         results.append(dto)

#     # ── ⓫  response ---------------------------------------------------------
#     return {
#         "data": results,
#         "filter_keys": [
#             {"channel": sorted({c for c, _ in rows.all()})},  # optional: rebuild
#             {
#                 "payment_mode": sorted(
#                     {normalise_payment_mode(pm) for _, pm in rows.all() if pm}
#                 )
#             },
#         ],
#     }


# @router.get(
#     "/get-order-summary",
#     # dependencies=[Depends(check_permissions)],
#     summary="Raw sales rows for a transaction",
# )
# async def get_sales_entries_raw(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     Returns **all** columns for every row whose `status = 'sales'`
#     for the given `unique_number`, ordered by `line_no`, then `time`.
#     """
#     stmt = (
#         select(TransactionSalesEntry)
#         .where(
#             TransactionSalesEntry.unique_number == transaction_no,
#             TransactionSalesEntry.status == "sales",
#         )
#         .order_by(
#             TransactionSalesEntry.line_no,
#             TransactionSalesEntry.time,
#         )
#     )
#     rows = (await db.execute(stmt)).scalars().all()

#     if not rows:
#         raise HTTPException(404, detail="No sales entries found")

#     # Convert to plain dicts so FastAPI can JSON-encode them
#     return {"summary": jsonable_encoder(rows)}



@router.get(
    "/get-order-summary",
    summary="Ordered POS objects (items / deals / add-ons) for one transaction",
)
async def get_order_summary(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
):
    # 1️⃣  fetch raw rows ---------------------------------------------------
    stmt = (
        select(TransactionSalesEntry)
        .where(TransactionSalesEntry.unique_number == transaction_no,
               TransactionSalesEntry.status == "sales",)
        .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        raise HTTPException(404, detail="No sales entries found")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),  # key = (deal_no, deal_line_no_int)
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)

        # normalize common fields
        d["line_no"] = _to_int_or_none(d.get("line_no")) or 0
        d["deal_line_no"] = _to_int_or_none(d.get("deal_line_no"))
        d["add_on_line_no"] = _to_int_or_none(d.get("add_on_line_no"))
        d["time"] = _time_str(d.get("time"))

        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if _has_value(deal_no):  # treat as deal member when deal_no is present
            grouped["deals_raw"][(deal_no, d["deal_line_no"])].append(d)
        elif _has_value(add_on_no):
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    # 🔍  PRE-FETCH descriptions for all deal_nos  ─────────────────────────
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    if deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        deal_desc_map = {d.deal_no: d.deal_description for d in desc_rows}
    else:
        deal_desc_map = {}

    # 3️⃣  build flat list --------------------------------------------------
    all_objects: list[dict] = []

    # items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # deals (header + member rows)
    for (deal_no, deal_line_no_int), deal_items in grouped["deals_raw"].items():
        # tag members
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no_int,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_items[0].get("item_quantity", 1),
            "line_no": deal_line_no_int or 0,  # ← safe int
            "time": _time_str(deal_items[0].get("time")),
            "add_on_line_no": _to_int_or_none(deal_items[0].get("add_on_line_no")),
            "is_deal_addon": _to_int_or_none(deal_items[0].get("add_on_line_no")) is not None,
            "_type": "deal",
        }
        all_objects.append(header)

    # loose add-ons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        all_objects.append(ad)

    # 4️⃣  initial sort -----------------------------------------------------
    all_objects.sort(key=lambda x: (int(x.get("line_no") or 0), _time_str(x.get("time"))))

    # 5️⃣  re-insert addons & deal-addons under their parent ----------------
    i = 0
    while i < len(all_objects):
        obj = all_objects[i]
        needs_move = obj["_type"] == "addon" or (obj["_type"] == "deal" and obj.get("add_on_line_no") is not None)

        if needs_move:
            parent = _to_int_or_none(obj.get("add_on_line_no"))
            if parent is not None and parent != 0:
                insert_pos = None

                # find first parent slot
                for j, chk in enumerate(all_objects):
                    if int(chk.get("line_no") or 0) == parent and chk["_type"] in {"item", "deal"}:
                        insert_pos = j + 1
                        # skip siblings already parked there
                        while insert_pos < len(all_objects) and _to_int_or_none(
                            all_objects[insert_pos].get("add_on_line_no")
                        ) == parent:
                            insert_pos += 1
                        break

                if insert_pos is not None and insert_pos < i:
                    moved = all_objects.pop(i)
                    all_objects.insert(insert_pos, moved)
                    continue  # re-evaluate current index
        i += 1

    # 6️⃣  flag parents that got a *deal* attached as addon -----------------
    parent_lines = {
        _to_int_or_none(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and _to_int_or_none(o.get("add_on_line_no")) is not None
    }
    for o in all_objects:
        if int(o.get("line_no") or 0) in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    # 7️⃣  cleanup helper key and return -----------------------------------
    for o in all_objects:
        o.pop("_type", None)

    return {"summary": jsonable_encoder(all_objects)}


# @router.get(
#     "/get-order-summary",
#     summary="Ordered POS objects (items / deals / add-ons) for one transaction",
# )
# async def get_order_summary(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     # 1️⃣  fetch raw rows ---------------------------------------------------
#     stmt = (
#         select(TransactionSalesEntry)
#         .where(
#             TransactionSalesEntry.unique_number == transaction_no,
#             # TransactionSalesEntry.status == "sales",
#         )
#         .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
#     )
#     rows = (await db.execute(stmt)).scalars().all()

#     if not rows:
#         raise HTTPException(404, detail="No sales entries found")

#     # 2️⃣  bucket rows ------------------------------------------------------
#     grouped = {
#         "items": [],
#         "addons": [],
#         "deals_raw": defaultdict(list),  # key = (deal_no, deal_line_no)
#     }

#     for r in rows:
#         d = r.__dict__.copy()
#         d.pop("_sa_instance_state", None)  # remove SQLAlchemy internal ref.
#         deal_no = d.get("deal_no")
#         add_on_no = d.get("add_on_no")

#         if deal_no:  # precedence: treat as deal item whenever deal_no exists
#             grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
#         elif add_on_no:
#             grouped["addons"].append(d)
#         else:
#             grouped["items"].append(d)

#     # 🔍  PRE-FETCH descriptions for all deal_nos  ───────────────────────────
#     deal_nos = {k[0] for k in grouped["deals_raw"]}
#     if deal_nos:
#         desc_rows = await db.execute(
#             select(DealHeader.deal_no, DealHeader.deal_description).where(
#                 DealHeader.deal_no.in_(deal_nos)
#             )
#         )
#         deal_desc_map = {d.deal_no: d.deal_description for d in desc_rows}
#     else:
#         deal_desc_map = {}

#     # 3️⃣  build flat list --------------------------------------------------
#     all_objects: list[dict] = []

#     # ── regular items
#     for item in grouped["items"]:
#         item["_type"] = "item"
#         all_objects.append(item)

#     # ── deals (one “header” per deal + its member rows)
#     for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
#         # mark individual rows (purely informational)
#         for di in deal_items:
#             di["_type"] = "deal_item"

#         # NEW: sum of round_gross_amount from constituent items
#         total_round_gross = sum(
#             Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
#         ).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         header = {
#             "deal_no": deal_no,
#             "deal_line_no": deal_line_no,
#             "deal_description": deal_desc_map.get(deal_no),
#             "round_gross_amount": float(total_round_gross),
#             "items": deal_items,  # nested rows
#             "item_quantity": deal_items[0].get("item_quantity", 1),
#             "line_no": int(deal_line_no) if deal_line_no is not None else 0,
#             "time": deal_items[0].get("time", "00:00:00"),
#             "add_on_line_no": deal_items[0].get("add_on_line_no"),
#             "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
#             "_type": "deal",
#         }
#         all_objects.append(header)

#     # ── loose add-ons
#     for ad in grouped["addons"]:
#         ad["_type"] = "addon"
#         all_objects.append(ad)

#     # 4️⃣  initial sort (same as DB but safer if mixed) ---------------------
#     all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

#     # 5️⃣  re-insert addons & deal-addons under their parent ----------------
#     i = 0
#     while i < len(all_objects):
#         obj = all_objects[i]
#         needs_move = obj["_type"] == "addon" or (
#             obj["_type"] == "deal" and obj.get("add_on_line_no")
#         )

#         if needs_move:
#             parent = obj.get("add_on_line_no")
#             if parent not in (None, "", "0"):
#                 parent = int(parent)
#                 insert_pos = None

#                 # find first parent slot
#                 for j, chk in enumerate(all_objects):
#                     if chk.get("line_no") == parent and chk["_type"] in {
#                         "item",
#                         "deal",
#                     }:
#                         insert_pos = j + 1
#                         # skip siblings already parked there
#                         while insert_pos < len(all_objects) and str(
#                             all_objects[insert_pos].get("add_on_line_no")
#                         ) == str(parent):
#                             insert_pos += 1
#                         break

#                 # move if parent lies above current position
#                 if insert_pos is not None and insert_pos < i:
#                     moved = all_objects.pop(i)
#                     all_objects.insert(insert_pos, moved)
#                     continue  # re-evaluate current index
#         i += 1

#     # 6️⃣  flag parents that got a *deal* attached as addon -----------------
#     parent_lines = {
#         int(o.get("add_on_line_no"))
#         for o in all_objects
#         if o["_type"] == "deal" and o.get("add_on_line_no")
#     }
#     for o in all_objects:
#         if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
#             o["is_deal_addon"] = True

#     # 7️⃣  cleanup helper key and return ------------------------------------
#     for o in all_objects:
#         o.pop("_type", None)

#     return {"summary": jsonable_encoder(all_objects)}


# async def deal_item_price_calculation(deal_details, db: AsyncSession):
#     deal_price = Decimal(str(deal_details["deal_price"]))
#     original_items = deal_details["default_items"]
#     total_original = sum(Decimal(str(item["item_price"])) for item in original_items)

#     adjusted_items = []
#     total_adjusted = Decimal("0")

#     for i, item in enumerate(original_items):
#         orig = Decimal(str(item["item_price"]))

#         if i < len(original_items) - 1:
#             adjusted = (orig / total_original * deal_price).quantize(Decimal("0.01"), ROUND_HALF_UP)
#             total_adjusted += adjusted
#         else:
#             adjusted = (deal_price - total_adjusted).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         cgst_pct = Decimal(str(item["cgst_percent"]))
#         sgst_pct = Decimal(str(item["sgst_percent"]))
#         cgst_amt = (adjusted * cgst_pct / Decimal("100")).quantize(Decimal("0.01"), ROUND_HALF_UP)
#         sgst_amt = (adjusted * sgst_pct / Decimal("100")).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         gross = adjusted + cgst_amt + sgst_amt

#         # Convert to float here to prevent HY104 on DB insert
#         item.update({
#             "adjusted_price": adjusted,
#             "cgst_percent": cgst_pct,
#             "cgst_amount": cgst_amt,
#             "sgst_percent": sgst_pct,
#             "sgst_amount": sgst_amt,
#             "gross_price": gross,
#         })
#         adjusted_items.append(item)

#     return adjusted_items


# ── POST /calculate-refund ───────────────────────────────────────────────
# @router.post(
#     "/calculate-refund",
#     response_model=RefundResponse,
#     summary="Compute refund for returned items / deals",
# )
# async def calculate_refund(
#     payload: RefundRequest,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     transaction_no = payload.transaction_no
#     refund_breakup: list[RefundLineOut] = []
#     grand_total = Decimal("0.00")

#     for change in payload.changes:
#         # 1) fetch item rows (deal OR single line)
#         stmt = select(TransactionSalesEntry).where(
#             TransactionSalesEntry.unique_number == transaction_no,
#             TransactionSalesEntry.status == "sales",
#             or_(
#                 TransactionSalesEntry.line_no == change.line_no,
#                 TransactionSalesEntry.deal_line_no == change.line_no,
#             ),
#         )
#         rows = (await db.execute(stmt)).scalars().all()
#         if not rows:
#             raise HTTPException(
#                 404, detail=f"line_no {change.line_no} not found in transaction"
#             )

#         # 2) compute refund
#         total_round_gross = sum(Decimal(str(r.round_gross_amount or 0)) for r in rows)

#         original_qty = rows[0].item_quantity or 1
#         if change.return_quantity > original_qty:
#             raise HTTPException(
#                 400,
#                 detail=(
#                     f"return_quantity ({change.return_quantity}) exceeds "
#                     f"original qty ({original_qty}) for line_no {change.line_no}"
#                 ),
#             )

#         refund = (
#             total_round_gross
#             / Decimal(str(original_qty))
#             * Decimal(str(change.return_quantity))
#         ).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         refund_breakup.append(
#             RefundLineOut(line_no=change.line_no, refund_amount=float(refund))
#         )
#         grand_total += refund

#     return RefundResponse(
#         refund_breakup=refund_breakup,
#         total_refund_amount=float(grand_total.quantize(Decimal("0.01"), ROUND_HALF_UP)),
#     )


# @router.get(
#     "/kiosk-order-summary",
#     summary="Ordered POS objects (items / deals / add-ons) for one transaction",
# )
# async def kiosk_order_summary(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     # 1️⃣  fetch raw rows ---------------------------------------------------
#     stmt = (
#         select(TransactionSalesEntryPosBilling)
#         .where(
#             TransactionSalesEntryPosBilling.unique_number == transaction_no,
#             TransactionSalesEntryPosBilling.status == "sales",
#         )
#         .order_by(
#             TransactionSalesEntryPosBilling.line_no,
#             TransactionSalesEntryPosBilling.time,
#         )
#     )
#     rows = (await db.execute(stmt)).scalars().all()

#     if not rows:
#         raise HTTPException(404, detail="No sales entries found")

#     # 2️⃣  bucket rows ------------------------------------------------------
#     grouped = {
#         "items": [],
#         "addons": [],
#         "deals_raw": defaultdict(list),  # key = (deal_no, deal_line_no)
#     }

#     for r in rows:
#         d = r.__dict__.copy()
#         d.pop("_sa_instance_state", None)  # remove SQLAlchemy internal ref.
#         deal_no = d.get("deal_no")
#         add_on_no = d.get("add_on_no")

#         if deal_no:  # precedence: treat as deal item whenever deal_no exists
#             grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
#         elif add_on_no:
#             grouped["addons"].append(d)
#         else:
#             grouped["items"].append(d)

#     # 🔍  PRE-FETCH descriptions for all deal_nos  ───────────────────────────
#     deal_nos = {k[0] for k in grouped["deals_raw"]}
#     if deal_nos:
#         desc_rows = await db.execute(
#             select(DealHeader.deal_no, DealHeader.deal_description).where(
#                 DealHeader.deal_no.in_(deal_nos)
#             )
#         )
#         deal_desc_map = {d.deal_no: d.deal_description for d in desc_rows}
#     else:
#         deal_desc_map = {}

#     # 3️⃣  build flat list --------------------------------------------------
#     all_objects: list[dict] = []

#     # ── regular items
#     for item in grouped["items"]:
#         item["_type"] = "item"
#         all_objects.append(item)

#     # ── deals (one “header” per deal + its member rows)
#     for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
#         # mark individual rows (purely informational)
#         for di in deal_items:
#             di["_type"] = "deal_item"

#         # NEW: sum of round_gross_amount from constituent items
#         total_round_gross = sum(
#             Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
#         ).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         header = {
#             "deal_no": deal_no,
#             "deal_line_no": deal_line_no,
#             "deal_description": deal_desc_map.get(deal_no),
#             "round_gross_amount": float(total_round_gross),
#             "items": deal_items,  # nested rows
#             "item_quantity": deal_items[0].get("item_quantity", 1),
#             "line_no": int(deal_line_no) if deal_line_no is not None else 0,
#             "time": deal_items[0].get("time", "00:00:00"),
#             "add_on_line_no": deal_items[0].get("add_on_line_no"),
#             "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
#             "_type": "deal",
#         }
#         all_objects.append(header)

#     # ── loose add-ons
#     for ad in grouped["addons"]:
#         ad["_type"] = "addon"
#         all_objects.append(ad)

#     # 4️⃣  initial sort (same as DB but safer if mixed) ---------------------
#     all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

#     # 5️⃣  re-insert addons & deal-addons under their parent ----------------
#     i = 0
#     while i < len(all_objects):
#         obj = all_objects[i]
#         needs_move = obj["_type"] == "addon" or (
#             obj["_type"] == "deal" and obj.get("add_on_line_no")
#         )

#         if needs_move:
#             parent = obj.get("add_on_line_no")
#             if parent not in (None, "", "0"):
#                 parent = int(parent)
#                 insert_pos = None

#                 # find first parent slot
#                 for j, chk in enumerate(all_objects):
#                     if chk.get("line_no") == parent and chk["_type"] in {
#                         "item",
#                         "deal",
#                     }:
#                         insert_pos = j + 1
#                         # skip siblings already parked there
#                         while insert_pos < len(all_objects) and str(
#                             all_objects[insert_pos].get("add_on_line_no")
#                         ) == str(parent):
#                             insert_pos += 1
#                         break

#                 # move if parent lies above current position
#                 if insert_pos is not None and insert_pos < i:
#                     moved = all_objects.pop(i)
#                     all_objects.insert(insert_pos, moved)
#                     continue  # re-evaluate current index
#         i += 1

#     # 6️⃣  flag parents that got a *deal* attached as addon -----------------
#     parent_lines = {
#         int(o.get("add_on_line_no"))
#         for o in all_objects
#         if o["_type"] == "deal" and o.get("add_on_line_no")
#     }
#     for o in all_objects:
#         if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
#             o["is_deal_addon"] = True

#     # 7️⃣  cleanup helper key and return ------------------------------------
#     for o in all_objects:
#         o.pop("_type", None)

#     return {"summary": jsonable_encoder(all_objects)}


@router.get(
    "/kiosk-order-summary",
    summary="Ordered POS objects (items / deals / add-ons) for one transaction",
)
async def kiosk_order_summary(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
):
    # 1️⃣  fetch raw rows ---------------------------------------------------
    stmt = (
        select(TransactionSalesEntryPosBilling)
        .where(
            TransactionSalesEntryPosBilling.unique_number == transaction_no,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        .order_by(
            TransactionSalesEntryPosBilling.line_no,
            TransactionSalesEntryPosBilling.time,
        )
    )
    rows = (await db.execute(stmt)).scalars().all()

    if not rows:
        raise HTTPException(404, detail="No sales entries found")

    # Extract channel for the outer response
    channel: str = rows[0].channel
    # Optional consistency check
    # if any(r.channel != channel for r in rows):
    #     raise HTTPException(500, detail="Mixed channels in a single transaction")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),  # key = (deal_no, deal_line_no)
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)  # remove SQLAlchemy internal ref.
        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if deal_no:  # precedence: treat as deal item whenever deal_no exists
            grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
        elif add_on_no:
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    # 🔍  PRE-FETCH descriptions for all deal_nos --------------------------
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    if deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        deal_desc_map = {d.deal_no: d.deal_description for d in desc_rows}
    else:
        deal_desc_map = {}

    # 3️⃣  build flat list --------------------------------------------------
    all_objects: list[dict] = []

    # ── regular items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # ── deals (one “header” per deal + its member rows)
    for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
        # mark individual rows (purely informational)
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_items[0].get("item_quantity", 1),
            "line_no": int(deal_line_no) if deal_line_no is not None else 0,
            "time": deal_items[0].get("time", "00:00:00"),
            "add_on_line_no": deal_items[0].get("add_on_line_no"),
            "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
            "_type": "deal",
        }
        all_objects.append(header)

    # ── loose add-ons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        all_objects.append(ad)

    # 4️⃣  initial sort -----------------------------------------------------
    all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

    # 5️⃣  re-insert addons & deal-addons under their parent ----------------
    i = 0
    while i < len(all_objects):
        obj = all_objects[i]
        needs_move = obj["_type"] == "addon" or (
            obj["_type"] == "deal" and obj.get("add_on_line_no")
        )

        if needs_move:
            parent = obj.get("add_on_line_no")
            if parent not in (None, "", "0"):
                parent = int(parent)
                insert_pos = None

                for j, chk in enumerate(all_objects):
                    if chk.get("line_no") == parent and chk["_type"] in {"item", "deal"}:
                        insert_pos = j + 1
                        while insert_pos < len(all_objects) and str(
                            all_objects[insert_pos].get("add_on_line_no")
                        ) == str(parent):
                            insert_pos += 1
                        break

                if insert_pos is not None and insert_pos < i:
                    moved = all_objects.pop(i)
                    all_objects.insert(insert_pos, moved)
                    continue
        i += 1

    # 6️⃣  flag parents that got a *deal* attached as addon -----------------
    parent_lines = {
        int(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and o.get("add_on_line_no")
    }
    for o in all_objects:
        if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    # 7️⃣  cleanup helper key and return -----------------------------------
    for o in all_objects:
        o.pop("_type", None)

    return {
        "channel": channel,                       # ← NEW top-level key
        "summary": jsonable_encoder(all_objects), # ← unchanged payload
    }


# ─── 2.  Updated /calculate-refund handler ────────────────────────────────────
@router.post(
    "/calculate-refund",
    response_model=RefundResponse,
    summary="Compute refund for returned items / deals",
)
async def calculate_refund(
    payload: RefundRequest,
    db: AsyncSession = Depends(get_app_db),
):
    transaction_no = payload.transaction_no
    refund_breakup: list[RefundLineOut] = []
    grand_total = Decimal("0.00")

    # ── A.  Build the line-level refund amounts (same as before) --------------
    for change in payload.changes:
        stmt = select(TransactionSalesEntry).where(
            TransactionSalesEntry.unique_number == transaction_no,
            TransactionSalesEntry.status == "sales",
            or_(
                TransactionSalesEntry.line_no == change.line_no,
                TransactionSalesEntry.deal_line_no == change.line_no,
            ),
        )
        rows = (await db.execute(stmt)).scalars().all()
        if not rows:
            raise HTTPException(
                404, detail=f"line_no {change.line_no} not found in transaction"
            )

        total_round_gross = sum(Decimal(str(r.round_gross_amount or 0)) for r in rows)

        original_qty = rows[0].item_quantity or 1
        if change.return_quantity > original_qty:
            raise HTTPException(
                400,
                detail=(
                    f"return_quantity ({change.return_quantity}) exceeds "
                    f"original qty ({original_qty}) for line_no {change.line_no}"
                ),
            )

        refund = (
            total_round_gross
            / Decimal(str(original_qty))
            * Decimal(str(change.return_quantity))
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        refund_breakup.append(
            RefundLineOut(line_no=change.line_no, refund_amount=float(refund))
        )
        grand_total += refund

    abs_refund = grand_total.quantize(Decimal("0.01"), ROUND_HALF_UP)

    # ── B.  Read original payment lines to pro-rate the refund -----------------
    pay_rows = await db.scalars(
        select(TransactionPaymentEntry).where(
            TransactionPaymentEntry.unique_number == transaction_no,
            TransactionPaymentEntry.status == "sales",
        )
    )
    pay_rows = list(pay_rows)
    if not pay_rows:
        raise HTTPException(404, "No payment records found for original transaction")

    positive_cash = [p for p in pay_rows if p.payment > 0 and is_cash(p.tender_name)]
    change_back = [
        p
        for p in pay_rows
        if p.payment < 0 and is_cash(p.tender_name) and p.change_back
    ]
    non_cash = [p for p in pay_rows if p.payment > 0 and not is_cash(p.tender_name)]

    net_cash = sum(p.payment for p in positive_cash) + sum(
        p.payment for p in change_back
    )
    net_cash = max(net_cash, Decimal("0.00"))  # ignore negative result

    denom = net_cash + sum(abs(p.payment) for p in non_cash)
    if denom == 0:
        raise HTTPException(500, "Original payment total is zero; cannot apportion")

    # ── C.  Calculate refund per tender (mirrors /apply-refund logic) ----------
    pm_totals: Dict[str, Decimal] = {}

    # cash slice
    if net_cash > 0:
        cash_slice = (abs_refund * (net_cash / denom)).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )
        pos_total = sum(p.payment for p in positive_cash)

        for p in positive_cash:
            share = (cash_slice * (p.payment / pos_total)).quantize(
                Decimal("0.01"), ROUND_HALF_UP
            )
            rounded = share.quantize(Decimal("1"), ROUND_HALF_UP)  # nearest rupee
            pm_totals["Cash"] = pm_totals.get("Cash", Decimal("0.00")) + rounded

    # non-cash tenders
    for p in non_cash:
        share_ratio = abs(p.payment) / denom
        share = (abs_refund * share_ratio).quantize(Decimal("0.01"), ROUND_HALF_UP)
        pm_totals[p.tender_name] = pm_totals.get(p.tender_name, Decimal("0.00")) + share

    # ── D.  Assemble response fields ------------------------------------------
    payment_mode_breakup = [
        PaymentModeOut(payment_mode=name, refund_amount=float(val))
        for name, val in pm_totals.items()
    ]

    cash_refund_amount_dec = pm_totals.get("Cash", Decimal("0.00")).quantize(
        Decimal("1"), ROUND_HALF_UP
    )
    total_refund_amount_dec = sum(pm_totals.values()).quantize(
        Decimal("0.01"), ROUND_HALF_UP
    )

    return RefundResponse(
        refund_breakup=refund_breakup,
        payment_mode_breakup=payment_mode_breakup,
        cash_refund_amount=float(cash_refund_amount_dec),
        total_refund_amount=float(total_refund_amount_dec),
    )


# @router.post(
#     "/apply-refund",
#     response_model=ApplyRefundResponse,
#     # dependencies=[Depends(check_permissions)],
#     summary="Create a refund transaction and insert refund rows",
# )
# async def apply_refund(
#     payload: ApplyRefundRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     manager_code = None
#     now = datetime.now(pytz.timezone("Asia/Kolkata"))
#     orig_txn = payload.transaction_no
#     change_map = group_changes(payload.changes)

#     # ── MS-SQL friendly refund-already? check ────────────────────────────────
#     already_refunded = await db.scalar(
#         select(literal(1))
#         .where(
#             TransactionSalesEntry.retrieved_from_receipt_number == orig_txn,
#             TransactionSalesEntry.is_refund == True,
#         )
#         .limit(1)
#     )

#     if already_refunded:  # row exists → refund already applied
#         raise HTTPException(
#             status_code=400,
#             detail=f"Refund has already been applied for transaction {orig_txn}",
#         )

#     # 1️⃣  Fetch original logical groups
#     groups = await fetch_original_groups(db, orig_txn)
#     if not groups:
#         raise HTTPException(404, "Original transaction not found")

#     # 2️⃣  Validate completeness & quantities, build refund breakup
#     refund_breakup: List[RefundLineOut] = []
#     grand_total = Decimal("0.00")
#     ratio_by_key: Dict[int, Decimal] = {}

#     for key, rows in groups.items():
#         if key not in change_map:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"line_no {key} missing from changes array",
#             )

#         orig_qty = rows[0].item_quantity
#         ret_qty = change_map[key]
#         if ret_qty > orig_qty:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Return qty {ret_qty} > original qty {orig_qty} for line {key}",
#             )

#         ratio = Decimal(ret_qty) / Decimal(orig_qty)
#         ratio_by_key[key] = ratio

#         total_round_gross_orig = sum(
#             Decimal(str(r.round_gross_amount or 0)) for r in rows
#         )
#         refund_amt = q2(total_round_gross_orig * ratio)
#         grand_total += refund_amt
#         refund_breakup.append(
#             RefundLineOut(line_no=key, refund_amount=float(refund_amt))
#         )

#     # 3️⃣  Create refund header (reuse required fields from original header)
#     orig_header = await db.scalar(
#         select(TransactionHeader).where(
#             TransactionHeader.transaction_number == orig_txn
#         )
#     )
#     if not orig_header:
#         raise HTTPException(404, "Original header not found")

#     # header_payload = TransactionHeaderPosBillingSchema(
#     #     channel=orig_header.channel,
#     #     store_code=orig_header.store_code,
#     #     pos_terminal_no=current_user["short_code"],
#     #     bill_no=None,  # let helper generate next bill number
#     # )

#     header_payload = TransactionHeaderPosBillingSchema(channel=orig_header.channel)
#     header_meta = {
#         "employee_code": current_user["user_id"],
#         "pos_terminal_no": current_user["short_code"],
#         "mac_id": current_user["mac_id"],
#     }
#     new_header = await create_new_transaction_header(db, header_payload, header_meta)
#     new_txn_no: str = new_header["transaction_number"]

#     # 4️⃣  Insert refund rows
#     refund_rows: List[TransactionSalesEntry] = []
#     for key, rows in groups.items():
#         ratio = ratio_by_key[key]
#         for row in rows:
#             refund_rows.append(clone_as_refund(row, ratio, orig_txn, new_txn_no))

#     db.add_all(refund_rows)
#     await db.commit()

#     # 5️⃣  Record reason in TransactionReasonLog ------------------------------
#     reason_row = TransactionReasonLog(
#         unique_number=new_txn_no,
#         line_no=0,
#         type="Refund",
#         reason_text=payload.reason,
#         employee_code=current_user["user_id"],
#         manager_code=manager_code,  # None if not supplied
#         pos_terminal=current_user["mac_id"],
#         date=now.date(),
#         time=now.strftime("%H:%M:%S"),
#         old_transaction_number=orig_txn,
#     )

#     db.add(reason_row)
#     await db.commit()

#     return ApplyRefundResponse(
#         new_transaction_no=new_txn_no,
#         refund_breakup=refund_breakup,
#         total_refund_amount=float(q2(grand_total)),
#     )


# ──────────────────────────── Endpoint ────────────────────────────
# @router.post(
#     "/apply-refund",
#     response_model=ApplyRefundResponse,
#     # dependencies=[Depends(check_permissions)],
# )
# async def apply_refund(
#     payload: ApplyRefundRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     orig_txn = payload.transaction_no
#     change_map = group_changes(payload.changes)

#     # 0️⃣  Reject if refund already applied
#     already_refunded = await db.scalar(
#         select(literal(1))
#         .where(
#             TransactionSalesEntry.retrieved_from_receipt_number == orig_txn,
#             TransactionSalesEntry.is_refund == True,
#         )
#         .limit(1)
#     )
#     if already_refunded:
#         raise HTTPException(400, f"Refund already applied for {orig_txn}")

#     old_payments = await db.scalars(
#         select(TransactionPaymentEntry).where(
#             TransactionPaymentEntry.unique_number == payload.transaction_no,
#             TransactionPaymentEntry.status == "sales",
#         )
#     )
#     old_payments = list(old_payments)
#     if not old_payments:
#         raise HTTPException(404, "No payment records found for original transaction")

#     # positive_cash_rows  = [
#     # p for p in old_payments if is_cash(p.tender_name) and p.payment > 0
#     # ]
#     # change_back_rows    = [
#     #     p for p in old_payments if is_cash(p.tender_name) and p.payment < 0 and p.change_back
#     # ]
#     # non_cash_rows       = [
#     #     p for p in old_payments if not is_cash(p.tender_name) and p.payment > 0
#     # ]

#     # net_cash_amount = sum(p.payment for p in positive_cash_rows) + sum(
#     #     p.payment for p in change_back_rows
#     # )                                  # may be ≤ 0
#     # net_cash_amount = max(net_cash_amount, Decimal("0.00"))  # ignore negative cash

#     # denom = (
#     #     net_cash_amount
#     #     + sum(abs(p.payment) for p in non_cash_rows)
#     # )
#     # if denom == 0:
#     #     raise HTTPException(500, "Original payment total is zero; cannot apportion")

#     # 1️⃣  Fetch original groups
#     groups = await fetch_original_groups(db, orig_txn)
#     if not groups:
#         raise HTTPException(404, "Original transaction not found")

#     # 2️⃣  Validate completeness & build line-level refund data
#     refund_breakup: List[RefundLineOut] = []
#     ratio_by_key: Dict[int, Decimal] = {}
#     grand_total = Decimal("0.00")

#     for key, rows in groups.items():
#         if key not in change_map:
#             continue
#             # raise HTTPException(400, f"line_no {key} missing in changes")

#         orig_qty = rows[0].item_quantity
#         ret_qty = change_map[key]
#         if ret_qty > orig_qty:
#             raise HTTPException(
#                 400, f"return_qty {ret_qty} > original {orig_qty} for {key}"
#             )

#         ratio = Decimal(ret_qty) / Decimal(orig_qty)
#         ratio_by_key[key] = ratio

#         sum_round_gross = sum(Decimal(str(r.round_gross_amount or 0)) for r in rows)
#         refund_amt = neg(q2(sum_round_gross * ratio))
#         grand_total += refund_amt
#         refund_breakup.append(
#             RefundLineOut(line_no=key, refund_amount=float(refund_amt))
#         )

#     # 3️⃣  Till/manager validation
#     till = await db.scalar(
#         select(TillStatus).where(
#             TillStatus.active_user_id == current_user["user_id"],
#             TillStatus.till_assign_status == 1,
#         )
#     )
#     if not till or not till.active_manager_id:
#         raise HTTPException(400, "Till not assigned or manager missing")

#     # 4️⃣  Generate new header (permanent table) --------------------------------
#     now = datetime.now(pytz.timezone("Asia/Kolkata"))
#     date = now.date()
#     time_str = now.strftime("%H:%M:%S")

#     store_code_str = str(GLOBAL_VARIABLES["store_code"]).zfill(4)
#     term_code = current_user["short_code"].upper()
#     mac_id = current_user["mac_id"]

#     txn_no = await gen_unique_txn(db, store_code_str, term_code)
#     bill_no = await next_bill_no(db, GLOBAL_VARIABLES["store_code"])
#     # NEW: keep the same receipt number as the original header
#     orig_header = await db.scalar(
#         select(TransactionHeader).where(
#             TransactionHeader.transaction_number == orig_txn
#         )
#     )
#     if not orig_header:
#         raise HTTPException(404, "Original header not found")

#     # receipt_no = orig_header.receipt_no
#     short_code = current_user["short_code"]
#     receipt_no = await next_receipt_no(db, store_code_str, short_code)

#     header = TransactionHeader(
#         transaction_number=txn_no,
#         bill_no=bill_no,
#         store_code=GLOBAL_VARIABLES["store_code"],
#         pos_terminal_no=term_code,
#         pos_terminal_no_created_on=term_code,
#         mac_id=mac_id,
#         receipt_no=receipt_no,
#         billing_start_date=date,
#         billing_start_time=time_str,
#         billing_end_date=date,  # updated later but not null
#         billing_end_time=time_str,
#         employee_code=current_user["user_id"],
#         time_when_payment_started=time_str,
#         time_when_payment_ended=time_str,
#         retrieved_from_receipt_number=orig_txn,  # old sale’s number
#         is_refund=True,
#         total_quantity_in_bill=0,  # placeholder
#         total_items_in_bill=0,  # placeholder
#         total_discount_amount=Decimal("0.00"),
#         total_manual_discount_amount=Decimal("0.00"),
#         total_system_discount_amount=Decimal("0.00"),
#         total_net_amount=Decimal("0.00"),
#         cgst_amount=Decimal("0.00"),
#         sgst_amount=Decimal("0.00"),
#         gross_amount=Decimal("0.00"),
#         total_amount=Decimal("0.00"),
#         rounding=Decimal("0.00"),
#         rounded_discount=Decimal("0.00"),
#         roundvalue_post_disc=Decimal("0.00"),
#         actual_tax_amount=Decimal("0.00"),
#         round_tax_amount=Decimal("0.00"),
#         round_gross_amount=Decimal("0.00"),
#         payment=Decimal("0.00"),  # placeholder
#         status="Refund",
#         manager_code=till.active_manager_id,
#         mobile_number="",
#         channel="DINE-IN",
#     )
#     db.add(header)  # don’t commit yet

#     # 5️⃣  Insert refund rows & accumulate header totals ------------------------
#     totals = {
#         "qty": 0,
#         "items": 0,
#         "disc": Decimal("0.00"),
#         "disc_manual": Decimal("0.00"),
#         "net": Decimal("0.00"),
#         "cgst": Decimal("0.00"),
#         "sgst": Decimal("0.00"),
#         "gross": Decimal("0.00"),
#         "round_value_post_disc": Decimal("0.00"),
#         "round_tax": Decimal("0.00"),
#         "round_gross": Decimal("0.00"),
#     }

#     refund_rows: List[TransactionSalesEntry] = []
#     for key, rows in groups.items():
#         if key not in change_map:  # ← add this guard here as well
#             continue
#         ratio = ratio_by_key[key]
#         if ratio == 0:
#             continue
#         for row in rows:
#             clone = TransactionSalesEntry(**{k: v for k, v in row.__dict__.items() if not k.startswith("_")})  # type: ignore[arg-type]
#             clone.unique_number = txn_no
#             clone.is_refund = True
#             clone.retrieved_from_receipt_number = orig_txn
#             clone.bill_no = bill_no
#             clone.receipt_no = receipt_no

#             # scale values
#             clone.item_quantity = int(row.item_quantity * ratio)
#             clone.gross_amount = neg(scale(row.gross_amount, ratio))
#             clone.net_amount = neg(scale(row.net_amount, ratio))
#             clone.item_discount_amount = neg(scale(row.item_discount_amount, ratio))
#             clone.item_manual_discount_amount = neg(
#                 scale(row.item_manual_discount_amount, ratio)
#             )
#             clone.cgst_amount = neg(scale(row.cgst_amount, ratio))
#             clone.sgst_amount = neg(scale(row.sgst_amount, ratio))

#             clone.actual_tax_amount = clone.cgst_amount + clone.sgst_amount
#             clone.round_tax_amount = q2(clone.actual_tax_amount)
#             clone.roundvalue_post_disc = q2(clone.net_amount)
#             clone.round_gross_amount = (
#                 clone.roundvalue_post_disc + clone.round_tax_amount
#             )
#             clone.rounding = clone.gross_amount - clone.round_gross_amount

#             # accumulate
#             totals["qty"] += clone.item_quantity
#             totals["items"] += 1
#             totals["disc"] += clone.item_discount_amount
#             totals["disc_manual"] += clone.item_manual_discount_amount
#             totals["net"] += clone.net_amount
#             totals["cgst"] += clone.cgst_amount
#             totals["sgst"] += clone.sgst_amount
#             totals["gross"] += clone.gross_amount
#             totals["round_value_post_disc"] += clone.roundvalue_post_disc
#             totals["round_tax"] += clone.round_tax_amount
#             totals["round_gross"] += clone.round_gross_amount

#             refund_rows.append(clone)

#     db.add_all(refund_rows)

#     # 6️⃣  Update header with totals & payment (negative refund)
#     header.total_quantity_in_bill = totals["qty"]
#     header.total_items_in_bill = totals["items"]
#     header.total_discount_amount = q2(totals["disc"])
#     header.total_manual_discount_amount = q2(totals["disc_manual"])
#     header.total_net_amount = q2(totals["net"])
#     header.cgst_amount = q2(totals["cgst"])
#     header.sgst_amount = q2(totals["sgst"])
#     header.gross_amount = q2(totals["gross"])
#     header.total_amount = header.gross_amount
#     header.roundvalue_post_disc = q2(totals["round_value_post_disc"])
#     header.round_tax_amount = q2(totals["round_tax"])
#     header.round_gross_amount = q2(totals["round_gross"])
#     header.rounding = header.gross_amount - header.round_gross_amount

#     header.payment = header.gross_amount
#     header.billing_end_date = now.date()
#     header.billing_end_time = now.strftime("%H:%M:%S")

#     # ── 6️⃣½  create refund payment lines (NEW BLOCK) ──────────────────────────
#     abs_refund = abs(header.gross_amount)  # positive refund
#     total_orig = sum(abs(p.payment) for p in old_payments)
#     if total_orig == 0:
#         raise HTTPException(500, "Original payment total is zero; cannot apportion")

#     # next line_no for this new transaction
#     start_line_stmt = select(func.max(TransactionPaymentEntry.line_no)).where(
#         TransactionPaymentEntry.unique_number == txn_no
#     )
#     max_line_no = (await db.scalar(start_line_stmt)) or 0
#     next_line_no = max_line_no + 1

#     payment_rows: list[TransactionPaymentEntry] = []
#     for old in old_payments:
#         share_ratio = abs(old.payment) / total_orig
#         unrounded = (abs_refund * share_ratio).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         if is_cash(old.tender_name):
#             rounded = unrounded.quantize(Decimal("1"), ROUND_HALF_UP)  # ₹-precision
#             rounding_diff = unrounded - rounded  # may be +/-
#         else:
#             rounded = unrounded  # keep paise
#             rounding_diff = Decimal("0.00")

#         payment_rows.append(
#             TransactionPaymentEntry(
#                 unique_number=txn_no,
#                 line_no=next_line_no,
#                 receipt_no=receipt_no,
#                 bill_no=bill_no,
#                 store_code=GLOBAL_VARIABLES["store_code"],
#                 billing_end_date=now.date(),
#                 time=now.time(),
#                 employee_code=current_user["user_id"],
#                 tender_code=old.tender_code,
#                 tender_name=old.tender_name,
#                 payment=neg(rounded),  # money out
#                 change_back=False,
#                 status="sales",
#                 pos_terminal_no=mac_id,
#                 pos_terminal_no_created_on=mac_id,
#                 rounding=rounding_diff,
#             )
#         )
#         next_line_no += 1

#     db.add_all(payment_rows)
#     cash_out = sum(
#         abs(p.payment)  # p.payment is negative for money-out
#         for p in payment_rows
#         if is_cash(p.tender_name)
#     )

#     if cash_out:  # only adjust when there is a cash component
#         # (till.till_amount could be NULL if the till was never opened)
#         till.till_amount = (till.till_amount or Decimal("0.00")) - cash_out
#         # keep two-decimal precision, same as column definition
#         till.till_amount = till.till_amount.quantize(Decimal("0.01"), ROUND_HALF_UP)

#     # 7️⃣  Reason log
#     reason_row = TransactionReasonLog(
#         unique_number=txn_no,
#         line_no=0,
#         type="Refund",
#         reason_text=payload.reason,
#         employee_code=current_user["user_id"],
#         manager_code=till.active_manager_id,
#         pos_terminal=term_code,
#         date=date,
#         time=now.time(),
#         old_transaction_number=orig_txn,
#     )
#     db.add(reason_row)

#     await db.commit()

#     return ApplyRefundResponse(
#         new_transaction_no=txn_no,
#         refund_breakup=refund_breakup,
#         total_refund_amount=float(q2(-grand_total)),
#     )


# ─── handler ───────────────────────────────────────────────────────────────────
@router.post(
    "/apply-refund",
    response_model=ApplyRefundResponse,
    # dependencies=[Depends(check_permissions)],
)
async def apply_refund(
    payload: ApplyRefundRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    store_codes: List[str] = (await db.execute(select(StoreMaster.store_code))).scalars().all()
    if len(store_codes) != 1:
        raise ValueError(f"Expected exactly 1 store row, found {len(store_codes)}.")
    store_code = store_codes[0]
    orig_txn = payload.transaction_no
    change_map = group_changes(payload.changes)

    orig_header = await db.scalar(
        select(TransactionHeader).where(
            TransactionHeader.transaction_number == orig_txn
        )
    )
    if not orig_header:
        raise HTTPException(404, "Original header not found")
    old_txn = orig_header.transaction_number
    orig_receipt_no = orig_header.receipt_no
    orig_channel = orig_header.channel
    bill_end_date = orig_header.billing_end_date
    bill_end_time = orig_header.billing_end_time
    old_bill_no = orig_header.bill_no
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    today = now.date()  # server is already in Asia/Kolkata TZ
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # 0️⃣  Reject if refund already applied
    already_refunded = await db.scalar(
        select(literal(1))
        .select_from(TransactionHeader)
        .where(
            TransactionHeader.retrieved_from_receipt_number == orig_receipt_no,
            TransactionHeader.is_refund == True,
            # TransactionHeader.billing_end_date == today,
            TransactionHeader.billing_end_date == billing_date,
        )
        .limit(1)
    )
    if already_refunded:
        raise HTTPException(400, f"Refund already applied for {orig_txn}")

    # 0️⃣𝗯𝗶𝘀  Fetch original payment lines & classify ---------------------------
    old_payments = await db.scalars(
        select(TransactionPaymentEntry).where(
            TransactionPaymentEntry.unique_number == orig_txn,
            TransactionPaymentEntry.status == "sales",
        )
    )
    old_payments = list(old_payments)
    if not old_payments:
        raise HTTPException(404, "No payment records found for original transaction")

    positive_cash_rows = [
        p for p in old_payments if is_cash(p.tender_name) and p.payment > 0
    ]
    change_back_rows = [
        p
        for p in old_payments
        if is_cash(p.tender_name) and p.payment < 0 and p.change_back
    ]
    non_cash_rows = [
        p for p in old_payments if not is_cash(p.tender_name) and p.payment > 0
    ]

    net_cash_amount = sum(p.payment for p in positive_cash_rows) + sum(
        p.payment for p in change_back_rows
    )  # may be ≤ 0
    net_cash_amount = max(net_cash_amount, Decimal("0.00"))  # ignore negative cash

    denom = net_cash_amount + sum(abs(p.payment) for p in non_cash_rows)
    if denom == 0:
        raise HTTPException(500, "Original payment total is zero; cannot apportion")

    # 1️⃣  Fetch original groups -------------------------------------------------
    groups = await fetch_original_groups(db, orig_txn)
    if not groups:
        raise HTTPException(404, "Original transaction not found")

    # 2️⃣  Validate completeness & build line-level refund data -----------------
    refund_breakup: List[RefundLineOut] = []
    ratio_by_key: Dict[int, Decimal] = {}
    grand_total = Decimal("0.00")

    for key, rows in groups.items():
        if key not in change_map:
            continue

        orig_qty = rows[0].item_quantity
        ret_qty = change_map[key]
        if ret_qty > orig_qty:
            raise HTTPException(
                400, f"return_qty {ret_qty} > original {orig_qty} for {key}"
            )

        ratio = Decimal(ret_qty) / Decimal(orig_qty)
        ratio_by_key[key] = ratio

        sum_round_gross = sum(Decimal(str(r.round_gross_amount or 0)) for r in rows)
        refund_amt = neg(q2(sum_round_gross * ratio))
        grand_total += refund_amt
        refund_breakup.append(
            RefundLineOut(line_no=key, refund_amount=float(refund_amt))
        )

    # 3️⃣  Till/manager validation ---------------------------------------------
    till = await db.scalar(
        select(TillStatus).where(
            TillStatus.active_user_id == current_user["user_id"],
            TillStatus.till_assign_status == 1,
        )
    )
    if not till or not till.active_manager_id:
        raise HTTPException(400, "Till not assigned or manager missing")

    # 4️⃣  Generate new header ---------------------------------------------------
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    date = now.date()
    time_str = now.strftime("%H:%M:%S")

    # store_code_str = str(GLOBAL_VARIABLES["store_code"]).zfill(4)
    store_code_str = str(store_code)
    term_code = current_user["short_code"].upper()
    mac_id = current_user["mac_id"]

    txn_no = await gen_unique_txn(db, store_code_str, term_code)
    bill_no = await next_bill_no(db, GLOBAL_VARIABLES["store_code"])

    orig_header = await db.scalar(
        select(TransactionHeader).where(
            TransactionHeader.transaction_number == orig_txn
        )
    )
    if not orig_header:
        raise HTTPException(404, "Original header not found")

    short_code = current_user["short_code"]
    receipt_no = await next_receipt_no(db, store_code_str, short_code)

    header = TransactionHeader(
        transaction_number=txn_no,
        bill_no=bill_no,
        store_code=store_code,
        pos_terminal_no=term_code,
        pos_terminal_no_created_on=term_code,
        mac_id=mac_id,
        receipt_no=receipt_no,
        # billing_start_date=date,
        billing_start_date=billing_date,
        billing_start_time=time_str,
        # billing_end_date=date,
        billing_end_date=billing_date,
        billing_end_time=time_str,
        employee_code=current_user["user_id"],
        time_when_payment_started=time_str,
        time_when_payment_ended=time_str,
        retrieved_from_receipt_number=orig_receipt_no,
        is_refund=True,
        total_quantity_in_bill=0,
        total_items_in_bill=0,
        total_discount_amount=Decimal("0.00"),
        total_manual_discount_amount=Decimal("0.00"),
        total_system_discount_amount=Decimal("0.00"),
        total_net_amount=Decimal("0.00"),
        cgst_amount=Decimal("0.00"),
        sgst_amount=Decimal("0.00"),
        gross_amount=Decimal("0.00"),
        total_amount=Decimal("0.00"),
        rounding=Decimal("0.00"),
        rounded_discount=Decimal("0.00"),
        roundvalue_post_disc=Decimal("0.00"),
        actual_tax_amount=Decimal("0.00"),
        round_tax_amount=Decimal("0.00"),
        round_gross_amount=Decimal("0.00"),
        payment=Decimal("0.00"),
        status="sales",
        manager_code=till.active_manager_id,
        mobile_number="",
        channel=orig_header.channel,
        system_date=today,
    )
    db.add(header)

    # 5️⃣  Insert refund sales rows & accumulate totals -------------------------
    totals = {
        "qty": 0,
        "items": 0,
        "disc": Decimal("0.00"),
        "disc_manual": Decimal("0.00"),
        "net": Decimal("0.00"),
        "cgst": Decimal("0.00"),
        "sgst": Decimal("0.00"),
        "gross": Decimal("0.00"),
        "round_value_post_disc": Decimal("0.00"),
        "round_tax": Decimal("0.00"),
        "round_gross": Decimal("0.00"),
        "total_amount": Decimal("0.00"),
    }

    refund_rows: List[TransactionSalesEntry] = []
    for key, rows in groups.items():
        if key not in change_map:
            continue
        ratio = ratio_by_key[key]
        if ratio == 0:
            continue
        for row in rows:
            clone = TransactionSalesEntry(
                **{k: v for k, v in row.__dict__.items() if not k.startswith("_")}
            )
            clone.unique_number = txn_no
            clone.is_refund = True
            clone.retrieved_from_receipt_number = orig_receipt_no
            clone.bill_no = bill_no
            clone.receipt_no = receipt_no
            clone.channel=orig_channel
            clone.store_code = store_code
            clone.pos_terminal_no = term_code
            clone.pos_terminal_no_created_on = term_code
            # ----------  make the quantity negative  ----------
            refund_qty = int(row.item_quantity * ratio)  # positive int
            clone.item_quantity = -refund_qty  # now negative
            # --------------------------------------------------

            clone.gross_amount = neg(scale(row.gross_amount, ratio))
            clone.net_amount = neg(scale(row.net_amount, ratio))
            clone.total_amount = neg(scale(row.total_amount, ratio))
            clone.item_discount_amount = neg(scale(row.item_discount_amount, ratio))
            clone.item_manual_discount_amount = neg(
                scale(row.item_manual_discount_amount, ratio)
            )
            clone.cgst_amount = neg(scale(row.cgst_amount, ratio))
            clone.sgst_amount = neg(scale(row.sgst_amount, ratio))

            clone.actual_tax_amount = clone.cgst_amount + clone.sgst_amount
            clone.round_tax_amount = q2(clone.actual_tax_amount)
            clone.roundvalue_post_disc = q2(clone.net_amount)
            clone.round_gross_amount = (
                clone.roundvalue_post_disc + clone.round_tax_amount
            )
            clone.rounding = clone.gross_amount - clone.round_gross_amount

            totals["qty"] += clone.item_quantity
            totals["items"] += 1
            totals["disc"] += clone.item_discount_amount
            totals["disc_manual"] += clone.item_manual_discount_amount
            totals["total_amount"] += clone.total_amount
            totals["net"] += clone.net_amount
            totals["cgst"] += clone.cgst_amount
            totals["sgst"] += clone.sgst_amount
            totals["gross"] += clone.gross_amount
            totals["round_value_post_disc"] += clone.roundvalue_post_disc
            totals["round_tax"] += clone.round_tax_amount
            totals["round_gross"] += clone.round_gross_amount

            refund_rows.append(clone)

    db.add_all(refund_rows)

    # 6️⃣  Update header totals --------------------------------------------------
    header.total_quantity_in_bill = totals["qty"]
    header.total_items_in_bill = totals["items"]
    # header.total_discount_amount = q2(totals["disc"])
    header.total_discount_amount = q2(totals["disc_manual"])
    header.total_manual_discount_amount = q2(totals["disc_manual"])
    header.total_net_amount = q2(totals["net"])
    header.cgst_amount = q2(totals["cgst"])
    header.sgst_amount = q2(totals["sgst"])
    header.gross_amount = q2(totals["gross"])
    header.total_amount = q2(totals["total_amount"])
    header.roundvalue_post_disc = q2(totals["round_value_post_disc"])
    header.round_tax_amount = q2(totals["round_tax"])
    header.round_gross_amount = q2(totals["round_gross"])
    header.rounding = header.gross_amount - header.round_gross_amount
    # header.payment = header.gross_amount
    # header.billing_end_date = now.date()
    header.billing_end_date = billing_date
    header.billing_end_time = now.strftime("%H:%M:%S")

    # 6️⃣½  Create refund payment lines -----------------------------------------
    abs_refund = abs(header.gross_amount)  # positive

    # find the next starting line_no for this new txn
    start_line_stmt = select(func.max(TransactionPaymentEntry.line_no)).where(
        TransactionPaymentEntry.unique_number == txn_no
    )
    max_line_no = (await db.scalar(start_line_stmt)) or 0
    next_line_no = max_line_no + 1

    payment_rows: List[TransactionPaymentEntry] = []

    # cash rows – only positives
    # if net_cash_amount > 0:
    #     for old in positive_cash_rows:
    #         share_ratio = old.payment / denom
    #         unrounded = (abs_refund * share_ratio).quantize(
    #             Decimal("0.01"), ROUND_HALF_UP
    #         )

    #         rounded = unrounded.quantize(Decimal("1"), ROUND_HALF_UP)
    #         rounding_diff = unrounded - rounded

    #         payment_rows.append(
    #             TransactionPaymentEntry(
    #                 unique_number=txn_no,
    #                 line_no=next_line_no,
    #                 receipt_no=receipt_no,
    #                 bill_no=bill_no,
    #                 store_code=GLOBAL_VARIABLES["store_code"],
    #                 billing_end_date=now.date(),
    #                 time=now.time(),
    #                 employee_code=current_user["user_id"],
    #                 tender_code=old.tender_code,
    #                 tender_name=old.tender_name,
    #                 payment=neg(rounded),
    #                 change_back=False,
    #                 status="sales",
    #                 pos_terminal_no=old.pos_terminal_no,
    #                 pos_terminal_no_created_on=old.pos_terminal_no_created_on,
    #                 rounding=rounding_diff,
    #             )
    #         )
    #         next_line_no += 1

    # --- cash rows – only positives ------------------------------------------------
    if net_cash_amount > 0:
        cash_slice = (abs_refund * (net_cash_amount / denom)).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )
        positive_total = sum(p.payment for p in positive_cash_rows)  # > 0

        for old in positive_cash_rows:
            share_ratio = old.payment / positive_total  # 0-1
            unrounded = (cash_slice * share_ratio).quantize(
                Decimal("0.01"), ROUND_HALF_UP
            )

            rounded = unrounded.quantize(Decimal("1"), ROUND_HALF_UP)
            rounding_diff = rounded - unrounded # positive if rounded > original; negative if rounded < original

            payment_rows.append(
                TransactionPaymentEntry(
                    unique_number=txn_no,
                    line_no=next_line_no,
                    receipt_no=receipt_no,
                    bill_no=bill_no,
                    store_code=store_code,
                    # billing_end_date=now.date(),
                    billing_end_date=billing_date,
                    time=now.time(),
                    employee_code=current_user["user_id"],
                    tender_code=old.tender_code,
                    tender_name=old.tender_name,
                    payment=neg(rounded),  # money out
                    change_back=False,
                    status="sales",
                    pos_terminal_no=term_code,
                    pos_terminal_no_created_on=term_code,
                    # pos_terminal_no=old.pos_terminal_no,
                    # pos_terminal_no_created_on=old.pos_terminal_no_created_on,
                    rounding=rounding_diff,
                )
            )
            next_line_no += 1

    # non-cash rows
    for old in non_cash_rows:
        share_ratio = abs(old.payment) / denom
        unrounded = (abs_refund * share_ratio).quantize(Decimal("0.01"), ROUND_HALF_UP)

        payment_rows.append(
            TransactionPaymentEntry(
                unique_number=txn_no,
                line_no=next_line_no,
                receipt_no=receipt_no,
                bill_no=bill_no,
                store_code=store_code,
                # billing_end_date=now.date(),
                billing_end_date=billing_date,
                time=now.time(),
                employee_code=current_user["user_id"],
                tender_code=old.tender_code,
                tender_name=old.tender_name,
                payment=neg(unrounded),
                change_back=False,
                status="sales",
                pos_terminal_no=term_code,
                pos_terminal_no_created_on=term_code,
                # pos_terminal_no=old.pos_terminal_no,
                # pos_terminal_no_created_on=old.pos_terminal_no_created_on,
                rounding=Decimal("0.00"),
            )
        )
        next_line_no += 1

    db.add_all(payment_rows)

    # 6¾  Set header.payment from payment rows (sum of actual payments)
    total_payment = sum((r.payment or Decimal("0.00")) for r in payment_rows)  # negative for refunds
    header.payment = q2(total_payment)


    # cash_out = sum(abs(p.payment) for p in payment_rows if is_cash(p.tender_name))
    # if cash_out:
    #     till.till_amount = (till.till_amount or Decimal("0.00")) - cash_out
    #     till.till_amount = till.till_amount.quantize(Decimal("0.01"), ROUND_HALF_UP)

    # ── NEW: aggregate rounded values already stored in payment_rows ----------
    pm_totals: Dict[str, Decimal] = {}
    for row in payment_rows:
        amt = abs(row.payment)  # positive, already rounded
        pm_totals[row.tender_name] = (
            pm_totals.get(row.tender_name, Decimal("0.00")) + amt
        )

    cash_refund_amount_dec = pm_totals.get("Cash", Decimal("0.00"))
    cash_refund_amount_dec = cash_refund_amount_dec.quantize(
        Decimal("1"), ROUND_HALF_UP
    )

    payment_mode_breakup = [
        PaymentModeOut(payment_mode=k, refund_amount=float(v))
        for k, v in pm_totals.items()
    ]

    # NEW: total_refund_amount is now exactly what will move via payment rows
    total_refund_amount_dec = sum(pm_totals.values()).quantize(
        Decimal("0.01"), ROUND_HALF_UP
    )

    # --- till adjustment uses the same cash figure --------------------------------
    if cash_refund_amount_dec:
        till.till_amount = (
            till.till_amount or Decimal("0.00")
        ) - cash_refund_amount_dec
        till.till_amount = till.till_amount.quantize(Decimal("0.01"), ROUND_HALF_UP)

    # 7️⃣  Reason log ------------------------------------------------------------
    reason_row = TransactionReasonLog(
        unique_number=txn_no,
        line_no=0,
        type="Refund",
        reason_text=payload.reason,
        employee_code=current_user["user_id"],
        manager_code=till.active_manager_id,
        pos_terminal=term_code,
        # date=date,
        date=billing_date,
        time=now.time(),
        old_transaction_number=orig_receipt_no,
    )
    db.add(reason_row)

    # await db.commit()

    # return ApplyRefundResponse(
    #     new_transaction_no=txn_no,
    #     refund_breakup=refund_breakup,
    #     total_refund_amount=float(q2(-grand_total)),  # positive value
    # )

    receipt = await refund_receipt_block_handler(txn_no, "ORIGINAL", old_txn, old_bill_no, bill_end_date, bill_end_time, db)
    await db.commit()
    cash_drawer_val = float(cash_refund_amount_dec or 0) > 0

    # ✅ Run checkwise tenderwise after refund commit
    from pos_central.reports import process_checkwise_tenderwise
    try:    
        await process_checkwise_tenderwise(txn_no, db)
    except Exception as e:
        print(f"Error updating checkwise tenderwise: {e}")

    return ApplyRefundResponse(
        new_transaction_no=txn_no,
        refund_breakup=refund_breakup,
        payment_mode_breakup=payment_mode_breakup,
        cash_refund_amount=float(cash_refund_amount_dec),
        total_refund_amount=float(total_refund_amount_dec),
        receipt_json=receipt,  # still positive overall
        to_print=receipt,
        cash_drawer=cash_drawer_val
    )


async def build_order_summaries(
    rows: Iterable[TransactionSalesEntry],
    db: AsyncSession,
) -> Dict[str, List[dict]]:
    """
    Build *order-summary* objects (items / deals / add-ons) exactly like
    your existing `/get-order-summary` route **but**:

    * keeps `store_code`
    * returns a dict keyed by `unique_number`
    * no internal DB calls except one bulk fetch for deal descriptions
    """
    # ── Bucket rows across *all* tickets ─────────────────────────────
    tickets: Dict[str, Dict[str, object]] = defaultdict(
        lambda: {
            "items": [],
            "addons": [],
            "deals_raw": defaultdict(list),  # (deal_no, deal_line_no) → list
        }
    )

    for r in rows:
        tgt = tickets[r.unique_number]
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)
        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if deal_no:
            tgt["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
        elif add_on_no:
            tgt["addons"].append(d)
        else:
            tgt["items"].append(d)

    # ── One bulk fetch for all deal descriptions ────────────────────
    all_deal_nos = {
        deal_no for t in tickets.values() for (deal_no, _) in t["deals_raw"].keys()
    }
    if all_deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(all_deal_nos)
            )
        )
        deal_desc_map = {d.deal_no: d.deal_description for d in desc_rows}
    else:
        deal_desc_map = {}

    # ── Build summary lists per ticket ──────────────────────────────
    out: Dict[str, List[dict]] = {}

    for uniq, grp in tickets.items():
        summary: List[dict] = []

        # (1) loose items
        for it in grp["items"]:
            it["_type"] = "item"
            summary.append(it)

        # (2) deals
        for (deal_no, deal_line_no), deal_items in grp["deals_raw"].items():
            # mark children
            for di in deal_items:
                di["_type"] = "deal_item"

            # gross amount
            total_round_gross = sum(
                Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
            ).quantize(Decimal("0.01"), ROUND_HALF_UP)

            header = {
                "deal_no": deal_no,
                "deal_line_no": deal_line_no,
                "deal_description": deal_desc_map.get(deal_no),
                "round_gross_amount": float(total_round_gross),
                "items": deal_items,
                "item_quantity": deal_items[0].get("item_quantity", 1),
                "line_no": int(deal_line_no) if deal_line_no is not None else 0,
                "time": deal_items[0].get("time", "00:00:00"),
                "add_on_line_no": deal_items[0].get("add_on_line_no"),
                "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
                "store_code": deal_items[0].get("store_code"),  # ← PRESERVE
                "_type": "deal",
            }
            summary.append(header)

        # (3) loose add-ons
        for ad in grp["addons"]:
            ad["_type"] = "addon"
            summary.append(ad)

        # sort & reposition add-ons (same logic as original)
        summary.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))
        i = 0
        while i < len(summary):
            obj = summary[i]
            needs_move = obj["_type"] == "addon" or (
                obj["_type"] == "deal" and obj.get("add_on_line_no")
            )
            if needs_move:
                parent = obj.get("add_on_line_no")
                if parent:
                    parent = int(parent)
                    insert_pos = None
                    for j, chk in enumerate(summary):
                        if chk.get("line_no") == parent and chk["_type"] in {
                            "item",
                            "deal",
                        }:
                            insert_pos = j + 1
                            while insert_pos < len(summary) and str(
                                summary[insert_pos].get("add_on_line_no")
                            ) == str(parent):
                                insert_pos += 1
                            break
                    if insert_pos and insert_pos < i:
                        moved = summary.pop(i)
                        summary.insert(insert_pos, moved)
                        continue
            i += 1

        # flag parents that have a deal as add-on
        parent_lines = {
            int(o.get("add_on_line_no"))
            for o in summary
            if o["_type"] == "deal" and o.get("add_on_line_no")
        }
        for o in summary:
            if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
                o["is_deal_addon"] = True

        # strip helper key
        for o in summary:
            o.pop("_type", None)

        out[uniq] = summary

    return out


@router.post(
    "/close-kiosk-payment",
    summary="Finalize payment, move rows to final tables and clean up temp rows",
    status_code=status.HTTP_200_OK,
)
async def close_payment_endpoint(
    background_tasks: BackgroundTasks,
    # The keys below must be present in the JSON body: {"unique_number": "...", ...}
    transaction_no: str = Body(..., embed=True),
    # token_id: str = Body(..., embed=True),
    # is_change_back: bool = Body(True, embed=True),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict | None = Depends(get_current_user),  # uncomment if needed
):
    from pos_central.payments import close_kiosk_transaction
    """
    Wraps **close_payment()** without using Pydantic schemas.
    Returns `{"status": "SUCCESS"}` or raises 400 if the service reports failure.
    """
    token_id = current_user["short_code"]
    is_change_back = False
    employee_code = current_user["user_id"]
    # result = {"token": token_id, "is_change_back": is_change_back}

    result: str = await close_kiosk_transaction(
        db=db,
        unique_number=transaction_no,
        employee_code=employee_code,
        token_id=token_id,
        background_tasks=background_tasks,
        is_change_back=is_change_back,
    )

    if result != "SUCCESS":
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="close_payment() reported a failure",
        )

    return {"status": result}


@router.post(
    "/kiosk-assign-cashier",
    summary="Bind the current user to a parked / in‑progress transaction’s temp rows",
    status_code=status.HTTP_200_OK,
)
async def assign_employee_to_transaction(
    transaction_no: str = Body(..., embed=True, description="Unique Number"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Updates **employee_code** in:

    * `SF_PXL_Transaction_Header_Pos_Billing`
    * `SF_PXL_Transaction_Sales_Entry_Pos_Billing`
    * `SF_PXL_Transaction_Payment_Entry_Pos_Billing`

    for the supplied `transaction_no`, setting it to the caller’s `user_id`.
    """
    user_id: str | None = current_user.get("user_id")

    if not user_id:
        raise HTTPException(status_code=401, detail="Unauthenticated")

    # ── First confirm the transaction exists in header ─────────────────────────
    header_exists = await db.scalar(
        select(TransactionHeaderPosBilling.transaction_number).where(
            TransactionHeaderPosBilling.transaction_number == transaction_no
        )
    )
    if not header_exists:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"transaction_no {transaction_no} not found",
        )

    # ── Bulk update each table ─────────────────────────────────────────────────
    await db.execute(
        update(TransactionHeaderPosBilling)
        .where(TransactionHeaderPosBilling.transaction_number == transaction_no)
        .values(employee_code=user_id)
    )

    await db.execute(
        update(TransactionSalesEntryPosBilling)
        .where(TransactionSalesEntryPosBilling.unique_number == transaction_no)
        .values(employee_code=user_id)
    )

    await db.execute(
        update(TransactionPaymentEntryPosBilling)
        .where(TransactionPaymentEntryPosBilling.unique_number == transaction_no)
        .values(employee_code=user_id)
    )

    await db.commit()
    return {"status": "SUCCESS", "employee_code": user_id}
