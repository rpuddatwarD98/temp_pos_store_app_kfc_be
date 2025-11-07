from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from decimal import Decimal, ROUND_HALF_UP
from typing import List, Dict

from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, conint, Field
import pytz
from sqlalchemy import literal, select, or_
from sqlalchemy.ext.asyncio import AsyncSession

from config.database import get_app_db
from pos_central.models import (
    BillNoSequence,
    TillStatus,
    TransactionHeader,
    TransactionReceiptSequence,
    TransactionSalesEntry,
)
from pos_central.schema import ChangeIn
from config.enum import GLOBAL_VARIABLES
from pos_central.services import generate_unique_number


DEC2 = Decimal("0.01")
NEG = Decimal("-1")


# handy constant
def neg(val: Decimal) -> Decimal:
    """Return the same value with a minus sign (0 stays 0)."""
    return val if val == 0 else val * NEG


def q2(val: Decimal) -> Decimal:
    return val.quantize(DEC2, ROUND_HALF_UP)


def is_cash(tender_name: str) -> bool:
    """Loose check for cash tenders."""
    return tender_name.strip().lower() == "cash"


def scale(val: Decimal | None, ratio: Decimal) -> Decimal:
    return Decimal(str(val or 0)) * ratio


async def fetch_original_groups(
    db: AsyncSession, txn_no: str
) -> Dict[int, List[TransactionSalesEntry]]:
    """
    Group original sale rows by *logical line*:
      • item / add-on  → its own line_no
      • deal rows      → their shared deal_line_no
    """
    stmt = select(TransactionSalesEntry).where(
        TransactionSalesEntry.unique_number == txn_no,
        TransactionSalesEntry.status == "sales",
    )
    result = await db.execute(stmt)
    rows = result.scalars().all()

    grouped: Dict[int, List[TransactionSalesEntry]] = defaultdict(list)
    for r in rows:
        key_raw = r.deal_line_no if r.deal_no else r.line_no
        try:
            key = int(key_raw)
        except (TypeError, ValueError):
            continue  # skip malformed keys
        grouped[key].append(r)
    return grouped


def group_changes(changes: List[ChangeIn]) -> Dict[int, int]:
    out: Dict[int, int] = {}
    for c in changes:
        key = int(c.line_no)
        if key in out:
            raise HTTPException(
                status_code=400, detail=f"Duplicate line_no {key} in request body"
            )
        out[key] = c.return_quantity
    return out


def clone_as_refund(
    row: TransactionSalesEntry,
    ratio: Decimal,
    original_txn: str,
    new_txn: str,
) -> TransactionSalesEntry:
    """Return a new TransactionSalesEntry populated for refund."""
    clone = TransactionSalesEntry(**{k: v for k, v in row.__dict__.items() if not k.startswith("_")})  # type: ignore[arg-type]

    # basic identifiers
    clone.unique_number = new_txn
    clone.is_refund = True
    clone.retrieved_from_receipt_number = original_txn

    # scale base numeric fields
    clone.item_quantity = int(row.item_quantity * ratio)
    clone.gross_amount = scale(row.gross_amount, ratio)
    clone.net_amount = scale(row.net_amount, ratio)
    clone.total_amount = scale(row.total_amount, ratio)
    clone.item_unit_price = scale(row.item_unit_price, ratio)
    clone.item_discount_amount = scale(row.item_discount_amount, ratio)
    clone.item_manual_discount_amount = scale(row.item_manual_discount_amount, ratio)
    clone.cgst_amount = scale(row.cgst_amount, ratio)
    clone.sgst_amount = scale(row.sgst_amount, ratio)
    clone.deal_modifier_added_amount = scale(row.deal_modifier_added_amount, ratio)

    # derive rounded columns
    clone.actual_tax_amount = clone.cgst_amount + clone.sgst_amount
    clone.round_tax_amount = q2(clone.actual_tax_amount)
    clone.roundvalue_post_disc = q2(clone.net_amount)
    clone.round_gross_amount = clone.roundvalue_post_disc + clone.round_tax_amount
    clone.rounding = clone.gross_amount - clone.round_gross_amount

    return clone


async def create_new_transaction_header(
    db: AsyncSession,
    transaction_data,  # keep as Pydantic schema or dict with 'channel'
    obj: dict,  # contains employee_code, pos_terminal_no, mac_id
):
    """
    Create a **new** header in `TransactionHeader` (permanent table).

    The function no longer returns an existing header; it always generates a
    fresh transaction number, guaranteeing uniqueness in the permanent table.
    """
    try:
        # ── current date / time in IST
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        today_date = now.date()
        time_str = now.strftime("%H:%M:%S")

        store_code_str = str(GLOBAL_VARIABLES["store_code"]).zfill(4)
        terminal_code = obj["pos_terminal_no"].upper()
        employee_code = obj["employee_code"]
        mac_id = obj["mac_id"]

        # ── Validate till assignment
        till = await db.scalar(
            select(TillStatus).where(
                TillStatus.active_user_id == employee_code,
                TillStatus.till_assign_status == 1,
            )
        )
        if not till:
            raise HTTPException(
                status_code=400, detail="Till is not assigned to the cashier"
            )
        if not till.active_manager_id:
            raise HTTPException(status_code=400, detail="Active manager ID is required")

        # ── Generate a unique transaction number
        while True:
            txn_no = await generate_unique_number(store_code_str, terminal_code)
            exists = await db.scalar(
                select(TransactionHeader)
                .where(TransactionHeader.transaction_number == txn_no)
                .limit(1)
            )
            if not exists:
                break  # got a unique one

        # ── Bill-number sequence logic (unchanged)
        bill_seq = await db.scalar(
            select(BillNoSequence)
            .where(BillNoSequence.store_code == GLOBAL_VARIABLES["store_code"])
            .order_by(BillNoSequence.bill_no.desc())
            .limit(1)
        )
        if not bill_seq:
            bill_seq = BillNoSequence(
                bill_no="0001",
                store_code=GLOBAL_VARIABLES["store_code"],
                bill_no_length=4,
            )
            db.add(bill_seq)
            await db.commit()
            bill_no = "0001"
            bill_seq.bill_no = "0002"
        else:
            bill_no = bill_seq.bill_no
            length = bill_seq.bill_no_length
            next_no = int(bill_no) + 1
            if next_no > 10**length - 1:
                next_no = 1
            bill_seq.bill_no = str(next_no).zfill(length)
        db.add(bill_seq)

        # ── Create the permanent header
        header = TransactionHeader(
            transaction_number=txn_no,
            bill_no=bill_no,
            store_code=GLOBAL_VARIABLES["store_code"],
            pos_terminal_no=terminal_code,
            billing_start_date=today_date,
            billing_start_time=time_str,
            employee_code=employee_code,
            total_quantity_in_bill=0,
            total_items_in_bill=0,
            total_discount_amount=Decimal("0.00"),
            total_manual_discount_amount=Decimal("0.00"),
            total_system_discount_amount=Decimal("0.00"),
            total_net_amount=Decimal("0.00"),
            cgst_amount=Decimal("0.00"),
            sgst_amount=Decimal("0.00"),
            gross_amount=Decimal("0.00"),
            payment=Decimal("0.00"),
            manager_code=till.active_manager_id,
            channel=transaction_data.channel,
            pos_terminal_no_created_on=terminal_code,
            mac_id=mac_id,
        )

        db.add(header)
        await db.commit()
        await db.refresh(header)

        return {"transaction_number": txn_no}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error while creating transaction header: {e}",
        )


async def gen_unique_txn(db: AsyncSession, store: str, term: str) -> str:
    """Loop until a transaction number unique in TransactionHeader."""
    while True:
        txn = await generate_unique_number(store, term)
        exists = await db.scalar(
            select(literal(1))
            .where(TransactionHeader.transaction_number == txn)
            .limit(1)
        )
        if not exists:
            return txn


async def next_bill_no(db: AsyncSession, store: str) -> str:
    seq = await db.scalar(
        select(BillNoSequence)
        .where(BillNoSequence.store_code == store)
        .order_by(BillNoSequence.bill_no.desc())
        .limit(1)
    )
    if not seq:
        seq = BillNoSequence(store_code=store, bill_no="0001", bill_no_length=4)
        db.add(seq)
        await db.commit()
        bill = "0001"
        seq.bill_no = "0002"
    else:
        bill = seq.bill_no
        length = seq.bill_no_length
        nxt = int(bill) + 1
        if nxt > 10**length - 1:
            nxt = 1
        seq.bill_no = str(nxt).zfill(length)
    db.add(seq)
    return bill


# async def next_receipt_no(db: AsyncSession, store: str, term: str) -> str:
#     seq = await db.scalar(
#         select(ReceiptSeq)
#         .where(ReceiptSeq.short_code == term)
#         .limit(1)
#     )
#     if not seq:
#         seq = ReceiptSeq(short_code=term, receipt_sequence="0000000002")
#         db.add(seq)
#         receipt = f"{store}{term}0000000001"
#     else:
#         receipt = f"{store}{term}{seq.receipt_sequence}"
#         nxt = int(seq.receipt_sequence) + 1
#         seq.receipt_sequence = str(nxt).zfill(10)
#     db.add(seq)
#     return receipt


async def next_receipt_no(db: AsyncSession, store_code: str, short_code: str) -> str:

    receipt_seq_stmt = select(TransactionReceiptSequence).where(
        TransactionReceiptSequence.short_code == short_code
    )
    receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

    if not receipt_seq_obj:
        raise ValueError(f"Invalid token_id: {short_code}")

    receipt_sequence = receipt_seq_obj.receipt_sequence

    receipt_no = f"{store_code}{short_code}{receipt_sequence}"
    new_seq = (int(receipt_sequence) + 1) % 10_000_000_000
    receipt_seq_obj.receipt_sequence = str(new_seq).zfill(10)
    return receipt_no


def normalise_payment_mode(raw: str | None) -> str | None:
    """
    1. Remove 'Change Returned'
    2. Drop duplicate names
    3. Sort alphabetically so order is stable
    """
    if not raw:
        return raw

    # split → strip → filter out change-returned
    names = [
        n.strip()
        for n in raw.split(",")
        if n.strip() and n.strip().lower() != "change returned"
    ]

    # deduplicate (case-insensitive) while preserving original case
    seen, unique = set(), []
    for name in names:
        key = name.lower()
        if key not in seen:
            seen.add(key)
            unique.append(name)

    # canonical order: alphabetical, case-insensitive
    unique.sort(key=str.lower)

    return ", ".join(unique)
