# discount_rules.py
from __future__ import annotations
from dataclasses import dataclass
from decimal import Decimal, ROUND_HALF_UP
from typing import Any, Dict, Iterable, List, Literal, Optional, Set, Tuple

from fastapi import HTTPException, Request
from httpx import AsyncClient
from master_management.models import DiscountHeader, DiscountLine, TransactionDiscountEntryPOSBilling, TransactionDiscountRecords
from pos_central.models import FreeItemsMap, TransactionHeaderPosBilling, TransactionSalesEntryPosBilling
from sqlalchemy import and_, select, func, update
from sqlalchemy.ext.asyncio import AsyncSession
try:
    from httpx import ASGITransport
except ImportError:
    ASGITransport = None  # very old httpx; unlikely in this project
import logging
# Import your models:
# from .models import (
#     DiscountHeader, DiscountLine, TransactionSalesEntryPosBilling,
#     TransactionDiscountRecords, TransactionDiscountEntryPOSBilling
# )
# from .constants import EE_CATEGORY
# from main import app

logger = logging.getLogger("free_items_applier")



EE_CATEGORY = "Employee Empowerment"
MAX_TOTAL_DISCOUNT_PERCENT = 100

ADD_ITEM_PATH = "/add-items-to-cart/"
ADD_DEAL_PATH = "/add-deals-to-cart/"   # matches your curl (trailing slash)


@dataclass
class AddFreeSummary:
    discount_id: str
    unique_number: str
    items_added: List[str]
    deals_added: List[str]


@dataclass
class FreeItemsResult:
    discount_id: str
    store_code: Optional[str]
    items: List[str]
    deals: List[str]

@dataclass
class SnapshotLine:
    unique_number: str
    line_no: int
    item_code: Optional[str]
    deal_no: Optional[str]
    qty: int
    line_total: Decimal  # (unit + modifier) * qty


@dataclass
class DeltaResult:
    # delta_amounts: how much value to comp per line (new lines = full line_total,
    # qty bumps = post_total - pre_total; never < 0)
    delta_amounts: Dict[int, Decimal]
    affected_lines: List[int]
    total_delta: Decimal


def _normalize(value: Optional[str]) -> str:
    if value is None:
        return ""
    return value.strip().lower()


def _unique_preserve_order(values: List[str]) -> List[str]:
    seen = set()
    result: List[str] = []
    for v in values:
        if not v:
            continue
        if v not in seen:
            result.append(v)
            seen.add(v)
    return result

# ----------------------------- Small utilities ------------------------------

def _norm(s: Optional[str]) -> str:
    return (s or "").strip().lower()

def _is_ee(category: Optional[str]) -> bool:
    return _norm(category) == _norm(EE_CATEGORY)

def _line_total(item: "TransactionSalesEntryPosBilling") -> Decimal:
    unit = item.item_unit_price or Decimal("0")
    mod  = item.deal_modifier_added_amount or Decimal("0")
    qty  = item.item_quantity or 0
    return (unit + mod) * qty

# ----------------------------- 1) Header active -----------------------------

def ensure_header_is_active(header: "DiscountHeader") -> None:
    if not header.status:
        raise HTTPException(403, "This discount is inactive.")

# ----------------------------- 2) Stacking policy ---------------------------

async def enforce_stacking_policy(
    db: AsyncSession,
    unique_number: str,
    new_header: "DiscountHeader",
) -> None:
    """
    Rules:
      - If any active discount on cart is EE (100%), reject new.
      - If any active discount on cart has single_discount_applicable=True, reject new.
      - If new_header.single_discount_applicable=True and any active exists, reject with 'delete others first'.
      - Custom/manager (header_id == "0") are treated as multi (single=False).
    """

    # 1) Fetch active records for this cart
    active_q = select(TransactionDiscountRecords).where(
        TransactionDiscountRecords.unique_number == unique_number,
        TransactionDiscountRecords.is_active == True,
    )
    active_records = (await db.execute(active_q)).scalars().all()

    if not active_records:
        # No active discounts -> only new_header rules apply (nothing to block)
        return

    # 2) Immediate EE block: rely on stored category in the record (your API stores it)
    for rec in active_records:
        if _is_ee(getattr(rec, "category", None)):
            raise HTTPException(409, "An employee (100%) discount is already active; no further discounts allowed.")

    # 3) Check if any existing 'single' is active
    #    We need headers for existing records where header_id != "0"
    existing_header_ids: Set[int] = set()
    for rec in active_records:
        hid = (rec.discount_header_id or "").strip()
        if hid and hid != "0":
            try:
                existing_header_ids.add(int(hid))
            except ValueError:
                pass

    existing_singles = False
    if existing_header_ids:
        hdr_q = select(DiscountHeader).where(DiscountHeader.discount_no.in_(existing_header_ids))
        hdr_rows = (await db.execute(hdr_q)).scalars().all()
        existing_singles = any(h.single_discount_applicable for h in hdr_rows)

    if existing_singles:
        raise HTTPException(409, "A single-discount offer is already active; remove it before applying another discount.")

    # 4) If the new one is 'single' and any active exists, reject
    if new_header.single_discount_applicable and active_records:
        raise HTTPException(409, "This is a single-discount offer; remove other active discounts first.")

# ----------------------------- 3) Eligibility --------------------------------

@dataclass(frozen=True)
class Eligibility:
    eligible_keys: Set[Tuple[str, int]]   # (unique_number, line_no)
    matched_deals: Set[str]
    matched_items: Set[str]
    value_cap_by_key: Dict[Tuple[str, int], Decimal]
    has_any: bool

def _norm(s: Optional[str]) -> str:
    return (s or "").strip().lower()


def _to_dec(x: Optional[Decimal]) -> Decimal:
    if x is None:
        return Decimal("0")
    return Decimal(str(x))

def _unit_plus_mod(row: "TransactionSalesEntryPosBilling") -> Decimal:
    unit = _to_dec(row.item_unit_price)
    mod  = _to_dec(row.deal_modifier_added_amount)
    return unit + mod

async def compute_eligibility(
    db: AsyncSession,
    unique_number: str,
    discount_no: int,
) -> Eligibility:
    """
    Modes:
      1) INCLUDE present → eligible = (includes ∩ cart) − excludes
         • Enforce min_qty / max_qty for each included ID.
         • Build per-line value caps so we don't discount surplus beyond max_qty.
      2) Only EXCLUDES   → eligible = (whole cart) − excludes (ignore min/max)
      3) No include/exclude → eligible = whole cart (ignore min/max)

    For deals:
      • We consider quantity of a deal as the shared item_quantity on its component lines.
      • Each component line eligible value cap = (unit+modifier) * allowed_deal_qty.

    Errors:
      • Same ID in include and exclude  → 422
      • Include row present but cart quantity < min_qty → 403
      • Resulting eligible set empty → 403
    """

    # ── 1) Load DiscountLine rows ─────────────────────────────────────────────
    dl_q = select(DiscountLine).where(DiscountLine.discount_no == str(discount_no))
    dl_rows: Iterable[DiscountLine] = (await db.execute(dl_q)).scalars().all()

    include_items: Set[str] = set()
    include_deals: Set[str] = set()
    exclude_items: Set[str] = set()
    exclude_deals: Set[str] = set()

    # min/max maps for includes; key is the ID string
    include_item_qty_bounds: Dict[str, Tuple[Optional[int], Optional[int]]] = {}
    include_deal_qty_bounds: Dict[str, Tuple[Optional[int], Optional[int]]] = {}

    for dl in dl_rows:
        hier = _norm(dl.item_heirarchy)          # 'item' or 'deal'
        hid  = (dl.heirarchy_id or "").strip()
        if not hid:
            continue

        # A single row must not have both flags set
        if getattr(dl, "include", False) and getattr(dl, "exclude", False):
            raise HTTPException(422, f"Invalid DiscountLine: both include and exclude set for ID '{hid}'.")

        is_include = bool(getattr(dl, "include", False))
        is_exclude = bool(getattr(dl, "exclude", False))

        if hier == "deal":
            if is_include:
                include_deals.add(hid)
                # record bounds if provided
                min_q = getattr(dl, "min_qty", None)
                max_q = getattr(dl, "max_qty", None)
                include_deal_qty_bounds[hid] = (min_q, max_q)
            if is_exclude:
                exclude_deals.add(hid)
        else:
            if is_include:
                include_items.add(hid)
                min_q = getattr(dl, "min_qty", None)
                max_q = getattr(dl, "max_qty", None)
                include_item_qty_bounds[hid] = (min_q, max_q)
            if is_exclude:
                exclude_items.add(hid)

    # Conflict: same ID in include & exclude → invalid
    if (include_deals & exclude_deals) or (include_items & exclude_items):
        raise HTTPException(422, "Discount definition invalid: the same ID appears in both include and exclude.")

    has_includes = bool(include_items or include_deals)
    has_excludes = bool(exclude_items or exclude_deals)

    # ── 2) Load cart sales lines ──────────────────────────────────────────────
    cart_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    cart_lines: List["TransactionSalesEntryPosBilling"] = (await db.execute(cart_q)).scalars().all()

    # Build quick indexes
    lines_by_item: Dict[str, List["TransactionSalesEntryPosBilling"]] = {}
    lines_by_deal: Dict[str, List["TransactionSalesEntryPosBilling"]] = {}

    for row in cart_lines:
        if row.deal_no:
            key = row.deal_no.strip()
            lines_by_deal.setdefault(key, []).append(row)
        else:
            code = (row.item_code or "").strip()
            if code:
                lines_by_item.setdefault(code, []).append(row)

    # Convenience sets (for include-mode intersection)
    cart_items: Set[str] = set(lines_by_item.keys())
    cart_deals: Set[str] = set(lines_by_deal.keys())

    # ── 3) Compute eligibility & per-line caps ────────────────────────────────
    eligible_keys: Set[Tuple[str, int]] = set()
    matched_items: Set[str] = set()
    matched_deals: Set[str] = set()
    value_cap_by_key: Dict[Tuple[str, int], Decimal] = {}

    if has_includes:
        # 3a) Items included
        for item_id in include_items:
            if item_id not in cart_items:
                continue  # not present; contributes nothing

            rows = lines_by_item[item_id]
            # cart quantity is the sum of quantities across solo lines
            cart_qty = sum(int(r.item_quantity or 0) for r in rows)

            min_q, max_q = include_item_qty_bounds.get(item_id, (None, None))
            if min_q is not None and cart_qty < int(min_q):
                raise HTTPException(403, f"Minimum quantity for item '{item_id}' is {min_q}, cart has {cart_qty}.")

            # allowed qty (apply max cap)
            allowed_qty = cart_qty
            if max_q is not None:
                allowed_qty = min(cart_qty, int(max_q))

            if allowed_qty <= 0:
                continue

            # Distribute allowed qty across lines deterministically (by line_no)
            remaining = allowed_qty
            for r in sorted(rows, key=lambda x: int(x.line_no)):
                if remaining <= 0:
                    break
                line_qty = int(r.item_quantity or 0)
                take_units = min(line_qty, remaining)
                if take_units > 0:
                    cap_value = _unit_plus_mod(r) * Decimal(take_units)
                    key = (r.unique_number, int(r.line_no))
                    eligible_keys.add(key)
                    matched_items.add(item_id)
                    value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_value
                    remaining -= take_units

        # 3b) Deals included
        for deal_id in include_deals:
            if deal_id not in cart_deals:
                continue  # not present; contributes nothing

            rows = lines_by_deal[deal_id]

            # Deal "qty": per your confirmation, component lines share the occurrence count.
            # We'll read it from any line, but to be safe use the minimum across lines.
            deal_qty = min(int(r.item_quantity or 0) for r in rows)

            min_q, max_q = include_deal_qty_bounds.get(deal_id, (None, None))
            if min_q is not None and deal_qty < int(min_q):
                raise HTTPException(403, f"Minimum quantity for deal '{deal_id}' is {min_q}, cart has {deal_qty}.")

            allowed_deal_qty = deal_qty
            if max_q is not None:
                allowed_deal_qty = min(deal_qty, int(max_q))

            if allowed_deal_qty <= 0:
                continue

            # Each component line gets cap = (unit+mod) * allowed_deal_qty
            for r in rows:
                cap_value = _unit_plus_mod(r) * Decimal(allowed_deal_qty)
                key = (r.unique_number, int(r.line_no))
                eligible_keys.add(key)
                matched_deals.add(deal_id)
                value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_value

        # Remove excludes from the eligible set (both items and deals)
        # Items: solo lines whose item_code is in exclude_items
        # Deals: any line with deal_no in exclude_deals
        filtered_keys: Set[Tuple[str, int]] = set()
        for r in cart_lines:
            key = (r.unique_number, int(r.line_no))
            if key not in eligible_keys:
                continue
            if r.deal_no and r.deal_no.strip() in exclude_deals:
                # drop and remove its cap
                value_cap_by_key.pop(key, None)
                continue
            if not r.deal_no:
                code = (r.item_code or "").strip()
                if code and code in exclude_items:
                    value_cap_by_key.pop(key, None)
                    continue
            filtered_keys.add(key)
        eligible_keys = filtered_keys

    elif has_excludes:
        # Mode 2: whole cart minus excludes — ignore min/max here
        for r in cart_lines:
            # skip excluded deals
            if r.deal_no and r.deal_no.strip() in exclude_deals:
                continue
            # skip excluded solo items
            if not r.deal_no:
                code = (r.item_code or "").strip()
                if code and code in exclude_items:
                    continue
            key = (r.unique_number, int(r.line_no))
            eligible_keys.add(key)
            value_cap_by_key[key] = _unit_plus_mod(r) * Decimal(int(r.item_quantity or 0))

    else:
        # Mode 3: whole cart eligible — ignore min/max
        for r in cart_lines:
            key = (r.unique_number, int(r.line_no))
            eligible_keys.add(key)
            value_cap_by_key[key] = _unit_plus_mod(r) * Decimal(int(r.item_quantity or 0))

    if not eligible_keys:
        raise HTTPException(403, "No eligible items or deals found for this discount.")

    return Eligibility(
        eligible_keys=eligible_keys,
        matched_deals=matched_deals,
        matched_items=matched_items,
        value_cap_by_key=value_cap_by_key,
        has_any=True,
    )

# ----------------------------- 4) Reapply ALL discounts (retroactive) --------

# async def reapply_all_discounts_with_eligibility(
#     db: AsyncSession,
#     unique_number: str,
# ) -> Dict[Tuple[str, int], Decimal]:
#     """
#     Recompute cumulative per-line discount amounts using per-discount eligibility.
#     Returns: { (unique_number, line_no): cumulative_discount_amount }
#     Raises 403 if any discount has no eligible lines or pushes a line above
#     MAX_TOTAL_DISCOUNT_PERCENT.
#     """

#     # ──────────────────────────────────────────────────────────────
#     # 1️⃣  Load all sales lines once
#     # ──────────────────────────────────────────────────────────────
#     cart_q = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     sales_items: Iterable[TransactionSalesEntryPosBilling] = (
#         await db.execute(cart_q)
#     ).scalars().all()

#     if not sales_items:
#         return {}

#     items_by_key: Dict[Tuple[str, int], TransactionSalesEntryPosBilling] = {
#         (it.unique_number, int(it.line_no)): it for it in sales_items
#     }
#     item_totals: Dict[Tuple[str, int], Decimal] = {
#         k: _line_total(v) for k, v in items_by_key.items()
#     }

#     # ──────────────────────────────────────────────────────────────
#     # 2️⃣  Load all active discount records
#     # ──────────────────────────────────────────────────────────────
#     disc_q = select(TransactionDiscountRecords).where(
#         TransactionDiscountRecords.unique_number == unique_number,
#         TransactionDiscountRecords.is_active == True,
#     )
#     records = (await db.execute(disc_q)).scalars().all()
#     if not records:
#         return {k: Decimal("0.00") for k in items_by_key.keys()}

#     # ──────────────────────────────────────────────────────────────
#     # 3️⃣  Bulk-load headers for predefined discounts
#     # ──────────────────────────────────────────────────────────────
#     header_ids: Set[int] = set()
#     for rec in records:
#         hid = (rec.discount_header_id or "").strip()
#         if hid and hid != "0":
#             try:
#                 header_ids.add(int(hid))
#             except ValueError:
#                 pass

#     headers_by_id: Dict[int, DiscountHeader] = {}
#     if header_ids:
#         hdr_q = select(DiscountHeader).where(DiscountHeader.discount_no.in_(header_ids))
#         for h in (await db.execute(hdr_q)).scalars().all():
#             headers_by_id[int(h.discount_no)] = h

#     # ──────────────────────────────────────────────────────────────
#     # 4️⃣  Accumulate per-line contributions
#     # ──────────────────────────────────────────────────────────────
#     cumulative: Dict[Tuple[str, int], Decimal] = {
#         k: Decimal("0.00") for k in items_by_key.keys()
#     }

#     for rec in records:
#         # --- Resolve this discount's eligible lines -----------------
#         hid_str = (rec.discount_header_id or "").strip()
#         if hid_str and hid_str != "0":
#             try:
#                 hid_int = int(hid_str)
#             except ValueError:
#                 raise HTTPException(422, "Malformed discount_header_id.")
#             hdr = headers_by_id.get(hid_int)
#             if not hdr:
#                 raise HTTPException(422, "DiscountHeader missing for active record.")
#             elig = await compute_eligibility(db, unique_number, hid_int)
#             eligible_keys = elig.eligible_keys
#         else:
#             # Custom/manager discount: globally eligible
#             hdr = None
#             eligible_keys = set(items_by_key.keys())

#         # --- No eligible lines? -> reject the whole request ----------
#         if not eligible_keys:
#             raise HTTPException(
#                 403, "No eligible items or deals found for one of the discounts."
#             )

#         eligible_total = sum(item_totals[k] for k in eligible_keys)
#         if eligible_total == 0:
#             raise HTTPException(
#                 403,
#                 "Eligible subset total is zero; cannot apply percentage discount.",
#             )

#         # --- Determine pool (amount-equivalent) ----------------------
#         dtype = _norm(rec.type_of_discount)          # 'amount' / 'percentage'
#         perc  = Decimal(str(rec.discount_perc or 0))
#         amt   = Decimal(str(rec.discount_amount or 0))
#         amt_equiv_record = Decimal(str(rec.discount_amount_equivalent or 0))

#         if dtype == "amount":
#             pool = amt

#         elif dtype == "percentage":
#             # Base pool on ELIGIBLE total
#             pool = (eligible_total * perc) / Decimal("100")

#             # Cap (only for % discounts) using header.discount_cap
#             if hdr and hdr.discount_cap is not None:
#                 cap_amount = Decimal(str(hdr.discount_cap))
#                 if pool > cap_amount:
#                     pool = cap_amount
#             # Store back into record's in-memory object so writers see it
#             amt_equiv_record = pool
#         else:
#             pool = Decimal("0")

#         # --- Prorate pool across eligible lines ----------------------
#         for key in eligible_keys:
#             item_total = item_totals[key]
#             share: Decimal

#             if dtype == "amount":
#                 share = (item_total / eligible_total) * pool

#             elif dtype == "percentage":
#                 if amt_equiv_record > 0:            # capped-% behaves like amount
#                     share = (item_total / eligible_total) * amt_equiv_record
#                 else:                               # uncapped %
#                     share = (item_total * perc) / Decimal("100")
#             else:
#                 share = Decimal("0")

#             cumulative[key] += share

#     # ──────────────────────────────────────────────────────────────
#     # 5️⃣  Per-item ceiling guard (effective %)
#     # ──────────────────────────────────────────────────────────────
#     for key, cum_amt in cumulative.items():
#         item_total = item_totals[key]
#         if item_total == 0:
#             continue
#         eff_pct = (cum_amt / item_total) * Decimal("100")
#         if eff_pct > MAX_TOTAL_DISCOUNT_PERCENT:
#             raise HTTPException(
#                 403,
#                 f"Line-no {key[1]} exceeds the "
#                 f"{MAX_TOTAL_DISCOUNT_PERCENT}% discount limit.",
#             )

#     # ──────────────────────────────────────────────────────────────
#     # 6️⃣  Write back item fields & commit (same rounding logic)
#     # ──────────────────────────────────────────────────────────────
#     for key, item in items_by_key.items():
#         item_total = item_totals[key]
#         cum        = cumulative[key]

#         item.item_manual_discount_amount = cum.quantize(
#             Decimal("0.01"), rounding=ROUND_HALF_UP
#         )
#         item.item_manual_discount_percent = (
#             ((cum / item_total) * Decimal("100")).quantize(
#                 Decimal("0.01"), rounding=ROUND_HALF_UP
#             )
#             if item_total > 0
#             else Decimal("0")
#         )
#         item.net_amount = (item_total - cum).quantize(
#             Decimal("0.01"), rounding=ROUND_HALF_UP
#         )

#         item.cgst_amount = (
#             item.net_amount * (item.cgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         item.sgst_amount = (
#             item.net_amount * (item.sgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         item.gross_amount = (
#             item.net_amount + item.cgst_amount + item.sgst_amount
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         item.total_amount = item_total.quantize(
#             Decimal("0.01"), rounding=ROUND_HALF_UP
#         )
#         item.rounded_discount = item.item_manual_discount_amount
#         item.roundvalue_post_disc = item.net_amount
#         item.actual_tax_amount = (
#             item.cgst_amount + item.sgst_amount
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         item.round_tax_amount = item.actual_tax_amount
#         item.round_gross_amount = (
#             item.roundvalue_post_disc + item.round_tax_amount
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         item.rounding = (
#             item.gross_amount - item.round_gross_amount
#         ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

#         db.add(item)  # mark as dirty

#     await db.commit()
#     return cumulative




async def reapply_all_discounts_with_eligibility(
    db: AsyncSession,
    unique_number: str,
) -> Dict[Tuple[str, int], Decimal]:
    """
    Recompute cumulative per-line discount amounts using per-discount eligibility
    and per-line value caps (min_qty / max_qty aware).

    Returns: { (unique_number, line_no): cumulative_discount_amount }

    Raises 403 if any active discount has no eligible lines or pushes a line above
    MAX_TOTAL_DISCOUNT_PERCENT (per-item ceiling). Percentage discounts with
    eligible_total == 0 also raise a 403.
    """

    # ──────────────────────────────────────────────────────────────
    # 1) Load all sales lines once
    # ──────────────────────────────────────────────────────────────
    cart_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_items: Iterable[TransactionSalesEntryPosBilling] = (
        await db.execute(cart_q)
    ).scalars().all()

    if not sales_items:
        return {}

    # Map (unique, line_no) -> ORM row and pre-tax "line total"
    items_by_key: Dict[Tuple[str, int], TransactionSalesEntryPosBilling] = {
        (row.unique_number, int(row.line_no)): row for row in sales_items
    }
    item_totals: Dict[Tuple[str, int], Decimal] = {
        key: _line_total(row) for key, row in items_by_key.items()
    }

    # ──────────────────────────────────────────────────────────────
    # 2) Load all active discount records
    # ──────────────────────────────────────────────────────────────
    disc_q = select(TransactionDiscountRecords).where(
        TransactionDiscountRecords.unique_number == unique_number,
        TransactionDiscountRecords.is_active == True,
    )
    records = (await db.execute(disc_q)).scalars().all()
    if not records:
        return {k: Decimal("0.00") for k in items_by_key.keys()}

    # ──────────────────────────────────────────────────────────────
    # 3) Bulk-load headers for predefined discounts
    # ──────────────────────────────────────────────────────────────
    header_ids: Set[int] = set()
    for rec in records:
        hid = (rec.discount_header_id or "").strip()
        if hid and hid != "0":
            try:
                header_ids.add(int(hid))
            except ValueError:
                pass

    headers_by_id: Dict[int, DiscountHeader] = {}
    if header_ids:
        hdr_q = select(DiscountHeader).where(DiscountHeader.discount_no.in_(header_ids))
        for h in (await db.execute(hdr_q)).scalars().all():
            headers_by_id[int(h.discount_no)] = h

    # ──────────────────────────────────────────────────────────────
    # 4) Accumulate per-line contributions
    # ──────────────────────────────────────────────────────────────
    cumulative: Dict[Tuple[str, int], Decimal] = {
        key: Decimal("0.00") for key in items_by_key.keys()
    }

    for rec in records:
        # ---- Resolve eligibility + caps for this record ----------------------
        hid_str = (rec.discount_header_id or "").strip()
        if hid_str and hid_str != "0":
            try:
                hid_int = int(hid_str)
            except ValueError:
                raise HTTPException(422, "Malformed discount_header_id.")
            hdr = headers_by_id.get(hid_int)
            if not hdr:
                raise HTTPException(422, "DiscountHeader missing for active record.")

            elig = await compute_eligibility(db, unique_number, hid_int)
            eligible_keys = elig.eligible_keys
            value_cap_by_key = elig.value_cap_by_key  # NEW: per-line eligible value caps
        else:
            # Custom/manager/global discount → whole cart eligible, cap == full totals
            hdr = None
            eligible_keys = set(items_by_key.keys())
            value_cap_by_key = {k: item_totals[k] for k in eligible_keys}

        # ---- No eligible lines? → reject -------------------------------------
        if not eligible_keys:
            raise HTTPException(403, "No eligible items or deals found for one of the discounts.")

        # ---- Eligible total (use caps, not raw totals) -----------------------
        eligible_total = sum(
            value_cap_by_key.get(key, item_totals[key])
            for key in eligible_keys
        )

        # If the entire eligible value is zero, % discounts cannot proceed
        if eligible_total == 0:
            dtype = _norm(rec.type_of_discount)
            if dtype == "percentage":
                raise HTTPException(
                    403, "Eligible subset total is zero; cannot apply percentage discount."
                )
            # amount discount with zero eligible_total → nothing to allocate
            continue

        # ---- Determine pool (amount-equivalent) ------------------------------
        dtype = _norm(rec.type_of_discount)                 # 'amount' | 'percentage'
        perc  = Decimal(str(rec.discount_perc or 0))
        amt   = Decimal(str(rec.discount_amount or 0))
        # we may update this in-memory for % discounts
        amt_equiv_record = Decimal(str(rec.discount_amount_equivalent or 0))

        if dtype == "amount":
            pool = amt
            # do not discount more than the capped eligible value
            if pool > eligible_total:
                pool = eligible_total

        elif dtype == "percentage":
            # Base pool on CAPPED eligible total
            pool = (eligible_total * perc) / Decimal("100")

            # Header-level cap for % discounts (if any)
            if hdr and hdr.discount_cap is not None:
                cap_amount = Decimal(str(hdr.discount_cap))
                if pool > cap_amount:
                    pool = cap_amount

            # Keep in-memory record aligned (useful for downstream usage)
            amt_equiv_record = pool
        else:
            pool = Decimal("0")

        if pool <= 0:
            continue

        # ---- Allocate shares using CAPPED weights ----------------------------
        allocated = Decimal("0")
        for key in eligible_keys:
            # weight = max value this line can receive from THIS discount
            weight = value_cap_by_key.get(key, item_totals[key])

            if eligible_total > 0:
                share = (weight / eligible_total) * pool
            else:
                share = Decimal("0")

            # clamp to this line's cap
            if share > weight:
                share = weight

            # (optional) avoid over-allocation due to rounding
            remaining = pool - allocated
            if share > remaining:
                share = remaining

            # round to 2 decimals
            share = share.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if share < Decimal("0.00"):
                share = Decimal("0.00")

            allocated += share
            cumulative[key] += share
        rec.discount_amount_equivalent = allocated.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        db.add(rec)

    # ──────────────────────────────────────────────────────────────
    # 5) Per-item ceiling guard (effective % per line)
    # ──────────────────────────────────────────────────────────────
    # Note: In your "single discount" world this will usually be a no-op,
    # but we keep it for safety and parity with prior behavior.
    max_cap_pct = Decimal(str(MAX_TOTAL_DISCOUNT_PERCENT))
    for key, cum_amt in cumulative.items():
        line_total = item_totals[key]
        if line_total <= 0:
            continue
        eff_pct = (cum_amt / line_total) * Decimal("100")
        if eff_pct > max_cap_pct:
            raise HTTPException(
                403,
                f"Line-no {key[1]} exceeds the {MAX_TOTAL_DISCOUNT_PERCENT}% discount limit.",
            )

    # ──────────────────────────────────────────────────────────────
    # 6) Write back item fields & commit (same rounding logic)
    # ──────────────────────────────────────────────────────────────
    for key, item in items_by_key.items():
        line_total = item_totals[key]
        cum        = cumulative[key]

        item.item_manual_discount_amount = cum.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.item_manual_discount_percent = (
            ((cum / line_total) * Decimal("100")).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if line_total > 0
            else Decimal("0")
        )
        item.net_amount = (line_total - cum).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        item.cgst_amount = (
            item.net_amount * (item.cgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.sgst_amount = (
            item.net_amount * (item.sgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.gross_amount = (
            item.net_amount + item.cgst_amount + item.sgst_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.total_amount = line_total.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.rounded_discount = item.item_manual_discount_amount
        item.roundvalue_post_disc = item.net_amount
        item.actual_tax_amount = (
            item.cgst_amount + item.sgst_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.round_tax_amount = item.actual_tax_amount
        item.round_gross_amount = (
            item.roundvalue_post_disc + item.round_tax_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.rounding = (
            item.gross_amount - item.round_gross_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        db.add(item)

    await db.commit()
    return cumulative

# ----------------------------- 5) Insert entries for LATEST discount ---------

async def insert_discount_lines_for_items_for_latest(
    db: AsyncSession,
    unique_number: str,
    latest_record: "TransactionDiscountRecords",
):
    """
    Inserts rows in TransactionDiscountEntryPOSBilling ONLY for lines eligible
    for the *latest* discount, storing the *latest* discount's portion per line.

    discount_amount  -> per-line amount share
    discount_perc    -> per-line effective percent = share / item_total * 100
    """

    # A) Load sales lines (status='sales')
    sales_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_items = (await db.execute(sales_q)).scalars().all()
    if not sales_items:
        return

    items_by_key = {(it.unique_number, int(it.line_no)): it for it in sales_items}
    item_totals  = {k: _line_total(v) for k, v in items_by_key.items()}

    # B) Determine eligibility for latest
    hid_str = (latest_record.discount_header_id or "").strip()
    if hid_str and hid_str != "0":
        try:
            hid_int = int(hid_str)
        except ValueError:
            # malformed header id -> nothing to insert
            return
        elig = await compute_eligibility(db, unique_number, hid_int)
        eligible_keys = elig.eligible_keys
    else:
        # custom/manager: globally eligible
        eligible_keys = set(items_by_key.keys())

    if not eligible_keys:
        return

    # C) Determine amount-equivalent / percent for latest
    dtype = _norm(latest_record.type_of_discount)
    perc  = Decimal(str(latest_record.discount_perc or 0))
    amt   = Decimal(str(latest_record.discount_amount or 0))
    amt_equiv = Decimal(str(latest_record.discount_amount_equivalent or 0))

    eligible_total = sum(item_totals[k] for k in eligible_keys)
    if eligible_total == 0:
        return

    # D) Find current max line_no (step 1000)
    result = await db.execute(
        select(func.max(TransactionDiscountEntryPOSBilling.line_no)).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number
        )
    )
    max_line_no = result.scalar() or 0
    next_line_no = max_line_no + 1000

    # E) Insert entries for eligible keys only (latest portion)
    for key in sorted(eligible_keys, key=lambda k: k[1]):  # stable order by line_no
        item = items_by_key[key]
        item_total = item_totals[key]

        if dtype == "amount":
            share = (item_total / eligible_total) * amt

        elif dtype == "percentage":
            if amt_equiv > 0:
                share = (item_total / eligible_total) * amt_equiv
            else:
                share = (item_total * perc) / Decimal("100")
        else:
            share = Decimal("0")

        share = share.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        eff_percent = (
            ((share / item_total) * Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if item_total > 0 else Decimal("0")
        )

        entry = TransactionDiscountEntryPOSBilling(
            unique_number=item.unique_number or "blank",
            bill_no=item.bill_no or "blank",
            store_code=item.store_code or "blank",
            pos_terminal_no=item.pos_terminal_no or "blank",
            pos_terminal_no_created_on=item.pos_terminal_no_created_on or "blank",
            receipt_no=item.receipt_no or "blank",
            line_no=next_line_no,
            tse_line_no=item.line_no,
            item_no=item.item_code or "blank",
            type_of_discount=latest_record.type_of_discount,
            discount_perc=eff_percent,
            discount_amount=share,
            status="active",
        )
        db.add(entry)
        next_line_no += 1000

    await db.commit()


async def enforce_stacking_policy_for_custom(db: AsyncSession, unique_number: str) -> None:
    recs = (await db.execute(
        select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number == unique_number,
            TransactionDiscountRecords.is_active == True,
        )
    )).scalars().all()

    if not recs:
        return

    # Block if any EE exists
    for r in recs:
        if (r.category or "").strip().lower() == EE_CATEGORY.strip().lower():
            raise HTTPException(409, "An employee (100%) discount is already active; no further discounts allowed.")

    # Block if any existing single header is active
    hdr_ids = []
    for r in recs:
        hid = (r.discount_header_id or "").strip()
        if hid and hid != "0":
            try:
                hdr_ids.append(int(hid))
            except ValueError:
                pass
    if hdr_ids:
        hdrs = (await db.execute(
            select(DiscountHeader).where(DiscountHeader.discount_no.in_(hdr_ids))
        )).scalars().all()
        if any(h.single_discount_applicable for h in hdrs):
            raise HTTPException(409, "A single-discount offer is already active; remove it before applying another discount.")
        


async def get_store_code_for_cart(
    db: AsyncSession,
    unique_number: str,
) -> Optional[str]:
    """
    Look up store_code for the cart from TransactionHeaderPosBilling.
    """
    stmt = select(TransactionHeaderPosBilling.store_code).where(
        TransactionHeaderPosBilling.transaction_number == unique_number
    )
    row = await db.execute(stmt)
    store_code: Optional[str] = row.scalar()
    return store_code


async def fetch_free_items_for_discount_for_cart(
    db: AsyncSession,
    discount_id: str,
    unique_number: str,
) -> FreeItemsResult:
    """
    Resolve store_code from the cart, then fetch active free items/deals
    for category='Discounts' and the given discount_id from SF_PXL_Free_Items_Map.

    For now, prints the results and returns them.
    """

    # 1) Resolve store_code from the cart header
    store_code = await get_store_code_for_cart(db, unique_number)
    if not store_code:
        # If cart header is missing, fail fast with a clear message
        raise HTTPException(404, f"Cart header not found for {unique_number} (cannot resolve store_code).")

    # 2) Build the query clearly (no tricky one-liners)
    stmt = select(FreeItemsMap).where(
        FreeItemsMap.category == "Discounts",
        FreeItemsMap.category_id == str(discount_id),
        FreeItemsMap.store_code == store_code,
        FreeItemsMap.is_active == True,   # noqa: E712
    )

    result = await db.execute(stmt)
    rows = result.scalars().all()

    # 3) Split into items vs deals (case-insensitive)
    items: List[str] = []
    deals: List[str] = []

    for row in rows:
        hierarchy = _normalize(row.item_hierarchy)
        hid = (row.hierarchy_id or "").strip()

        if hierarchy == "item":
            items.append(hid)
        elif hierarchy == "deal":
            deals.append(hid)
        else:
            # Unknown label; skip to keep the code safe
            continue

    # 4) De-duplicate while preserving order
    items = _unique_preserve_order(items)
    deals = _unique_preserve_order(deals)

    # 5) Print now (business asked to print for the moment)
    if not items and not deals:
        print(f"[FREE ITEMS] Discount {discount_id} @ {store_code}: no free Items/Deals found.")
    else:
        print(f"[FREE ITEMS] Discount {discount_id} @ {store_code} → Items: {items}")
        print(f"[FREE ITEMS] Discount {discount_id} @ {store_code} → Deals:  {deals}")

    return FreeItemsResult(
        discount_id=str(discount_id),
        store_code=store_code,
        items=items,
        deals=deals,
    )


def _mask_mac(mac: Optional[str]) -> str:
    """
    Mask a MAC address to reduce PII in logs.
    Example: 00:1A:2B:3C:4D:5E -> **:**:**:**:**:5E
    """
    if not mac:
        return ""
    parts = mac.split(":")
    if len(parts) != 6:
        return "***"
    return "**:**:**:**:**:" + parts[-1]


def _pass_through_headers(request: Request) -> Dict[str, str]:
    """
    Extract required headers and return a sanitized copy for logging.
    """
    auth = request.headers.get("Authorization")
    mac = request.headers.get("Mac-Id")

    if not auth:
        raise HTTPException(401, "Missing Authorization header.")
    if not mac:
        raise HTTPException(400, "Missing Mac-Id header.")

    masked_mac = _mask_mac(mac)
    # Log that we have headers, but never log the token
    logger.debug("[FREE ITEMS] Headers present | mac_id=%s | auth=provided", masked_mac)

    return {
        "Authorization": auth,      # real header for the internal call
        "Mac-Id": mac,              # real header for the internal call
        "Content-Type": "application/json",
    }


def _safe_str(obj: Any, limit: int = 600) -> str:
    """
    Safe string for logs, trimmed to `limit` characters.
    """
    text = str(obj)
    if len(text) > limit:
        return text[:limit] + " ... (truncated)"
    return text



async def _post_internal_json(
    path: str,
    payload: Dict[str, Any],
    headers: Dict[str, str],
) -> Dict[str, Any]:
    from main import app
    """
    Call a route inside the same FastAPI app using ASGI transport (no real network).
    Follows redirects and, if necessary, retries with the toggled trailing slash.
    Logs start/end and raises HTTPException on failure.
    """
    if ASGITransport is None:
        logger.error("[FREE ITEMS] httpx.ASGITransport unavailable")
        raise HTTPException(500, "ASGITransport not available in httpx version.")

    def toggle_slash(p: str) -> str:
        return p[:-1] if p.endswith("/") else (p + "/")

    attempts = [path]
    # If the caller sent a non-slash path, also try with slash (or vice versa)
    if toggle_slash(path) not in attempts:
        attempts.append(toggle_slash(path))

    unique_no = payload.get("unique_no") or payload.get("unique_number") or "unknown"

    transport = ASGITransport(app=app)
    async with AsyncClient(
        transport=transport,
        base_url="http://internal",
        follow_redirects=True,     # ← allow httpx to follow relative redirects
    ) as client:
        last_status = None
        last_body = ""
        last_location = ""

        for attempt_path in attempts:
            logger.info(
                "[FREE ITEMS] POST start | path=%s | unique_no=%s | payload=%s",
                attempt_path, unique_no, _safe_str(payload),
            )
            resp = await client.post(attempt_path, json=payload, headers=headers)

            last_status = resp.status_code
            last_body = _safe_str(resp.text)
            last_location = resp.headers.get("location", "")

            logger.info(
                "[FREE ITEMS] POST end   | path=%s | unique_no=%s | status=%s | location=%s | response=%s",
                attempt_path, unique_no, last_status, last_location, last_body,
            )

            # Success? return JSON (or empty dict if no JSON)
            if last_status // 100 == 2:
                try:
                    return resp.json()
                except Exception:
                    return {}

            # If we got a redirect and we still have another attempt (toggled slash), try it
            if last_status in (307, 308):
                logger.warning(
                    "[FREE ITEMS] Redirect (%s) on %s; next attempt with toggled slash.",
                    last_status, attempt_path,
                )
                continue

            # Any other failure → raise now (fail fast)
            try:
                detail_obj = resp.json()
            except Exception:
                detail_obj = last_body or "<no detail>"
            logger.error(
                "[FREE ITEMS] POST failed | path=%s | unique_no=%s | status=%s | detail=%s",
                attempt_path, unique_no, last_status, _safe_str(detail_obj),
            )
            raise HTTPException(last_status, f"Internal call {attempt_path} failed: {detail_obj}")

    # If we’re here, we tried both variants and still didn’t succeed (likely redirect loop)
    msg = f"Internal call failed after attempts {attempts}; last status={last_status}, location={last_location}, body={last_body}"
    logger.error("[FREE ITEMS] %s", msg)
    raise HTTPException(last_status or 500, msg)
    


async def add_free_items_or_deals_to_cart(
    db: AsyncSession,
    request: Request,
    discount_id: str,
    unique_number: str,
) -> AddFreeSummary:
    """
    1) Resolve free items/deals for this discount and this cart (store scoped, active only).
    2) Call internal add-deal, then add-item endpoints.
    3) STOP AT FIRST ERROR (fail fast). We do not proceed or partially succeed.
       Note: Earlier successful adds remain unless you later add compensation logic.
    """

    logger.info(
        "[FREE ITEMS] Begin add for discount_id=%s | unique_no=%s",
        discount_id,
        unique_number,
    )

    # 1) Get free items/deals
    free_result = await fetch_free_items_for_discount_for_cart(
        db=db,
        discount_id=str(discount_id),
        unique_number=unique_number,
    )

    items = list(free_result.items)
    deals = list(free_result.deals)

    logger.info(
        "[FREE ITEMS] Lookup result | discount_id=%s | store=%s | items=%s | deals=%s",
        discount_id,
        free_result.store_code,
        items,
        deals,
    )

    if not items and not deals:
        message = (
            f"No free Items/Deals configured for discount {discount_id} "
            f"at store {free_result.store_code}."
        )
        logger.warning("[FREE ITEMS] %s", message)
        raise HTTPException(403, message)

    # 2) Propagate auth/device headers
    headers = _pass_through_headers(request)

    items_added: List[str] = []
    deals_added: List[str] = []

    # 3) Add deals first (fail fast)
    for deal_no in deals:
        payload = {
            "deal_no": deal_no,
            "item_code": "",
            "add_on_no": {},      # per your curl
            "type": "",
            "order_type": "Deal",
            "unique_no": unique_number,
        }
        logger.info(
            "[FREE ITEMS] Adding deal | discount_id=%s | unique_no=%s | deal_no=%s",
            discount_id, unique_number, deal_no,
        )
        _ = await _post_internal_json(ADD_DEAL_PATH, payload, headers)
        deals_added.append(deal_no)
        logger.info(
            "[FREE ITEMS] Added deal OK | discount_id=%s | unique_no=%s | deal_no=%s",
            discount_id, unique_number, deal_no,
        )

    # 4) Add items (fail fast)
    for item_code in items:
        payload = {
            "item_code": item_code,
            "unique_no": unique_number,
            "order_type": "Item",
        }
        logger.info(
            "[FREE ITEMS] Adding item | discount_id=%s | unique_no=%s | item_code=%s",
            discount_id, unique_number, item_code,
        )
        _ = await _post_internal_json(ADD_ITEM_PATH, payload, headers)
        items_added.append(item_code)
        logger.info(
            "[FREE ITEMS] Added item OK | discount_id=%s | unique_no=%s | item_code=%s",
            discount_id, unique_number, item_code,
        )

    logger.info(
        "[FREE ITEMS] Completed add | discount_id=%s | unique_no=%s | items_added=%s | deals_added=%s",
        discount_id,
        unique_number,
        items_added,
        deals_added,
    )

    return AddFreeSummary(
        discount_id=str(discount_id),
        unique_number=unique_number,
        items_added=items_added,
        deals_added=deals_added,
    )


def _to_decimal(value: Optional[Decimal]) -> Decimal:
    if value is None:
        return Decimal("0")
    return Decimal(str(value))


def _line_total(row: "TransactionSalesEntryPosBilling") -> Decimal:
    unit = _to_decimal(row.item_unit_price)
    mod  = _to_decimal(row.deal_modifier_added_amount)
    qty  = int(row.item_quantity or 0)
    return (unit + mod) * qty


async def snapshot_cart_lines(
    db: AsyncSession,
    unique_number: str,
) -> Dict[int, SnapshotLine]:
    """
    Build a snapshot of sales lines keyed by line_no.
    Only status='sales' lines are considered.
    """
    stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    rows = (await db.execute(stmt)).scalars().all()

    snapshot: Dict[int, SnapshotLine] = {}

    for row in rows:
        total = _line_total(row)
        snap = SnapshotLine(
            unique_number=row.unique_number,
            line_no=int(row.line_no),
            item_code=(row.item_code or None),
            deal_no=(row.deal_no or None),
            qty=int(row.item_quantity or 0),
            line_total=total,
        )
        snapshot[snap.line_no] = snap

    return snapshot

def _matches_grant(
    snap_line: SnapshotLine,
    granted_items: List[str],
    granted_deals: List[str],
) -> bool:
    """
    A line "belongs" to this free grant if:
      - it's part of a granted deal (deal_no in granted_deals), OR
      - it's a solo item (deal_no is None) and item_code in granted_items.
    """
    if snap_line.deal_no:
        return snap_line.deal_no.strip() in granted_deals
    else:
        code = (snap_line.item_code or "").strip()
        return (code != "") and (code in granted_items)


def compute_free_delta_for_lines(
    pre: Dict[int, SnapshotLine],
    post: Dict[int, SnapshotLine],
    granted_items: List[str],
    granted_deals: List[str],
) -> DeltaResult:
    """
    Compare pre vs post snapshots and compute the per-line "delta amount"
    that should be given back as free. The delta is restricted to lines that
    match the grant (see _matches_grant).
    """
    delta_amounts: Dict[int, Decimal] = {}
    affected_lines: List[int] = []

    # Consider only post lines (new or updated). Pre-only lines can't be part of the recent grant.
    for line_no, post_line in post.items():
        if not _matches_grant(post_line, granted_items, granted_deals):
            continue

        pre_line = pre.get(line_no)

        if pre_line is None:
            # New line created by the grant
            delta = post_line.line_total
        else:
            # Existing line: only comp the incremental amount (never negative)
            inc = post_line.line_total - pre_line.line_total
            delta = inc if inc > Decimal("0") else Decimal("0")

        if delta > Decimal("0"):
            delta_amounts[line_no] = delta
            affected_lines.append(line_no)

    # Sum the delta
    total_delta = Decimal("0")
    for amount in delta_amounts.values():
        total_delta += amount

    return DeltaResult(
        delta_amounts=delta_amounts,
        affected_lines=affected_lines,
        total_delta=total_delta,
    )


async def apply_free_items_discount(
    db: AsyncSession,
    http_request: Request,
    header: "DiscountHeader",
    unique_number: str,
) -> Dict[str, object]:
    """
    Full flow for 'Free Items' category:
      1) Resolve free items/deals (store-scoped, active).
      2) Snapshot PRE.
      3) Add deals then items via internal routes (fail-fast).
      4) Snapshot POST.
      5) Compute delta per line among the granted items/deals.
      6) If total_delta == 0 -> 403.
      7) Insert discount record (percentage=100, amount_equiv=total_delta, category='Free Items').
      8) Apply pool ONLY to affected lines, with weights = delta_amounts (so qty bumps get only the increment).
      9) Insert per-line entries for this latest discount only.
     10) Update header's total discount amount.
    """
    logger.info("[FREE-FLOW] Start | discount_no=%s | unique_no=%s", header.discount_no, unique_number)

    # 0) Min bill check for Free Items (whole cart)
    min_bill_value = header.min_bill_value
    if min_bill_value is not None:
        sales_total_stmt = select(
            func.sum(
                (
                    TransactionSalesEntryPosBilling.item_unit_price
                    + func.coalesce(TransactionSalesEntryPosBilling.deal_modifier_added_amount, 0)
                ) * TransactionSalesEntryPosBilling.item_quantity
            )
        ).where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        total_pre_tax = (await db.execute(sales_total_stmt)).scalar() or Decimal("0.00")
        if total_pre_tax < Decimal(min_bill_value):
            raise HTTPException(
                403,
                f"Cart value ({total_pre_tax}) is below the minimum bill value "
                f"required for this Free Items discount ({min_bill_value}).",
            )

    # 1) Resolve free items/deals for this cart+store
    free_map = await fetch_free_items_for_discount_for_cart(
        db=db,
        discount_id=str(header.discount_no),
        unique_number=unique_number,
    )
    granted_items = list(free_map.items)
    granted_deals = list(free_map.deals)

    if not granted_items and not granted_deals:
        raise HTTPException(403, "No free Items/Deals configured for this discount at this store.")

    # 2) Snapshot PRE
    pre = await snapshot_cart_lines(db, unique_number)

    # 3) Add to cart (deals first, then items), fail-fast
    _ = await add_free_items_or_deals_to_cart(
        db=db,
        request=http_request,
        discount_id=str(header.discount_no),
        unique_number=unique_number,
    )

    # 4) Snapshot POST
    post = await snapshot_cart_lines(db, unique_number)

    # 5) Compute delta
    delta = compute_free_delta_for_lines(pre, post, granted_items, granted_deals)
    if delta.total_delta <= Decimal("0"):
        logger.warning(
            "[FREE-FLOW] Nothing added to cart for discount_no=%s | unique_no=%s",
            header.discount_no, unique_number
        )
        raise HTTPException(403, "Nothing new was added to the cart for this discount.")

    # 6) Insert the discount record (percentage 100, with a known pool=total_delta)
    latest_record = TransactionDiscountRecords(
        unique_number=unique_number,
        type_of_discount="percentage",
        discount_description=header.discount_description or "Free Items",
        discount_perc=Decimal("100.00"),
        discount_amount=Decimal("0.00"),
        discount_amount_equivalent=delta.total_delta,   # the pool to distribute
        category="Free Items",
        discount_cap=None,            # ignored for Free Items
        min_bill_value=None,          # ignored for Free Items
        discount_header_id=str(header.discount_no),
        is_active=True,               # assuming column exists; else omit
    )
    db.add(latest_record)
    await db.flush()  # make sure PK is available

    logger.info(
        "[FREE-FLOW] Inserted discount record | id=%s | pool=%s",
        getattr(latest_record, "discount_id", "n/a"),
        str(delta.total_delta),
    )

    # 7) Apply the pool ONLY to affected lines using weights=delta_amount
    #    Here, because weights equal the delta_amount per line, the share equals delta_amount.
    #    We still quantize to 2 decimals and cap to the line_total (<= 100% per line).
    for line_no in delta.affected_lines:
        # We must load the *current* post row to update manual fields + taxes
        row = post[line_no]
        item_total = row.line_total

        # Share for this line = delta amount
        raw_share = delta.delta_amounts[line_no]
        share = raw_share.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        # Cap at 100% of line total (Free Items can hit 100%, not exceed)
        if item_total > Decimal("0") and share > item_total:
            share = item_total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        # Load the ORM row for update
        # (We need the row instance from the session, not the snapshot)
        fetch_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.line_no == line_no,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        orm_row = (await db.execute(fetch_stmt)).scalars().first()
        if not orm_row:
            # Very unlikely: row vanished after snapshot
            raise HTTPException(409, f"Line {line_no} not found for update.")

        # Previous manual discount (should be 0 in single-discount world, but we add defensively)
        prev_manual = _to_decimal(orm_row.item_manual_discount_amount)

        new_manual = (prev_manual + share).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        orm_row.item_manual_discount_amount = new_manual

        # Effective percent for the *current* state of the line
        if item_total > Decimal("0"):
            eff_percent = ((new_manual / item_total) * Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        else:
            eff_percent = Decimal("0.00")
        orm_row.item_manual_discount_percent = eff_percent

        # Recompute net/taxes/gross/rounding (same order and rounding as your code)
        orm_row.net_amount = (item_total - new_manual).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        orm_row.cgst_amount = (
            orm_row.net_amount * _to_decimal(orm_row.cgst_percent) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        orm_row.sgst_amount = (
            orm_row.net_amount * _to_decimal(orm_row.sgst_percent) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        orm_row.gross_amount = (
            orm_row.net_amount + orm_row.cgst_amount + orm_row.sgst_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        orm_row.total_amount = item_total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        orm_row.rounded_discount = new_manual
        orm_row.roundvalue_post_disc = orm_row.net_amount
        orm_row.actual_tax_amount = (orm_row.cgst_amount + orm_row.sgst_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        orm_row.round_tax_amount = orm_row.actual_tax_amount
        orm_row.round_gross_amount = (orm_row.roundvalue_post_disc + orm_row.round_tax_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        orm_row.rounding = (orm_row.gross_amount - orm_row.round_gross_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        db.add(orm_row)

    # 8) Insert per-line discount entries for the latest discount only
    #    We will create entries only for affected lines. Each entry stores:
    #      - amount = share (delta for that line)
    #      - percent = share / current line_total * 100
    #    We allocate new line_nos in steps of 1000 (your convention).
    result = await db.execute(
        select(func.max(TransactionDiscountEntryPOSBilling.line_no)).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number
        )
    )
    max_line_no = result.scalar() or 0
    next_line_no = int(max_line_no) + 1000

    # We'll need the latest ORM rows for each affected line to populate fields like bill_no, store_code, etc.
    for line_no in delta.affected_lines:
        fetch_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.line_no == line_no,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        orm_row = (await db.execute(fetch_stmt)).scalars().first()
        if not orm_row:
            continue

        # current totals and current manual discount (after our update)
        item_total = _line_total(orm_row)
        line_share = delta.delta_amounts[line_no].quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        if item_total > Decimal("0"):
            eff_percent = ((line_share / item_total) * Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        else:
            eff_percent = Decimal("0.00")

        entry = TransactionDiscountEntryPOSBilling(
            unique_number=orm_row.unique_number or "blank",
            bill_no=orm_row.bill_no or "blank",
            store_code=orm_row.store_code or "blank",
            pos_terminal_no=orm_row.pos_terminal_no or "blank",
            pos_terminal_no_created_on=orm_row.pos_terminal_no_created_on or "blank",
            receipt_no=orm_row.receipt_no or "blank",
            line_no=next_line_no,
            tse_line_no=orm_row.line_no,
            item_no=orm_row.item_code or "blank",
            type_of_discount="percentage",  # consistent with the record
            discount_perc=eff_percent,
            discount_amount=line_share,
            status="active",
        )
        db.add(entry)
        next_line_no += 1000

    # 9) Update header total_discount_amount (sum of manual discounts on sales lines)
    discount_sum_stmt = select(
        func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
    ).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    total_discount_amount_db = (await db.execute(discount_sum_stmt)).scalar() or Decimal("0.00")

    update_stmt = (
        update(TransactionHeaderPosBilling)
        .where(TransactionHeaderPosBilling.transaction_number == unique_number)
        .values(total_discount_amount=total_discount_amount_db)
    )
    await db.execute(update_stmt)

    await db.commit()

    logger.info(
        "[FREE-FLOW] Done | discount_no=%s | unique_no=%s | affected=%s | pool=%s",
        header.discount_no,
        unique_number,
        delta.affected_lines,
        str(delta.total_delta),
    )
    # cart_status = await get_user_cart_status(employee_code, db)

    return {
        "message": "Free Items discount applied.",
        "discount_record_id": getattr(latest_record, "discount_id", None),
        "affected_lines": delta.affected_lines,
        "pool": str(delta.total_delta),
        "total_discount_amount": str(total_discount_amount_db),
    }