
from __future__ import annotations
from dataclasses import dataclass
from datetime import datetime
from decimal import ROUND_DOWN, Decimal, ROUND_HALF_UP
import json
from typing import Dict, Iterable, List, Optional, Set, Tuple

from fastapi import HTTPException, Request
import httpx
import pytz
from sqlalchemy import and_, asc, desc, distinct, func, select, update, delete
from sqlalchemy.ext.asyncio import AsyncSession

from master_management.models import DiscountHeader, DiscountLine, TransactionDiscountEntryPOSBilling, TransactionDiscountRecords
from pos_central.discount_helper import reset_discount_on_sales_entries
from pos_central.models import FreeItemsMap, TransactionHeaderPosBilling, TransactionSalesEntryPosBilling
from pos_central.multi_discount_helpers import insert_discount_lines_for_items_for_latest

try:
    from httpx import ASGITransport
except ImportError:
    ASGITransport = None  # very old httpx; unlikely in this project
import logging


# Import your ORM models and constants
# from .models import (
#     TransactionSalesEntryPosBilling,
#     TransactionHeaderPosBilling,
#     TransactionDiscountRecords,
#     TransactionDiscountEntryPOSBilling,
#     DiscountHeader,
#     DiscountLine,
#     FreeItemsMap,
# )
# from .settings import MAX_TOTAL_DISCOUNT_PERCENT, EE_CATEGORY

EE_CATEGORY = "Employee Empowerment"
MAX_TOTAL_DISCOUNT_PERCENT = 100

ADD_ITEM_PATH = "/add-items-to-cart/"
ADD_DEAL_PATH = "/add-deals-to-cart/"   # matches your curl (trailing slash)

def _norm(s: Optional[str]) -> str:
    return (s or "").strip().lower()

def _to_dec(x) -> Decimal:
    if x is None:
        return Decimal("0")
    return Decimal(str(x))

def _unit_plus_mod(row: "TransactionSalesEntryPosBilling") -> Decimal:
    unit = _to_dec(row.item_unit_price)
    mod  = _to_dec(row.deal_modifier_added_amount)
    return unit + mod

def _line_total(row: "TransactionSalesEntryPosBilling") -> Decimal:
    """Pre-tax line total including deal modifier, multiplied by quantity."""
    return _unit_plus_mod(row) * Decimal(int(row.item_quantity or 0))



@dataclass(frozen=True)
class Eligibility:
    eligible_keys: Set[Tuple[str, int]]                 # (unique_number, line_no)
    matched_deals: Set[str]
    matched_items: Set[str]
    value_cap_by_key: Dict[Tuple[str, int], Decimal]    # per-line eligible value cap
    has_any: bool





def normalize_grants_payload(raw) -> List[Dict]:
    """
    Accepts JSON string or list and returns a clean list of:
      {"kind": "Item"|"Deal", "code": str, "qty": int>=1}
    """
    if isinstance(raw, str):
        try:
            raw = json.loads(raw)
        except Exception:
            return []
    if not isinstance(raw, list):
        return []

    cleaned: List[Dict] = []
    for g in raw:
        if not isinstance(g, dict):
            continue
        kind = (g.get("kind") or "").strip().title()
        code = (g.get("code") or "").strip()
        qty  = g.get("qty", 1)
        try:
            qty = int(qty)
        except Exception:
            qty = 1
        if kind in ("Item", "Deal") and code and qty > 0:
            cleaned.append({"kind": kind, "code": code, "qty": qty})
    return cleaned


async def compute_eligibility_from_free_grants(
    db: AsyncSession,
    unique_number: str,
    free_grant_payload: Optional[str],
) -> "Eligibility":
    """
    Build eligibility ONLY from the grants payload saved on the discount record.
    - Items: consider solo lines (deal_no is NULL) with that item_code.
             Cap value to 'qty' units across those lines (deterministic by line_no).
    - Deals: find component lines with deal_no == grant.code; deal 'qty' is the
             MIN(item_quantity) across its component lines. Cap to grant 'qty'.

    Returns an Eligibility with:
      eligible_keys: set[(unique_number, line_no)]
      value_cap_by_key: Decimal caps (unit+modifier) * allowed_units
      matched_items / matched_deals: informational
      has_any: bool
    """
    grants = normalize_grants_payload(free_grant_payload)
    print(f"[GRANTS DEBUG] Payload: {free_grant_payload}")
    print(f"[GRANTS DEBUG] Normalized grants: {grants}")
    if not grants:
        # If a Free Items record reaches here without payload, treat as config error
        raise HTTPException(422, "Free Items discount has no free_grant_payload.")

    # Load cart lines once
    cart_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    cart_lines: List["TransactionSalesEntryPosBilling"] = (
        await db.execute(cart_q)
    ).scalars().all()
    print(f"[CART DEBUG] Found {len(cart_lines)} sales lines")
    # Index by item and by deal for quick lookups
    lines_by_item: Dict[str, List["TransactionSalesEntryPosBilling"]] = {}
    lines_by_deal: Dict[str, List["TransactionSalesEntryPosBilling"]] = {}
    for row in cart_lines:
        print(f"  Line {row.line_no}: item_code='{row.item_code}' (type={type(row.item_code)}), "
              f"qty={row.item_quantity}, deal_no={row.deal_no}, status={row.status}")
        if row.deal_no:
            deal = row.deal_no.strip()
            if deal:
                lines_by_deal.setdefault(deal, []).append(row)
        else:
            code = (row.item_code or "").strip()
            if code:
                lines_by_item.setdefault(code, []).append(row)

    eligible_keys: Set[Tuple[str, int]] = set()
    value_cap_by_key: Dict[Tuple[str, int], Decimal] = {}
    matched_items: Set[str] = set()
    matched_deals: Set[str] = set()

    # Walk each grant and cap per its qty
    for g in grants:
        kind = g["kind"]          # "Item" | "Deal"
        code = g["code"]
        qty  = int(g["qty"])

        if kind == "Item":
            if code not in lines_by_item:
                # The checkout validator should have rejected earlier if missing.
                # Here we just skip safely.
                continue

            # Total available units across solo lines
            remaining = qty
            rows = sorted(lines_by_item[code], key=lambda r: int(r.line_no))
            for r in rows:
                if remaining <= 0:
                    break
                line_units = int(r.item_quantity or 0)
                take_units = min(line_units, remaining)
                if take_units <= 0:
                    continue

                cap_value = _unit_plus_mod(r) * Decimal(take_units)
                print(f"[CAP DEBUG] Line {r.line_no}: unit={r.item_unit_price}, mod={r.deal_modifier_added_amount}, "
                    f"qty={r.item_quantity}, take_units={take_units}, cap_value={cap_value}")
                key = (r.unique_number, int(r.line_no))

                eligible_keys.add(key)
                matched_items.add(code)
                value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_value

                remaining -= take_units

        else:  # "Deal"
            if code not in lines_by_deal:
                continue

            rows = lines_by_deal[code]
            # Deal occurrences = MIN qty across its components
            deal_qty = min(int(r.item_quantity or 0) for r in rows) if rows else 0
            allowed = min(deal_qty, qty)
            if allowed <= 0:
                continue

            # Each component line has value cap = (unit+modifier) * allowed
            for r in rows:
                cap_value = _unit_plus_mod(r) * Decimal(allowed)
                key = (r.unique_number, int(r.line_no))

                eligible_keys.add(key)
                matched_deals.add(code)
                value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_value

    if not eligible_keys:
        raise HTTPException(403, "No eligible free items/deals present for this discount.")

    return Eligibility(
        eligible_keys=eligible_keys,
        matched_deals=matched_deals,
        matched_items=matched_items,
        value_cap_by_key=value_cap_by_key,
        has_any=True,
    )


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
    """

    # 1) Load lines
    dl_q = select(DiscountLine).where(DiscountLine.discount_no == str(discount_no))
    dl_rows: Iterable[DiscountLine] = (await db.execute(dl_q)).scalars().all()

    include_items: Set[str] = set()
    include_deals: Set[str] = set()
    exclude_items: Set[str] = set()
    exclude_deals: Set[str] = set()

    # include qty bounds
    include_item_qty_bounds: Dict[str, Tuple[Optional[int], Optional[int]]] = {}
    include_deal_qty_bounds: Dict[str, Tuple[Optional[int], Optional[int]]] = {}

    for dl in dl_rows:
        hier = _norm(dl.item_heirarchy)  # 'item' | 'deal'
        hid  = (dl.heirarchy_id or "").strip()
        if not hid:
            continue

        if getattr(dl, "include", False) and getattr(dl, "exclude", False):
            raise HTTPException(422, f"Invalid DiscountLine: both include and exclude set for '{hid}'.")

        is_inc = bool(getattr(dl, "include", False))
        is_exc = bool(getattr(dl, "exclude", False))

        if hier == "deal":
            if is_inc:
                include_deals.add(hid)
                include_deal_qty_bounds[hid] = (getattr(dl, "min_qty", None), getattr(dl, "max_qty", None))
            if is_exc:
                exclude_deals.add(hid)
        else:
            if is_inc:
                include_items.add(hid)
                include_item_qty_bounds[hid] = (getattr(dl, "min_qty", None), getattr(dl, "max_qty", None))
            if is_exc:
                exclude_items.add(hid)

    if (include_deals & exclude_deals) or (include_items & exclude_items):
        raise HTTPException(422, "Discount definition invalid: same ID appears in both include and exclude.")

    has_includes = bool(include_items or include_deals)
    has_excludes = bool(exclude_items or exclude_deals)

    # 2) Load cart sales lines
    cart_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    cart_lines: List[TransactionSalesEntryPosBilling] = (await db.execute(cart_q)).scalars().all()

    lines_by_item: Dict[str, List[TransactionSalesEntryPosBilling]] = {}
    lines_by_deal: Dict[str, List[TransactionSalesEntryPosBilling]] = {}

    for row in cart_lines:
        if row.deal_no:
            lines_by_deal.setdefault(row.deal_no.strip(), []).append(row)
        else:
            code = (row.item_code or "").strip()
            if code:
                lines_by_item.setdefault(code, []).append(row)

    cart_items: Set[str] = set(lines_by_item.keys())
    cart_deals: Set[str] = set(lines_by_deal.keys())

    # 3) Build eligible sets + caps
    eligible_keys: Set[Tuple[str, int]] = set()
    matched_items: Set[str] = set()
    matched_deals: Set[str] = set()
    value_cap_by_key: Dict[Tuple[str, int], Decimal] = {}

    if has_includes:
        # Items
        for item_id in include_items:
            if item_id not in cart_items:
                continue
            rows = lines_by_item[item_id]
            cart_qty = sum(int(r.item_quantity or 0) for r in rows)

            min_q, max_q = include_item_qty_bounds.get(item_id, (None, None))
            if min_q is not None and cart_qty < int(min_q):
                raise HTTPException(403, f"Minimum quantity for item '{item_id}' is {min_q}, cart has {cart_qty}.")

            allowed_qty = cart_qty if max_q is None else min(cart_qty, int(max_q))
            if allowed_qty <= 0:
                continue

            remaining = allowed_qty
            for r in sorted(rows, key=lambda x: int(x.line_no)):
                if remaining <= 0:
                    break
                line_qty = int(r.item_quantity or 0)
                take_units = min(line_qty, remaining)
                if take_units > 0:
                    cap_val = _unit_plus_mod(r) * Decimal(take_units)
                    key = (r.unique_number, int(r.line_no))
                    eligible_keys.add(key)
                    matched_items.add(item_id)
                    value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_val
                    remaining -= take_units

        # Deals
        for deal_id in include_deals:
            if deal_id not in cart_deals:
                continue
            rows = lines_by_deal[deal_id]
            deal_qty = min(int(r.item_quantity or 0) for r in rows)

            min_q, max_q = include_deal_qty_bounds.get(deal_id, (None, None))
            if min_q is not None and deal_qty < int(min_q):
                raise HTTPException(403, f"Minimum quantity for deal '{deal_id}' is {min_q}, cart has {deal_qty}.")

            allowed_deal_qty = deal_qty if max_q is None else min(deal_qty, int(max_q))
            if allowed_deal_qty <= 0:
                continue

            for r in rows:
                cap_val = _unit_plus_mod(r) * Decimal(allowed_deal_qty)
                key = (r.unique_number, int(r.line_no))
                eligible_keys.add(key)
                matched_deals.add(deal_id)
                value_cap_by_key[key] = value_cap_by_key.get(key, Decimal("0")) + cap_val

        # Remove excludes
        filtered_keys: Set[Tuple[str, int]] = set()
        for r in cart_lines:
            key = (r.unique_number, int(r.line_no))
            if key not in eligible_keys:
                continue
            if r.deal_no and r.deal_no.strip() in exclude_deals:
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
        # Whole cart minus excludes (ignore min/max)
        for r in cart_lines:
            if r.deal_no and r.deal_no.strip() in exclude_deals:
                continue
            if not r.deal_no:
                code = (r.item_code or "").strip()
                if code and code in exclude_items:
                    continue
            key = (r.unique_number, int(r.line_no))
            eligible_keys.add(key)
            value_cap_by_key[key] = _unit_plus_mod(r) * Decimal(int(r.item_quantity or 0))

    else:
        # No include/exclude → whole cart (ignore min/max)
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

async def _eligible_total_capped_for_record(
    db: AsyncSession,
    unique_number: str,
    rec: "TransactionDiscountRecords",
) -> Decimal:
    """
    Returns the sum of *capped eligible value* for THIS record only.
    - Free Items: derive from stored free_grant_payload.
    - Predefined (has header id): derive from DiscountLine includes/excludes with min/max.
    - Custom/manager (no header id): return 0 (we skip min-bill for these).
    """
    category = _norm(getattr(rec, "category", None))
    if category == "free items":
        elig = await compute_eligibility_from_free_grants(
            db=db,
            unique_number=unique_number,
            free_grant_payload=getattr(rec, "free_grant_payload", None),
        )
        value_cap_by_key = elig.value_cap_by_key or {}
        total = Decimal("0.00")
        for cap in value_cap_by_key.values():
            total += (cap if isinstance(cap, Decimal) else Decimal(str(cap)))
        return total

    # predefined?
    hid_str = (rec.discount_header_id or "").strip()
    if hid_str and hid_str != "0":
        try:
            hid = int(hid_str)
        except ValueError:
            return Decimal("0.00")  # malformed, let the main flow handle it
        elig = await compute_eligibility(db, unique_number, hid)
        value_cap_by_key = elig.value_cap_by_key or {}
        total = Decimal("0.00")
        for cap in value_cap_by_key.values():
            total += (cap if isinstance(cap, Decimal) else Decimal(str(cap)))
        return total

    # custom/manager → treat as 0 so base_total == whole cart
    return Decimal("0.00")

async def _eligible_total_and_is_blanket_for_record(
    db: AsyncSession,
    unique_number: str,
    rec: "TransactionDiscountRecords",
) -> tuple[Decimal, bool]:
    """
    Returns:
      (eligible_total_capped, is_blanket_full_cart)

    is_blanket_full_cart == True when the eligible set covers every sales line
    with a cap equal to that line's full pre-tax value (i.e., whole-cart eligible).
    """
    # Load sales lines (status='sales')
    sales_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    rows = (await db.execute(sales_q)).scalars().all()
    if not rows:
        return (Decimal("0"), False)

    # Build indexes
    items_by_key = {(r.unique_number, int(r.line_no)): r for r in rows}
    item_totals   = {k: _line_total(v) for k, v in items_by_key.items()}
    all_keys      = set(items_by_key.keys())

    # Figure eligibility for this record
    rec_category = _norm(getattr(rec, "category", None))
    hid_str = (rec.discount_header_id or "").strip()

    if rec_category == "free items":
        elig = await compute_eligibility_from_free_grants(
            db=db,
            unique_number=unique_number,
            free_grant_payload=getattr(rec, "free_grant_payload", None),
        )
        eligible_keys    = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)

    elif hid_str and hid_str != "0":
        # Predefined discount via DiscountLine rules
        try:
            hid_int = int(hid_str)
        except ValueError:
            return (Decimal("0"), False)  # malformed id; treat as non-blanket
        elig = await compute_eligibility(db, unique_number, hid_int)
        eligible_keys    = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)

    else:
        # Custom/manager: whole cart eligible
        eligible_keys    = set(all_keys)
        value_cap_by_key = {k: item_totals[k] for k in eligible_keys}

    # Eligible total (capped)
    eligible_total = Decimal("0")
    for k in eligible_keys:
        eligible_total += value_cap_by_key.get(k, item_totals[k])

    # Blanket if we cover ALL lines and caps equal each line's full value
    is_blanket = False
    if eligible_keys == all_keys and all(
        value_cap_by_key.get(k, Decimal("0")) >= item_totals[k] for k in all_keys
    ):
        is_blanket = True

    return (eligible_total, is_blanket)

async def _eligible_total_and_flags_for_record(
    db: AsyncSession,
    unique_number: str,
    rec: "TransactionDiscountRecords",
) -> tuple[Decimal, bool, bool]:
    """
    Returns:
      (eligible_total_capped, is_blanket_full_cart, exclude_only)
    """
    sales_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    rows = (await db.execute(sales_q)).scalars().all()
    if not rows:
        return (Decimal("0"), False, False)

    items_by_key = {(r.unique_number, int(r.line_no)): r for r in rows}
    item_totals   = {k: _line_total(v) for k, v in items_by_key.items()}
    all_keys      = set(items_by_key.keys())

    rec_category = _norm(getattr(rec, "category", None))
    hid_str = (rec.discount_header_id or "").strip()

    exclude_only = False

    if rec_category == "free items":
        elig = await compute_eligibility_from_free_grants(
            db=db,
            unique_number=unique_number,
            free_grant_payload=getattr(rec, "free_grant_payload", None),
        )
        eligible_keys    = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)

    elif hid_str and hid_str != "0":
        try:
            hid_int = int(hid_str)
        except ValueError:
            return (Decimal("0"), False, False)

        elig = await compute_eligibility(db, unique_number, hid_int)
        eligible_keys    = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)

        # Detect exclude-only (excludes present, includes absent)
        dl_rows = (await db.execute(
            select(DiscountLine.include, DiscountLine.exclude).where(
                DiscountLine.discount_no == str(hid_int)
            )
        )).all()
        has_includes = any(bool(r[0]) for r in dl_rows)
        has_excludes = any(bool(r[1]) for r in dl_rows)
        exclude_only = (has_excludes and not has_includes)

    else:
        eligible_keys    = set(all_keys)
        value_cap_by_key = {k: item_totals[k] for k in eligible_keys}

    eligible_total = Decimal("0")
    for k in eligible_keys:
        eligible_total += value_cap_by_key.get(k, item_totals[k])

    # Blanket (covers every line with full value caps)
    is_blanket = (
        eligible_keys == all_keys and
        all(value_cap_by_key.get(k, Decimal("0")) >= item_totals[k] for k in all_keys)
    )

    return (eligible_total, is_blanket, exclude_only)


async def _minbill_base_total_for_record(
    db: AsyncSession,
    unique_number: str,
    rec: "TransactionDiscountRecords",
) -> Decimal:
    """
    Returns the cart total to compare against min_bill_value per the new rule:
      • Free Items         -> cart_total - total(granted subset)
      • Regular (excludes) -> cart_total - total(explicit excluded subset)
      • Regular (includes-only / none) -> cart_total
    Totals are pre-tax and include deal modifiers in the same way as elsewhere.
    """
    cart_total = await _cart_total_pre_tax(db, unique_number)
    cat = _norm(getattr(rec, "category", None))

    # --- Free Items: subtract granted subset (from stored payload) ---
    if cat == "free items":
        elig = await compute_eligibility_from_free_grants(
            db=db,
            unique_number=unique_number,
            free_grant_payload=getattr(rec, "free_grant_payload", None),
        )
        grants_total = Decimal("0")
        for v in (elig.value_cap_by_key or {}).values():
            grants_total += Decimal(v or 0)
        return (cart_total - grants_total).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # --- Regular discounts ---
    hid_str = (rec.discount_header_id or "").strip()
    # Custom/manager or malformed header → no excludes considered
    if not hid_str or hid_str == "0":
        return cart_total

    try:
        hid_int = int(hid_str)
    except ValueError:
        return cart_total  # treat as no excludes

    # Load DiscountLine rows to find EXCLUDES only
    dl_rows = (
        await db.execute(select(DiscountLine).where(DiscountLine.discount_no == str(hid_int)))
    ).scalars().all()

    exclude_items: set[str] = set()
    exclude_deals: set[str] = set()
    for dl in dl_rows:
        if bool(getattr(dl, "exclude", False)):
            hier = _norm(dl.item_heirarchy)
            hid  = (dl.heirarchy_id or "").strip()
            if not hid:
                continue
            if hier == "deal":
                exclude_deals.add(hid)
            else:
                exclude_items.add(hid)

    # If no explicit excludes, use whole cart
    if not exclude_items and not exclude_deals:
        return cart_total

    # Sum excluded subset currently in cart (status='sales')
    sales_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    rows = (await db.execute(sales_q)).scalars().all()

    excluded_total = Decimal("0")
    for r in rows:
        # deal component line
        if r.deal_no and (r.deal_no.strip() in exclude_deals):
            excluded_total += _line_total(r)
            continue
        # solo item line
        if not r.deal_no:
            code = (r.item_code or "").strip()
            if code and code in exclude_items:
                excluded_total += _line_total(r)

    return (cart_total - excluded_total).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

async def reapply_all_discounts_with_eligibility(
    db: AsyncSession,
    unique_number: str,
) -> Dict[Tuple[str, int], Decimal]:
    """
    Recompute cumulative per-line discount amounts using per-discount eligibility
    and per-line value caps (min_qty / max_qty aware).

    Returns: { (unique_number, line_no): cumulative_discount_amount }
    """

    # 1) Load sales lines
    cart_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_items: Iterable[TransactionSalesEntryPosBilling] = (
        await db.execute(cart_q)
    ).scalars().all()

    if not sales_items:
        return {}

    items_by_key = {(row.unique_number, int(row.line_no)): row for row in sales_items}
    item_totals = {key: _line_total(row) for key, row in items_by_key.items()}

    # 2) Active discounts
    disc_q = select(TransactionDiscountRecords).where(
        TransactionDiscountRecords.unique_number == unique_number,
        TransactionDiscountRecords.is_active == True,
    )
    records = (await db.execute(disc_q)).scalars().all()
    if not records:
        # Clear per-line amounts
        for row in sales_items:
            row.item_manual_discount_amount = Decimal("0.00")
            row.item_manual_discount_percent = Decimal("0.00")
            row.net_amount = _line_total(row)  # un-discounted
        await db.commit()
        return {k: Decimal("0.00") for k in items_by_key.keys()}

    # 3) Load headers for predefined
    header_ids: Set[int] = set()
    for rec in records:
        hid = (rec.discount_header_id or "").strip()
        if hid and hid != "0":
            try:
                header_ids.add(int(hid))
            except ValueError:
                pass

    headers_by_id = {}
    if header_ids:
        hdr_q = select(DiscountHeader).where(DiscountHeader.discount_no.in_(header_ids))
        for h in (await db.execute(hdr_q)).scalars().all():
            headers_by_id[int(h.discount_no)] = h

    # 4) Accumulate per-line contributions
    cumulative = {key: Decimal("0.00") for key in items_by_key.keys()}

    for rec in records:
        rec_category = _norm(getattr(rec, "category", None))
        hid_str = (rec.discount_header_id or "").strip()
        # if hid_str and hid_str != "0":
        #     try:
        #         hid_int = int(hid_str)
        #     except ValueError:
        #         raise HTTPException(422, "Malformed discount_header_id.")
        #     hdr = headers_by_id.get(hid_int)
        #     if not hdr:
        #         raise HTTPException(422, "DiscountHeader missing for active record.")

        #     elig = await compute_eligibility(db, unique_number, hid_int)
        #     eligible_keys = elig.eligible_keys
        #     value_cap_by_key = elig.value_cap_by_key
        # else:
        #     hdr = None
        #     eligible_keys = set(items_by_key.keys())
        #     value_cap_by_key = {k: item_totals[k] for k in eligible_keys}
        if rec_category == "free items":
    # SPECIAL-CASE: scope ONLY to grants payload (ignore DiscountLine)
            elig = await compute_eligibility_from_free_grants(
                db=db,
                unique_number=unique_number,
                free_grant_payload=getattr(rec, "free_grant_payload", None),
            )
            hdr = None   # header not needed for eligibility here
            eligible_keys = elig.eligible_keys
            value_cap_by_key = elig.value_cap_by_key

        elif hid_str and hid_str != "0":
            # Normal predefined discount → use DiscountLine rules
            try:
                hid_int = int(hid_str)
            except ValueError:
                raise HTTPException(422, "Malformed discount_header_id.")
            hdr = headers_by_id.get(hid_int)
            if not hdr:
                raise HTTPException(422, "DiscountHeader missing for active record.")

            elig = await compute_eligibility(db, unique_number, hid_int)
            eligible_keys = elig.eligible_keys
            value_cap_by_key = elig.value_cap_by_key

        else:
            # Custom/manager/global discount → whole cart
            # hdr = None
            eligible_keys = set(items_by_key.keys())
            value_cap_by_key = {k: item_totals[k] for k in eligible_keys}

        if not eligible_keys:
            raise HTTPException(403, "No eligible items or deals found for one of the discounts.")

        eligible_total = Decimal("0")
        for key in eligible_keys:
            cap = value_cap_by_key.get(key, item_totals[key])
            eligible_total += cap

        if eligible_total <= 0:
            # Percentage discount on 0 value is meaningless; skip
            rec.discount_amount_equivalent = Decimal("0.00")
            db.add(rec)
            continue

        print("[DISCOUNT DEBUG]",
        rec.discount_id if hasattr(rec, "discount_id") else None,
        "cat=", rec.category,
        "dtype=", rec.type_of_discount,
        "perc=", rec.discount_perc,
        "amt=", rec.discount_amount)

        dtype = _norm(rec.type_of_discount)  # 'amount' | 'percentage'
        perc  = Decimal(str(rec.discount_perc or 0))
        amt   = Decimal(str(rec.discount_amount or 0))

        if dtype == "amount":
            pool = amt
            if pool > eligible_total:
                pool = eligible_total
        elif dtype == "percentage":
            pool = (eligible_total * perc) / Decimal("100")
            # if hdr and hdr.discount_cap is not None:
            #     cap_amount = Decimal(str(hdr.discount_cap))
            #     if pool > cap_amount:
            #         pool = cap_amount
            rec_cap = getattr(rec, "discount_cap", None)
            if _norm(getattr(rec, "category", None)) != "free items" and rec_cap is not None:
                try:
                    cap_amount = Decimal(str(rec_cap))
                    if pool > cap_amount:
                        pool = cap_amount
                except Exception:
                    # malformed cap value in record → ignore cap
                    pass
        else:
            pool = Decimal("0")

        if pool <= 0:
            rec.discount_amount_equivalent = Decimal("0.00")
            db.add(rec)
            continue

        allocated = Decimal("0")
        for key in eligible_keys:
            weight = value_cap_by_key.get(key, item_totals[key])
            if eligible_total > 0:
                share = (weight / eligible_total) * pool
            else:
                share = Decimal("0")

            if share > weight:
                share = weight

            remaining = pool - allocated
            if share > remaining:
                share = remaining

            share = share.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            # NEW: re-enforce caps AFTER rounding to avoid 100%+
            weight_q    = Decimal(str(weight)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)
            remaining   = pool - allocated
            remaining_q = Decimal(str(remaining)).quantize(Decimal("0.01"), rounding=ROUND_DOWN)

            if share > weight_q:
                share = weight_q
            if share > remaining_q:
                share = remaining_q
            if share < Decimal("0.00"):
                share = Decimal("0.00")

            allocated += share
            cumulative[key] += share

        # Store actual allocated amount
        rec.discount_amount_equivalent = allocated.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        db.add(rec)

    # 5) Per-line ceiling guard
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

    # 6) Write back per-line fields
    for key, item in items_by_key.items():
        line_total = item_totals[key]
        cum = cumulative[key]

        cum_q = cum.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.item_manual_discount_amount = cum_q

        if line_total > 0:
            ONE_CENT = Decimal("0.01")
            line_total_q = Decimal(str(line_total)).quantize(ONE_CENT, rounding=ROUND_HALF_UP)

            # If we've discounted the line to within one cent of its rounded value,
            # show 100.00% (typical for "Free Items" with 2dp currency rounding).
            if cum_q >= (line_total_q - ONE_CENT):
                item.item_manual_discount_percent = Decimal("100.00")
            else:
                item.item_manual_discount_percent = (
                    (cum / line_total) * Decimal("100")
                ).quantize(ONE_CENT, rounding=ROUND_HALF_UP)
        else:
            item.item_manual_discount_percent = Decimal("0.00")

        item.net_amount = (line_total - cum).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.cgst_amount = (
            item.net_amount * (item.cgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.sgst_amount = (
            item.net_amount * (item.sgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.gross_amount = (
            item.net_amount + item.cgst_amount + item.sgst_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.total_amount = Decimal(str(line_total)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.rounded_discount = item.item_manual_discount_amount
        item.roundvalue_post_disc = item.net_amount
        item.actual_tax_amount = (item.cgst_amount + item.sgst_amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.round_tax_amount = item.actual_tax_amount
        item.round_gross_amount = (item.roundvalue_post_disc + item.round_tax_amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.rounding = (item.gross_amount - item.round_gross_amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        db.add(item)

    await db.commit()
    return cumulative


def make_free_grant_payload(grants: List[Dict]) -> str:
    """
    Keep only the minimal, JSON-safe fields needed later:
      - kind: "Item" | "Deal"
      - code: item_code or deal_no
      - qty : int (default 1)
    This avoids datetimes/Decimals sneaking into the payload.
    """
    cleaned: List[Dict] = []

    for g in grants:
        kind = (g.get("kind") or "").strip().title()
        code = (g.get("code") or "").strip()
        qty  = int(g.get("qty") or 1)

        if not kind or not code:
            continue

        cleaned.append({"kind": "Item" if kind == "Item" else "Deal", "code": code, "qty": qty})

    # Now it's plain strings/ints → safe to dump
    return json.dumps(cleaned, ensure_ascii=False)

async def get_store_code_for_cart(db: AsyncSession, unique_number: str) -> Optional[str]:
    q = select(TransactionHeaderPosBilling.store_code).where(
        TransactionHeaderPosBilling.transaction_number == unique_number
    )
    return (await db.execute(q)).scalar_one_or_none()

async def collect_free_grants_from_map(
    db: AsyncSession,
    discount_id: str,
    unique_number: str,
    single_item: bool = False,
    item_code: Optional[str]=None
) -> List[Dict]:
    """Reads FreeItemsMap to get active grants for this discount + store."""
    store_code = await get_store_code_for_cart(db, unique_number)
    if not store_code:
        raise HTTPException(400, "Store code not found for this cart.")

    if single_item:
        q = select(FreeItemsMap).where(
        FreeItemsMap.category.ilike("Discounts"),
        FreeItemsMap.category_id == str(discount_id),
        FreeItemsMap.is_active == True,
        FreeItemsMap.store_code == store_code,
        FreeItemsMap.hierarchy_id == item_code
        )
    else:
        q = select(FreeItemsMap).where(
            FreeItemsMap.category.ilike("Discounts"),
            FreeItemsMap.category_id == str(discount_id),
            FreeItemsMap.is_active == True,
            FreeItemsMap.store_code == store_code,
        )
    rows = (await db.execute(q)).scalars().all()

    grants: List[Dict] = []
    for r in rows:
        kind = (r.item_hierarchy or "").strip().title()  # "Item" / "Deal"
        code = (r.hierarchy_id or "").strip()
        if not kind or not code:
            continue
        grants.append({"kind": kind, "code": code, "qty": 1})
    return grants

# async def add_grants_to_cart_via_internal_apis(
#     http_request: Request,
#     unique_number: str,
#     grants: List[Dict],
# ) -> Dict[str, int]:
#     """
#     Calls internal endpoints to add items/deals.
#     You can adjust BASE_URL or inject from settings.
#     """
#     BASE_URL = "http://127.0.0.1:8000"
#     headers = {
#         "Authorization": http_request.headers.get("Authorization", ""),
#         "Mac-Id": http_request.headers.get("Mac-Id", ""),
#         "Content-Type": "application/json",
#     }

#     items_added = 0
#     deals_added = 0

#     async with httpx.AsyncClient(base_url=BASE_URL, follow_redirects=True, timeout=30.0) as client:
#         for g in grants:
#             if g["kind"] == "Item":
#                 body = {"item_code": g["code"], "unique_no": unique_number, "order_type": "Item"}
#                 resp = await client.post("/add-items-to-cart", headers=headers, json=body)
#                 if resp.status_code >= 300:
#                     raise HTTPException(502, f"Failed to add free item {g['code']}: HTTP {resp.status_code}")
#                 items_added += 1
#             else:  # Deal
#                 body = {
#                     "deal_no": g["code"],
#                     "item_code": "",
#                     "add_on_no": {},
#                     "type": "",
#                     "order_type": "Deal",
#                     "unique_no": unique_number,
#                 }
#                 resp = await client.post("/add-deals-to-cart/", headers=headers, json=body)
#                 if resp.status_code >= 300:
#                     raise HTTPException(502, f"Failed to add free deal {g['code']}: HTTP {resp.status_code}")
#                 deals_added += 1

#     return {"items_added": items_added, "deals_added": deals_added}


async def parse_free_grant_payload(rec: TransactionDiscountRecords) -> List[Dict]:
    raw = rec.free_grant_payload or ""
    if not raw.strip():
        return []
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return []
    grants = data or []
    cleaned: List[Dict] = []
    for g in grants:
        kind = (g.get("kind") or "").strip().title()  # "Item" / "Deal"
        code = (g.get("code") or "").strip()
        qty  = int(g.get("qty") or 0)
        if kind in ("Item", "Deal") and code and qty > 0:
            cleaned.append({"kind": kind, "code": code, "qty": qty})
    return cleaned

async def _cart_total_pre_tax(db: AsyncSession, unique_number: str) -> Decimal:
    q = select(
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
    return (await db.execute(q)).scalar() or Decimal("0.00")

async def _has_granted_codes_present(
    db: AsyncSession,
    unique_number: str,
    grants: List[Dict],
) -> bool:
    """
    Returns True if all granted items/deals are present at qty >= granted qty (status='sales').
    For deals: we check min(item_quantity) across component lines >= granted qty.
    """
    # Build maps
    q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    rows = (await db.execute(q)).scalars().all()

    by_item: Dict[str, int] = {}
    by_deal_qty: Dict[str, int] = {}  # occurrences = min quantity across components

    components_by_deal: Dict[str, List[TransactionSalesEntryPosBilling]] = {}
    for r in rows:
        if r.deal_no:
            components_by_deal.setdefault(r.deal_no.strip(), []).append(r)
        else:
            code = (r.item_code or "").strip()
            if code:
                by_item[code] = by_item.get(code, 0) + int(r.item_quantity or 0)

    for deal, comps in components_by_deal.items():
        if not comps:
            continue
        min_qty = min(int(c.item_quantity or 0) for c in comps)
        by_deal_qty[deal] = min_qty

    # Check grants
    for g in grants:
        if g["kind"] == "Item":
            if by_item.get(g["code"], 0) < g["qty"]:
                return False
        else:
            if by_deal_qty.get(g["code"], 0) < g["qty"]:
                return False

    return True


async def insert_discount_lines_for_items_for_latest_at_checkout(
    db: AsyncSession,
    unique_number: str,
    latest_record: "TransactionDiscountRecords",
) -> int:
    """
    Insert rows into TransactionDiscountEntryPOSBilling capturing ONLY the portion
    attributable to `latest_record`, for its eligible lines.

    This mirrors the allocation logic in `reapply_all_discounts_with_eligibility`:
      - Eligibility:
          * Free Items → from free_grant_payload
          * Predefined  → from DiscountLine (incl/excl, min/max qty)
          * Custom      → whole cart
      - Pool formation:
          * amount → min(amount, eligible_total)
          * percentage → eligible_total * percent / 100, then clamp by header.discount_cap (if applicable)
      - Allocation:
          * prorate by capped eligible value per line
          * clamp per-line share to its capped value
          * guard against rounding overshoot with "remaining" pool
          * round to 0.01
      - discount_perc stored as effective line-level percent = share / item_total * 100

    Returns number of rows inserted. Does NOT commit; caller should commit.
    """
    # 0) Delete/mark status as 'voided' for all existing discount lines
    # await db.execute(
    # delete(TransactionDiscountEntryPOSBilling).where(
    #     TransactionDiscountEntryPOSBilling.unique_number == unique_number)
    # )

    await db.execute(
    update(TransactionDiscountEntryPOSBilling)
    .where(
        TransactionDiscountEntryPOSBilling.unique_number == unique_number,
        TransactionDiscountEntryPOSBilling.status == "active",
    )
    .values(status="voided")
    )
    

    # 1) Load sales lines (status='sales')
    sales_q = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_items: Iterable["TransactionSalesEntryPosBilling"] = (
        await db.execute(sales_q)
    ).scalars().all()

    if not sales_items:
        return 0

    items_by_key: Dict[Tuple[str, int], "TransactionSalesEntryPosBilling"] = {
        (row.unique_number, int(row.line_no)): row for row in sales_items
    }
    item_totals: Dict[Tuple[str, int], Decimal] = {
        key: _line_total(row) for key, row in items_by_key.items()
    }

    # 2) Determine eligibility for THIS record (mirrors reapply_all_discounts...)
    eligible_keys: Set[Tuple[str, int]] = set()
    value_cap_by_key: Dict[Tuple[str, int], Decimal] = {}

    rec_category = _norm(getattr(latest_record, "category", None))
    hdr: Optional["DiscountHeader"] = None

    hid_str = (latest_record.discount_header_id or "").strip()
    if rec_category == "free items":
        # SPECIAL-CASE: scope ONLY to free_grant_payload, ignore DiscountLine
        elig = await compute_eligibility_from_free_grants(
            db=db,
            unique_number=unique_number,
            free_grant_payload=getattr(latest_record, "free_grant_payload", None),
        )
        eligible_keys = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)
        hdr = None  # by design for Free Items (no header cap applied)
    elif hid_str and hid_str != "0":
        # Predefined → use DiscountLine rules
        try:
            hid_int = int(hid_str)
        except ValueError:
            # malformed header id -> nothing to insert
            return 0
        # header is only needed for discount_cap on % discounts
        header_q = select(DiscountHeader).where(DiscountHeader.discount_no == hid_int)
        hdr = (await db.execute(header_q)).scalar_one_or_none()
        if not hdr:
            raise HTTPException(422, "DiscountHeader missing for latest record.")

        elig = await compute_eligibility(db, unique_number, hid_int)
        eligible_keys = set(elig.eligible_keys)
        value_cap_by_key = dict(elig.value_cap_by_key)
    else:
        # Custom/manager/global → whole cart eligible
        eligible_keys = set(items_by_key.keys())
        value_cap_by_key = {k: item_totals[k] for k in eligible_keys}
        hdr = None

    if not eligible_keys:
        return 0

    # Eligible total is the sum of CAPPED values (not raw item totals)
    eligible_total = sum(
        value_cap_by_key.get(k, item_totals[k]) for k in eligible_keys
    )
    if eligible_total <= 0:
        return 0

    # 3) Determine pool for THIS record (amount-equivalent)
    dtype = _norm(latest_record.type_of_discount)  # 'amount' or 'percentage'
    perc = Decimal(str(latest_record.discount_perc or 0))
    amt = Decimal(str(latest_record.discount_amount or 0))

    if dtype == "amount":
        pool = amt
        if pool > eligible_total:
            pool = eligible_total
    elif dtype == "percentage":
        pool = (eligible_total * perc) / Decimal("100")
        # # Header-level cap for % discounts (NOT applied to Free Items by design)
        # if hdr and hdr.discount_cap is not None:
        #     try:
        #         cap_amount = Decimal(str(hdr.discount_cap))
        #         if pool > cap_amount:
        #             pool = cap_amount
        #     except Exception:
        #         # if malformed cap, ignore cap
        #         pass
        rec_cap = getattr(latest_record, "discount_cap", None)
        if _norm(getattr(latest_record, "category", None)) != "free items" and rec_cap is not None:
            try:
                cap_amount = Decimal(str(rec_cap))
                if pool > cap_amount:
                    pool = cap_amount
            except Exception:
                pass
    else:
        pool = Decimal("0")

    if pool <= 0:
        return 0

    # 4) Next entry line_no (step 1000)
    max_line_res = await db.execute(
        select(func.max(TransactionDiscountEntryPOSBilling.line_no)).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number
        )
    )
    max_line_no = max_line_res.scalar() or 0
    next_line_no = int(max_line_no) + 1000

    # 5) Allocate shares (capped-weight proration) and insert rows
    inserted = 0
    allocated = Decimal("0.00")

    for key in sorted(eligible_keys, key=lambda k: k[1]):  # order by sales line_no
        item = items_by_key[key]
        item_total = item_totals[key]
        weight = value_cap_by_key.get(key, item_total)

        if eligible_total > 0:
            share = (weight / eligible_total) * pool
        else:
            share = Decimal("0")

        # Clamp share to this line's capped eligible value
        if share > weight:
            share = weight

        # Avoid over-allocation due to rounding
        remaining = pool - allocated
        if share > remaining:
            share = remaining

        # Round to 2 decimals
        share = share.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        if share <= Decimal("0.00"):
            continue

        eff_percent = (
            ((share / item_total) * Decimal("100")).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if item_total > 0
            else Decimal("0.00")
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

        inserted += 1
        allocated += share
        next_line_no += 1000

        if allocated >= pool:
            break  # nothing left to allocate

    # Do NOT commit here; let the caller control the transaction
    return inserted



# **********************WORKING CODE******************************************************************

# async def validate_and_apply_discounts_at_checkout(
#     db: AsyncSession,
#     unique_number: str,
#     http_request: Optional[Request] = None,
# ):
#     """
#     To be called right before payment:
#       • Validate active discount records against the current cart.
#       • Remove ineligible records.
#       • Apply remaining records: recompute per-line, write audit rows, update header total.

#     Min-bill:
#       • Free Items → cart_total - grant_subset_total
#       • Regular    → cart_total - eligible_subset_total,
#                       except when eligibility blankets the whole cart → use full cart_total
#     """

#     # 1) Load active records
#     rec_q = select(TransactionDiscountRecords).where(
#         TransactionDiscountRecords.unique_number == unique_number,
#         TransactionDiscountRecords.is_active == True,
#     )
#     records: List[TransactionDiscountRecords] = (await db.execute(rec_q)).scalars().all()

#     if not records:
#         return {"applied": 0, "removed": 0, "message": "No active discount records."}

#     # Single-discount guard
#     if len(records) > 1:
#         raise HTTPException(409, "Multiple discounts present. Please keep only one active record.")

#     applied = 0
#     removed = 0
#     to_apply: List[TransactionDiscountRecords] = []

#     # Preload cart total
#     cart_total = await _cart_total_pre_tax(db, unique_number)

#     # 2) Validate each record
#     for rec in records:
#         category = _norm(rec.category)

#         if category == "free items":
#             # --- Free Items: always subtract grant subset for min-bill ---
#             # min_bill_value = rec.min_bill_value
#             # if min_bill_value is not None:
#             #     grant_total = await _eligible_total_capped_for_record(db, unique_number, rec)  # must use grants subset
#             #     base_total = cart_total - grant_total
#             #     if base_total < Decimal(min_bill_value):
#             #         # Undo and remove
#             #         grants = await parse_free_grant_payload(rec)
#             #         if http_request is not None:  # FIX #3
#             #             try:
#             #                 await undo_free_grants_using_payload(db, http_request, unique_number, grants)
#             #             except Exception as e:
#             #                 print(f"[CHECKOUT] Undo grants failed: {e}")
#             #         await db.delete(rec)
#             #         removed += 1
#             #         continue


#             min_bill_value = rec.min_bill_value
#             if min_bill_value is not None:
#                 base_total = await _minbill_base_total_for_record(db, unique_number, rec)
#                 if base_total < Decimal(min_bill_value):
#                     grants = await parse_free_grant_payload(rec)
#                     try:
#                         await undo_free_grants_using_payload(db, http_request, unique_number, grants)
#                     except Exception as e:
#                         print(f"[CHECKOUT] Undo grants failed: {e}")
#                     await db.delete(rec)
#                     removed += 1
#                     continue

#             # Ensure the grants still exist in cart
#             grants = await parse_free_grant_payload(rec)
#             if grants:
#                 present = await _has_granted_codes_present(db, unique_number, grants)
#                 if not present:
#                     await db.delete(rec)
#                     removed += 1
#                     continue

#             to_apply.append(rec)

#         else:
#             # --- Regular discounts ---
#             hid = (rec.discount_header_id or "").strip()
#             if hid and hid != "0":
#                 try:
#                     elig = await compute_eligibility(db, unique_number, int(hid))
#                 except HTTPException:
#                     await db.delete(rec)
#                     removed += 1
#                     continue
#                 if not elig.eligible_keys:
#                     await db.delete(rec)
#                     removed += 1
#                     continue

#             # min_bill_value = rec.min_bill_value
#             # is_ee = (_norm(rec.category) == _norm(EE_CATEGORY))

#             # if (min_bill_value is not None) and (not is_ee):
#             #     # Use capped eligible total and detect blanket eligibility
#             #     eligible_total, is_blanket = await _eligible_total_and_is_blanket_for_record(
#             #         db=db,
#             #         unique_number=unique_number,
#             #         rec=rec,
#             #     )
#             #     base_total = cart_total if is_blanket else (cart_total - eligible_total)
#             #     if base_total < Decimal(min_bill_value):
#             #         await db.delete(rec)
#             #         removed += 1
#             #         continue

#             # min_bill_value = rec.min_bill_value
#             # is_ee = (_norm(rec.category) == _norm(EE_CATEGORY))

#             # if (min_bill_value is not None) and (not is_ee):
#             #     cart_total = await _cart_total_pre_tax(db, unique_number)

#             #     eligible_total, is_blanket, exclude_only = await _eligible_total_and_flags_for_record(
#             #         db=db,
#             #         unique_number=unique_number,
#             #         rec=rec,
#             #     )

#             #     if exclude_only:
#             #         # min-bill base = cart minus excluded lines (i.e., the eligible set)
#             #         base_total = eligible_total
#             #     elif is_blanket:
#             #         # genuine blanket discount → base is the full cart
#             #         base_total = cart_total
#             #     else:
#             #         # targeted discount → base is cart minus the discounted subset
#             #         base_total = cart_total - eligible_total

#             #     if base_total < Decimal(min_bill_value):
#             #         await db.delete(rec)
#             #         removed += 1
#             #         continue
#             min_bill_value = rec.min_bill_value
#             is_ee = (_norm(rec.category) == _norm(EE_CATEGORY))

#             if (min_bill_value is not None) and (not is_ee):
#                 base_total = await _minbill_base_total_for_record(db, unique_number, rec)
#                 if base_total < Decimal(min_bill_value):
#                     await db.delete(rec)
#                     removed += 1
#                     continue

#             to_apply.append(rec)

#     # 3) If none left, reset and exit
#     if not to_apply:
#         await reset_discount_on_sales_entries(unique_number, db)
#         return {"applied": 0, "removed": removed, "message": "No eligible discount records at checkout."}

#     # Ensure deletes are flushed before recompute queries run  # FIX #1
#     await db.flush()

#     # 4) Apply discounts: recompute per-line & write audit rows
#     _ = await reapply_all_discounts_with_eligibility(db, unique_number)

#     for rec in to_apply:
#         await insert_discount_lines_for_items_for_latest_at_checkout(db, unique_number, rec)
#         applied += 1

#     # 5) Update header total
#     sum_q = select(func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     total_discount_amount_db = (await db.execute(sum_q)).scalar() or Decimal("0.00")

#     upd = (
#         update(TransactionHeaderPosBilling)
#         .where(TransactionHeaderPosBilling.transaction_number == unique_number)
#         .values(total_discount_amount=total_discount_amount_db)
#     )
#     await db.execute(upd)
#     await db.commit()

#     return {"applied": applied, "removed": removed, "message": "Discounts validated and applied at checkout."}



# ****************************************************************************************************************


async def validate_and_apply_discounts_at_checkout(
    db: AsyncSession,
    unique_number: str,
    http_request: Optional[Request] = None,
    *,
    remove_if_ineligible: bool = False,   # NEW: if True, we will remove/undo on failure
) -> dict:
    """
    Checkout-time validator & applier.

    Behavior:
      • If the active discount is ELIGIBLE → apply exactly as today (recompute lines,
        write audit rows, update header total) and return applied=1, removed=0.
      • If NOT eligible:
          - When remove_if_ineligible=False → DO NOT mutate anything; return reasons[].
          - When remove_if_ineligible=True  → remove the discount (and undo free grants
            if any), reset per-line discounts, and return removed=1 with reasons[].

    Notes:
      • Single-discount policy enforced: if >1 active records, treated as ineligible.
      • Min-bill rules are evaluated via your existing helper
            _minbill_base_total_for_record(db, unique_number, rec)
        which must encode:
            - Free Items: base = cart_total − grant subset
            - Regular (includes-only): base = whole cart
            - Regular (excludes-only): base = cart − excluded subset (i.e., eligible remainder)
            - Regular (mixed/targeted): base = cart − eligible subset
            - Custom/manager: base = whole cart
      • Percentage caps and per-line ceiling are enforced in reapply_all_discounts_with_eligibility.
        If that raises, we rollback and surface the error as a reason (no mutation on failure).
    """
    # 1) Load active discounts
    rec_q = select(TransactionDiscountRecords).where(
        TransactionDiscountRecords.unique_number == unique_number,
        TransactionDiscountRecords.is_active == True,
    )
    records: List[TransactionDiscountRecords] = (await db.execute(rec_q)).scalars().all()

    
    if not records:
        # No discounts to validate/apply → treat as pass-through
        return {
            "eligible": True,          # ✅ allow checkout to proceed
            "applied": 0,
            "removed": 0,
            "reasons": [],             # no blocking reason
            "message": "No active discount records (skipping validation).",
            "skipped": True,           # optional hint for callers
        }

    # Single-discount guard
    if len(records) > 1:
        reasons = ["Multiple active discounts present. Only one active discount is allowed."]
        if remove_if_ineligible:
            # Remove everything and reset (defensive cleanup)
            for rec in records:
                if (_norm(rec.category) == "free items") and http_request is not None:
                    try:
                        grants = await parse_free_grant_payload(rec)
                        await undo_free_grants_using_payload(db, http_request, unique_number, grants)
                    except Exception as e:
                        print(f"[CHECKOUT] Undo grants failed (multi): {e}")
                await db.delete(rec)
            await db.flush()
            await reset_discount_on_sales_entries(unique_number, db)
            return {
                "eligible": False,
                "applied": 0,
                "removed": len(records),
                "reasons": reasons,
                "message": "Discount(s) removed due to policy violation.",
                
            }
        else:
            return {
                "eligible": False,
                "applied": 0,
                "removed": 0,
                "reasons": reasons,
                "message": "Discount cannot be applied.",
                "no_discount": True
            }

    # Exactly one record (per policy)
    rec = records[0]
    reasons: List[str] = []
    category_norm = _norm(rec.category)
    is_ee = (category_norm == _norm(EE_CATEGORY))
    min_bill_value = rec.min_bill_value

    # 2) Validate
    if category_norm == "free items":
        # Min-bill: base = cart − grants subset
        if min_bill_value is not None:
            base_total = await _minbill_base_total_for_record(db, unique_number, rec)
            if base_total < Decimal(min_bill_value):
                min_bill_value = min_bill_value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                reasons.append(
                    f"Minimum bill not met for Free Items: requires {min_bill_value:.2f}, "
                    f"but qualifying total is {base_total}."
                )

        # Ensure grants still present
        grants = await parse_free_grant_payload(rec)
        if grants:
            present = await _has_granted_codes_present(db, unique_number, grants)
            if not present:
                reasons.append("Free items/deals granted earlier are not present in the cart.")
    else:
        # Regular discount: ensure eligibility exists (if predefined)
        hid = (rec.discount_header_id or "").strip()
        if hid and hid != "0":
            try:
                elig = await compute_eligibility(db, unique_number, int(hid))
            except HTTPException as e:
                reasons.append(f"Eligibility error: {str(e.detail) if hasattr(e, 'detail') else str(e)}")
                elig = None
            if not elig or not getattr(elig, "eligible_keys", None):
                reasons.append("No eligible items or deals found in the cart for this discount.")
        # Min-bill: base per finalized rules (EE may bypass if you want)
        if (min_bill_value is not None) and (not is_ee):
            base_total = await _minbill_base_total_for_record(db, unique_number, rec)
            if base_total < Decimal(min_bill_value):
                min_bill_value = min_bill_value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                reasons.append(
                    f"Minimum bill not met: requires {min_bill_value:.2f}, "
                    f"but qualifying total is {base_total}."
                )

    # 3) If ineligible → optionally remove, else return reasons without mutation
    if reasons:
        if remove_if_ineligible:
            removed = 0
            # Undo grants (free items) and remove record
            if category_norm == "free items" and http_request is not None:
                try:
                    grants = await parse_free_grant_payload(rec)
                    await undo_free_grants_using_payload(db, http_request, unique_number, grants)
                except Exception as e:
                    print(f"[CHECKOUT] Undo grants failed: {e}")
            await db.delete(rec)
            removed += 1
            await db.flush()
            # Clear any previously applied discounts from lines/header
            await reset_discount_on_sales_entries(unique_number, db)
            return {
                "eligible": False,
                "applied": 0,
                "removed": removed,
                "reasons": reasons,
                "message": "Discount removed as per user choice.",
            }
        else:
            # Validation-only: NO mutation
            return {
                "eligible": False,
                "applied": 0,
                "removed": 0,
                "reasons": reasons,
                "message": "Discount cannot be applied.",
                "no_discount": True
            }

    # 4) Eligible → apply exactly as before
    try:
        # Recompute per-line allocations (enforces % caps and per-line ceiling)
        _ = await reapply_all_discounts_with_eligibility(db, unique_number)

        # Write audit rows for this record
        await insert_discount_lines_for_items_for_latest_at_checkout(db, unique_number, rec)

        # Update header’s total_discount_amount
        sum_q = select(func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)).where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        total_discount_amount_db = (await db.execute(sum_q)).scalar() or Decimal("0.00")
        print(f"TOTAL DISCOUNT AMOUNT: {total_discount_amount_db}")

        upd = (
            update(TransactionHeaderPosBilling)
            .where(TransactionHeaderPosBilling.transaction_number == unique_number)
            .values(total_discount_amount=total_discount_amount_db)
        )
        await db.execute(upd)
        await db.commit()

        return {
            "eligible": True,
            "applied": 1,
            "removed": 0,
            "reasons": [],
            "message": "Discount validated and applied.",
        }

    except HTTPException as e:
        # Allocation guards (e.g., per-line cap) can raise here — no commit happened.
        await db.rollback()
        reason_text = str(e.detail) if hasattr(e, "detail") else str(e)
        if remove_if_ineligible:
            # Remove after failure if requested
            if category_norm == "free items" and http_request is not None:
                try:
                    grants = await parse_free_grant_payload(rec)
                    await undo_free_grants_using_payload(db, http_request, unique_number, grants)
                except Exception as ue:
                    print(f"[CHECKOUT] Undo grants failed: {ue}")
            await db.delete(rec)
            await db.flush()
            await reset_discount_on_sales_entries(unique_number, db)
            return {
                "eligible": False,
                "applied": 0,
                "removed": 1,
                "reasons": [reason_text],
                "message": "Discount failed during application and was removed.",
            }
        else:
            return {
                "eligible": False,
                "applied": 0,
                "removed": 0,
                "reasons": [reason_text],
                "message": "Discount failed during application.",
                "no_discount": True
            }

    except Exception as e:
        await db.rollback()
        if remove_if_ineligible:
            # Best-effort cleanup if caller asked to remove when something goes wrong
            try:
                if category_norm == "free items" and http_request is not None:
                    grants = await parse_free_grant_payload(rec)
                    await undo_free_grants_using_payload(db, http_request, unique_number, grants)
            except Exception as ue:
                print(f"[CHECKOUT] Undo grants failed: {ue}")
            try:
                await db.delete(rec)
                await db.flush()
                await reset_discount_on_sales_entries(unique_number, db)
            except Exception as ce:
                print(f"[CHECKOUT] Cleanup after exception failed: {ce}")
            return {
                "eligible": False,
                "applied": 0,
                "removed": 1,
                "reasons": [f"Unexpected error during application: {e}"],
                "message": "Discount removed after unexpected failure.",
                "no_discount": True
            }
        else:
            return {
                "eligible": False,
                "applied": 0,
                "removed": 0,
                "reasons": [f"Unexpected error during application: {e}"],
                "message": "Discount could not be applied.",
                "no_discount": True
            }




async def add_grants_to_cart_via_internal_apis(
    http_request: Request,
    unique_number: str,
    grants: List[Dict],
) -> Dict[str, int]:
    if http_request is None or getattr(http_request, "app", None) is None:
        raise HTTPException(500, "Internal error: app not available on request.")

    headers = {
        "Authorization": http_request.headers.get("Authorization", ""),
        "Mac-Id":        http_request.headers.get("Mac-Id", ""),
        "Content-Type":  "application/json",
    }

    items_added = 0
    deals_added = 0

    # IMPORTANT: lifespan="off" so we don't mess with the running app's startup/shutdown
    transport = ASGITransport(app=http_request.app)

    # keep timeouts tight to fail fast if something is wrong
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://internal",   # required by httpx for relative URLs
        follow_redirects=True,       # start with False to catch accidental 307 loops
        timeout=10.0,
    ) as client:
        for g in grants:
            kind = (g.get("kind") or "").strip().title()
            code = (g.get("code") or "").strip()
            if not kind or not code:
                continue

            if kind == "Item":
                body = {"item_code": code, "unique_no": unique_number, "order_type": "Item"}
                resp = await client.post("/add-items-to-cart/", headers=headers, json=body)
            else:
                body = {
                    "deal_no": code, "item_code": "", "add_on_no": {}, "type": "",
                    "order_type": "Deal", "unique_no": unique_number
                }
                resp = await client.post("/add-deals-to-cart/", headers=headers, json=body)

            # Quick diagnostics if you do hit redirects:
            if resp.status_code in (301, 302, 307, 308):
                raise HTTPException(
                    500,
                    f"Internal call redirected to {resp.headers.get('location')}. "
                    f"Hit the exact path your route uses (with/without slash)."
                )
            if resp.status_code >= 300:
                detail = resp.text[:200] if resp.text else "<no detail>"
                raise HTTPException(502, f"Failed internal call ({kind} {code}): {resp.status_code} | {detail}")

            if kind == "Item":
                items_added += 1
            else:
                deals_added += 1

    return {"items_added": items_added, "deals_added": deals_added}

async def _pick_item_line_no(
    db: AsyncSession,
    unique_number: str,
    item_code: str,
) -> Optional[int]:
    """
    Pick a current SOLO item line_no (not part of a deal) for this item_code.
    Strategy: most recent (highest line_no) with status='sales'.
    """
    q = (
        select(TransactionSalesEntryPosBilling.line_no)
        .where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
            TransactionSalesEntryPosBilling.deal_no.is_(None),
            TransactionSalesEntryPosBilling.item_code == item_code,
        )
        .order_by(desc(TransactionSalesEntryPosBilling.line_no))
    )
    return (await db.execute(q)).scalar_one_or_none()


async def _pick_deal_line_no(
    db: AsyncSession,
    unique_number: str,
    deal_no: str,
) -> Optional[int]:
    """
    Pick a current deal_line_no for this deal_no.
    Strategy: stable smallest deal_line_no among matching components.
    """
    q = (
        select(distinct(TransactionSalesEntryPosBilling.deal_line_no))
        .where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
            TransactionSalesEntryPosBilling.deal_no == deal_no,
            TransactionSalesEntryPosBilling.deal_line_no.is_not(None),
        )
        .order_by(asc(TransactionSalesEntryPosBilling.deal_line_no))
    )
    return (await db.execute(q)).scalar_one_or_none()


# async def undo_free_grants_using_payload(
#     db: AsyncSession,
#     http_request: Request,
#     unique_number: str,
#     grants: List[Dict],
# ) -> Dict[str, int]:
#     """
#     Remove previously granted free items/deals by calling our internal
#     'PUT /void-item-and-deals/' route in-process.

#     grants: [{ "kind": "Item"|"Deal", "code": "<item_code|deal_no>", "qty": int }, ...]
#     Returns: {"items_voided": int, "deals_voided": int}
#     """
#     if not grants:
#         return {"items_voided": 0, "deals_voided": 0}

#     # Reuse auth headers from the current request
#     headers = {
#         "Authorization": http_request.headers.get("Authorization", ""),
#         "Mac-Id":        http_request.headers.get("Mac-Id", ""),
#         "Content-Type":  "application/json",
#     }

#     items_voided = 0
#     deals_voided = 0

#     # In-process client: no network / no BASE_URL
#     async with httpx.AsyncClient(
#         app=http_request.app,
#         base_url="http://internal",
#         follow_redirects=True,
#         timeout=30.0,
#     ) as client:
#         for g in grants:
#             kind = (g.get("kind") or "").strip().title()
#             code = (g.get("code") or "").strip()
#             qty  = int(g.get("qty") or 0)

#             if not kind or not code or qty <= 0:
#                 continue

#             if kind == "Item":
#                 # Void exactly `qty` units, one call per unit
#                 for _ in range(qty):
#                     line_no = await _pick_item_line_no(db, unique_number, code)
#                     if not line_no:
#                         # Not present anymore; stop trying this item
#                         print(f"[UNDO] Item '{code}' not found in cart; skipping remaining units.")
#                         break

#                     body = {
#                         "type": "item",
#                         "deal_no": "",
#                         "deal_line_no": "",
#                         "line_no": str(int(line_no)),
#                         "item_code": code,
#                         "unique_no": unique_number,
#                     }
#                     resp = await client.put("/void-item-and-deals/", headers=headers, json=body)
#                     if resp.status_code >= 300:
#                         detail = resp.text[:200] if resp.text else "<no detail>"
#                         raise HTTPException(
#                             status_code=502,
#                             detail=f"Failed to void free item '{code}' (line {line_no}): "
#                                    f"HTTP {resp.status_code} | {detail}",
#                         )
#                     items_voided += 1

#             else:  # "Deal"
#                 # Void exactly `qty` units, one call per unit
#                 for _ in range(qty):
#                     deal_line_no = await _pick_deal_line_no(db, unique_number, code)
#                     if not deal_line_no:
#                         print(f"[UNDO] Deal '{code}' not found in cart; skipping remaining units.")
#                         break

#                     body = {
#                         "type": "deal",
#                         "deal_no": code,
#                         "deal_line_no": str(int(deal_line_no)),
#                         "line_no": "",
#                         "item_code": "",
#                         "unique_no": unique_number,
#                     }
#                     resp = await client.put("/void-item-and-deals/", headers=headers, json=body)
#                     if resp.status_code >= 300:
#                         detail = resp.text[:200] if resp.text else "<no detail>"
#                         raise HTTPException(
#                             status_code=502,
#                             detail=f"Failed to void free deal '{code}' (deal_line {deal_line_no}): "
#                                    f"HTTP {resp.status_code} | {detail}",
#                         )
#                     deals_voided += 1

#     return {"items_voided": items_voided, "deals_voided": deals_voided}



async def _solo_item_lines(
    db: AsyncSession, unique_number: str, item_code: str
) -> List[Tuple[int, int]]:
    """
    Return SOLO item lines (not part of a deal) for this item_code as
    [(line_no, qty), ...], newest first.
    """
    q = (
        select(
            TransactionSalesEntryPosBilling.line_no,
            TransactionSalesEntryPosBilling.item_quantity,
        )
        .where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
            TransactionSalesEntryPosBilling.deal_no.is_(None),
            TransactionSalesEntryPosBilling.item_code == item_code,
        )
        .order_by(desc(TransactionSalesEntryPosBilling.line_no))
    )
    rows = (await db.execute(q)).all()
    return [(int(line), int(qty or 0)) for (line, qty) in rows]


async def _deal_qty_and_rep_line(
    db: AsyncSession, unique_number: str, deal_no: str
) -> Tuple[int, Optional[int]]:
    """
    For a deal, return (deal_qty, representative_deal_line_no).

    - deal_qty is the occurrence count = MIN(item_quantity) across all component lines.
    - representative_deal_line_no is the smallest deal_line_no among components.
    """
    # All component lines for this deal
    q = select(
        TransactionSalesEntryPosBilling.item_quantity,
        TransactionSalesEntryPosBilling.deal_line_no,
    ).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
        TransactionSalesEntryPosBilling.deal_no == deal_no,
        TransactionSalesEntryPosBilling.deal_line_no.is_not(None),
    )
    rows = (await db.execute(q)).all()
    if not rows:
        return 0, None

    comp_qty = [int(r[0] or 0) for r in rows]
    deal_qty = min(comp_qty) if comp_qty else 0

    rep_q = (
        select(distinct(TransactionSalesEntryPosBilling.deal_line_no))
        .where(
            TransactionSalesEntryPosBilling.unique_number == unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
            TransactionSalesEntryPosBilling.deal_no == deal_no,
            TransactionSalesEntryPosBilling.deal_line_no.is_not(None),
        )
        .order_by(asc(TransactionSalesEntryPosBilling.deal_line_no))
    )
    rep_line = (await db.execute(rep_q)).scalar_one_or_none()
    rep_line_no = int(rep_line) if rep_line is not None else None

    return deal_qty, rep_line_no


# ---------- HTTP call helpers (in-process) ----------

async def _put_update_quantity_item(
    client: httpx.AsyncClient,
    headers: Dict[str, str],
    unique_number: str,
    line_no: int,
    item_code: str,
    new_qty: int,
) -> bool:
    body = {
        "item_code": item_code,
        "line_no": str(line_no),
        "unique_no": unique_number,
        "type": "item",
        "deal_no": "",
        "deal_line_no": "",
        "add_on_no": "",
        "type_add_on": "",
        "quantity": int(new_qty),
        "order_type": "Item",
    }
    resp = await client.put("/update-quantity/", headers=headers, json=body)
    ok = resp.status_code < 300
    if not ok:
        print(f"[UNDO] update-quantity item failed {resp.status_code}: {resp.text[:200] if resp.text else ''}")
    return ok


async def _put_void_item_line(
    client: httpx.AsyncClient,
    headers: Dict[str, str],
    unique_number: str,
    line_no: int,
    item_code: str,
) -> bool:
    body = {
        "type": "item",
        "deal_no": "",
        "deal_line_no": "",
        "line_no": str(line_no),
        "item_code": item_code,
        "unique_no": unique_number,
    }
    resp = await client.put("/void-item-and-deals/", headers=headers, json=body)
    ok = resp.status_code < 300
    if not ok:
        print(f"[UNDO] void item failed {resp.status_code}: {resp.text[:200] if resp.text else ''}")
    return ok


async def _put_update_quantity_deal(
    client: httpx.AsyncClient,
    headers: Dict[str, str],
    unique_number: str,
    deal_no: str,
    deal_line_no: int,
    new_qty: int,
) -> bool:
    body = {
        "item_code": "",
        "line_no": "",
        "unique_no": unique_number,
        "type": "deal",
        "deal_no": deal_no,
        "deal_line_no": str(deal_line_no),
        "add_on_no": "",
        "quantity": int(new_qty),
        "order_type": "deal",
    }
    resp = await client.put("/update-quantity/", headers=headers, json=body)
    ok = resp.status_code < 300
    if not ok:
        print(f"[UNDO] update-quantity deal failed {resp.status_code}: {resp.text[:200] if resp.text else ''}")
    return ok


async def _put_void_deal(
    client: httpx.AsyncClient,
    headers: Dict[str, str],
    unique_number: str,
    deal_no: str,
    deal_line_no: int,
) -> bool:
    body = {
        "type": "deal",
        "deal_no": deal_no,
        "deal_line_no": str(deal_line_no),
        "line_no": "",
        "item_code": "",
        "unique_no": unique_number,
    }
    resp = await client.put("/void-item-and-deals/", headers=headers, json=body)
    ok = resp.status_code < 300
    if not ok:
        print(f"[UNDO] void deal failed {resp.status_code}: {resp.text[:200] if resp.text else ''}")
    return ok


# ---------- Main public helper ----------

async def undo_free_grants_using_payload(
    db: AsyncSession,
    http_request: Request,
    unique_number: str,
    grants: List[Dict],
) -> Dict[str, int]:
    # from main import app
    """
    Best-effort undo for free items/deals that were granted earlier.
    Rule:
      - If current qty > 1 ⇒ decrement with /update-quantity/
      - If current qty == 1 ⇒ remove the line with /void-item-and-deals/
    We perform exactly `qty` units of undo per grant entry.
    Returns counters for visibility.
    """
    headers = {
        "Authorization": http_request.headers.get("Authorization", ""),
        "Mac-Id":        http_request.headers.get("Mac-Id", ""),
        "Content-Type":  "application/json",
    }

    stats = {
        "item_updates": 0,   # decrements
        "item_voids":   0,   # full line voids
        "deal_updates": 0,
        "deal_voids":   0,
        "skipped":      0,   # when the target no longer exists
    }

    # async with httpx.AsyncClient(
    #     app=http_request.app,
    #     base_url="http://internal",
    #     follow_redirects=True,
    #     timeout=30.0,
    # ) as client:

    transport = ASGITransport(app=http_request.app)  # ← use transport instead of app=
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://internal",
        follow_redirects=True,
        timeout=30.0,
    ) as client:

        for g in grants:
            kind = (g.get("kind") or "").strip().title()
            code = (g.get("code") or "").strip()
            to_undo = int(g.get("qty") or 0)

            if not kind or not code or to_undo <= 0:
                continue

            # Handle each unit separately so we always act on fresh cart state
            for _ in range(to_undo):
                if kind == "Item":
                    # Re-read current lines each time to stay in sync
                    lines = await _solo_item_lines(db, unique_number, code)  # [(line_no, qty), ...]
                    if not lines:
                        print(f"[UNDO] Item '{code}' not found; skipping.")
                        stats["skipped"] += 1
                        break

                    # Prefer decrementing a line with qty >= 2; fallback to void a qty==1 line
                    picked = None
                    for (ln, q) in lines:
                        if q >= 2:
                            picked = (ln, q)
                            break
                    if picked:
                        ln, q = picked
                        ok = await _put_update_quantity_item(client, headers, unique_number, ln, code, q - 1)
                        if ok:
                            stats["item_updates"] += 1
                        else:
                            # Try void as a fallback if update fails and q == 1 after all? Not applicable; just log.
                            print(f"[UNDO] Failed to decrement item '{code}' line {ln}.")
                    else:
                        # All lines have qty == 1; void one of them (newest first)
                        ln = lines[0][0]
                        ok = await _put_void_item_line(client, headers, unique_number, ln, code)
                        if ok:
                            stats["item_voids"] += 1
                        else:
                            print(f"[UNDO] Failed to void item '{code}' line {ln}.")

                else:  # Deal
                    deal_qty, rep_line = await _deal_qty_and_rep_line(db, unique_number, code)
                    if deal_qty <= 0 or not rep_line:
                        print(f"[UNDO] Deal '{code}' not found; skipping.")
                        stats["skipped"] += 1
                        break

                    if deal_qty >= 2:
                        ok = await _put_update_quantity_deal(client, headers, unique_number, code, rep_line, deal_qty - 1)
                        if ok:
                            stats["deal_updates"] += 1
                        else:
                            print(f"[UNDO] Failed to decrement deal '{code}' (deal_line {rep_line}).")
                    else:
                        ok = await _put_void_deal(client, headers, unique_number, code, rep_line)
                        if ok:
                            stats["deal_voids"] += 1
                        else:
                            print(f"[UNDO] Failed to void deal '{code}' (deal_line {rep_line}).")

    return stats