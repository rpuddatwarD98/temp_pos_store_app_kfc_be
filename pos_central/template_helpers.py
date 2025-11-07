# app/context_builders.py
from datetime import date, datetime, time
import json
from sqlalchemy import desc, inspect
from fastapi import Depends, HTTPException, status
import pytz
from sqlalchemy import case, func, literal, select
from sqlalchemy.ext.asyncio import AsyncSession
from typing import Any, Awaitable, Callable, Iterable, Optional, Tuple, Union


from collections import defaultdict
from decimal import Decimal, ROUND_HALF_UP
from typing import List, Dict, Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from dispatcher.models import OrderServStagHeader
from pos_central.models import (
    CouponMaster,
    TillStatus,
    TransactionHeader,
    TransactionHeaderPosBilling,
    TransactionPaymentEntry,
    TransactionPaymentEntryPosBilling,
    TransactionSalesEntry,
    TransactionSalesEntryPosBilling
)
from master_management.models import DealHeader, StoreMaster, TransactionDiscountRecords
from config.database import get_app_db
from access_management.models import DeviceMaster, UserMaster
from pos_central.helper import decrypt_data, mask_name
from template_engine import render_template


def _money(v: float | int | str) -> str:
    """Return value formatted to 2-dp."""
    try:
        return f"{float(v):.2f}"
    except (TypeError, ValueError):
        return str(v)


async def build_till_float_ctx(obj: dict, db: AsyncSession) -> dict[str, Any]:
    """
    Collect *every* placeholder value required by
    uws_till_float_assign.json.j2
    """

    # ── 3 • assemble context dict ─────────────────────────────────
    ctx: dict[str, Any] = {
        "title": obj["title"],
        "user_id": obj["user_id"],
        "mac_id": obj["mac_id"],
        "status": obj["status"],
        "short_code": obj["short_code"],
        "manager_id": obj["manager_id"],
        "manager_name": obj["manager_name"],
        "date_str": obj["date_str"],
        "time_str": obj["time_str"],
        "till_amount": obj["till_amount"],
        "store_code": obj["store_code"],
        "user_name": obj["user_name"],
        # hard-coded or derived values:
        # "float_amount": "6000",   # if always constant, or calculate here
    }
    return ctx


async def fetch_order_summary(
    transaction_no: str,
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    """
    Pure data function. Returns the *same list* your old /get-order-summary
    API emitted — but as a plain Python call, not an endpoint.
    """
    # 1️⃣  fetch rows --------------------------------------------------------
    stmt = (
        select(TransactionSalesEntry)
        .where(
            TransactionSalesEntry.unique_number == transaction_no,
            TransactionSalesEntry.status == "sales"
        )
        .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        raise ValueError("No sales entries found")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)
        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if deal_no:
            grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
        elif add_on_no:
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    #  🔍  descriptions -----------------------------------------------------
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    desc_rows = {}
    if deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        desc_rows = {d.deal_no: d.deal_description for d in desc_rows}
    deal_desc_map = desc_rows

    # 3️⃣  flatten ----------------------------------------------------------
    all_objects: list[dict] = []

    # items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # deals
    for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("total_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        total_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        deal_quantity = deal_items[0].get("item_quantity", 1)
        deal_unit_price = (total_round_gross / deal_quantity).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_gross),
            "total_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_quantity,
            "deal_unit_price": deal_unit_price,
            "line_no": int(deal_line_no) if deal_line_no is not None else 0,
            "time": deal_items[0].get("time", "00:00:00"),
            "add_on_line_no": deal_items[0].get("add_on_line_no"),
            "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
            "_type": "deal",
        }
        all_objects.append(header)

    # addons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        all_objects.append(ad)

    # initial sort
    all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

    # re-insert addons & mark parents (unchanged) ---------------------------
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
                    if chk.get("line_no") == parent and chk["_type"] in {
                        "item",
                        "deal",
                    }:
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

    parent_lines = {
        int(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and o.get("add_on_line_no")
    }
    for o in all_objects:
        if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    for o in all_objects:
        o.pop("_type", None)

    return all_objects


async def fetch_order_summary_pos_billing(
    transaction_no: str,
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    """
    Pure data function. Returns the *same list* your old /get-order-summary
    API emitted — but as a plain Python call, not an endpoint.
    """
    # 1️⃣  fetch rows --------------------------------------------------------
    stmt = (
        select(TransactionSalesEntryPosBilling)
        .where(
            TransactionSalesEntryPosBilling.unique_number == transaction_no,
            TransactionSalesEntryPosBilling.status == "sales"
        )
        .order_by(TransactionSalesEntryPosBilling.line_no, TransactionSalesEntryPosBilling.time)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        raise ValueError("No sales entries found")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)
        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if deal_no:
            grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
        elif add_on_no:
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    #  🔍  descriptions -----------------------------------------------------
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    desc_rows = {}
    if deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        desc_rows = {d.deal_no: d.deal_description for d in desc_rows}
    deal_desc_map = desc_rows

    # 3️⃣  flatten ----------------------------------------------------------
    all_objects: list[dict] = []

    # items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # deals
    for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("total_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        total_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        deal_quantity = deal_items[0].get("item_quantity", 1)
        deal_unit_price = (total_round_gross / deal_quantity).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_gross),
            "total_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_quantity,
            "deal_unit_price": deal_unit_price,
            "line_no": int(deal_line_no) if deal_line_no is not None else 0,
            "time": deal_items[0].get("time", "00:00:00"),
            "add_on_line_no": deal_items[0].get("add_on_line_no"),
            "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
            "_type": "deal",
        }
        all_objects.append(header)

    # addons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        all_objects.append(ad)

    # initial sort
    all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

    # re-insert addons & mark parents (unchanged) ---------------------------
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
                    if chk.get("line_no") == parent and chk["_type"] in {
                        "item",
                        "deal",
                    }:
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

    parent_lines = {
        int(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and o.get("add_on_line_no")
    }
    for o in all_objects:
        if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    for o in all_objects:
        o.pop("_type", None)

    return all_objects
# def build_item_blocks(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
#     """
#     Converts the flat *summary* list from fetch_order_summary() into a
#     list of printable table-row blocks with full DEAL support.

#     • plain item  → one block
#     • deal header → one bold block (qty / description / amount)
#       + one indented block PER constituent item
#     • add-ons     → ignored for now (easy to extend later)
#     """
#     blocks: list[dict] = []

#     for obj in summary:
#         deal_no = obj.get("deal_no")
#         add_on_no = obj.get("add_on_no")

#         # ── 1. SIMPLE ITEM ────────────────────────────────────────────────
#         if not deal_no and not add_on_no:
#             blocks.append(
#                 {
#                     "type": "table-row",
#                     "qty": str(obj["item_quantity"]),
#                     "product": obj["item_description"],
#                     "amount": _money(obj["round_gross_amount"]),
#                     "fontSize": 24,
#                     "bold": True,
#                 }
#             )

#         # ── 2. DEAL HEADER + CHILD ROWS ───────────────────────────────────
#         elif deal_no and not add_on_no:
#             # header line
#             blocks.append(
#                 {
#                     "type": "table-row",
#                     "qty": str(obj["item_quantity"]),
#                     "product": obj.get("deal_description") or "Deal",
#                     "amount": _money(obj["round_gross_amount"]),
#                     "fontSize": 24,
#                     "bold": True,
#                 }
#             )
#             # constituent items
#             for itm in obj.get("items", []):
#                 blocks.append(
#                     {
#                         "type": "table-row",
#                         "qty": "",  # empty qty
#                         "product": itm["item_description"],
#                         "amount": f'({_money(itm["round_gross_amount"])})',
#                         "fontSize": 22,
#                         "bold": False,
#                     }
#                 )

#         # ── 3. LOOSE ADD-ONS (skip for now) ──────────────────────────────
#         else:
#             continue

#     return blocks

async def fetch_order_summary_voided(
    transaction_no: str,
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    def norm_str(val):
        if val is None:
            return None
        s = str(val).strip()
        return s if s else None

    def to_int(val, default=0):
        try:
            s = str(val).strip()
            return int(s) if s else default
        except (TypeError, ValueError):
            return default

    def norm_time(val):
        if val is None:
            return "00:00:00"
        try:
            # works for datetime/time objects
            return val.strftime("%H:%M:%S")
        except Exception:
            s = str(val).strip()
            return s if s else "00:00:00"

    # 1️⃣  fetch rows --------------------------------------------------------
    stmt = (
        select(TransactionSalesEntry)
        .where(
            TransactionSalesEntry.unique_number == transaction_no,
            TransactionSalesEntry.status == "voided",
        )
        .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        raise ValueError("No sales entries found")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)

        # normalize key fields
        d["deal_no"] = norm_str(d.get("deal_no"))
        d["deal_line_no"] = norm_str(d.get("deal_line_no"))
        d["add_on_no"] = norm_str(d.get("add_on_no"))
        d["add_on_line_no"] = norm_str(d.get("add_on_line_no"))
        d["time"] = norm_time(d.get("time"))

        if d["deal_no"]:
            grouped["deals_raw"][(d["deal_no"], d["deal_line_no"])].append(d)
        elif d["add_on_no"]:
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    #  🔍  deal descriptions ------------------------------------------------
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    deal_desc_map = {}
    if deal_nos:
        res = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        deal_desc_map = {row[0]: row[1] for row in res.all()}

    # 3️⃣  flatten ----------------------------------------------------------
    all_objects: list[dict] = []

    # items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # deals
    for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("total_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        total_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        deal_quantity = to_int(deal_items[0].get("item_quantity"), 1)
        # avoid Decimal/int mix surprises
        deal_unit_price = (total_round_gross / Decimal(deal_quantity)).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_gross),
            "total_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_quantity,
            "deal_unit_price": deal_unit_price,
            "line_no": to_int(deal_line_no, 0),
            "time": norm_time(deal_items[0].get("time")),
            "add_on_line_no": deal_items[0].get("add_on_line_no"),
            "is_deal_addon": bool(norm_str(deal_items[0].get("add_on_line_no"))),
            "_type": "deal",
        }
        all_objects.append(header)

    # addons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        ad["time"] = norm_time(ad.get("time"))
        all_objects.append(ad)

    # initial sort (time normalized to string)
    all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

    # re-insert addons & mark parents (unchanged) ---------------------------
    i = 0
    while i < len(all_objects):
        obj = all_objects[i]
        needs_move = obj["_type"] == "addon" or (
            obj["_type"] == "deal" and norm_str(obj.get("add_on_line_no"))
        )
        if needs_move:
            parent = to_int(obj.get("add_on_line_no"), None)
            if parent is not None:
                insert_pos = None
                for j, chk in enumerate(all_objects):
                    if chk.get("line_no") == parent and chk["_type"] in {"item", "deal"}:
                        insert_pos = j + 1
                        while (
                            insert_pos < len(all_objects)
                            and to_int(all_objects[insert_pos].get("add_on_line_no"), -1)
                            == parent
                        ):
                            insert_pos += 1
                        break
                if insert_pos is not None and insert_pos < i:
                    moved = all_objects.pop(i)
                    all_objects.insert(insert_pos, moved)
                    continue
        i += 1

    parent_lines = {
        to_int(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and norm_str(o.get("add_on_line_no"))
    }
    for o in all_objects:
        if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    for o in all_objects:
        o.pop("_type", None)

    return all_objects

# async def fetch_order_summary_voided(
#     transaction_no: str,
#     db: AsyncSession,
# ) -> List[Dict[str, Any]]:
#     """
#     Pure data function. Returns the *same list* your old /get-order-summary
#     API emitted — but as a plain Python call, not an endpoint.
#     """
#     # 1️⃣  fetch rows --------------------------------------------------------
#     stmt = (
#         select(TransactionSalesEntry)
#         .where(
#             TransactionSalesEntry.unique_number == transaction_no,
#             TransactionSalesEntry.status == "voided"
#         )
#         .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
#     )
#     rows = (await db.execute(stmt)).scalars().all()
#     if not rows:
#         raise ValueError("No sales entries found")

#     # 2️⃣  bucket rows ------------------------------------------------------
#     grouped = {
#         "items": [],
#         "addons": [],
#         "deals_raw": defaultdict(list),
#     }

#     for r in rows:
#         d = r.__dict__.copy()
#         d.pop("_sa_instance_state", None)
#         deal_no = d.get("deal_no")
#         add_on_no = d.get("add_on_no")

#         if deal_no:
#             grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
#         elif add_on_no:
#             grouped["addons"].append(d)
#         else:
#             grouped["items"].append(d)

#     #  🔍  descriptions -----------------------------------------------------
#     deal_nos = {k[0] for k in grouped["deals_raw"]}
#     desc_rows = {}
#     if deal_nos:
#         desc_rows = await db.execute(
#             select(DealHeader.deal_no, DealHeader.deal_description).where(
#                 DealHeader.deal_no.in_(deal_nos)
#             )
#         )
#         desc_rows = {d.deal_no: d.deal_description for d in desc_rows}
#     deal_desc_map = desc_rows

#     # 3️⃣  flatten ----------------------------------------------------------
#     all_objects: list[dict] = []

#     # items
#     for item in grouped["items"]:
#         item["_type"] = "item"
#         all_objects.append(item)

#     # deals
#     for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
#         for di in deal_items:
#             di["_type"] = "deal_item"

#         total_round_gross = sum(
#             Decimal(str(di.get("total_amount") or 0)) for di in deal_items
#         ).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         total_gross = sum(
#             Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
#         ).quantize(Decimal("0.01"), ROUND_HALF_UP)

#         deal_quantity = deal_items[0].get("item_quantity", 1)
#         deal_unit_price = (total_round_gross / deal_quantity).quantize(
#             Decimal("0.01"), ROUND_HALF_UP
#         )

#         header = {
#             "deal_no": deal_no,
#             "deal_line_no": deal_line_no,
#             "deal_description": deal_desc_map.get(deal_no),
#             "round_gross_amount": float(total_gross),
#             "total_amount": float(total_round_gross),
#             "items": deal_items,
#             "item_quantity": deal_quantity,
#             "deal_unit_price": deal_unit_price,
#             "line_no": int(deal_line_no) if deal_line_no not in (None, "") else 0,
#             "time": deal_items[0].get("time", "00:00:00"),
#             "add_on_line_no": deal_items[0].get("add_on_line_no"),
#             "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
#             "_type": "deal",
#         }
#         all_objects.append(header)

#     # addons
#     for ad in grouped["addons"]:
#         ad["_type"] = "addon"
#         all_objects.append(ad)

#     # initial sort
#     all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

#     # re-insert addons & mark parents (unchanged) ---------------------------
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
#                 for j, chk in enumerate(all_objects):
#                     if chk.get("line_no") == parent and chk["_type"] in {
#                         "item",
#                         "deal",
#                     }:
#                         insert_pos = j + 1
#                         while insert_pos < len(all_objects) and str(
#                             all_objects[insert_pos].get("add_on_line_no")
#                         ) == str(parent):
#                             insert_pos += 1
#                         break
#                 if insert_pos is not None and insert_pos < i:
#                     moved = all_objects.pop(i)
#                     all_objects.insert(insert_pos, moved)
#                     continue
#         i += 1

#     parent_lines = {
#         int(o.get("add_on_line_no"))
#         for o in all_objects
#         if o["_type"] == "deal" and o.get("add_on_line_no")
#     }
#     for o in all_objects:
#         if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
#             o["is_deal_addon"] = True

#     for o in all_objects:
#         o.pop("_type", None)

#     return all_objects


async def get_user_name(
    employee_code: str,
    db: AsyncSession,
) -> str:
    stmt = select(UserMaster.user_name).where(UserMaster.user_id == employee_code)
    result = await db.execute(stmt)
    user_name = result.scalar_one_or_none() or ""
    return user_name


async def fetch_txn_totals(
    transaction_no: str,
    db: AsyncSession,
) -> Dict[str, Decimal | None]:
    """
    Look up SF_PXL_Transaction_Header by *transaction_no* and
    return the six summary columns needed for the receipt footer.

    Raises
    ------
    ValueError
        If no header row exists for the given transaction number.
    """
    stmt = select(
        TransactionHeader.total_net_amount,
        TransactionHeader.cgst_amount,
        TransactionHeader.sgst_amount,
        TransactionHeader.roundvalue_post_disc,
        TransactionHeader.round_gross_amount,
        TransactionHeader.total_amount,
        TransactionHeader.payment
    ).where(TransactionHeader.transaction_number == transaction_no)

    row = (await db.execute(stmt)).one_or_none()

    if row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        total_net_amount,
        cgst_amount,
        sgst_amount,
        roundvalue_post_disc,
        round_gross_amount,
        total_amount,
        payment
    ) = row

    return {
        "total_net_amount": _money(total_net_amount),
        "cgst_amount": _money(cgst_amount),
        "sgst_amount": _money(sgst_amount),
        "roundvalue_post_disc": _money(roundvalue_post_disc),
        "round_gross_amount": _money(round_gross_amount),
        "total_amount": _money(total_amount),
        "payment_amount": _money(payment)
    }  # type: ignore


async def fetch_txn_totals_pos_billing(
    transaction_no: str,
    db: AsyncSession,
) -> Dict[str, Decimal | None]:
    """
    Look up SF_PXL_Transaction_Header by *transaction_no* and
    return the six summary columns needed for the receipt footer.

    Raises
    ------
    ValueError
        If no header row exists for the given transaction number.
    """
    stmt = select(
        TransactionHeaderPosBilling.total_net_amount,
        TransactionHeaderPosBilling.cgst_amount,
        TransactionHeaderPosBilling.sgst_amount,
        TransactionHeaderPosBilling.roundvalue_post_disc,
        TransactionHeaderPosBilling.round_gross_amount,
        TransactionHeaderPosBilling.total_amount,
    ).where(TransactionHeaderPosBilling.transaction_number == transaction_no)

    row = (await db.execute(stmt)).one_or_none()

    if row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        total_net_amount,
        cgst_amount,
        sgst_amount,
        roundvalue_post_disc,
        round_gross_amount,
        total_amount,
    ) = row

    return {
        "total_net_amount": _money(total_net_amount),
        "cgst_amount": _money(cgst_amount),
        "sgst_amount": _money(sgst_amount),
        "roundvalue_post_disc": _money(roundvalue_post_disc),
        "round_gross_amount": _money(round_gross_amount),
        "total_amount": _money(total_amount),
    }  # type: ignore


# def build_item_blocks(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
#     """
#     Convert the flattened *summary* list into printable blocks.

#     Rules implemented
#     ─────────────────
#     • Item row                  → 1 bold 24-pt line
#     • Loose add-on row          → same as item row
#     • Deal header               → 1 bold 24-pt line
#         • Deal constituent rows → (amount) in 22-pt, qty = ""
#     • Deal acting as add-on     → same as deal header + children
#     """
#     blocks: list[dict] = []

#     for obj in summary:
#         deal_no = obj.get("deal_no")
#         add_on_no = obj.get("add_on_no")  # not None ⇒ this row is an add-on
#         items_in_deal = obj.get("items", [])

#         # ────────────────────────────────────────────────────────────
#         # 1️⃣  DEAL HEADER  (whether or not it's an add-on)
#         # ────────────────────────────────────────────────────────────
#         if deal_no:
#             blocks.append(
#                 {
#                     "type": "table-row",
#                     "qty": str(obj["item_quantity"]),
#                     "product": obj.get("deal_description") or "Deal",
#                     # "amount": "",
#                     "amount": _money(obj['total_amount']),
#                     "fontSize": 26,
#                     "bold": True,
#                 }
#             )
#             # constituent rows
#             for itm in items_in_deal:
#                 blocks.append(
#                     {
#                         "type": "table-row",
#                         "qty": "",  # empty as required
#                         "product": itm["item_description"],
#                         # "amount": f'({_money(itm["total_amount"])})',
#                         "amount": "",
#                         "fontSize": 24,
#                         "bold": False,
#                     }
#                 )
#             continue  # go to next obj

#         # ────────────────────────────────────────────────────────────
#         # 2️⃣  ITEM  *or* LOOSE ADD-ON   (same rendering)
#         # ────────────────────────────────────────────────────────────
#         blocks.append(
#             {
#                 "type": "table-row",
#                 "qty": str(obj["item_quantity"]),
#                 "product": obj["item_description"],
#                 "amount": _money(obj['total_amount']),
#                 "fontSize": 26,
#                 "bold": True,
#             }
#         )

#     return blocks


def build_item_blocks(summary: List[Dict[str, Any]], is_refund: bool = False) -> List[Dict[str, Any]]:
    """
    Convert the flattened *summary* list into printable blocks.

    Parameters
    ----------
    summary : list[dict]
        Flattened line items/deals to render.
    is_refund : bool, default False
        If True, render the 'amount' as negative.

    Rules implemented
    ─────────────────
    • Item row                  → 1 bold 24-pt line
    • Loose add-on row          → same as item row
    • Deal header               → 1 bold 24-pt line
        • Deal constituent rows → (amount) in 22-pt, qty = ""
    • Deal acting as add-on     → same as deal header + children
    """
    blocks: list[dict] = []

    # helper: format amount with optional negation
    def _fmt_amt(val):
        return _money(-val if is_refund else val)

    for obj in summary:
        deal_no = obj.get("deal_no")
        add_on_no = obj.get("add_on_no")  # not None ⇒ this row is an add-on
        items_in_deal = obj.get("items", [])

        # ────────────────────────────────────────────────────────────
        # 1️⃣  DEAL HEADER  (whether or not it's an add-on)
        # ────────────────────────────────────────────────────────────
        if deal_no:
            blocks.append(
                {
                    "type": "table-row",
                    "qty": str(obj["item_quantity"]),
                    "product": obj.get("deal_description") or "Deal",
                    "amount": _fmt_amt(obj["total_amount"]),
                    "fontSize": 26,
                    "bold": True,
                }
            )
            # constituent rows
            for itm in items_in_deal:
                blocks.append(
                    {
                        "type": "table-row",
                        "qty": "",  # empty as required
                        "product": itm["item_description"],
                        "amount": "",  # still blank, unchanged
                        "fontSize": 24,
                        "bold": False,
                    }
                )
            continue  # go to next obj

        # ────────────────────────────────────────────────────────────
        # 2️⃣  ITEM  *or* LOOSE ADD-ON   (same rendering)
        # ────────────────────────────────────────────────────────────
        blocks.append(
            {
                "type": "table-row",
                "qty": str(obj["item_quantity"]),
                "product": obj["item_description"],
                "amount": _fmt_amt(obj["total_amount"]),
                "fontSize": 26,
                "bold": True,
            }
        )

    return blocks


def build_item_blocks_aggregator(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Convert the flattened *summary* list into printable blocks.

    Rules implemented
    ─────────────────
    • Item row                  → 1 bold 24-pt line
    • Loose add-on row          → same as item row
    • Deal header               → 1 bold 24-pt line
        • Deal constituent rows → (amount) in 22-pt, qty = ""
    • Deal acting as add-on     → same as deal header + children
    """
    blocks: list[dict] = []

    for obj in summary:
        deal_no = obj.get("deal_no")
        add_on_no = obj.get("add_on_no")  # not None ⇒ this row is an add-on
        items_in_deal = obj.get("items", [])

        # ────────────────────────────────────────────────────────────
        # 1️⃣  DEAL HEADER  (whether or not it's an add-on)
        # ────────────────────────────────────────────────────────────
        if deal_no:
            blocks.append(
                {
                    "type": "table-row",
                    "qty": str(obj["item_quantity"]),
                    "product": obj.get("deal_description") or "Deal",
                    "amount": "",
                    "fontSize": 26,
                    "bold": True,
                }
            )
            # constituent rows
            for itm in items_in_deal:
                blocks.append(
                    {
                        "type": "table-row",
                        "qty": "",  # empty as required
                        "product": itm["item_description"],
                        # "amount": f'({_money(itm["total_amount"])})',
                        "amount": "",
                        "fontSize": 24,
                        "bold": False,
                    }
                )
            continue  # go to next obj

        # ────────────────────────────────────────────────────────────
        # 2️⃣  ITEM  *or* LOOSE ADD-ON   (same rendering)
        # ────────────────────────────────────────────────────────────
        blocks.append(
            {
                "type": "table-row",
                "qty": str(obj["item_quantity"]),
                "product": obj["item_description"],
                "amount": "",
                "fontSize": 26,
                "bold": True,
            }
        )

    return blocks

def build_item_blocks_aggregator_web_delivery(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Convert the flattened *summary* list into printable blocks.

    Rules implemented
    ─────────────────
    • Item row                  → 1 bold 24-pt line
    • Loose add-on row          → same as item row
    • Deal header               → 1 bold 24-pt line
        • Deal constituent rows → (amount) in 22-pt, qty = ""
    • Deal acting as add-on     → same as deal header + children
    """
    blocks: list[dict] = []

    for obj in summary:
        deal_no = obj.get("deal_no")
        add_on_no = obj.get("add_on_no")  # not None ⇒ this row is an add-on
        items_in_deal = obj.get("items", [])

        # ────────────────────────────────────────────────────────────
        # 1️⃣  DEAL HEADER  (whether or not it's an add-on)
        # ────────────────────────────────────────────────────────────
        if deal_no:
            blocks.append(
                {
                    "type": "table-row",
                    "qty": str(obj["item_quantity"]),
                    "product": obj.get("deal_description") or "Deal",
                    "amount": f'{_money(obj["total_amount"])}',
                    "fontSize": 26,
                    "bold": True,
                }
            )
            # constituent rows
            for itm in items_in_deal:
                blocks.append(
                    {
                        "type": "table-row",
                        "qty": "",  # empty as required
                        "product": itm["item_description"],
                        # "amount": f'{_money(itm["total_amount"])}',
                        "amount": "",
                        "fontSize": 24,
                        "bold": False,
                    }
                )
            continue  # go to next obj

        # ────────────────────────────────────────────────────────────
        # 2️⃣  ITEM  *or* LOOSE ADD-ON   (same rendering)
        # ────────────────────────────────────────────────────────────
        blocks.append(
            {
                "type": "table-row",
                "qty": str(obj["item_quantity"]),
                "product": obj["item_description"],
                "amount": f'{_money(obj["total_amount"])}',
                "fontSize": 26,
                "bold": True,
            }
        )

    return blocks




def build_item_blocks_voided_transaction(
    summary: list[dict],
    *,
    negate: bool = False,                 # pass True for void/refund
    amount_key: str = "round_gross_amount"  # fallback to total_amount if needed
) -> list[dict]:
    blocks: list[dict] = []

    def qty_text(q):
        if q in ("", None):
            return ""
        qd = Decimal(str(q))
        qd = -abs(qd) if negate else qd
        # keep it simple: print as integer if whole number
        return str(int(qd)) if qd == qd.to_integral() else str(qd)

    def amt_text(a):
        if a in ("", None):
            return ""
        ad = Decimal(str(a))
        ad = -abs(ad) if negate else ad
        return _money(ad)  # your existing currency formatter

    for obj in summary:
        deal_no = obj.get("deal_no")
        items_in_deal = obj.get("items", [])

        if deal_no:
            # Deal header: qty shown, amount blank per your rules
            blocks.append({
                "type": "table-row",
                "qty": qty_text(obj.get("item_quantity", 0)),
                "product": obj.get("deal_description") or "Deal",
                "amount": "",
                "fontSize": 26,
                "bold": True,
            })
            # Deal constituents: qty "", amount shown
            for itm in items_in_deal:
                amt_raw = itm.get(amount_key, itm.get("total_amount"))
                blocks.append({
                    "type": "table-row",
                    "qty": "",
                    "product": itm["item_description"],
                    "amount": amt_text(amt_raw),
                    "fontSize": 24,
                    "bold": False,
                })
            continue

        # Item or loose add-on
        amt_raw = obj.get(amount_key, obj.get("total_amount"))
        blocks.append({
            "type": "table-row",
            "qty": qty_text(obj.get("item_quantity", 0)),
            "product": obj["item_description"],
            "amount": amt_text(amt_raw),
            "fontSize": 26,
            "bold": True,
        })

    return blocks


# async def fetch_payments(
#     transaction_no: str,
#     db: AsyncSession,
# ) -> List[Tuple[str, Decimal]]:
#     """
#     Return a list of (tender_name, payment) tuples for all *sales*‐status
#     payments on the given transaction.
#     """
#     stmt = select(
#         TransactionPaymentEntry.tender_name,
#         TransactionPaymentEntry.payment,
#     ).where(
#         TransactionPaymentEntry.unique_number == transaction_no,
#         TransactionPaymentEntry.status == "sales",
#     )

#     rows = (await db.execute(stmt)).all()
#     return [(r[0], r[1]) for r in rows]


# async def fetch_payments(
#     transaction_no: str,
#     db: AsyncSession,
# ) -> List[Tuple[str, Decimal]]:
#     """
#     Return a list of (tender_name, net_payment) tuples for all *sales*-status
#     payments on the given transaction.  Duplicate tenders are aggregated.
#     """
#     stmt = (
#         select(
#             TransactionPaymentEntry.tender_name,
#             func.sum(TransactionPaymentEntry.payment).label("net_payment"),
#         )
#         .where(
#             TransactionPaymentEntry.unique_number == transaction_no,
#             TransactionPaymentEntry.status == "sales",
#         )
#         .group_by(TransactionPaymentEntry.tender_name)
#     )

#     rows = (await db.execute(stmt)).all()
#     return [(r.tender_name, r.net_payment) for r in rows]


async def fetch_payments(
    transaction_no: str,
    db: AsyncSession,
) -> List[Tuple[str, Decimal]]:
    """
    Returns (label, net_payment) tuples.

    • Cash  + change_back = 0/False →  "Cash"
    • Cash  + change_back = 1/True  →  "Change Back"
    • All other tenders             →  tender_name

    Rows for the same label are coalesced in Python so the public
    interface remains unchanged.
    """

    stmt = (
        select(
            TransactionPaymentEntry.tender_name,
            TransactionPaymentEntry.change_back,
            func.sum(TransactionPaymentEntry.payment).label("net_payment"),
        )
        .where(
            TransactionPaymentEntry.unique_number == transaction_no,
            TransactionPaymentEntry.status == "sales",
            # TransactionPaymentEntry.tender_name != "Advance Voucher"
            func.trim(func.lower(TransactionPaymentEntry.tender_name)) != "advance voucher",
        )
        .group_by(
            TransactionPaymentEntry.tender_name,
            TransactionPaymentEntry.change_back,
        )
    )

    rows = (await db.execute(stmt)).all()

    totals: dict[str, Decimal] = defaultdict(Decimal)

    for tender, change_back, amt in rows:
        if tender == "Cash" and change_back:
            label = "Change Back"
        else:
            label = tender
        totals[label] += amt  # coalesce duplicates safely

    # convert to list[tuple] expected by build_payment_blocks
    return list(totals.items())


# def build_payment_blocks(payments) -> List[Dict[str, Any]]:
#     """
#     payments : iterable[(tender_name, payment)]
#     Output   : one "Payment Details" header + one two-column per payment
#     """
#     if not payments:
#         return []

#     blocks = [
#         {
#             "type": "text",
#             "text": "Payment Details",
#             "fontSize": 22,
#             "bold": True,
#             "align": "left",
#         }
#     ]

#     for tender_name, amt in payments:
#         blocks.append(
#             {
#                 "type": "two-column",
#                 "left": tender_name,
#                 "right": f"{float(amt):.2f}",
#                 "fontSize": 22,
#                 "bold": True,
#             }
#         )

#     return blocks


async def fetch_discount_info(
    transaction_no: str,
    db: AsyncSession,
) -> Optional[Tuple[str, Decimal]]:
    """
    Returns (**discount_label**, **net_discount_amount**) for the given txn.

    * If no active discounts OR net amount is 0 → **None** (caller omits block).
    * Uses `TransactionHeader.total_discount_amount` for the authoritative
      amount, but tries to grab a human-friendly label from the records table.
    """
    # 1️⃣  Pull the header amount first (cheapest lookup)
    hdr_row = await db.execute(
        select(TransactionHeader.total_discount_amount).where(
            TransactionHeader.transaction_number == transaction_no
        )
    )
    net_disc: Decimal | None = hdr_row.scalar_one_or_none()

    if not net_disc or net_disc == 0:
        return None  # ― nothing to show

    # 2️⃣  Fetch (any) active record to use as the label.
    #     If multiple discounts exist, prefer the one with the biggest value.
    rec_row = await db.execute(
        select(
            TransactionDiscountRecords.discount_description.label("label"),
            func.sum(TransactionDiscountRecords.discount_amount).label("amt"),
        )
        .where(
            TransactionDiscountRecords.unique_number == transaction_no,
            TransactionDiscountRecords.is_active == literal(True),
        )
        .group_by(TransactionDiscountRecords.discount_description)
        .order_by(func.sum(TransactionDiscountRecords.discount_amount).desc())
        .limit(1)
    )
    label = rec_row.scalar_one_or_none() or "Discount"

    return label, net_disc


# def build_discount_block(
#     discount_info: Optional[Tuple[str, Decimal]],
# ) -> List[Dict[str, Any]]:
#     """
#     *Input*  : (`label`, `amount`) **OR** None
#     *Output* : []  or  one two-column JSON fragment
#     """
#     if not discount_info:
#         return []

#     label, amt = discount_info
#     amt_str = str(amt.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))

#     return [
#         {
#             "type": "two-column",
#             "left": label,
#             "right": f"-{amt_str}",
#             "fontSize": 24,
#             "bold": True,
#         }
#     ]

def build_discount_block(
    discount_info: Optional[Tuple[str, Decimal]],
) -> List[Dict[str, Any]]:
    """
    *Input*  : (`label`, `amount`) **OR** None
    *Output* : []  or  one two-column JSON fragment

    Shows exactly one leading '-' for any non-zero discount.
    Avoids '--11.90' and '-0.00'.
    """
    if not discount_info:
        return []

    label, amt = discount_info
    q = amt.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    if q == Decimal("0.00"):
        right = "0.00"
    else:
        # Always show a single leading '-' and the magnitude with 2 decimals
        right = f"-{str(abs(q))}"

    return [
        {
            "type": "two-column",
            "left": label,
            "right": right,
            "fontSize": 24,
            "bold": True,
        }
    ]


def build_ad_voucher_block(
    voucher_info: Optional[Tuple[str, str]],
) -> List[Dict[str, Any]]:
    """
    Input : (coupon_description, coupon_no) OR None
    Output: []  or one two-column JSON fragment
    """
    if not voucher_info:
        return []

    coupon_description, coupon_no = voucher_info

    return [
        {
            "type": "two-column",
            "left": coupon_description or "",
            "right": coupon_no or "",
            "fontSize": 24,
            "bold": True,
        }
    ]


def build_ad_voucher_block_from_coupon(
    coupon: Optional[dict],
) -> List[Dict[str, Any]]:
    """
    Takes the dict returned by get_coupon_for_transaction(...) and builds the block.
    Expects keys: 'coupon_description' and 'coupon_no' (your mapped attribute names).
    Returns [] if coupon is None.
    """
    if not coupon:
        return []

    info: Tuple[str, str] = (
        coupon.get("coupon_description") or "",
        coupon.get("coupon_no") or "",
    )
    return build_ad_voucher_block(info)


def _row_to_dict(obj) -> dict:
    out = {}
    mapper = inspect(obj).mapper
    for attr in mapper.column_attrs:              # ORM attributes
        key = attr.key                            # e.g. "issued_unique_no"
        val = getattr(obj, key)
        if isinstance(val, Decimal):
            val = str(val)
        elif isinstance(val, (date, datetime, time)):
            val = val.isoformat()
        out[key] = val
    return out


async def get_coupon_for_transaction(
    transaction_no: str, db: AsyncSession
) -> Optional[dict]:
    """
    Return the first non-voided CouponMaster row for this transaction_no as a dict.
    WHERE Issued Unique Number = :transaction_no AND Status != 'voided'
    """
    stmt = (
        select(CouponMaster)
        .where(
            CouponMaster.issued_unique_no == transaction_no,
            CouponMaster.status == "active",
        )
        .limit(1)
    )
    row = await db.scalar(stmt)  # scalar() returns first column of first row, here the ORM object
    return _row_to_dict(row) if row else None


# def build_payment_blocks(
#     payments: Iterable[Tuple[str, Decimal]],
# ) -> List[Dict[str, Any]]:
#     """
#     payments : iterable[(tender_name, net_payment)]
#     Output   : "Payment Details" header + one two-column block per tender.
#     """
#     payments = list(payments)  # if caller passes a generator
#     if not payments:
#         return []

#     # Optional: deterministic order by tender_name; remove if you prefer DB order
#     payments.sort(key=lambda x: x[0].lower())

#     blocks: List[Dict[str, Any]] = [
#         {
#             "type": "text",
#             "text": "Payment Details",
#             "fontSize": 22,
#             "bold": True,
#             "align": "left",
#         }
#     ]

#     for tender_name, amt in payments:
#         # Format safely with Decimal → string (avoid float errors)
#         amt_str = str(amt.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))

#         blocks.append(
#             {
#                 "type": "two-column",
#                 "left": tender_name,
#                 "right": amt_str,
#                 "fontSize": 22,
#                 "bold": True,
#             }
#         )

#     return blocks


# def build_payment_blocks(
#     payments: Iterable[Tuple[str, Decimal]],
# ) -> List[Dict[str, Any]]:
#     payments = list(payments)
#     if not payments:
#         return []

#     # Custom order: Cash → Change Back → others (A-Z)
#     def sort_key(item: Tuple[str, Decimal]) -> tuple:
#         label = item[0].lower()
#         if label == "cash":
#             return (0, "")
#         if label == "change back":
#             return (1, "")
#         return (2, label)

#     payments.sort(key=sort_key)

#     blocks: List[Dict[str, Any]] = [
#         {
#             "type": "text",
#             "text": "Payment Details",
#             "fontSize": 24,
#             "bold": True,
#             "align": "left",
#         }
#     ]

#     for tender_name, amt in payments:
#         amt_str = str(amt.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))
#         blocks.append(
#             {
#                 "type": "two-column",
#                 "left": tender_name,
#                 "right": amt_str,
#                 "fontSize": 24,
#                 "bold": True,
#             }
#         )

#     return blocks

def build_payment_blocks(
    payments: Iterable[Tuple[str, Decimal]],
    is_refund: bool = False,
) -> List[Dict[str, Any]]:
    """
    Build the 'Payment Details' printable blocks from (tender_name, amount) pairs.

    Parameters
    ----------
    payments : Iterable[Tuple[str, Decimal]]
        Payment tender lines.
    is_refund : bool, default False
        If True, render all amounts as negative values.

    Behavior
    --------
    • Sort order: Cash → Change Back → others (A–Z, case-insensitive)
    • Amounts rounded to 2 decimals using ROUND_HALF_UP.
    • If is_refund is True, amounts are negated before formatting.
    """
    payments = list(payments)
    if not payments:
        return []

    # Custom order: Cash → Change Back → others (A-Z)
    def sort_key(item: Tuple[str, Decimal]) -> tuple:
        label = item[0].lower()
        if label == "cash":
            return (0, "")
        if label == "change back":
            return (1, "")
        return (2, label)

    payments.sort(key=sort_key)

    blocks: List[Dict[str, Any]] = [
        {
            "type": "text",
            "text": "Payment Details",
            "fontSize": 24,
            "bold": True,
            "align": "left",
        }
    ]

    # Helper to format (and possibly negate) amounts
    def _fmt_amount(val: Decimal) -> str:
        if is_refund:
            val = -val
        return str(val.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP))

    for tender_name, amt in payments:
        blocks.append(
            {
                "type": "two-column",
                "left": tender_name,
                "right": _fmt_amount(amt),
                "fontSize": 24,
                "bold": True,
            }
        )

    return blocks


# async def build_receipt_blocks(
#     transaction_no: str,
#     header_blocks: List[Dict[str, Any]],
#     # footer_blocks: List[Dict[str, Any]],
#     db: AsyncSession,
# ) -> List[Dict[str, Any]]:
#     """
#     1. Fetch & group sales entries
#     2. Convert them to table-row blocks
#     3. Concat header, body, footer
#     4. Return a *single* JSON array
#     """
#     totals = await fetch_txn_totals(transaction_no, db)
#     ctx = {**totals}

#     footer_ctx: dict[str, Any] = {
#         "total": ctx["total_amount"],
#         "net": ctx["roundvalue_post_disc"],
#         "cgst": ctx["cgst_amount"],
#         "sgst": ctx["sgst_amount"],
#         "gross": ctx["round_gross_amount"],
#     }
#     footer_blocks = render_template("receipt_footer.json.j2", footer_ctx)

#     summary = await fetch_order_summary(transaction_no, db)
#     body_blocks = build_item_blocks(summary)

#     return [*header_blocks, *body_blocks, *footer_blocks]


def mask_except_last4(s: str) -> str:
    """
    Replace every character in *s* with 'x', except for the last four.

    Examples
    --------
    >>> mask_except_last4("mysecretpassword")
    'xxxxxxxxxxxxxword'

    >>> mask_except_last4("abcd")
    'abcd'          # length ≤ 4 → unchanged

    >>> mask_except_last4("")
    ''
    """
    # If the string is 4 chars or fewer, leave it as-is
    if len(s) <= 4:
        return s
    # Build the masked part and append the last four characters
    return "x" * (len(s) - 4) + s[-4:]


async def build_receipt_blocks(
    title: Optional[str],
    version: str,
    transaction_no: str,
    # header_blocks: List[Dict[str, Any]],
    db: AsyncSession,
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    header_data = await fetch_header_ctx(transaction_no, db)
    emp = header_data["employee_code"]
    name = await get_user_name(emp, db)

    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        # "date": date_str,
        # "time": time_str,
        "date": header_data["billing_end_date"].strftime("%d %b %Y") if header_data["billing_end_date"] else date_str,
        "time": header_data["billing_end_time"].strftime("%H:%M:%S") if header_data["billing_end_time"] else time_str,
        "title": title if title else "TAX INVOICE",
        "version": version
    }

    header_blocks = render_template("receipt_header.json.j2", header_ctx)
    # ── footer totals/context exactly as you already have ─────────
    totals = await fetch_txn_totals(transaction_no, db)
    footer_ctx = {
        "receipt_no": header_data["receipt_no"],
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"],
        "fssai_no": header_data["fssai_no"],
        "signature": header_data["signature"],
        "sac_code": header_data["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
    }
    footer_blocks = render_template("receipt_footer.json.j2", footer_ctx)

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary(transaction_no, db)
    body_blocks = build_item_blocks(summary)
    print(body_blocks)

    # ── payment rows ─────────────────────────────────────────────
    payments = await fetch_payments(transaction_no, db)
    payment_blocks = build_payment_blocks(payments)

    # *********INSERTING PAYMENT BLOCKS IN JSON*************

    idx = next(
        i
        for i, b in enumerate(footer_blocks)
        if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    )
    footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # ── discounts  (⬅️ new) ────────────────────────────────────
    discount_info = await fetch_discount_info(transaction_no, db)
    discount_blocks = build_discount_block(discount_info)

    try:
        idx = next(
            i
            for i, b in enumerate(footer_blocks)
            if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
        )
        footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    except StopIteration:
        # The template has no DISCOUNT placeholder – ignore silently.
        pass

    coupon = await get_coupon_for_transaction(transaction_no, db)
    
    if coupon:
        coupon_blocks = build_ad_voucher_block_from_coupon(coupon)
        print(coupon_blocks)
        idx = next(
        i
        for i, b in enumerate(footer_blocks)
        if b.get("type") == "placeholder" and b.get("id") == "VOUCHER"
    )
        footer_blocks[idx : idx + 1] = coupon_blocks  # replace sentinel

    # final concat
    return [*header_blocks, *body_blocks, *footer_blocks]


async def build_receipt_blocks_pos_billing(
    # version: str,
    vendor_order_id: str,
    order_serv_id: str,
    transaction_no: str,
    # header_blocks: List[Dict[str, Any]],
    db: AsyncSession,
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    header_data = await fetch_header_ctx_pos_billing(transaction_no, db)
    print(header_data)
    emp = header_data.get("employee_code", "")
    name = await get_user_name(emp, db)

    order_serv_row = await db.execute(
        select(OrderServStagHeader.last_name).where(OrderServStagHeader.order_id == order_serv_id)
    )
    result = order_serv_row.scalar_one_or_none()  # Get actual value or None
    zomato_otp = result if result and str(result).isdigit() else None

    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "date": date_str,
        "time": time_str,
        "title": "TAX INVOICE",
        # "version": version,
        "vendor_order_id": vendor_order_id,
        "order_serv_id": order_serv_id,
        "zomato_otp": zomato_otp
    }

    header_blocks = render_template("pre_receipt_header.json.j2", header_ctx)
    # ── footer totals/context exactly as you already have ─────────
    totals = await fetch_txn_totals_pos_billing(transaction_no, db)
    footer_ctx = {
        "receipt_no": header_data["receipt_no"],
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"],
        "fssai_no": header_data["fssai_no"],
        "signature": header_data["signature"],
        "sac_code": header_data["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
    }
    footer_blocks = render_template("pre_receipt_footer.json.j2", footer_ctx)

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary_pos_billing(transaction_no, db)
    body_blocks = build_item_blocks_aggregator(summary)

    # ── payment rows ─────────────────────────────────────────────
    # payments = await fetch_payments(transaction_no, db)
    # payment_blocks = build_payment_blocks(payments)

    # # *********INSERTING PAYMENT BLOCKS IN JSON*************

    # idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    # )
    # footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # ── discounts  (⬅️ new) ────────────────────────────────────
    # discount_info = await fetch_discount_info(transaction_no, db)
    # discount_blocks = build_discount_block(discount_info)

    # try:
    #     idx = next(
    #         i
    #         for i, b in enumerate(footer_blocks)
    #         if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
    #     )
    #     footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    # except StopIteration:
    #     # The template has no DISCOUNT placeholder – ignore silently.
    #     pass

    # coupon = await get_coupon_for_transaction(transaction_no, db)
    
    # if coupon:
    #     coupon_blocks = build_ad_voucher_block_from_coupon(coupon)
    #     print(coupon_blocks)
    #     idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "VOUCHER"
    # )
    #     footer_blocks[idx : idx + 1] = coupon_blocks  # replace sentinel

    # final concat
    return [*header_blocks, *body_blocks, *footer_blocks]

async def receipt_block_handler_pos_billing(
    # version: str,
    vendor_order_id: str,
    order_serv_id: str,
    transaction_no: str,
    db: AsyncSession,
) -> list[list[dict]]:
    try:
        # totals = await fetch_txn_totals(transaction_no, db)
        print("transaction_no", transaction_no)
        blocks = await build_receipt_blocks_pos_billing(
            vendor_order_id = vendor_order_id,
            order_serv_id=order_serv_id,
            transaction_no=transaction_no,
            # header_blocks=render_template("receipt_header.json.j2", ctx),
            # footer_blocks=render_template("receipt_footer.json.j2", ctx),
            db=db,
        )
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc

    return blocks


async def receipt_block_handler(
    title: Optional[str],
    version: str,
    transaction_no: str,
    db: AsyncSession,
) -> list[list[dict]]:
    try:
        # totals = await fetch_txn_totals(transaction_no, db)
        title = title if title else "TAX INVOICE"
        blocks = await build_receipt_blocks(
            title=title,
            version=version,
            transaction_no=transaction_no,
            # header_blocks=render_template("receipt_header.json.j2", ctx),
            # footer_blocks=render_template("receipt_footer.json.j2", ctx),
            db=db,
        )
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc

    return [blocks]


async def fetch_header_ctx_pos_billing(
    transaction_no: str,
    db: AsyncSession
) -> Dict[str, Any]:
    """
    Build a context dict for the *receipt header* template.

    Returns
    -------
    {
        "store_code": "6417",
        "store_name": "KFC MH MUMSagarPalHS",
        "store_address": "Near Marol Naka, Andheri East",
        "city": "Mumbai",
        "state": "MH",
        "pincode": 400072,
        "phone_no": "08042754444",
        "cin_no": "L55204MH2009PLC197005",
        "gst_no": "27AANCS5595A1Z1",
        "fssai_no": "11518007000091",
        "channel": "DINE-IN",
        "receipt_no": "6417AD0000000036",
        "bill_no": "0501",
        "mobile_number": "***0342",
    }

    Raises
    ------
    ValueError  if either the header row or store row is missing.
    """

    # ── 1 ▸ fetch header row ──────────────────────────────────────
    hdr_row = (
        await db.execute(
            select(
                TransactionHeaderPosBilling.store_code,
                TransactionHeaderPosBilling.channel,
                TransactionHeaderPosBilling.receipt_no,
                TransactionHeaderPosBilling.bill_no,
                TransactionHeaderPosBilling.billing_end_date,
                TransactionHeaderPosBilling.billing_end_time,
                TransactionHeaderPosBilling.mobile_number,
                TransactionHeaderPosBilling.employee_code,
            ).where(TransactionHeaderPosBilling.transaction_number == transaction_no)
        )
    ).one_or_none()

    if hdr_row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        store_code,
        channel,
        receipt_no,
        bill_no,
        billing_end_date,
        billing_end_time,
        mobile_number,
        employee_code
    ) = hdr_row

    

    # ── 2 ▸ fetch store details ───────────────────────────────────
    store_row = (
        await db.execute(
            select(
                StoreMaster.store_name,
                StoreMaster.store_address,
                StoreMaster.city,
                StoreMaster.state,
                StoreMaster.pincode,
                StoreMaster.phone_no,
                StoreMaster.cin_no,
                StoreMaster.gst_no,
                StoreMaster.fssai_no,
                StoreMaster.store_ip_address,
                StoreMaster.sac_code,
            ).where(StoreMaster.store_code == store_code)
        )
    ).one_or_none()

    if store_row is None:
        raise ValueError(f"Store {store_code} not found in store master")

    (
        store_name,
        store_address,
        city,
        state,
        pincode,
        store_phone,
        cin_no,
        gst_no,
        fssai_no,
        store_ip_address,
        sac_code,
    ) = store_row

    return {
        # store
        "store_code": store_code,
        "store_name": store_name,
        "store_address": store_address,
        "city": city,
        "state": state,
        "pincode": pincode,
        "store_phone": store_phone,
        "cin_no": cin_no,
        "gst_no": gst_no,
        "fssai_no": fssai_no,
        "signature": store_ip_address,
        "sac_code": sac_code,
        # transaction
        "channel": channel,
        "receipt_no": receipt_no,
        "bill_no": bill_no,
        "billing_end_date": billing_end_date,
        "billing_end_time": billing_end_time,
        # "mobile_number": (
        #     mask_except_last4(decrypt_data(mobile_number)) if mobile_number else ""
        # ),
        # "employee_code": employee_code if employee_code else "",
        "mobile_number": "",
        "employee_code": employee_code,
    }


async def fetch_header_ctx(
    transaction_no: str,
    db: AsyncSession
) -> Dict[str, Any]:
    """
    Build a context dict for the *receipt header* template.

    Returns
    -------
    {
        "store_code": "6417",
        "store_name": "KFC MH MUMSagarPalHS",
        "store_address": "Near Marol Naka, Andheri East",
        "city": "Mumbai",
        "state": "MH",
        "pincode": 400072,
        "phone_no": "08042754444",
        "cin_no": "L55204MH2009PLC197005",
        "gst_no": "27AANCS5595A1Z1",
        "fssai_no": "11518007000091",
        "channel": "DINE-IN",
        "receipt_no": "6417AD0000000036",
        "bill_no": "0501",
        "mobile_number": "***0342",
    }

    Raises
    ------
    ValueError  if either the header row or store row is missing.
    """

    # ── 1 ▸ fetch header row ──────────────────────────────────────
    hdr_row = (
        await db.execute(
            select(
                TransactionHeader.store_code,
                TransactionHeader.channel,
                TransactionHeader.receipt_no,
                TransactionHeader.bill_no,
                TransactionHeader.billing_end_date,
                TransactionHeader.billing_end_time,
                TransactionHeader.mobile_number,
                TransactionHeader.employee_code,
            ).where(TransactionHeader.transaction_number == transaction_no)
        )
    ).one_or_none()

    if hdr_row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        store_code,
        channel,
        receipt_no,
        bill_no,
        billing_end_date,
        billing_end_time,
        mobile_number,
        employee_code,
    ) = hdr_row

    # ── 2 ▸ fetch store details ───────────────────────────────────
    store_row = (
        await db.execute(
            select(
                StoreMaster.store_name,
                StoreMaster.store_address,
                StoreMaster.city,
                StoreMaster.state,
                StoreMaster.pincode,
                StoreMaster.phone_no,
                StoreMaster.cin_no,
                StoreMaster.gst_no,
                StoreMaster.fssai_no,
                StoreMaster.store_ip_address,
                StoreMaster.sac_code,
            ).where(StoreMaster.store_code == store_code)
        )
    ).one_or_none()

    if store_row is None:
        raise ValueError(f"Store {store_code} not found in store master")

    (
        store_name,
        store_address,
        city,
        state,
        pincode,
        store_phone,
        cin_no,
        gst_no,
        fssai_no,
        store_ip_address,
        sac_code,
    ) = store_row

    return {
        # store
        "store_code": store_code,
        "store_name": store_name,
        "store_address": store_address,
        "city": city,
        "state": state,
        "pincode": pincode,
        "store_phone": store_phone,
        "cin_no": cin_no,
        "gst_no": gst_no,
        "fssai_no": fssai_no,
        "signature": store_ip_address,
        "sac_code": sac_code,
        # transaction
        "channel": channel,
        "receipt_no": receipt_no,
        "bill_no": bill_no,
        "billing_end_date": billing_end_date,
        "billing_end_time": billing_end_time,
        "mobile_number": (
            mask_except_last4(decrypt_data(mobile_number)) if mobile_number else None
        ),
        "employee_code": employee_code,
    }


# *****************************************REFUND RECEIPTS*********************************************************


def _abs_decimal(val: Decimal | None) -> Decimal | None:
    """Return |val|, preserving `None`."""
    return None if val is None else abs(val)


def _abs_summary(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Return a *deep-copy* of `summary` with all numeric fields made positive.
    """
    from copy import deepcopy

    out = deepcopy(summary)
    for obj in out:
        for fld in ("total_amount", "item_quantity"):
            if fld in obj and obj[fld] is not None:
                obj[fld] = abs(obj[fld])
        # Child items inside deals
        for itm in obj.get("items", []):
            for fld in ("total_amount", "item_quantity"):
                if fld in itm and itm[fld] is not None:
                    itm[fld] = abs(itm[fld])
    return out


# ──────────────────────────────────────────────────────────────────────────────
# 1.  Totals  (header/footer numbers)
# ──────────────────────────────────────────────────────────────────────────────


async def fetch_refund_totals(
    transaction_no: str,
    db: AsyncSession,
) -> Dict[str, Decimal | None]:
    """
    Same query as *fetch_txn_totals* but every value is `abs()`.
    """
    stmt = select(
        TransactionHeader.total_net_amount,
        TransactionHeader.cgst_amount,
        TransactionHeader.sgst_amount,
        TransactionHeader.roundvalue_post_disc,
        TransactionHeader.round_gross_amount,
        TransactionHeader.total_amount,
    ).where(TransactionHeader.transaction_number == transaction_no)

    row = (await db.execute(stmt)).one_or_none()
    if row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        net,
        cgst,
        sgst,
        round_post_disc,
        round_gross,
        total,
    ) = row

    # return {
    #     "total_net_amount": _money(_abs_decimal(net)),
    #     "cgst_amount": _money(_abs_decimal(cgst)),
    #     "sgst_amount": _money(_abs_decimal(sgst)),
    #     "roundvalue_post_disc": _money(_abs_decimal(round_post_disc)),
    #     "round_gross_amount": _money(_abs_decimal(round_gross)),
    #     "total_amount": _money(_abs_decimal(total)),
    # }  # type: ignore
    return {
        "total_net_amount": _money(net),
        "cgst_amount": _money(cgst),
        "sgst_amount": _money(sgst),
        "roundvalue_post_disc": _money(round_post_disc),
        "round_gross_amount": _money(round_gross),
        "total_amount": _money(total),
    }  # type: ignore


# ──────────────────────────────────────────────────────────────────────────────
# 2.  Payments
# ──────────────────────────────────────────────────────────────────────────────


async def fetch_refund_payments(
    transaction_no: str,
    db: AsyncSession,
) -> List[Tuple[str, Decimal]]:
    """
    Same grouping rules as *fetch_payments*, but payment amounts
    are returned as positive numbers for printing.
    """
    stmt = (
        select(
            TransactionPaymentEntry.tender_name,
            TransactionPaymentEntry.change_back,
            func.sum(TransactionPaymentEntry.payment).label("net_payment"),
        )
        .where(
            TransactionPaymentEntry.unique_number == transaction_no,
            TransactionPaymentEntry.status == "sales",  # refund rows still
        )
        .group_by(
            TransactionPaymentEntry.tender_name,
            TransactionPaymentEntry.change_back,
        )
    )
    rows = (await db.execute(stmt)).all()

    totals: dict[str, Decimal] = defaultdict(Decimal)
    for tender, change_back, amt in rows:
        # Same label rules
        label = "Change Back" if tender == "Cash" and change_back else tender
        totals[label] += abs(amt)  # ← make positive

    return list(totals.items())


# ──────────────────────────────────────────────────────────────────────────────
# 3.  Header context  (re-use your existing one verbatim)
# ──────────────────────────────────────────────────────────────────────────────

# async def fetch_header_ctx(transaction_no: str, db: AsyncSession) -> Dict[str, Any]:
#     """
#     We can reuse *fetch_header_ctx* from the sales module as-is, because
#     nothing in it depends on sign.  Import it here for clarity.
#     """
#     from .sales_receipt import fetch_header_ctx as _fetch_header_ctx

#     return await _fetch_header_ctx(transaction_no, db)


# ──────────────────────────────────────────────────────────────────────────────
# 4.  Assemble the printable JSON blocks
# ──────────────────────────────────────────────────────────────────────────────


async def build_refund_receipt_blocks(
    transaction_no: str,
    version: str,
    old_txn: str,
    old_bill_no: Optional[str],
    bill_end_date: Optional[date],
    bill_end_time: Optional[time],
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    """
    One-stop shop → returns the JSON array your print SDK expects.
    """
    # ── Time-stamp   (local IST) ────────────────────────────────────────────
    tz = pytz.timezone("Asia/Kolkata")
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    # ── Header ─────────────────────────────────────────────────────────────
    hdr = await fetch_header_ctx(transaction_no, db)
    emp_name = await get_user_name(hdr["employee_code"], db)

    header_ctx = {
        **hdr,
        "name": emp_name,
        # "date": hdr["billing_end_date"].strftime("%d %b %Y") if hdr["billing_end_date"] else date_str,
        # "time": hdr["billing_end_time"].strftime("%H:%M:%S") if hdr["billing_end_time"] else time_str,
        "old_date": bill_end_date.strftime("%d %b %Y") if bill_end_date else date_str,
        "old_time": bill_end_time.strftime("%H:%M:%S") if bill_end_time else time_str,
        "date": hdr["billing_end_date"].strftime("%d %b %Y") if hdr["billing_end_date"] else date_str,
        "time": hdr["billing_end_time"].strftime("%H:%M:%S") if hdr["billing_end_time"] else time_str,
        "title": "REFUND",
        "version": version,
        "old_bill_no": old_bill_no
    }
    header_blocks = render_template("refund_receipt_header.json.j2", header_ctx)
    # (If you prefer to reuse the same header template, just point to it.)

    # ── Body rows (items / deals / add-ons) ────────────────────────────────
    summary_raw = await fetch_order_summary(transaction_no, db)
    summary = _abs_summary(summary_raw)  # ← make all numbers +ve
    body_blocks = build_item_blocks(summary, is_refund = True)

    # ── Footer / totals ────────────────────────────────────────────────────
    totals = await fetch_refund_totals(transaction_no, db)
    footer_ctx = {
        "receipt_no": hdr["receipt_no"],
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": hdr["cin_no"],
        "gst_no": hdr["gst_no"],
        "fssai_no": hdr["fssai_no"],
        "signature": hdr["signature"],
        "sac_code": hdr["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
    }
    footer_blocks = render_template("receipt_footer.json.j2", footer_ctx)

    discount_info = await fetch_discount_info(transaction_no, db)
    discount_blocks = build_discount_block(discount_info)

    print(discount_info)

    try:
        idx = next(
            i
            for i, b in enumerate(footer_blocks)
            if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
        )
        footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    except StopIteration:
        # The template has no DISCOUNT placeholder – ignore silently.
        pass

    # ── Payments (insert into footer via placeholder) ──────────────────────
    payments = await fetch_refund_payments(transaction_no, db)
    payment_blocks = build_payment_blocks(payments, is_refund=True)

    pay_idx = next(
        i
        for i, b in enumerate(footer_blocks)
        if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    )
    footer_blocks[pay_idx : pay_idx + 1] = payment_blocks

    # ── No discounts on refund receipts (remove placeholder if present) ────
    footer_blocks = [
        b
        for b in footer_blocks
        if not (b.get("type") == "placeholder" and b.get("id") == "DISCOUNT")
    ]

    # ── Glue it all together ───────────────────────────────────────────────
    return [*header_blocks, *body_blocks, *footer_blocks]


# ──────────────────────────────────────────────────────────────────────────────
# 5.  Public façade  (callable from an endpoint or another service)
# ──────────────────────────────────────────────────────────────────────────────
async def build_second_refund_receipt_blocks(
    transaction_no: str,
    # version: str,
    old_bill_no: str,
    bill_end_date: Optional[date],
    bill_end_time: Optional[time],
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    """
    One-stop shop → returns the JSON array your print SDK expects.
    """
    # ── Time-stamp   (local IST) ────────────────────────────────────────────
    tz = pytz.timezone("Asia/Kolkata")
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    # ── Header ─────────────────────────────────────────────────────────────

    header_data = await fetch_header_ctx(transaction_no, db)
    emp = header_data["employee_code"]
    name = await get_user_name(emp, db)

    

    
    
    # (If you prefer to reuse the same header template, just point to it.)

    # ── Body rows (items / deals / add-ons) ────────────────────────────────
    summary_raw = await fetch_order_summary(transaction_no, db)
    summary = _abs_summary(summary_raw)  # ← make all numbers +ve
    body_blocks = build_item_blocks(summary)

    # ── Footer / totals ────────────────────────────────────────────────────
    totals = await fetch_refund_totals(transaction_no, db)

    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "old_bill_no": old_bill_no,
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "date": header_data["billing_end_date"].strftime("%d %b %Y") if header_data["billing_end_date"] else date_str,
        "time": header_data["billing_end_time"].strftime("%H:%M:%S") if header_data["billing_end_time"] else time_str,
        "old_date": bill_end_date.strftime("%d %b %Y") if bill_end_date else date_str,
        "old_time": bill_end_time.strftime("%H:%M:%S") if bill_end_time else time_str,
        # "date": date_str,
        # "time": time_str,
        "title": "REFUND",
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"]
    }

    
    footer_ctx = {
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
    }
    header_blocks = render_template("refund_second_header.json.j2", header_ctx)
    footer_blocks = render_template("refund_second_footer.json.j2", footer_ctx)


    discount_info = await fetch_discount_info(transaction_no, db)
    discount_blocks = build_discount_block(discount_info)

    print(discount_info)

    try:
        idx = next(
            i
            for i, b in enumerate(footer_blocks)
            if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
        )
        footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    except StopIteration:
        # The template has no DISCOUNT placeholder – ignore silently.
        pass

    # ── Payments (insert into footer via placeholder) ──────────────────────
    payments = await fetch_refund_payments(transaction_no, db)
    payment_blocks = build_payment_blocks(payments)

    pay_idx = next(
        i
        for i, b in enumerate(footer_blocks)
        if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    )
    footer_blocks[pay_idx : pay_idx + 1] = payment_blocks

    # ── No discounts on refund receipts (remove placeholder if present) ────
    # footer_blocks = [
    #     b
    #     for b in footer_blocks
    #     if not (b.get("type") == "placeholder" and b.get("id") == "DISCOUNT")
    # ]

    # ── Glue it all together ───────────────────────────────────────────────
    return [*header_blocks, *body_blocks, *footer_blocks]


async def refund_receipt_block_handler(
    transaction_no: str,
    version: str,
    old_txn: str,
    old_bill_no: Optional[str],
    bill_end_date:Optional[date],
    bill_end_time:Optional[time],
    db: AsyncSession,
) -> List[List[Dict[str, Any]]]:
    """
    Thin wrapper that translates DB/validation errors into HTTP 404
    (so you can plug this straight into a FastAPI route if you want).
    """
    try:
        blocks = await build_refund_receipt_blocks(transaction_no, version, old_txn, old_bill_no, bill_end_date, bill_end_time, db)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc
    
    try:
        second_receipt_blocks = await build_second_refund_receipt_blocks(transaction_no, old_bill_no, bill_end_date, bill_end_time, db)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc

    return [blocks, second_receipt_blocks]


def _as_float(val: Decimal | None) -> float:
    return float(val or 0)


async def build_bill_data(
    transaction_no: str,
    db: AsyncSession,
) -> Dict[str, Any]:
    """
    Compose the `billData` dict expected by the POS/KDS UI.
    *Items / sub-items are omitted as requested.*
    """
    # ── 1. Header context (store + txn metadata) -------------------
    hdr = await fetch_header_ctx(transaction_no, db)

    emp_name = await get_user_name(hdr["employee_code"], db)
    staff_name = (
        f"{emp_name} - {hdr['employee_code']}" if emp_name else hdr["employee_code"]
    )

    # ── 2. Date / time in IST --------------------------------------
    # tz = pytz.timezone("Asia/Kolkata")
    # now = datetime.now(tz)
    # order_date = now.strftime("%d %b %Y, %I:%M %p").upper()  # “17 JUN 2025, 08:34 PM”

    # ── 3. Money totals -------------------------------------------
    totals = await fetch_txn_totals(transaction_no, db)  # net, taxes, total
    discount_row = await fetch_discount_info(transaction_no, db)
    discount_amt = _as_float(discount_row[1]) if discount_row else 0.0

    # ── 4. Payment breakdown --------------------------------------
    raw_payments: List[Tuple[str, Decimal]] = await fetch_payments(transaction_no, db)
    payments = [
        {
            "method": label,
            # "icon": _icon_path(label),
            "amount": _as_float(amt),
        }
        for label, amt in raw_payments
    ]

    items = await fetch_order_summary(transaction_no, db)

    # ── 5. Assemble ------------------------------------------------
    bill: Dict[str, Any] = {
        "storeName": f"{hdr['store_name']} | {hdr['store_code']}",
        "storeAddress": hdr["store_address"],
        "storePhone": hdr["store_phone"],
        "orderType": hdr["channel"],
        "orderNo": hdr["bill_no"] or "",
        # "orderDate": order_date,
        "orderDate": f"{hdr['billing_end_date'].strftime("%d %b %Y")}, {hdr['billing_end_time'].strftime("%I:%M %p")}",
        "staffName": staff_name,
        "items": items,  # skipped per your note
        "subTotal": _as_float(totals["total_amount"]),
        "discount": discount_amt,
        "cgst": _as_float(totals["cgst_amount"]),
        "sgst": _as_float(totals["sgst_amount"]),
        "total": _as_float(totals["round_gross_amount"]),
        "payments": payments,
        "amountPaid": _as_float(totals["payment_amount"]),
        # ---- statutory details from StoreMaster ------------------
        "sac": hdr["sac_code"],  # fixed SAC for restaurant services
        "gstin": hdr["gst_no"],
        "cin": hdr["cin_no"],
        "fssai": hdr["fssai_no"],
        "signature": f"http://{hdr["signature"]}:9000/signature.bmp",  # IP-addr screenshot URL in your DB
        "invoice_number": hdr["receipt_no"]
    }

    return bill


async def get_kot_printer_name(
    store_code: str,
    db: AsyncSession,
) -> str:
    """
    Return the KOT printer name for a given store.

    Parameters
    ----------
    store_code : str
        Primary key of the store (`Store Code`).
    db : AsyncSession
        SQLAlchemy async session.

    Returns
    -------
    Optional[str]
        The printer name, or ``None`` if the column is null.

    Raises
    ------
    HTTPException 404
        If the store does not exist.
    """
    stmt = (
        select(StoreMaster.kot_printer_name)
        .where(StoreMaster.store_code == store_code)
        .limit(1)
    )

    result = await db.execute(stmt)
    kot_printer_name = result.scalar_one_or_none()

    if kot_printer_name is None and (await db.get(StoreMaster, store_code)) is None:
        # Store itself not found
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Store with code '{store_code}' not found.",
        )

    return kot_printer_name


async def build_kot_receipt_blocks(
    transaction_no: str,
    # header_blocks: List[Dict[str, Any]],
    db: AsyncSession
) -> List[Dict[str, Any]]:

    # tz = pytz.timezone("Asia/Kolkata")

    # # Get current datetime in that timezone
    # now = datetime.now(tz)
    # date_str = now.strftime("%d %b %Y")
    # time_str = now.strftime("%H:%M:%S")

    header_data = await fetch_header_ctx(transaction_no, db)
    emp = header_data["employee_code"]
    name = await get_user_name(emp, db)

    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "title": "TAX INVOICE",
        "billing_end_date": header_data["billing_end_date"].strftime("%d %b %Y"),
        "billing_end_time": header_data["billing_end_time"].strftime("%I:%M %p"),
        "payment_status":"PAID"
    }

    header_blocks = render_template("kot_receipt.json.j2", header_ctx)
    # ── footer totals/context exactly as you already have ─────────

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary(transaction_no, db)
    body_blocks = build_kot_item_blocks(summary)

    return [*header_blocks, *body_blocks]

    # # ── payment rows ─────────────────────────────────────────────
    # payments = await fetch_payments(transaction_no, db)
    # payment_blocks = build_payment_blocks(payments)

    # # *********INSERTING PAYMENT BLOCKS IN JSON*************

    # idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    # )
    # footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # # ── discounts  (⬅️ new) ────────────────────────────────────
    # discount_info = await fetch_discount_info(transaction_no, db)
    # discount_blocks = build_discount_block(discount_info)

    # try:
    #     idx = next(
    #         i
    #         for i, b in enumerate(footer_blocks)
    #         if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
    #     )
    #     footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    # except StopIteration:
    #     # The template has no DISCOUNT placeholder – ignore silently.
    #     pass

    # # final concat
    # return [*header_blocks, *body_blocks, *footer_blocks]


async def kot_receipt_block_handler(
    transaction_no: str,
    db: AsyncSession
) -> list[dict]:
    try:
        # totals = await fetch_txn_totals(transaction_no, db)
        blocks = await build_kot_receipt_blocks(
            transaction_no=transaction_no,
            # header_blocks=render_template("receipt_header.json.j2", ctx),
            # footer_blocks=render_template("receipt_footer.json.j2", ctx),
            db=db
        )
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc

    return blocks


def build_kot_item_blocks(summary: List[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """
    Convert the flattened *summary* list into printable blocks.

    Rules implemented
    ─────────────────
    • Item row                  → 1 bold 24-pt line
    • Loose add-on row          → same as item row
    • Deal header               → 1 bold 24-pt line
        • Deal constituent rows → (amount) in 22-pt, qty = ""
    • Deal acting as add-on     → same as deal header + children
    """
    blocks: list[dict] = []

    for obj in summary:
        deal_no = obj.get("deal_no")
        add_on_no = obj.get("add_on_no")  # not None ⇒ this row is an add-on
        items_in_deal = obj.get("items", [])

        # ────────────────────────────────────────────────────────────
        # 1️⃣  DEAL HEADER  (whether or not it's an add-on)
        # ────────────────────────────────────────────────────────────
        if deal_no:
            blocks.append(
                {
                    "type": "table-row",
                    "qty": "",
                    "product": obj.get("deal_description") or "Deal",
                    "amount": "",
                    "fontSize": 28,
                    "bold": True,
                },
            )
            # constituent rows
            for itm in items_in_deal:
                blocks.append(
                    {
                        "type": "table-row",
                        "qty": str(obj["item_quantity"]),
                        "product": itm["item_description"],
                        "amount": "",
                        "fontSize": 28,
                        "bold": False,
                    }
                )
            continue  # go to next obj

        # ────────────────────────────────────────────────────────────
        # 2️⃣  ITEM  *or* LOOSE ADD-ON   (same rendering)
        # ────────────────────────────────────────────────────────────
        blocks.append(
            {
                "type": "table-row",
                "qty": str(obj["item_quantity"]),
                "product": obj["item_description"],
                "amount": "",
                "fontSize": 28,
                "bold": False,
            }
        )

    return blocks


async def generate_close_till_blocks(
    *,
    template_name: str,
    ctx_builder: Callable[[dict, AsyncSession], Awaitable[dict]],
    payload: dict,
    db: AsyncSession,
) -> List[dict]:
    """
    Generic helper:
      1. Build the context with *ctx_builder*.
      2. Render *template_name* via `render_template`.
      3. Return the list of validated blocks.
    """
    ctx = await ctx_builder(payload, db)
    return render_template(template_name, ctx)


#created by me
async def generate_cash_pull_blocks(
    *,
    template_name: str,
    ctx_builder: Callable[[dict, AsyncSession], Awaitable[dict]],
    payload: dict,
    db: AsyncSession,
) -> List[dict]:
    ctx = await ctx_builder(payload, db)
    return render_template(template_name, ctx)


async def build_close_till_ctx(obj: dict, db: AsyncSession) -> dict[str, Any]:
    """
    Collects all placeholders required by uws_till_close.json.j2.
    No DB look‑ups needed if `user_name` and `store_code`
    have already been added to *obj* by the caller.
    """
    return {
        "user_id":    obj["user_id"],
        "user_name":  obj["user_name"],
        "store_code": obj["store_code"],
        "mac_id":     obj["mac_id"],
        "short_code": obj["short_code"],
        "date_str":   obj["date_str"],
        "time_str":   obj["time_str"],
        "store_name": obj["store_name"],
        "manager_code": obj["manager_code"],
        "manager_name": obj["manager_name"]
    }

async def fetch_device_name_by_mac(db: AsyncSession, mac_id: str) -> str:
    stmt = (
        select(DeviceMaster.device_name)
        .where(func.trim(DeviceMaster.device_id) == func.trim(mac_id))
    )
    device_name = (await db.execute(stmt)).scalar_one_or_none()
    return device_name


async def get_cash_pull_blocks(
    *,
    db: AsyncSession,
    current_user: dict,
    txn_no: str,
    manager_user: dict,
    tz_name: str = "Asia/Kolkata"
) -> List[List[dict]]:
    tz = pytz.timezone(tz_name)
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M")

    stmt = (
        select(UserMaster.user_name, func.trim(UserMaster.location).label("store_code"))
        .where(UserMaster.user_id == current_user["user_id"])
    )
    row = (await db.execute(stmt)).first()
    if not row:
        raise HTTPException(404, "Employee not found")

    user_name, store_code = row
    mac_id = current_user["mac_id"]
    device_name = await fetch_device_name_by_mac(db, mac_id)
    if not device_name:
        raise HTTPException(404, "Device not found for mac_id={mac_id}")

    manager_stmt = select(UserMaster.user_name).where(UserMaster.user_id == manager_user["user_id"])
    manager_name = (await db.execute(manager_stmt)).scalar_one_or_none()

    payload = {
        "user_id": current_user["user_id"],
        "user_name": user_name,
        "manager_name": manager_name,
        "auth_emp_number" : manager_name,
        "store_code": store_code,
        "cash_pull_amount":txn_no,
        "mac_id": mac_id,
        "short_code": device_name,
        "date_str": date_str,
        "auth_code": "authcode123456", 
        "time_str": time_str,
        "txn_no": "Test12345",
        "auth_code": manager_user["user_id"],
        # "auth_emp_name": manager_name,
        "auth_emp_name": txn_no
    }

    try:
        blocks = await generate_close_till_blocks(
            template_name="cash_pull.json.j2",
            ctx_builder=build_cash_pull_ctx,
            payload=payload,
            db=db,
        )
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:
        raise HTTPException(500, f"Template rendering failed: {exc}") from exc

    return [blocks]


async def build_cash_pull_ctx(obj: dict, db: AsyncSession) -> dict[str, Any]:
    return {
        "user_id": obj["user_id"],
        "auth_emp_number": obj["cash_pull_amount"],
        "auth_code":obj['auth_code'],
        "txn_no": "Temp123456",
        "user_name": obj["user_name"],
        "store_code": obj["store_code"],
        "mac_id": obj["mac_id"],
        "short_code": obj["short_code"],
        "date_str": obj["date_str"],
        "time_str": obj["time_str"],
        "auth_emp_name": obj["manager_name"],
        "manager_name": obj["manager_name"],
    }



async def get_close_till_blocks(
    *,
    db: AsyncSession,
    current_user: dict,          # injected by Depends(get_current_user)
    manager_id: Optional[str]=None,
    tz_name: str = "Asia/Kolkata"
) -> List[List[dict]]:
    """
    Return a validated list of JSON blocks for the ‟CLOSE TILL” receipt.
    Raises HTTPException on any validation / rendering error, so callers
    (including API routes) can simply `return await get_close_till_blocks(...)`.
    """

    # ── timestamp ───────────────────────────────────────────────────────
    tz        = pytz.timezone(tz_name)
    now       = datetime.now(tz)
    date_str  = now.strftime("%d %b %Y")
    time_str  = now.strftime("%H:%M")

    # ── employee meta (user_name + store_code) ──────────────────────────
    stmt = (
        select(
            UserMaster.user_name,
            func.trim(UserMaster.location).label("store_code"),
        )
        .where(UserMaster.user_id == current_user["user_id"])
    )
    row = (await db.execute(stmt)).first()
    if not row:
        raise HTTPException(404, "Employee not found")

    user_name, store_code = row

     # ── NEW: till name from DeviceMaster using mac_id ───────────────────
    mac_id = current_user["mac_id"]
    device_name = await fetch_device_name_by_mac(db, mac_id)
    if not device_name:
        raise HTTPException(404, f"Device not found for mac_id={mac_id!r}")
    
    manager_name = ""
    if manager_id:
        mgr_stmt = select(UserMaster.user_name).where(UserMaster.user_id == manager_id)
        mgr_row = (await db.execute(mgr_stmt)).scalar_one_or_none()
        if mgr_row:
            manager_name = mgr_row
    
    store_name = ''
    print("store_codeee",store_code)
    if store_code:
        store_stmt = select(StoreMaster.store_name).where(StoreMaster.store_code == store_code)
        store_row = (await db.execute(store_stmt)).scalar_one_or_none()
        store_name = store_row

    # ── payload for the ctx‑builder ─────────────────────────────────────
    payload: Dict[str, Any] = {
        "user_id":    current_user["user_id"],
        "user_name":  user_name,
        "store_code": store_code,
        # "mac_id":     current_user["mac_id"],
        # "short_code": current_user["short_code"],
        "mac_id": device_name,
        "short_code": device_name,
        "date_str":   date_str,
        "time_str":   time_str,
        "manager_code": manager_id,
        "manager_name": manager_name,
        "store_name": store_name
    }

    # ── render + validate template ──────────────────────────────────────
    try:
        blocks = await generate_close_till_blocks(
            template_name="close_till.json.j2",
            ctx_builder=build_close_till_ctx,
            payload=payload,
            db=db,
        )
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    except Exception as exc:
        raise HTTPException(500, f"Template rendering failed: {exc}") from exc

    return [blocks]


async def ee_build_receipt_blocks(
    version: str,
    transaction_no: str,
    # header_blocks: List[Dict[str, Any]],
    db: AsyncSession,
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    header_data = await fetch_header_ctx(transaction_no, db)
    emp = header_data["employee_code"]
    name = await get_user_name(emp, db)

    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "date": date_str,
        "time": time_str,
        "title": "TAX INVOICE",
        "version": version
    }

    header_blocks = render_template("receipt_header.json.j2", header_ctx)
    discount_info = await fetch_discount_info(transaction_no, db)
    label, amt = discount_info
    # ── footer totals/context exactly as you already have ─────────
    totals = await fetch_txn_totals(transaction_no, db)
    footer_ctx = {
        "receipt_no": header_data["receipt_no"],
        "date": date_str,
        # "total": totals["total_amount"],
        "total": _money(amt),
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"],
        "fssai_no": header_data["fssai_no"],
        "signature": header_data["signature"],
        "sac_code": header_data["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
    }
    footer_blocks = render_template("ee_receipt_footer.json.j2", footer_ctx)

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary(transaction_no, db)
    body_blocks = build_item_blocks(summary)

    # ── payment rows ─────────────────────────────────────────────
    # payments = await fetch_payments(transaction_no, db)
    # payment_blocks = build_payment_blocks(payments)

    # # *********INSERTING PAYMENT BLOCKS IN JSON*************

    # idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    # )
    # footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # ── discounts  (⬅️ new) ────────────────────────────────────
    # discount_info = await fetch_discount_info(transaction_no, db)
    discount_blocks = build_discount_block(discount_info)

    try:
        idx = next(
            i
            for i, b in enumerate(footer_blocks)
            if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
        )
        footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    except StopIteration:
        # The template has no DISCOUNT placeholder – ignore silently.
        pass

    # final concat
    return [*header_blocks, *body_blocks, *footer_blocks]



async def ee_receipt_block_handler(
    version: str,
    transaction_no: str,
    db: AsyncSession,
) -> list[list[dict]]:
    try:
        # totals = await fetch_txn_totals(transaction_no, db)
        blocks = await ee_build_receipt_blocks(
            version=version,
            transaction_no=transaction_no,
            # header_blocks=render_template("receipt_header.json.j2", ctx),
            # footer_blocks=render_template("receipt_footer.json.j2", ctx),
            db=db,
        )
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc

    return [blocks]



# ── Reusable function ───────────────────────────────────────────
async def build_till_float_blocks(
    status: str,
    db: AsyncSession,
    current_user: dict,
    manager_user: dict,
) -> list[dict]:
    """
    Build and render the till float blocks for a given status (OPEN/CLOSED).
    """
    tz = pytz.timezone("Asia/Kolkata")
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    employee_code = current_user["user_id"]
    manager_code = manager_user["user_id"]
    device_id = current_user["mac_id"]

    device_name = await fetch_device_name_by_mac(db, device_id)
    if not device_name:
        raise HTTPException(404, f"Device not found for mac_id={device_id!r}")

    # Fetch employee details
    emp_stmt = (
        select(
            UserMaster.user_name.label("user_name"),
            func.trim(UserMaster.location).label("store_code"),
            StoreMaster.store_name.label("store_name"),
        )
        .join(
            StoreMaster,
            func.trim(StoreMaster.store_code) == func.trim(UserMaster.location),
            isouter=True,
        )
        .where(UserMaster.user_id == employee_code)
    )
    emp_row = (await db.execute(emp_stmt)).one_or_none()
    employee_name, store_code, store_name = emp_row if emp_row else ("", None, "")

    # Fetch manager name from UserMaster
    mgr_stmt = select(UserMaster.user_name).where(UserMaster.user_id == manager_code)
    mgr_row = (await db.execute(mgr_stmt)).scalar_one_or_none()
    manager_name = mgr_row or ""

    # Fetch till assignment
    till_stmt = select(TillStatus).where(
        TillStatus.active_user_id == employee_code,
        TillStatus.till_device_id == device_id,
    )
    till_result = await db.execute(till_stmt)
    assignment = till_result.scalar_one_or_none()
    if not assignment:
        raise HTTPException(404, "No till assignment found")

    # Build context
    obj = {
        "user_id": employee_code,
        "user_name": employee_name,     # 👈 employee name
        "mac_id": device_name,
        "short_code": current_user["short_code"],
        "manager_id": manager_code,
        "manager_name": manager_name,
        "store_code": store_code,
        "store_name": store_name or "",
        "date_str": date_str,
        "time_str": time_str,
        "title": store_name,
        "status": status.upper(),
        "till_amount": assignment.till_amount,
    }

    if status.upper() not in ("OPEN", "CLOSED"):
        raise HTTPException(400, "status can be either OPEN or CLOSED")

    try:
        ctx = await build_till_float_ctx(obj, db)
        return render_template("uws_till_float_assign.json.j2", ctx)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc
    except Exception as exc:
        raise HTTPException(500, f"Template rendering failed: {exc}") from exc


async def build_receipt_blocks_pos_billing_web_delivery(
    # version: str,
    vendor_order_id: str,
    order_serv_id: str,
    transaction_no: str,
    # header_blocks: List[Dict[str, Any]],
    db: AsyncSession,
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    header_data = await fetch_header_ctx_pos_billing(transaction_no, db)
    print(header_data)
    emp = header_data.get("employee_code", "")
    name = await get_user_name(emp, db)

    customer_name = (await db.execute(select(OrderServStagHeader.first_name).where(
        OrderServStagHeader.order_id == order_serv_id
    ))).scalar_one_or_none() or ""

    payment_value = (await db.execute(select(TransactionHeaderPosBilling.payment).where(
        TransactionHeaderPosBilling.transaction_number == transaction_no
    ))).scalar_one_or_none() or 0

    select_payment_entrys = (await db.execute(select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == transaction_no
    ))).scalars().all()
    print("before teh validation")
    payment_done = "PAID"
    if (payment_value is None or payment_value == 0) and len(select_payment_entrys) == 0:
        payment_done = "UNPAID"
    print("after the validation")
    print("payment_done", payment_done)
    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "date": date_str,
        "time": time_str,
        "title": "TAX INVOICE",
        # "version": version,
        "vendor_order_id": vendor_order_id,
        "orderserv_id":  str(order_serv_id)[-6:],
        "customer_name": customer_name
    }

    header_blocks = render_template("web_del_receipt_header.json.j2", header_ctx)
    # ── footer totals/context exactly as you already have ─────────
    totals = await fetch_txn_totals_pos_billing(transaction_no, db)
    footer_ctx = {
        "receipt_no": header_data["receipt_no"],
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"],
        "fssai_no": header_data["fssai_no"],
        "signature": header_data["signature"],
        "sac_code": header_data["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
        "payment_done": payment_done
    }
    footer_blocks = render_template("web_del_receipt_footer.json.j2", footer_ctx)

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary_pos_billing(transaction_no, db)
    body_blocks = build_item_blocks_aggregator_web_delivery(summary)

    # ── payment rows ─────────────────────────────────────────────
    # payments = await fetch_payments(transaction_no, db)
    # payment_blocks = build_payment_blocks(payments)

    # # *********INSERTING PAYMENT BLOCKS IN JSON*************

    # idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    # )
    # footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # ── discounts  (⬅️ new) ────────────────────────────────────
    # discount_info = await fetch_discount_info(transaction_no, db)
    # discount_blocks = build_discount_block(discount_info)

    # try:
    #     idx = next(
    #         i
    #         for i, b in enumerate(footer_blocks)
    #         if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
    #     )
    #     footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    # except StopIteration:
    #     # The template has no DISCOUNT placeholder – ignore silently.
    #     pass

    # coupon = await get_coupon_for_transaction(transaction_no, db)
    
    # if coupon:
    #     coupon_blocks = build_ad_voucher_block_from_coupon(coupon)
    #     print(coupon_blocks)
    #     idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "VOUCHER"
    # )
    #     footer_blocks[idx : idx + 1] = coupon_blocks  # replace sentinel

    # final concat
    return [
        *header_blocks,
          *body_blocks, *footer_blocks
          ]

def _money2(val: Any) -> str:
    """Format to 2 decimals with HALF_UP."""
    d = val if isinstance(val, Decimal) else Decimal(str(val or "0"))
    return f"{d.quantize(Decimal('0.01'), rounding=ROUND_HALF_UP):.2f}"

# def build_voided_item_body_blocks(
#     lines: Iterable[Dict[str, Any]],
#     make_negative: bool = True,   # void slips usually show negatives

# ) -> List[Dict[str, Any]]:
#     """
#     Create printer 'two-column' blocks for each line:
#       left:  "-{qty} {item_description}"
#       right: "-{amount}"
#     """
#     blocks: List[Dict[str, Any]] = []
#     for li in lines or []:
#         qty = int(li.get("item_quantity") or 0)
#         qty_disp = f"-{abs(qty)}" if make_negative else str(qty)

#         desc = (li.get("item_description") or li.get("item_code") or "").strip()

#         amt_raw = li.get("round_gross_amount") or Decimal("0")
#         amt = amt_raw if isinstance(amt_raw, Decimal) else Decimal(str(amt_raw))
#         amt_disp = "-" + _money2(abs(amt)) if make_negative else _money2(amt)

#         blocks.append({
#             "type": "two-column",
#             "left": f"{qty_disp} {desc}",
#             "right": amt_disp,
#             "fontSize": 24,
#             "bold": True,
#         })
#     return blocks

def build_voided_item_body_blocks(
    lines: Union[Iterable[Dict[str, Any]], Dict[str, Any], str, None],
    *,
    make_negative: bool = True,
) -> List[Dict[str, Any]]:
    """
    Accepts one of:
      • list[dict]  (expected)
      • {"lines": list[dict]}   (if you pass the full void_details)
      • JSON string of either of the above
    Returns a list of two-column blocks for printing.
    """
    if lines is None:
        return []

    # Normalize input -------------------------------------------------------
    if isinstance(lines, dict):                     # possibly the full {"lines": [...]}
        lines_iter = lines.get("lines", lines)
    elif isinstance(lines, str):                    # JSON payload passed as a string
        try:
            parsed = json.loads(lines)
            lines_iter = parsed.get("lines", parsed)
        except Exception:
            raise TypeError("Expected list[dict] or {'lines': [...]}; got a plain string.")
    else:
        lines_iter = lines

    if isinstance(lines_iter, dict):                # single-line dict
        lines_iter = [lines_iter]

    # Build blocks ----------------------------------------------------------
    blocks: List[Dict[str, Any]] = []
    for li in list(lines_iter) or []:
        if not isinstance(li, dict):
            raise TypeError(f"Each element must be a dict; got {type(li).__name__}: {li!r}")

        qty_val = li.get("item_quantity") or li.get("quantity") or li.get("qty") or 0
        try:
            qty = int(qty_val)
        except Exception:
            qty = 0
        qty_disp = f"-{abs(qty)}" if make_negative else str(qty)

        desc = (li.get("item_description") or li.get("item_name") or li.get("item_code") or "").strip()

        amt_raw = li.get("round_gross_amount") or li.get("gross_amount") or li.get("amount") or 0
        try:
            amt = amt_raw if isinstance(amt_raw, Decimal) else Decimal(str(amt_raw))
        except Exception:
            amt = Decimal("0")

        amt_disp = "-" + _money2(abs(amt)) if make_negative else _money2(amt)

        blocks.append({
            "type": "two-column",
            "left": f"{qty_disp} {desc}",
            "right": amt_disp,
            "fontSize": 24,
            "bold": True,
        })
    return blocks

async def get_voided_lines_payload(
    db: AsyncSession,
    transaction_no: str,
    line_nos: Iterable[int],
    # current_user: Optional[dict],
    # manager_user: Optional[dict],
) -> None:
    """
    Fetches item_quantity, item_description, round_gross_amount (and a few helpful extras)
    for the just-voided lines and calls your printer function once with a combined payload.
    """
    ln_set = {int(ln) for ln in line_nos if ln is not None}
    if not ln_set:
        return

    stmt = (
        select(TransactionSalesEntryPosBilling)
        .where(
            TransactionSalesEntryPosBilling.unique_number == transaction_no,
            TransactionSalesEntryPosBilling.line_no.in_(ln_set),
        )
        .order_by(TransactionSalesEntryPosBilling.line_no)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        return

    void_details: Dict[str, Any] = {
        "transaction_no": transaction_no,
        "lines": [
            {
                "line_no": r.line_no,
                "item_code": r.item_code,
                "item_description": r.item_description,
                "item_quantity": r.item_quantity,
                "round_gross_amount": r.round_gross_amount,
                # Optional context if useful in your template
                "deal_no": getattr(r, "deal_no", None),
                "deal_line_no": getattr(r, "deal_line_no", None),
                "add_on_no": getattr(r, "add_on_no", None),
            }
            for r in rows
        ],
    }
    return void_details
    # Single call with the aggregated payload
    # await get_void_line_blocks(db, current_user, manager_user, void_details)


async def get_void_line_header_blocks(
    db: AsyncSession,
    current_user: dict,
    current_manager: dict,
    bill_no: Optional[str],
    # manager_user: dict,
    # tz_name: str = "Asia/Kolkata"
) -> List[List[dict]]:
    tz = pytz.timezone("Asia/Kolkata")
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M")

    stmt = (
        select(UserMaster.user_name, func.trim(UserMaster.location).label("store_code"))
        .where(UserMaster.user_id == current_user["user_id"])
    )
    row = (await db.execute(stmt)).first()
    if not row:
        raise HTTPException(404, "Employee not found")

    user_name, store_code = row
    # mac_id = current_user["mac_id"]
    # device_name = await fetch_device_name_by_mac(db, mac_id)
    # if not device_name:
    #     raise HTTPException(404, "Device not found for mac_id={mac_id}")
    
    manager_id = current_manager["user_id"]

    manager_stmt = select(UserMaster.user_name).where(UserMaster.user_id == manager_id)
    manager_name = (await db.execute(manager_stmt)).scalar_one_or_none()

    header_payload = {
        "user_id": current_user["user_id"],
        "user_name": user_name,
        "bill_no": bill_no,
        "manager_id": manager_id,
        "manager_name" : manager_name,
        "date_str": date_str,
        "time_str": time_str,
    }

    return header_payload


async def build_void_line_blocks(
    db: AsyncSession,
    transaction_no: str,
    line_nos: Iterable[Dict[str, Any]],
    current_user: Optional[dict] = None,   # {"user_id": "...", "user_name": "..."} (or similar)
    current_manager: Optional[dict] = None, 
    # header_blocks: List[Dict[str, Any]],
    
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    try:
        result = await db.execute(
            select(TransactionHeaderPosBilling.bill_no).where(
                TransactionHeaderPosBilling.transaction_number == transaction_no
            )
        )
        bill_no = result.scalar_one_or_none()
        print(f"[void-line] bill_no for transaction {transaction_no}: {bill_no}")
    except Exception as e:
        print(f"[void-line] failed to fetch bill_no for {transaction_no}: {e}")
        bill_no = None

    header_data = await get_void_line_header_blocks(db, current_user, current_manager, bill_no)



    header_blocks = render_template("void_line_header.json.j2", header_data)

    voided_lines = await get_voided_lines_payload(db, transaction_no, line_nos)

    body_blocks = build_voided_item_body_blocks(voided_lines)
    # ── footer totals/context exactly as you already have ─────────
    footer_ctx = {}
    footer_blocks = render_template("void_line_footer.json.j2", footer_ctx)


    # final concat
    return [*header_blocks, *body_blocks, *footer_blocks]



async def void_line_block_handler(
    *,
    db: AsyncSession,
    transaction_no: str,
    line_nos: list[int],
    current_user: Optional[dict],
    current_manager: Optional[dict],
):
    """Return [payload] only when a manager is present; otherwise None."""
    if not current_manager:
        return None
    try:
        payload = await build_void_line_blocks(
            db=db,
            transaction_no=transaction_no,
            line_nos=line_nos,
            current_user=current_user,        # employee
            current_manager=current_manager,  # manager (NEW)
        ) or []
        return [payload]  # your response expects an array wrapper
    except Exception as e:
        print(f"build_void_line_blocks failed: {e}")
        return []
    


async def build_void_transaction_blocks(
    db: AsyncSession,
    transaction_no: str,
    # line_nos: Iterable[Dict[str, Any]],
    current_user: Optional[dict] = None,   # {"user_id": "...", "user_name": "..."} (or similar)
    current_manager: Optional[dict] = None, 
    # header_blocks: List[Dict[str, Any]],
    
) -> List[Dict[str, Any]]:

    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")

    try:
        result = await db.execute(
            select(TransactionHeader.bill_no).where(
                TransactionHeader.transaction_number == transaction_no
            )
        )
        bill_no = result.scalar_one_or_none()
        print(f"[void-transaction] bill_no for transaction {transaction_no}: {bill_no}")
    except Exception as e:
        print(f"[void-transaction] failed to fetch bill_no for {transaction_no}: {e}")
        bill_no = None

    header_data = await get_void_line_header_blocks(db, current_user, current_manager, bill_no)



    header_blocks = render_template("void_transaction_header.json.j2", header_data)

    voided_summary = await fetch_order_summary_voided(transaction_no, db)

    body_blocks = build_item_blocks_voided_transaction(voided_summary, negate = True)
    # ── footer totals/context exactly as you already have ─────────
    footer_ctx = {}
    footer_blocks = render_template("void_line_footer.json.j2", footer_ctx)


    # final concat
    return [*header_blocks, *body_blocks, *footer_blocks]



async def void_transaction_block_handler(
    *,
    db: AsyncSession,
    transaction_no: str,
    current_user: Optional[dict],
    current_manager: Optional[dict],
):
    """Return [payload] only when a manager is present; otherwise None."""
    if not current_manager:
        return None
    try:
        payload = await build_void_transaction_blocks(
            db=db,
            transaction_no=transaction_no,
            current_user=current_user,        # employee
            current_manager=current_manager,  # manager (NEW)
        ) or []
        return [payload]  # your response expects an array wrapper
    except Exception as e:
        print(f"build_void_line_blocks failed: {e}")
        return []

    
async def build_receipt_blocks_pos_billing_web_delivery_transaction(
    # version: str,
    vendor_order_id: str,
    order_serv_id: str,
    transaction_no: str,
    db: AsyncSession
    # header_blocks: List[Dict[str, Any]],
) -> List[Dict[str, Any]]:
    print(1)
    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")
    print(2)
    header_data = await fetch_transaction_header_ctx(transaction_no, db)
    print(3)
    # print(header_data)
    emp = header_data.get("employee_code", "")
    name = await get_user_name(emp, db)

    customer_name = (await db.execute(select(OrderServStagHeader.first_name).where(
        OrderServStagHeader.order_id == order_serv_id
    ))).scalar_one_or_none() or ""
    print("customer_name", customer_name)
    print("transaction_no",transaction_no)

    payment_value = (await db.execute(select(TransactionHeader.payment).where(
        TransactionHeaderPosBilling.transaction_number == transaction_no
    ))).scalar_one_or_none() or 0

    select_payment_entrys = (await db.execute(select(TransactionPaymentEntry).where(
        TransactionPaymentEntry.unique_number == transaction_no
    ))).scalars().all()
    print("before teh validation")
    payment_done = "PAID"
    if (payment_value is None or payment_value == 0) and len(select_payment_entrys) == 0:
        payment_done = "UNPAID"
    print("after the validation")
    print("payment_done", payment_done)
    masked_customer_name = await mask_name(customer_name)
    header_ctx = {
        "store_code": header_data["store_code"],
        "store_name": header_data["store_name"],
        "store_address": header_data["store_address"],
        "city": header_data["city"],
        "state": header_data["state"],
        "pincode": header_data["pincode"],
        "store_phone": header_data["store_phone"],
        "channel": header_data["channel"],
        "receipt_no": header_data["receipt_no"],
        "bill_no": header_data["bill_no"],
        "mobile_number": header_data["mobile_number"],
        "employee_code": header_data["employee_code"],
        "name": name,
        "date": date_str,
        "time": time_str,
        "title": "COMMERCIAL INVOICE",
        "version": "DUPLICATE",
        "vendor_order_id": vendor_order_id,
        "orderserv_id":  str(order_serv_id)[-6:],
        "customer_name": masked_customer_name
    }

    header_blocks = render_template("web_del_receipt_header_transaction_print.json.j2", header_ctx)
    # ── footer totals/context exactly as you already have ─────────
    totals = await fetch_txn_totals_transaction_header(transaction_no, db)
    footer_ctx = {
        "receipt_no": header_data["receipt_no"],
        "date": date_str,
        "total": totals["total_amount"],
        "net": totals["roundvalue_post_disc"],
        "cgst": totals["cgst_amount"],
        "sgst": totals["sgst_amount"],
        "gross": totals["round_gross_amount"],
        "cin_no": header_data["cin_no"],
        "gst_no": header_data["gst_no"],
        "fssai_no": header_data["fssai_no"],
        "signature": header_data["signature"],
        "sac_code": header_data["sac_code"],
        "upi_id": "",
        "bank_account": "",
        "bank_ifsc": "",
        "payment_done": payment_done
    }
    footer_blocks = render_template("web_del_receipt_footer_transaction_print.json.j2", footer_ctx)

    # ── body rows (items / deals) ─────────────────────────────────
    summary = await fetch_order_summary_transaction_heder(transaction_no, db)
    body_blocks = build_item_blocks_aggregator_web_delivery(summary)

    # ── payment rows ─────────────────────────────────────────────
    # payments = await fetch_payments(transaction_no, db)
    # payment_blocks = build_payment_blocks(payments)

    # # *********INSERTING PAYMENT BLOCKS IN JSON*************

    # idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "PAYMENTS"
    # )
    # footer_blocks[idx : idx + 1] = payment_blocks  # replace sentinel

    # ── discounts  (⬅️ new) ────────────────────────────────────
    # discount_info = await fetch_discount_info(transaction_no, db)
    # discount_blocks = build_discount_block(discount_info)

    # try:
    #     idx = next(
    #         i
    #         for i, b in enumerate(footer_blocks)
    #         if b.get("type") == "placeholder" and b.get("id") == "DISCOUNT"
    #     )
    #     footer_blocks[idx : idx + 1] = discount_blocks  # may be [] ⇒ removal
    # except StopIteration:
    #     # The template has no DISCOUNT placeholder – ignore silently.
    #     pass

    # coupon = await get_coupon_for_transaction(transaction_no, db)
    
    # if coupon:
    #     coupon_blocks = build_ad_voucher_block_from_coupon(coupon)
    #     print(coupon_blocks)
    #     idx = next(
    #     i
    #     for i, b in enumerate(footer_blocks)
    #     if b.get("type") == "placeholder" and b.get("id") == "VOUCHER"
    # )
    #     footer_blocks[idx : idx + 1] = coupon_blocks  # replace sentinel

    # final concat
    return [
        *header_blocks,
          *body_blocks, *footer_blocks
          ]


async def fetch_transaction_header_ctx(
    transaction_no: str,
    db: AsyncSession
) -> Dict[str, Any]:
    """
    Build a context dict for the *receipt header* template.

    Returns
    -------
    {
        "store_code": "6417",
        "store_name": "KFC MH MUMSagarPalHS",
        "store_address": "Near Marol Naka, Andheri East",
        "city": "Mumbai",
        "state": "MH",
        "pincode": 400072,
        "phone_no": "08042754444",
        "cin_no": "L55204MH2009PLC197005",
        "gst_no": "27AANCS5595A1Z1",
        "fssai_no": "11518007000091",
        "channel": "DINE-IN",
        "receipt_no": "6417AD0000000036",
        "bill_no": "0501",
        "mobile_number": "***0342",
    }

    Raises
    ------
    ValueError  if either the header row or store row is missing.
    """

    # ── 1 ▸ fetch header row ──────────────────────────────────────
    hdr_row = (
        await db.execute(
            select(
                TransactionHeader.store_code,
                TransactionHeader.channel,
                TransactionHeader.receipt_no,
                TransactionHeader.bill_no,
                TransactionHeader.billing_end_date,
                TransactionHeader.billing_end_time,
                TransactionHeader.mobile_number,
                TransactionHeader.employee_code,
            ).where(TransactionHeader.transaction_number == transaction_no)
        )
    ).one_or_none()

    if hdr_row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        store_code,
        channel,
        receipt_no,
        bill_no,
        billing_end_date,
        billing_end_time,
        mobile_number,
        employee_code
    ) = hdr_row

    

    # ── 2 ▸ fetch store details ───────────────────────────────────
    store_row = (
        await db.execute(
            select(
                StoreMaster.store_name,
                StoreMaster.store_address,
                StoreMaster.city,
                StoreMaster.state,
                StoreMaster.pincode,
                StoreMaster.phone_no,
                StoreMaster.cin_no,
                StoreMaster.gst_no,
                StoreMaster.fssai_no,
                StoreMaster.store_ip_address,
                StoreMaster.sac_code,
            ).where(StoreMaster.store_code == store_code)
        )
    ).one_or_none()

    if store_row is None:
        raise ValueError(f"Store {store_code} not found in store master")

    (
        store_name,
        store_address,
        city,
        state,
        pincode,
        store_phone,
        cin_no,
        gst_no,
        fssai_no,
        store_ip_address,
        sac_code,
    ) = store_row

    return {
        # store
        "store_code": store_code,
        "store_name": store_name,
        "store_address": store_address,
        "city": city,
        "state": state,
        "pincode": pincode,
        "store_phone": store_phone,
        "cin_no": cin_no,
        "gst_no": gst_no,
        "fssai_no": fssai_no,
        "signature": store_ip_address,
        "sac_code": sac_code,
        # transaction
        "channel": channel,
        "receipt_no": receipt_no,
        "bill_no": bill_no,
        "billing_end_date": billing_end_date,
        "billing_end_time": billing_end_time,
        # "mobile_number": (
        #     mask_except_last4(decrypt_data(mobile_number)) if mobile_number else ""
        # ),
        # "employee_code": employee_code if employee_code else "",
        "mobile_number": "",
        "employee_code": employee_code,
    }


async def fetch_txn_totals_transaction_header(
    transaction_no: str,
    db: AsyncSession,
) -> Dict[str, Decimal | None]:
    """
    Look up SF_PXL_Transaction_Header by *transaction_no* and
    return the six summary columns needed for the receipt footer.

    Raises
    ------
    ValueError
        If no header row exists for the given transaction number.
    """
    stmt = select(
        TransactionHeader.total_net_amount,
        TransactionHeader.cgst_amount,
        TransactionHeader.sgst_amount,
        TransactionHeader.roundvalue_post_disc,
        TransactionHeader.round_gross_amount,
        TransactionHeader.total_amount,
    ).where(TransactionHeader.transaction_number == transaction_no)

    row = (await db.execute(stmt)).one_or_none()

    if row is None:
        raise ValueError(f"Transaction {transaction_no} not found in header table")

    (
        total_net_amount,
        cgst_amount,
        sgst_amount,
        roundvalue_post_disc,
        round_gross_amount,
        total_amount,
    ) = row

    return {
        "total_net_amount": _money(total_net_amount),
        "cgst_amount": _money(cgst_amount),
        "sgst_amount": _money(sgst_amount),
        "roundvalue_post_disc": _money(roundvalue_post_disc),
        "round_gross_amount": _money(round_gross_amount),
        "total_amount": _money(total_amount),
    }  # type: ignore


async def fetch_order_summary_transaction_heder(
    transaction_no: str,
    db: AsyncSession,
) -> List[Dict[str, Any]]:
    """
    Pure data function. Returns the *same list* your old /get-order-summary
    API emitted — but as a plain Python call, not an endpoint.
    """
    # 1️⃣  fetch rows --------------------------------------------------------
    stmt = (
        select(TransactionSalesEntry)
        .where(
            TransactionSalesEntry.unique_number == transaction_no,
            TransactionSalesEntry.status == "sales"
        )
        .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
    )
    rows = (await db.execute(stmt)).scalars().all()
    if not rows:
        raise ValueError("No sales entries found")

    # 2️⃣  bucket rows ------------------------------------------------------
    grouped = {
        "items": [],
        "addons": [],
        "deals_raw": defaultdict(list),
    }

    for r in rows:
        d = r.__dict__.copy()
        d.pop("_sa_instance_state", None)
        deal_no = d.get("deal_no")
        add_on_no = d.get("add_on_no")

        if deal_no:
            grouped["deals_raw"][(deal_no, d.get("deal_line_no"))].append(d)
        elif add_on_no:
            grouped["addons"].append(d)
        else:
            grouped["items"].append(d)

    #  🔍  descriptions -----------------------------------------------------
    deal_nos = {k[0] for k in grouped["deals_raw"]}
    desc_rows = {}
    if deal_nos:
        desc_rows = await db.execute(
            select(DealHeader.deal_no, DealHeader.deal_description).where(
                DealHeader.deal_no.in_(deal_nos)
            )
        )
        desc_rows = {d.deal_no: d.deal_description for d in desc_rows}
    deal_desc_map = desc_rows

    # 3️⃣  flatten ----------------------------------------------------------
    all_objects: list[dict] = []

    # items
    for item in grouped["items"]:
        item["_type"] = "item"
        all_objects.append(item)

    # deals
    for (deal_no, deal_line_no), deal_items in grouped["deals_raw"].items():
        for di in deal_items:
            di["_type"] = "deal_item"

        total_round_gross = sum(
            Decimal(str(di.get("total_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        total_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        deal_quantity = deal_items[0].get("item_quantity", 1)
        deal_unit_price = (total_round_gross / deal_quantity).quantize(
            Decimal("0.01"), ROUND_HALF_UP
        )

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_gross),
            "total_amount": float(total_round_gross),
            "items": deal_items,
            "item_quantity": deal_quantity,
            "deal_unit_price": deal_unit_price,
            "line_no": int(deal_line_no) if deal_line_no is not None else 0,
            "time": deal_items[0].get("time", "00:00:00"),
            "add_on_line_no": deal_items[0].get("add_on_line_no"),
            "is_deal_addon": bool(deal_items[0].get("add_on_line_no")),
            "_type": "deal",
        }
        all_objects.append(header)

    # addons
    for ad in grouped["addons"]:
        ad["_type"] = "addon"
        all_objects.append(ad)

    # initial sort
    all_objects.sort(key=lambda x: (x.get("line_no", 0), x.get("time", "00:00:00")))

    # re-insert addons & mark parents (unchanged) ---------------------------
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
                    if chk.get("line_no") == parent and chk["_type"] in {
                        "item",
                        "deal",
                    }:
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

    parent_lines = {
        int(o.get("add_on_line_no"))
        for o in all_objects
        if o["_type"] == "deal" and o.get("add_on_line_no")
    }
    for o in all_objects:
        if o.get("line_no") in parent_lines and o["_type"] in {"item", "deal"}:
            o["is_deal_addon"] = True

    for o in all_objects:
        o.pop("_type", None)

    return all_objects



async def find_retrieved_source_details(
    db: AsyncSession,
    unique_number: str,
) -> Optional[Dict[str, Any]]:
    """
    Given a transaction's unique_number, follow its retrieved_from_receipt_number
    to find the *source* TransactionHeader (the one whose receipt_no matches),
    choose the most recent by billing_end_date (tie-break by billing_end_time),
    and return { billing_end_date, billing_end_time, bill_no }.

    Returns None if:
      - unique_number not found,
      - retrieved_from_receipt_number is NULL/empty, or
      - no TransactionHeader exists with that receipt_no.
    """

    # 1) Fetch the 'retrieved_from_receipt_number' for this unique_number
    retrieved_no = await db.scalar(
        select(TransactionHeader.retrieved_from_receipt_number).where(
            TransactionHeader.transaction_number == unique_number
        )
    )

    # Guard: nothing to follow
    if not retrieved_no or not str(retrieved_no).strip():
        return None

    retrieved_no = str(retrieved_no).strip()

    # 2) Find the matching headers and pick the latest by end date (then time)
    stmt = (
        select(
            TransactionHeader.transaction_number,
            TransactionHeader.billing_end_date,
            TransactionHeader.billing_end_time,
            TransactionHeader.bill_no,
        )
        .where(TransactionHeader.receipt_no == retrieved_no)
        .order_by(
            desc(TransactionHeader.billing_end_date),
            desc(TransactionHeader.billing_end_time),
        )
        .limit(1)
    )

    row = (await db.execute(stmt)).first()
    if not row:
        return None

    old_txn, billing_end_date, billing_end_time, bill_no = row
    # return {
    #     "billing_end_date": billing_end_date,
    #     "billing_end_time": billing_end_time,
    #     "bill_no": bill_no,
    # }
    return old_txn, billing_end_date, billing_end_time, bill_no