import asyncio
from decimal import ROUND_DOWN, ROUND_HALF_UP, Decimal, InvalidOperation
from typing_extensions import Literal
from zoneinfo import ZoneInfo
import httpx
from sqlalchemy import delete, select, update
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi import HTTPException, Request
from access_management.models import UserMaster
from master_management.models import (
    DealHeader,
    DealLine,
    DealModifiers,
    ItemAddOns,
    ItemMaster,
    StorePriceMaster,
    DateDayValidationMaster,
    TenderMaster,
    TimeBoundMaster,
    StoreMaster,
)
from pos_central.models import *
from sqlalchemy import select, and_, func, cast, desc
import math
import json
from config.enum import GLOBAL_VARIABLES
from datetime import datetime
import pytz
from typing import Dict, Final, List, Optional
from sqlalchemy.exc import SQLAlchemyError

from pos_central.schema import GcReloadSchema
from value_design.models import GiftCardMaster, ValueDesignCardActionLogs
import logging
import os


LOG_DIR = os.path.join(os.getcwd(), "logs")
os.makedirs(LOG_DIR, exist_ok=True)

log_file_path = os.path.join(LOG_DIR, "gc.log")

logging.basicConfig(
    filename=log_file_path,
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger("active_logger")


DISPATCHER_CHANNELS: Final[set[str]] = {"SWIGGY", "ZOMATO", "MPIN-DEL", "WEB-DELIVERY"}

NON_DISPATCHER_CHANNELS: Final[set[str]] = {"DINE-IN", "TAKEAWAY", "WEB DINE-IN", "WEB-TAKE", "KIOSK-DI", "KIOSK-TA"}

DRIVE_THRU_CHANNELS: Final[set[str]] = {"DRIVE-THRU",}


async def get_transaction_header(db: AsyncSession, unique_no: str):
    stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == unique_no
    )
    result = await db.execute(stmt)
    return result.scalar_one_or_none()


async def validate_item_availability(
    type: str, validation_id: str, time_bound_id: str, db: AsyncSession
) -> None:
    """
    Validates if an item is available based on time bound and date validations.

    Args:
        validation_id (str): The validation ID from DateDayValidationMaster
        time_bound_id (str): The time bound ID from TimeBoundMaster
        db (AsyncSession): Database session

    Raises:
        HTTPException: If validation fails or configurations are not found
    """
    current_time = datetime.now(pytz.timezone("Asia/Kolkata")).time()
    current_date = datetime.today().date()

    # Time validation
    time_bound_stmt = select(TimeBoundMaster).where(
        TimeBoundMaster.time_bound_id == time_bound_id
    )
    time_bound_result = await db.execute(time_bound_stmt)
    time_bound_entry = time_bound_result.scalar_one_or_none()

    if not time_bound_entry:
        raise HTTPException(
            status_code=404,
            detail=f"Time bound configuration not found for this {type}",
        )

    # Check if current time falls within any of the time slots for this time_bound_id
    time_slots_stmt = select(TimeBoundMaster).where(
        TimeBoundMaster.time_bound_id == time_bound_id
    )
    time_slots_result = await db.execute(time_slots_stmt)
    time_slots = time_slots_result.scalars().all()

    is_valid_time = False
    for slot in time_slots:
        # Convert string times to datetime.time objects
        slot_start_time = datetime.strptime(str(slot.starting_time), "%H:%M:%S").time()
        slot_end_time = datetime.strptime(str(slot.ending_time), "%H:%M:%S").time()

        # If it's a whole day slot (00:00:00 to 23:59:59)
        if (
            slot_start_time == datetime.strptime("00:00:00", "%H:%M:%S").time()
            and slot_end_time == datetime.strptime("23:59:59", "%H:%M:%S").time()
        ):
            # print("Whole day slot found")
            is_valid_time = True
            break

        # For specific time slots
        if slot_start_time <= current_time <= slot_end_time:
            # print(f"Time slot match found: {slot_start_time} - {slot_end_time}")
            is_valid_time = True
            break

    if not is_valid_time:
        raise HTTPException(
            status_code=400,
            detail=f"{type} is not available at current time {current_time.strftime('%H:%M:%S')}",
        )

    # Date validation
    validation_stmt = select(DateDayValidationMaster).where(
        DateDayValidationMaster.validation_id == validation_id
    )
    validation_result = await db.execute(validation_stmt)
    validation_entry = validation_result.scalar_one_or_none()

    if not validation_entry:
        raise HTTPException(
            status_code=404, detail=f"Validation entry not found for this {type}"
        )

    # Check date range validation
    if validation_entry.ending_date:
        if (
            validation_entry.starting_date
            <= current_date
            <= validation_entry.ending_date
        ):
            print(f"{type} is present in the day date validation")
        else:
            raise HTTPException(
                status_code=400,
                detail=f"{type} is not available in the current date range",
            )

    # Check weekday validation
    weekday = current_date.strftime("%A").lower()
    day_flag = getattr(validation_entry, weekday, None)

    if day_flag != "1":
        raise HTTPException(
            status_code=400, detail=f"{type} is not available on {weekday.capitalize()}"
        )


async def get_item_details_with_price(
    store_code: str,
    item_no: str,
    channel: str,
    # typee: str,
    db: AsyncSession,
) -> dict:
    """
    Fetches item details and price_excl_taxes for a given store, item, and channel.
    Returns the row with the maximum starting date.

    Raises 404 if either price or item details are not found.
    """

    # Step 1: Fetch price from StorePriceMaster with max starting date
    # subquery = select(
    #     func.max(StorePriceMaster.starting_date).label('max_date')
    # ).where(
    #     StorePriceMaster.store_code == store_code,
    #     StorePriceMaster.item_no == item_no,
    #     StorePriceMaster.channel.in_([channel, "All"]),
    #     StorePriceMaster.type == typee,
    # ).scalar_subquery()

    # stmt_price = select(StorePriceMaster).where(
    #     StorePriceMaster.store_code == store_code,
    #     StorePriceMaster.item_no == addon_no,
    #     StorePriceMaster.channel.in_([channel, "All"]),
    #     StorePriceMaster.type == typee,
    #     StorePriceMaster.starting_date == subquery
    # ).limit(1)

    # store_pricing_result = await db.execute(stmt_price)
    # store_pricing_entry = store_pricing_result.scalars().first()
    price_entry = await get_store_pricing_item(
        store_code=store_code, addon_no=item_no, channel=channel, db=db
    )

    if not price_entry:
        raise HTTPException(
            status_code=404,
            detail=f"Price not found for item {item_no} at store {store_code} on channel {channel}",
        )
    
    # await validate_item_availability(
    #     type="item",
    #     validation_id=price_entry.validation_id,
    #     time_bound_id=price_entry.time_bound_id,
    #     db=db
    # )

    # Step 2: Fetch item details from ItemMaster
    stmt_item = select(ItemMaster).where(ItemMaster.item_no == item_no)
    result_item = await db.execute(stmt_item)
    item_entry = result_item.scalar_one_or_none()

    if not item_entry:
        raise HTTPException(
            status_code=404, detail=f"Item details not found for item_no: {item_no}"
        )
    price_excl_taxes = float(price_entry.price_excl_taxes)
    cgst_percent = float(item_entry.cgst_tax)
    sgst_percent = float(item_entry.sgst_tax)
    cgst_amount = round((cgst_percent / 100) * price_excl_taxes, 2)
    sgst_amount = round((sgst_percent / 100) * price_excl_taxes, 2)

    # Step 3: Combine and return details
    return {
        "item_no": item_entry.item_no,
        "item_description": item_entry.item_description,
        "unit_of_measure": item_entry.unit_of_measure,
        "is_veg": item_entry.is_veg,
        "item_product_group": item_entry.item_product_group,
        "item_category_code": item_entry.item_category_code,
        "item_division_code": item_entry.item_division_code,
        "pos_menu_category": item_entry.pos_menu_category,
        "pos_menu_sub_category": item_entry.pos_menu_sub_category,
        "item_price": price_excl_taxes,
        "cgst_percent": cgst_percent,
        "cgst_amount": cgst_amount,
        "sgst_percent": sgst_percent,
        "sgst_amount": sgst_amount,
    }


async def get_modifier_taxes(
    store_code: str, item_no: str, channel: str, db: AsyncSession
) -> dict:
    """
    Fetches item details and price_excl_taxes for a given store, item, and channel.

    Raises 404 if either price or item details are not found.
    """

    # Step 1: Fetch price from StorePriceMaster
    # stmt_price = select(StorePriceMaster).where(
    #     StorePriceMaster.store_code == store_code,
    #     StorePriceMaster.item_no == item_no,
    #     StorePriceMaster.channel == channel,
    #     # StorePriceMaster.active == True  # Optional filter
    # )

    # result_price = await db.execute(stmt_price)
    # price_entry = result_price.scalar_one_or_none()

    # if not price_entry:
    #     raise HTTPException(
    #         status_code=404,
    #         detail=f"Price not found for item {item_no} at store {store_code} on channel {channel}"
    #     )

    # Step 2: Fetch item details from ItemMaster
    stmt_item = select(ItemMaster).where(ItemMaster.item_no == item_no)
    result_item = await db.execute(stmt_item)
    item_entry = result_item.scalar_one_or_none()

    if not item_entry:
        raise HTTPException(
            status_code=404, detail=f"Item details not found for item_no: {item_no}"
        )

    cgst_percent = float(item_entry.cgst_tax)
    sgst_percent = float(item_entry.sgst_tax)

    # Step 3: Combine and return details
    return {
        "item_no": item_entry.item_no,
        "item_description": item_entry.item_description,
        "cgst_percent": cgst_percent,
        "sgst_percent": sgst_percent,
    }


async def fetch_default_deal_items(
    deal_no: str, store_code: str, channel: str, db: AsyncSession
) -> dict:

    # deal_stmt = select(DealHeader).where(
    #     DealHeader.deal_no == deal_no,
    # )
    # deal_result = await db.execute(deal_stmt)
    # deal_entry = deal_result.scalar_one_or_none()
    # Step 1: Get DealLines for the deal
    stmt = select(DealLine).where(DealLine.deal_no == deal_no)
    result = await db.execute(stmt)
    deal_lines = result.scalars().all()

    if not deal_lines:
        raise HTTPException(status_code=404, detail="No such deal found")

    default_items = []

    for line in deal_lines:
        # print("insideee the deafault deal items")
        hierarchy_type = (line.item_hierarchy or "").strip().lower()
        # print("hierarchy_type", hierarchy_type)

        if hierarchy_type == "item":
            # print("hierarchy_id", line.hierarchy_id)
            # Fetch full item details including price
            item_details = await get_item_details_with_price(
                store_code=store_code,
                item_no=line.hierarchy_id,
                channel=channel,
                # typee='Item',
                db=db,
            )

            default_items.append(
                {
                    "type": "item",
                    "item_id": line.hierarchy_id,
                    "description": line.hierarchy_description,
                    "min_qty": line.item_min_qty,
                    "max_qty": line.item_max_qty,
                    "line_no": line.line_no,
                    "deal_mod_size_group": line.deal_mod_size_group,
                    "deal_mod_size_index": line.deal_mod_size_index,
                    **item_details,
                }
            )

        elif hierarchy_type == "item modifier":
            # Fetch default modifiers for this group
            mod_stmt = select(DealModifiers).where(
                DealModifiers.deal_no == deal_no,
                DealModifiers.modifier_no == line.hierarchy_id,
                DealModifiers.default_selection == 1,
            )
            mod_result = await db.execute(mod_stmt)
            matching_modifiers = mod_result.scalars().all()

            for mod in matching_modifiers:
                item_details = await get_item_details_with_price(
                    store_code=store_code,
                    item_no=mod.item_no,
                    channel=channel,
                    # typee = 'Item',
                    db=db,
                )
                # print(item_details,"8888888888888")

                default_items.append(
                    {
                        "type": "modifier",
                        "item_id": mod.item_no,
                        "description": line.hierarchy_description,
                        "min_qty": line.item_min_qty,
                        "max_qty": line.item_max_qty,
                        "price_excl_taxes": float(mod.modifier_price_excl_taxes),
                        "line_no": line.line_no,
                        "modifier_id": mod.modifier_no,
                        "deal_mod_size_group": line.deal_mod_size_group,
                        "deal_mod_size_index": line.deal_mod_size_index,
                        **item_details,
                    }
                )

    # Step 2: Get deal price from DealHeader
    row = await get_store_pricing_item(
        store_code=store_code, addon_no=deal_no, channel=channel, db=db
    )
    if not row:
        raise HTTPException(status_code=404, detail="Deal header not found")

    deal_price = float(row.price_excl_taxes)
    cgst_percent = 2.5
    sgst_percent = 2.5
    cgst_amount = round((cgst_percent / 100) * deal_price, 2)
    sgst_amount = round((sgst_percent / 100) * deal_price, 2)

    return {
        "deal_no": deal_no,
        "deal_price": deal_price,
        # "deal_description": deal_description,
        "cgst_percent": cgst_percent,
        "cgst_amount": cgst_amount,
        "sgst_percent": sgst_percent,
        "sgst_amount": sgst_amount,
        "default_items": default_items,
    }


# async def apply_modifier_selection_to_deal(
#     deal_no: str,
#     line_no: int,
#     new_item_id: str,
#     db: AsyncSession
# ) -> dict:
#     """
#     Applies a modifier selection to a deal by replacing the item on a given modifier line.

#     Args:
#         deal_no (str): The deal number to update.
#         line_no (int): The specific line number in the DealLine table to replace.
#         new_item_id (str): The selected replacement modifier item_id.
#         db (AsyncSession): Active DB session.

#     Returns:
#         dict: Updated deal with deal_items, modified_item, and optionally new_deal_price.
#     """

#     # Fetch Deal Header
#     header_stmt = select(DealHeader).where(DealHeader.deal_no == deal_no)
#     header_result = await db.execute(header_stmt)
#     deal_header = header_result.scalar_one_or_none()
#     if not deal_header:
#         raise HTTPException(status_code=404, detail="Deal header not found")

#     base_deal_price = float(deal_header.deal_price)

#     # Fetch Deal Lines
#     deal_lines_stmt = select(DealLine).where(DealLine.deal_no == deal_no)
#     deal_lines_result = await db.execute(deal_lines_stmt)
#     deal_lines = deal_lines_result.scalars().all()
#     if not deal_lines:
#         raise HTTPException(status_code=404, detail="No deal lines found")

#     deal_items = []
#     modified_item = None

#     for line in deal_lines:
#         hierarchy_type = (line.item_hierarchy or "").strip().lower()

#         if hierarchy_type == "item":
#             deal_items.append({
#                 "type": "item",
#                 "item_id": line.hierarchy_id,
#                 "description": line.hierarchy_description,
#                 "min_qty": line.item_min_qty,
#                 "max_qty": line.item_max_qty,
#                 "line_no": line.line_no
#             })

#         elif hierarchy_type == "item modifier":
#             if line.line_no == line_no:
#                 modifier_group = line.hierarchy_id

#                 # Get the selected replacement modifier
#                 mod_stmt = select(DealModifiers).where(
#                     DealModifiers.deal_no == deal_no,
#                     DealModifiers.item_no == new_item_id,
#                     DealModifiers.modifier_no == modifier_group
#                 )
#                 mod_result = await db.execute(mod_stmt)
#                 mod_entry = mod_result.scalar_one_or_none()

#                 if not mod_entry:
#                     raise HTTPException(status_code=404, detail="Selected item not valid for modifier group")

#                 modified_item = {
#                     "type": "modifier",
#                     "item_id": mod_entry.item_no,
#                     "modifier_id": mod_entry.modifier_no,
#                     "description": line.hierarchy_description,
#                     "qty": mod_entry.modifier_qty,
#                     "price_excl_taxes": float(mod_entry.modifier_price_excl_taxes),
#                     "line_no": line.line_no
#                 }

#                 deal_items.append(modified_item)

#             else:
#                 # Add default modifier
#                 mod_stmt = select(DealModifiers).where(
#                     DealModifiers.deal_no == deal_no,
#                     DealModifiers.modifier_no == line.hierarchy_id,
#                     DealModifiers.default_selection == 1
#                 )
#                 mod_result = await db.execute(mod_stmt)
#                 matching_modifiers = mod_result.scalars().all()

#                 for mod in matching_modifiers:
#                     deal_items.append({
#                         "type": "modifier",
#                         "item_id": mod.item_no,
#                         "modifier_id": mod.modifier_no,
#                         "description": line.hierarchy_description,
#                         "qty": mod.modifier_qty,
#                         "price_excl_taxes": float(mod.modifier_price_excl_taxes),
#                         "line_no": line.line_no
#                     })

#     # Final response
#     response = {
#         "deal_no": deal_no,
#         "deal_price": base_deal_price,
#         "deal_items": deal_items,
#         "modified_item": modified_item,
#         "new_deal_price": 0.00
#     }

#     if modified_item and modified_item["price_excl_taxes"] > 0:
#         response["new_deal_price"] = round(base_deal_price + modified_item["price_excl_taxes"], 2)

#     return response


async def apply_modifier_selection_to_deal(
    deal_no: str, line_no: int, new_item_id: str, db: AsyncSession
) -> dict:
    """
    Applies a modifier selection to a deal and returns simplified response
    with tax info included.
    """

    # Step 1: Deal Header
    header_stmt = select(DealHeader).where(DealHeader.deal_no == deal_no)
    header_result = await db.execute(header_stmt)
    deal_header = header_result.scalar_one_or_none()
    if not deal_header:
        raise HTTPException(status_code=404, detail="Deal header not found")

    base_deal_price = float(deal_header.deal_price)

    # Step 2: Fetch line
    line_stmt = select(DealLine).where(
        DealLine.deal_no == deal_no, DealLine.line_no == line_no
    )
    line_result = await db.execute(line_stmt)
    line = line_result.scalar_one_or_none()
    if not line:
        raise HTTPException(status_code=404, detail="Deal line not found")

    if (line.item_hierarchy or "").strip().lower() != "item modifier":
        raise HTTPException(status_code=400, detail="Line is not a modifier type")

    modifier_group = line.hierarchy_id

    # Step 3: Get current default modifier
    old_mod_stmt = select(DealModifiers).where(
        DealModifiers.deal_no == deal_no,
        DealModifiers.modifier_no == modifier_group,
        DealModifiers.default_selection == 1,
    )
    old_mod_result = await db.execute(old_mod_stmt)
    old_mod = old_mod_result.scalar_one_or_none()

    old_deal_item = None
    if old_mod:
        old_deal_item = {
            "type": "modifier",
            "item_id": old_mod.item_no,
            "modifier_id": old_mod.modifier_no,
            "description": line.hierarchy_description,
            "qty": old_mod.modifier_qty,
            "price_excl_taxes": float(old_mod.modifier_price_excl_taxes),
            "line_no": line.line_no,
        }

    # Step 4: Fetch selected modifier
    new_mod_stmt = select(DealModifiers).where(
        DealModifiers.deal_no == deal_no,
        DealModifiers.item_no == new_item_id,
        DealModifiers.modifier_no == modifier_group,
    )
    new_mod_result = await db.execute(new_mod_stmt)
    new_mod = new_mod_result.scalar_one_or_none()
    if not new_mod:
        raise HTTPException(
            status_code=404, detail="Selected item not valid for modifier group"
        )

    new_deal_item = {
        "type": "modifier",
        "item_id": new_mod.item_no,
        "modifier_id": new_mod.modifier_no,
        "description": line.hierarchy_description,
        "qty": new_mod.modifier_qty,
        "price_excl_taxes": float(new_mod.modifier_price_excl_taxes),
        "line_no": line.line_no,
    }

    # Step 5: Pricing
    new_deal_price = base_deal_price
    if new_deal_item["price_excl_taxes"] > 0:
        new_deal_price = round(base_deal_price + new_deal_item["price_excl_taxes"], 2)

    # Step 6: Tax Calculations
    cgst_percent = 2.5
    sgst_percent = 2.5
    cgst_amount = round((cgst_percent / 100) * new_deal_price, 2)
    sgst_amount = round((sgst_percent / 100) * new_deal_price, 2)

    # Final response
    return {
        "deal_no": deal_no,
        "deal_price": base_deal_price,
        "old_deal_item": old_deal_item,
        "new_deal_item": new_deal_item,
        "new_deal_price": new_deal_price,
        "cgst_percent": cgst_percent,
        "cgst_amount": cgst_amount,
        "sgst_percent": sgst_percent,
        "sgst_amount": sgst_amount,
    }


# async def get_addon_details(
#     addon_no: str,
#     store_code: str,
#     reference_value: str,
#     channel: str,
#     db: AsyncSession
# ) -> dict:
#     """
#     Fetch details of an addon based on type ('Item' or 'POS Menu Category') and related reference (item_no or category).

#     Parameters:
#         addon_no (str): Addon No. (e.g. '150014D')
#         reference_type (str): 'Item' or 'POS Menu Category'
#         reference_value (str): Item No. (e.g. '100008') or Category Name (e.g. 'Burger')
#         db (AsyncSession): Async DB session

#     Returns:
#         dict: Addon details including price and GST breakdown
#     """
#     print("reference_value",reference_value)
#     print("addon_no",addon_no)


#     stmt = select(ItemAddOns).where(
#         # ItemAddOns.type == reference_type,
#         ItemAddOns.item_no == reference_value,
#         ItemAddOns.addon_no == addon_no
#     )

#     result = await db.execute(stmt)
#     addon = result.scalar_one_or_none()

#     if not addon:
#         raise HTTPException(status_code=404, detail="Addon not found for provided reference.")

#     # GST Calculation (2.5% CGST and 2.5% SGST)

#     store_pricing_entry = await get_store_pricing_item(store_code=store_code, addon_no= addon_no, channel=channel, db=db)
#     # get_store_pricing = select(StorePriceMaster).where(
#     #     StorePriceMaster.item_no == addon.item_no,
#     #     StorePriceMaster.channel.in_([channel, 'All'])
#     # )
#     # store_pricing_result = await db.execute(get_store_pricing)
#     # store_pricing_entry = store_pricing_result.scalar_one_or_none()
#     base_price = Decimal(store_pricing_entry.price_excl_taxes)


#     cgst_percent = Decimal("2.5")
#     sgst_percent = Decimal("2.5")
#     cgst_amount = round(base_price * cgst_percent / 100, 2)
#     sgst_amount = round(base_price * sgst_percent / 100, 2)

#     return {
#         "addon_no": addon.addon_no,
#         "description": addon.addon_description,
#         "price_excl_taxes": float(base_price),
#         "type": addon.type,
#         "reference": addon.item_no,
#         "cgst_percent": float(cgst_percent),
#         "cgst_amount": float(cgst_amount),
#         "sgst_percent": float(sgst_percent),
#         "sgst_amount": float(sgst_amount)
#     }


async def get_next_line_no(unique_number: str, db: AsyncSession) -> int:
    """
    Get the next available line number for a transaction, increasing by 1000.

    Args:
        unique_number (str): The transaction unique number.
        db (AsyncSession): Database session.

    Returns:
        int: Next line number.
    """
    line_stmt = select(func.max(TransactionSalesEntryPosBilling.line_no)).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number
    )
    line_result = await db.execute(line_stmt)
    max_line_no = line_result.scalar()

    if max_line_no is None:
        return 1000
    else:
        return ((int(max_line_no) // 1000) + 1) * 1000


# async def calculate_amounts(unit_price, item_quantity, cgst_percent, sgst_percent):
#     """
#     Calculate net_amount, cgst_amount, sgst_amount, gross_amount, and total_amount
#     based on unit price, quantity, and tax percentages.
#     """

#     def to_decimal(value):
#         if value is None:
#             return Decimal("0.00")
#         try:
#             return Decimal(str(value))
#         except (InvalidOperation, ValueError):
#             return Decimal("0.00")

#     # print("getting hereeeeeee")
#     unit_price = to_decimal(unit_price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#     quantity = int(item_quantity)
#     cgst_percent = to_decimal(cgst_percent)
#     sgst_percent = to_decimal(sgst_percent)

#     # Calculate net amount first
#     net_amount = unit_price * quantity

#     # Calculate tax amounts based on net amount
#     cgst_amount = (net_amount * cgst_percent) / Decimal("100")
#     sgst_amount = (net_amount * sgst_percent) / Decimal("100")

#     actual_cgst = (net_amount * cgst_percent) / Decimal("100")
#     actual_sgst = (net_amount * sgst_percent) / Decimal("100")

#     # Calculate total and rounded tax
#     actual_tax_amount_value = actual_cgst + actual_sgst
#     round_tax_amount_value = actual_tax_amount_value.quantize(
#         Decimal("0.01"), rounding=ROUND_HALF_UP
#     )
#     net_amount_round = net_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#     # Calculate gross and total amounts
#     gross_amount = net_amount + cgst_amount + sgst_amount
#     gross_amount_round = gross_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

#     total_amount = unit_price * quantity

#     rounding_diffreance =  (gross_amount - gross_amount_round)

#     return {
#         "net_amount": net_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "cgst_amount": cgst_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "sgst_amount": sgst_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "gross_amount": gross_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "total_amount": total_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "actual_tax_amount": actual_tax_amount_value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "round_tax_amount": round_tax_amount_value,
#         "net_amount_round": net_amount_round, 
#         "rounding_diffreance": rounding_diffreance.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         "gross_amount_round": gross_amount_round
#     }

async def calculate_amounts(unit_price, item_quantity, cgst_percent, sgst_percent):
    """
    Calculate net_amount, cgst_amount, sgst_amount, gross_amount, total_amount, and related values
    based on unit price, quantity, and tax percentages.
    """

    def to_decimal(value):
        if value is None:
            return Decimal("0.00")
        try:
            return Decimal(str(value))
        except (InvalidOperation, ValueError):
            return Decimal("0.00")

    # Convert and round inputs
    item_unit_price = to_decimal(unit_price).quantize(
        Decimal("0.00000000000000000001"),  # 20 decimal places
        rounding=ROUND_DOWN
    )
    unit_price = to_decimal(unit_price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    

    quantity = int(item_quantity)
    cgst_percent = to_decimal(cgst_percent)
    sgst_percent = to_decimal(sgst_percent)

    # Calculate net amount
    # net_amount = unit_price * quantity
    total = unit_price * quantity
    net_amount = total
    net_amount_round = net_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    # Calculate tax amounts
    cgst_amount = (net_amount * cgst_percent / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sgst_amount = (net_amount * sgst_percent / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Combined tax
    actual_tax_amount = cgst_amount + sgst_amount
    round_tax_amount = actual_tax_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Gross amount
    gross_amount = net_amount + actual_tax_amount
    gross_amount_round = gross_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Total amount (same as gross here unless you have additional logic)
    total_amount = total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Rounding difference
    rounding_difference = (gross_amount - gross_amount_round).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    return {
        "unit_price": unit_price,
        "item_unit_price": item_unit_price,
        "net_amount": net_amount_round,
        "cgst_amount": cgst_amount,
        "sgst_amount": sgst_amount,
        "gross_amount": gross_amount_round,
        "total_amount": total_amount,
        "actual_tax_amount": actual_tax_amount,
        "round_tax_amount": round_tax_amount,
        "net_amount_round": net_amount_round,
        "rounding_diffreance": rounding_difference,
        "gross_amount_round": gross_amount_round
    }


# async def deal_item_price_calculation(deal_details, db: AsyncSession):
#     """
#     Calculate the adjusted prices of deal items so that their total matches the deal price,
#     and allocate CGST and SGST either by percentage or fixed amount.
#     Tax percentages and total amounts are included in each item.
#     """
#     deal_price = float(deal_details['deal_price'])
#     cgst_amount = float(deal_details.get('cgst_amount', 0))
#     sgst_amount = float(deal_details.get('sgst_amount', 0))
#     cgst_percent = float(deal_details.get('cgst_percent', 0))
#     sgst_percent = float(deal_details.get('sgst_percent', 0))
#     original_items = deal_details['default_items']

#     total_original = sum(float(item['item_price']) for item in original_items if item['line_no'] != 10000)

#     adjusted_items = []
#     total_adjusted_price = 0

#     # Step 1: Adjust prices proportionally
#     for i, item in enumerate(original_items):
#         original_price = float(item['item_price'])

#         if i < len(original_items) - 1:
#             adjusted_price = math.ceil((original_price / total_original) * deal_price * 10) / 10
#         else:
#             adjusted_price = round(deal_price - total_adjusted_price, 2)

#         item['adjusted_price'] = adjusted_price
#         total_adjusted_price += adjusted_price
#         adjusted_items.append(item)

#     # Step 2: Tax calculation
#     if cgst_percent > 0 or sgst_percent > 0:
#         # Percentage-based tax calculation
#         for item in adjusted_items:
#             price = item['adjusted_price']
#             cgst = round((cgst_percent / 100) * price, 2)
#             sgst = round((sgst_percent / 100) * price, 2)

#             item['cgst'] = cgst
#             item['sgst'] = sgst
#             item['cgst_percent'] = cgst_percent
#             item['sgst_percent'] = sgst_percent
#     else:
#         # Value-based tax allocation
#         total_taxable = sum(item['adjusted_price'] for item in adjusted_items)
#         total_cgst = 0
#         total_sgst = 0

#         for i, item in enumerate(adjusted_items):
#             if i < len(adjusted_items) - 1:
#                 cgst = round((item['adjusted_price'] / total_taxable) * cgst_amount, 2)
#                 sgst = round((item['adjusted_price'] / total_taxable) * sgst_amount, 2)
#                 total_cgst += cgst
#                 total_sgst += sgst
#             else:
#                 cgst = round(cgst_amount - total_cgst, 2)
#                 sgst = round(sgst_amount - total_sgst, 2)
#                 total_cgst += cgst
#                 total_sgst += sgst

#             item['cgst'] = cgst
#             item['sgst'] = sgst
#             item['cgst_percent'] = 0
#             item['sgst_percent'] = 0

#     # Step 3: Add net, gross, and total amounts
#     for item in adjusted_items:
#         item['net_amount'] = item['adjusted_price']
#         item['gross_amount'] = round(item['net_amount'] + item['cgst'] + item['sgst'], 2)
#         item['total_amount'] = round(item['gross_amount'], 2)

#     print(json.dumps(adjusted_items, indent=4))

#     return adjusted_items


async def deal_item_price_calculation(deal_details, db: AsyncSession):
    deal_price = Decimal(str(deal_details["deal_price"]))
    original_items = deal_details["default_items"]
    total_original = sum(Decimal(str(item["item_price"])) for item in original_items)

    adjusted_items = []
    total_adjusted = Decimal("0")
    total_item_unit_price = Decimal("0")

    for i, item in enumerate(original_items):
        orig = Decimal(str(item["item_price"]))
        
        if i < len(original_items) - 1:
            adjusted = (orig / total_original * deal_price).quantize(Decimal("0.01"), ROUND_HALF_UP)
            item_unit_price = (orig / total_original * deal_price)
            total_item_unit_price += item_unit_price
            total_adjusted += adjusted
        else:
            adjusted = (deal_price - total_adjusted).quantize(Decimal("0.01"), ROUND_HALF_UP)
            item_unit_price = (deal_price - total_item_unit_price)
        

        cgst_pct = Decimal(str(item["cgst_percent"]))
        sgst_pct = Decimal(str(item["sgst_percent"]))
        cgst_amt = (adjusted * cgst_pct / Decimal("100")).quantize(Decimal("0.01"), ROUND_HALF_UP)
        sgst_amt = (adjusted * sgst_pct / Decimal("100")).quantize(Decimal("0.01"), ROUND_HALF_UP)

        gross = adjusted + cgst_amt + sgst_amt
        if item["type"]=="modifier":
            modifier_price = item["price_excl_taxes"]
        else:
            modifier_price = 0

        # Convert to float here to prevent HY104 on DB insert
        item.update({
            "adjusted_price": adjusted,
            "item_unit_price": item_unit_price,
            "cgst_percent": cgst_pct,
            "cgst_amount": cgst_amt,
            "sgst_percent": sgst_pct,
            "sgst_amount": sgst_amt,
            "gross_price": gross,
            "modifier_price": modifier_price,
            "deal_mod_size_group": item["deal_mod_size_group"],
            "deal_mod_size_index": item["deal_mod_size_index"],

        })
        adjusted_items.append(item)

    return adjusted_items


async def get_item_add_ons(
    db: AsyncSession,
    item_code,
):
    try:
        stmt = select(ItemAddOns).where(ItemAddOns.item_no == item_code)
        result = await db.execute(stmt)
        all_add_ons = result.scalars().all()

        # Manually construct a list of dictionaries
        add_ons_list = []
        for add_on in all_add_ons:
            add_on_dict = {
                "type": add_on.type,
                "item_no": add_on.item_no,
                "addon_no": add_on.addon_no,
                "addon_description": add_on.addon_description,
                "addon_price_excl_taxes": float(add_on.addon_price_excl_taxes),
                "last_date_modified": (
                    add_on.last_date_modified.isoformat()
                    if add_on.last_date_modified
                    else None
                ),
                "last_modified_by": add_on.last_modified_by,
            }
            add_ons_list.append(add_on_dict)

        return add_ons_list
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Internal Server Error {e}")


async def total_of_cart(unqiue_no: str, db: AsyncSession):
    stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unqiue_no
    )
    stmt_result = await db.execute(stmt)
    all_sales_entry = stmt_result.scalars().all()

    if not all_sales_entry:
        raise HTTPException(
            status_code=404, detail="No entries found for the given unique number."
        )

    total_net_amount = Decimal(0)
    total_gross_amount = Decimal(0)
    total_cgst_amount = Decimal(0)
    total_sgst_amount = Decimal(0)
    total_total_amount = Decimal(0)

    response_data = []

    for item in all_sales_entry:
        total_net_amount += item.net_amount or Decimal(0)
        total_gross_amount += item.gross_amount or Decimal(0)
        total_cgst_amount += item.cgst_amount or Decimal(0)
        total_sgst_amount += item.sgst_amount or Decimal(0)
        total_total_amount += item.total_amount or Decimal(0)

        # response_data.append({
        #     "unique_number": item.unique_number,
        #     "line_no": item.line_no,
        #     "item_code": item.item_code,
        #     "item_description": item.item_description,
        #     "item_unit_price": float(item.item_unit_price or 0),
        #     "item_quantity": item.item_quantity,
        #     "cgst_percent": float(item.cgst_percent or 0),
        #     "cgst_amount": float(item.cgst_amount or 0),
        #     "sgst_percent": float(item.sgst_percent or 0),
        #     "sgst_amount": float(item.sgst_amount or 0),
        #     "deal_no": item.deal_no,
        #     "deal_line_no": item.deal_line_no,
        #     "item_modifier": item.item_modifier,
        #     "time": item.time,
        #     "net_amount": float(item.net_amount or 0),
        #     "gross_amount": float(item.gross_amount or 0),
        #     "total_amount": float(item.total_amount or 0),
        #     "type": "add_on" if item.add_on_no else "normal"
        # })

    return {
        "status": True,
        "message": "Cart totals retrieved successfully.",
        # "data": response_data,
        # "totals": {
        "net_amount_total": float(total_net_amount),
        "gross_amount_total": float(total_gross_amount),
        "cgst_amount_total": float(total_cgst_amount),
        "sgst_amount_total": float(total_sgst_amount),
        "total_amount_total": float(total_total_amount),
        # }
    }


async def capture_void_transaction_reason(
    unique_number: str,
    reason_text: str,
    employee_code: str,
    mac_id: str,
    db: AsyncSession,
) -> None:
    """
    Inserts or updates a reason log for a voided transaction.
    """

    type_value = "Void Transaction"
    line_no = 0
    manager_code = None
    now = datetime.now(pytz.timezone("Asia/Kolkata"))

    # Optional: Validate that the transaction exists
    # (skip if already validated earlier in the endpoint)

    # Check if a reason already exists
    stmt = select(TransactionReasonLog).where(
        TransactionReasonLog.unique_number == unique_number,
        TransactionReasonLog.line_no == line_no,
        TransactionReasonLog.type == type_value,
    )
    result = await db.execute(stmt)
    existing = result.scalar_one_or_none()

    if existing:
        # Update existing reason
        await db.execute(
            update(TransactionReasonLog)
            .where(
                TransactionReasonLog.unique_number == unique_number,
                TransactionReasonLog.line_no == line_no,
                TransactionReasonLog.type == type_value,
            )
            .values(
                reason_text=reason_text,
                employee_code=employee_code,
                manager_code=manager_code,
                pos_terminal=mac_id,
                date=now.date(),
                time=now.strftime("%H:%M:%S"),
            )
        )
    else:
        # Insert new reason
        new_reason = TransactionReasonLog(
            unique_number=unique_number,
            line_no=line_no,
            type=type_value,
            reason_text=reason_text,
            employee_code=employee_code,
            manager_code=manager_code,
            pos_terminal=mac_id,
            date=now.date(),
            time=now.strftime("%H:%M:%S"),
        )
        db.add(new_reason)

    await db.commit()


async def get_payment_entries_by_transaction(
    unique_number: str, db: AsyncSession
) -> List[dict]:
    stmt = (
        select(TransactionPaymentEntryPosBilling)
        .where(
            TransactionPaymentEntryPosBilling.unique_number == unique_number,
            TransactionPaymentEntryPosBilling.change_back == False,
            TransactionPaymentEntryPosBilling.status != "voided",
        )
        .order_by(TransactionPaymentEntryPosBilling.line_no)
    )

    result = await db.execute(stmt)
    payment_entries = result.scalars().all()

    return [
        {
            "unique_number": entry.unique_number,
            "line_no": entry.line_no,
            "receipt_no": entry.receipt_no,
            "bill_no": entry.bill_no,
            "store_code": entry.store_code,
            "pos_terminal_no": entry.pos_terminal_no,
            "pos_terminal_no_created_on": entry.pos_terminal_no_created_on,
            "billing_end_date": entry.billing_end_date,
            "time": entry.time.isoformat() if entry.time else None,
            "employee_code": entry.employee_code,
            "tender_code": entry.tender_code,
            "tender_name": entry.tender_name,
            "payment": float(entry.payment),
            "change_back": entry.change_back,
            "adv_voucher_unique_no": entry.coupon_unique_number if entry.coupon_unique_number else None,
        }
        for entry in payment_entries
    ]


async def get_store_config(db: AsyncSession, store_id: Optional[int] = None) -> dict:
    stmt = (
        select(StoreMaster).where(StoreMaster.store_code == store_id)
        if store_id
        else select(StoreMaster)
    )
    result = await db.execute(stmt)
    store = result.scalar_one_or_none()
    if not store:
        raise HTTPException(status_code=404, detail="Store configuration not found")

    return {
        "min_till_amount": store.min_till_amount or 0,
        "max_till_amount": store.max_till_amount or 0,
        "min_cash_pull": store.min_cash_pull or 0,
        "till_assign_amount": store.till_assign_amount or 0,
        "access_key": store.access_key,
        "store_key": store.store_key
    }


async def get_scrap_validation(db: AsyncSession, unique_no: str):
    # print("Called this function")
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    sales_entries = await db.execute(sales_entries_stmt)
    existing_items = sales_entries.scalars().all()

    # 3. If there are existing items, check if any are scrap items
    if existing_items:
        for item in existing_items:
            # Get item details from ItemMaster
            item_stmt = select(ItemMaster).where(
                ItemMaster.item_no == item.item_code,
            )
            item_result = await db.execute(item_stmt)
            item_details = item_result.scalar_one_or_none()

            if not item_details:
                raise HTTPException(
                    status_code=404,
                    detail=f"Item {item.item_code} not found in master data",
                )
            # Check if any existing item is a scrap item
            if item_details.pos_menu_category == "SCRAP":

                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot add new items. A Scrap transaction is pending. Please void or complete the Scrap transaction first.",
                )


async def fetch_default_addons_items(
    addon_no: str, store_code: str, channel: str, reference_value, db: AsyncSession
) -> dict:
    # Step 1: Get DealLines for the deal
    stmt = select(DealLine).where(DealLine.deal_no == addon_no)
    result = await db.execute(stmt)
    deal_lines = result.scalars().all()

    if not deal_lines:
        raise HTTPException(status_code=404, detail="No such deal found")

    default_items = []

    for line in deal_lines:
        hierarchy_type = (line.item_hierarchy or "").strip().lower()

        if hierarchy_type == "item":
            # Fetch full item details including price
            item_details = await get_item_details_with_price(
                store_code=store_code,
                item_no=line.hierarchy_id,
                channel=channel,
                # typee='Item',
                db=db,
            )

            default_items.append(
                {
                    "type": "item",
                    "item_id": line.hierarchy_id,
                    "description": line.hierarchy_description,
                    "min_qty": line.item_min_qty,
                    "max_qty": line.item_max_qty,
                    "line_no": line.line_no,
                    **item_details,
                }
            )

        elif hierarchy_type == "item modifier":
            # Fetch default modifiers for this group
            mod_stmt = select(DealModifiers).where(
                DealModifiers.deal_no == addon_no,
                DealModifiers.modifier_no == line.hierarchy_id,
                DealModifiers.default_selection == 1,
            )
            mod_result = await db.execute(mod_stmt)
            matching_modifiers = mod_result.scalars().all()

            for mod in matching_modifiers:
                item_details = await get_item_details_with_price(
                    store_code=store_code,
                    item_no=mod.item_no,
                    channel=channel,
                    # typee='Itme',
                    db=db,
                )

                default_items.append(
                    {
                        "type": "modifier",
                        "item_id": mod.item_no,
                        "description": line.hierarchy_description,
                        "min_qty": line.item_min_qty,
                        "max_qty": line.item_max_qty,
                        "price_excl_taxes": float(mod.modifier_price_excl_taxes),
                        "line_no": line.line_no,
                        "modifier_id": mod.modifier_no,
                        **item_details,
                    }
                )
    # Step 2: Get deal price from DealHeader
    store_price = await get_store_pricing_item(
        store_code=store_code, addon_no=addon_no, channel=channel, db=db
    )

    # header_stmt = select(StorePriceMaster).where(
    #     StorePriceMaster.item_no == addon_no,
    #     StorePriceMaster.store_code == store_code,
    #     StorePriceMaster.type == 'Item',
    #     StorePriceMaster.channel.in_([channel, "All"]))
    # header_result = await db.execute(header_stmt)
    # deal_header = header_result.scalar_one_or_none()

    if not store_price:
        raise HTTPException(status_code=404, detail="Deal header not found")

    deal_price = float(store_price.price_excl_taxes)
    cgst_percent = 2.5
    sgst_percent = 2.5
    cgst_amount = round((cgst_percent / 100) * deal_price, 2)
    sgst_amount = round((sgst_percent / 100) * deal_price, 2)
    # print("default_items", default_items)
    # print("reference_value", reference_value)
    # print("addon_no", addon_no)
    # try:
    #     get_addon_desc = select(ItemAddOns).where(
    #         ItemAddOns.item_no == reference_value, ItemAddOns.addon_no == addon_no
    #     )
    #     get_addon_result = await db.execute(get_addon_desc)
    #     get_addon_entry = get_addon_result.scalar_one_or_none()
    # except:
    #     raise HTTPException(status_code=404, detail="Addon not found")

    return {
        "deal_no": addon_no,
        "addon_no": addon_no,
        "price_excl_taxes": deal_price,
        # "description": (
        #     get_addon_entry.addon_description
        #     if get_addon_entry.addon_description
        #     else " "
        # ),
        "cgst_percent": cgst_percent,
        "cgst_amount": cgst_amount,
        "sgst_percent": sgst_percent,
        "sgst_amount": sgst_amount,
        "default_items": default_items,
        "multiple_row": True,
    }


async def get_store_pricing_item(
    store_code: str,
    addon_no: str,
    channel: str,
    db: AsyncSession,
):
    """
    Fetch the latest store pricing entry for a given addon item, based on
    store code, channel (or 'All'), and type 'Item'.
    """

    # print("inside the store pricing")
    # print("store_code", store_code)
    # print("addon_no", addon_no)
    # print("channel", channel)
    try:
        subquery = (
            select(func.max(StorePriceMaster.starting_date).label("max_date"))
            .where(
                StorePriceMaster.store_code == store_code,
                StorePriceMaster.item_no == addon_no,
                StorePriceMaster.channel.in_([channel]),
                # StorePriceMaster.type == typee,
            )
            .scalar_subquery()
        )

        stmt_price = (
            select(StorePriceMaster)
            .where(
                StorePriceMaster.store_code == store_code,
                StorePriceMaster.item_no == addon_no,
                StorePriceMaster.channel.in_([channel]),
                # StorePriceMaster.type == typee,
                StorePriceMaster.starting_date == subquery,
            )
            .limit(1)
        )

        store_pricing_result = await db.execute(stmt_price)
        store_pricing_entry = store_pricing_result.scalars().first()
        if not store_pricing_entry:
            raise HTTPException(status_code=404, detail="Store Pricing not found. ")
        return store_pricing_entry
    except SQLAlchemyError as e:
        # Optional: Log the exception using a logger here
        raise HTTPException(
            status_code=500, detail=f"Database error occurred: {str(e)}"
        )


async def get_addon_details(
    addon_no: str, store_code: str, channel: str, reference_value: str, db: AsyncSession
) -> dict:
    """
    Combined function to handle both deal-based addons and regular addons.
    First checks if addon exists in deal tables, if not falls back to ItemAddOns.

    Args:
        addon_no (str): The addon number to look up
        store_code (str): Store code for pricing
        channel (str): Channel for pricing
        reference_value (str): Reference item number
        db (AsyncSession): Database session

    Returns:
        dict: Addon details with pricing and tax information
    """
    # First check if this is a deal-based addon
    deal_line_stmt = select(DealLine).where(DealLine.deal_no == addon_no)
    deal_line_result = await db.execute(deal_line_stmt)
    deal_line = deal_line_result.first()
    # print("reference_value ---------------", reference_value)

    if deal_line:
        # This is a deal-based addon, use fetch_default_addons_items logic
        return await fetch_default_addons_items(
            addon_no=addon_no,
            store_code=store_code,
            channel=channel,
            reference_value=reference_value,
            db=db,
        )

    # If not found in deal tables, check ItemAddOns
    addon_stmt = select(ItemAddOns).where(
        ItemAddOns.item_no == reference_value, ItemAddOns.addon_no == addon_no
    )
    addon_result = await db.execute(addon_stmt)
    addon = addon_result.scalar_one_or_none()

    if not addon:
        raise HTTPException(
            status_code=404, detail="Addon not found for provided reference."
        )

    # Get pricing from StorePriceMaster
    store_pricing_entry = await get_store_pricing_item(
        store_code=store_code, addon_no=addon_no, channel=channel, db=db
    )

    if not store_pricing_entry:
        raise HTTPException(status_code=404, detail="Store pricing not found for addon")

    base_price = Decimal(store_pricing_entry.price_excl_taxes)
    cgst_percent = Decimal("2.5")
    sgst_percent = Decimal("2.5")
    cgst_amount = round(base_price * cgst_percent / 100, 2)
    sgst_amount = round(base_price * sgst_percent / 100, 2)

    return {
        "addon_no": addon.addon_no,
        "description": addon.addon_description,
        "price_excl_taxes": float(base_price),
        "type": addon.type,
        "reference": addon.item_no,
        "cgst_percent": float(cgst_percent),
        "cgst_amount": float(cgst_amount),
        "sgst_percent": float(sgst_percent),
        "sgst_amount": float(sgst_amount),
        "multiple_row": False,
    }


async def fetch_employee_meal(db: AsyncSession, unique_no: str, employee_code: Optional[str] = None):

    stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == unique_no
    )
    result = await db.execute(stmt)
    entries = result.scalar_one_or_none()
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")
    max_employee_meal_count =await get_billing_date(db)

    # Employee meal count validation
    # employee_meal_limit = int(GLOBAL_VARIABLES.get("employee_meal_count", 3))
    employee_meal_limit = max_employee_meal_count.get("employee_meal_count")
    if employee_code:
        employee_code = employee_code
    else:
        employee_code = entries.employee_code
    today = datetime.now(pytz.timezone("Asia/Kolkata")).date()

    # # 2. Get unique deals from sales entry
    pos_billing_deals_stmt = (
        select(TransactionSalesEntryPosBilling.deal_no)
        .where(
            TransactionSalesEntryPosBilling.unique_number == unique_no,
            TransactionSalesEntryPosBilling.status != "voided",
            TransactionSalesEntryPosBilling.deal_no.isnot(None),
            TransactionSalesEntryPosBilling.employee_code == employee_code
        )
        .distinct()
    )
    pos_billing_result = await db.execute(pos_billing_deals_stmt)
    pos_billing_deals = {row[0] for row in pos_billing_result.fetchall()}

    # 2. Get deal_no from TransactionSalesEntry
    sales_entry_deals_stmt = (
        select(TransactionSalesEntry.deal_no)
        .where(
            TransactionSalesEntry.unique_number == unique_no,
            TransactionSalesEntry.status != "voided",
            TransactionSalesEntry.deal_no.isnot(None),
            TransactionSalesEntry.employee_code == employee_code
        )
        .distinct()
    )
    sales_entry_result = await db.execute(sales_entry_deals_stmt)
    sales_entry_deals = {row[0] for row in sales_entry_result.fetchall()}

    # 3. Combine both deal sets
    unique_deal_nos = pos_billing_deals.union(sales_entry_deals)

    # Check if any deal in the cart is an employee meal
    employee_meal_deal_nos = set()

    for deal_no in unique_deal_nos:
        deal_header_stmt = select(DealHeader).where(DealHeader.deal_no == deal_no)
        deal_result = await db.execute(deal_header_stmt)
        deal_entry = deal_result.scalar_one_or_none()
        if deal_entry and deal_entry.is_employee_meal:
            employee_meal_deal_nos.add(deal_no)

    # 2. Enforce meal count validation only if such deals exist
    if employee_meal_deal_nos:
        # Count in TransactionSalesEntryPosBilling for employee meal deals
        pos_billing_deal_count_stmt = select(
            func.count(
                func.distinct(
                    cast(TransactionSalesEntryPosBilling.deal_no, String)
                    + "-"
                    + cast(TransactionSalesEntryPosBilling.deal_line_no, String)
                )
            )
        ).where(
            TransactionSalesEntryPosBilling.employee_code == employee_code,
            TransactionSalesEntryPosBilling.status != "voided",
            TransactionSalesEntryPosBilling.deal_no.in_(employee_meal_deal_nos),
            TransactionSalesEntryPosBilling.deal_no.isnot(None),
            TransactionSalesEntryPosBilling.deal_line_no.isnot(None),
        )
        pos_billing_count = (
            await db.execute(pos_billing_deal_count_stmt)
        ).scalar() or 0

        # Count in TransactionSalesEntry for employee meal deals
        sales_entry_deal_count_stmt = select(
            func.count(
                func.distinct(
                    cast(TransactionSalesEntry.deal_no, String)
                    + "-"
                    + cast(TransactionSalesEntry.deal_line_no, String)
                )
            )
        ).where(
            TransactionSalesEntry.employee_code == employee_code,
            TransactionSalesEntry.status != "voided",
            TransactionSalesEntry.deal_no.in_(employee_meal_deal_nos),
            TransactionSalesEntry.deal_no.isnot(None),
            TransactionSalesEntry.deal_line_no.isnot(None),
        )
        sales_entry_count = (
            await db.execute(sales_entry_deal_count_stmt)
        ).scalar() or 0
        total_meal_count = pos_billing_count + sales_entry_count
        # print("Employee meal deals used already:", total_meal_count)

        if total_meal_count >= employee_meal_limit:
            raise HTTPException(
                status_code=400,
                detail=f"Employee Can avail upto {employee_meal_limit} employee meals",
            )

async def notemployee_meal(db: AsyncSession, unique_no: str):
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    sales_entries = await db.execute(sales_entries_stmt)
    existing_items = sales_entries.scalars().all()

    # 3. If there are existing items, check if any are scrap items
    if existing_items:
        for item in existing_items:
            # Get item details from ItemMaster
            deal_header = select(DealHeader).where(DealHeader.deal_no == item.deal_no)
            deal_result = await db.execute(deal_header)
            deal_entry = deal_result.scalar_one_or_none()
            # Check if any existing item is a scrap item
            if deal_entry:
                if deal_entry.is_employee_meal:
                    pass
            else:
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot add EMployee Meal. Please void or complete the transaction first.",
                )


async def get_employeemeal_validation(db: AsyncSession, unique_no: str):
    # print("Called this function")
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    sales_entries = await db.execute(sales_entries_stmt)
    existing_items = sales_entries.scalars().all()

    # 3. If there are existing items, check if any are scrap items
    if existing_items:
        for item in existing_items:
            # Get item details from ItemMaster
            item_stmt = select(ItemMaster).where(
                ItemMaster.item_no == item.item_code,
            )
            item_result = await db.execute(item_stmt)
            item_details = item_result.scalar_one_or_none()

            if not item_details:
                raise HTTPException(
                    status_code=404,
                    detail=f"Item {item.item_code} not found in master data",
                )
            # Check if any existing item is a scrap item
            if item_details.pos_menu_category == "EMPLOYEE MEAL":
                raise HTTPException(
                    status_code=400,
                    detail=f"Cannot add new items. A Employee Meal transaction is pending. Please void or complete the Employee Meal transaction first.",
                )
  # Assuming your global config file
async def update_coupon_entries(
    unique_no: str,
    db: AsyncSession,
):
    entries = await get_transaction_header(db, unique_no)
    # if not entries:
    #         raise HTTPException(status_code=404, detail="Transaction not found")
    # Step 1: Get all coupon-related tender IDs
    print(1.1)
    stmt = select(TenderMaster).where(
        TenderMaster.pop_up_type.ilike('%coupon%'),
        TenderMaster.active_on_pos == 1,
    )
    print(1.2)
    result = await db.execute(stmt)
    print(1.3)
    tender_ids = [t.tender_id for t in result.scalars().all()]
    print("tender_ids", tender_ids)
    print(1.4)

    # Step 2: Find matching payment entries
    if tender_ids:
        print(1.5)
        stmt = select(TransactionPaymentEntryPosBilling).where(
            TransactionPaymentEntryPosBilling.tender_code.in_(tender_ids),
            TransactionPaymentEntryPosBilling.status == 'sales',
            TransactionPaymentEntryPosBilling.unique_number == unique_no
        )
        print(1.6)
        result = await db.execute(stmt)
        print(1.7)
        payment_entries = result.scalars().all()
        
    else:
        print(1.8)
        payment_entries = []
    print("payment_entries", payment_entries)
    billing_date = await get_billing_date(db)
    print(1.9)

    # Step 3: Process found entries
    print(1.9)
    if payment_entries:
        print(2.0)
        print(f"Found {len(payment_entries)} coupon-related payment entries.")

        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        print(2.1)
        today = now.date()
        
        try:
            for entry in payment_entries:
                print("unique_numeber", entry.unique_number)
                print(2.2)
                coupon_stmt = select(CouponMaster).where(
                    CouponMaster.issued_unique_no == entry.coupon_unique_number,
                    CouponMaster.status.in_(["redeemed-in-progress", "active"])
                )
                print(2.3)
                result = await db.execute(coupon_stmt)
                coupon_entry = result.scalar_one_or_none()
                # print("coupon_entry",coupon_entry)

                print(2.5)
                if coupon_entry:
                    print(2.6)
                    print(f"Redeeming local coupon: {entry.coupon_unique_number}")
                    coupon_entry.status = 'redeemed'
                    coupon_entry.redemption_store_code = coupon_entry.issued_store_code
                    coupon_entry.redemption_unique_number = unique_no
                    coupon_entry.redemption_date = billing_date.get("billing_date")
                    coupon_entry.redemption = True
                    db.add(coupon_entry)
                    print(2.7)

            await db.commit()
        except:
            print("error in update coupon ")
        print(2.8)
        print("All local coupon updates committed successfully.")

    else:
        print("No coupon entries found in POS. Checking discount records...")
        from master_management.models import TransactionDiscountRecords
        from .schema import UpdateUniqueNumberCM
        from datetime import date

        # Step 4: Fallback to Discount Records
        fetch_stmt = select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number == unique_no,
            TransactionDiscountRecords.is_active == True,
        )
        print(2.9)
        fetch_result = await db.execute(fetch_stmt)
        discount_record = fetch_result.scalar_one_or_none()
        print(3.0)

        if discount_record:
            coupon_code = discount_record.coupon_Master_Id
            print(f"Attempting to update coupon {coupon_code} in HO...")

            today = date.today()

            stmt = select(CouponMaster).where(
                CouponMaster.coupon_no == discount_record.coupon_Master_Id,
                # CouponMaster.issued_store_code == store_code,
                CouponMaster.status == 'redeemed-in-progress',
                CouponMaster.expiry_date >= today,
            )
            result = await db.execute(stmt)
            coupon_entry = result.scalars().first()

            if coupon_entry:
                    
                coupon_entry.status = 'redeemed'
                coupon_entry.redemption_store_code=entries.store_code
                coupon_entry.redemption_unique_number=unique_no
                coupon_entry.redemption_date=billing_date.get("billing_date")
                coupon_entry.redemption=True
                db.add(coupon_entry)
                await db.commit()
            else:
                
                update_model = UpdateUniqueNumberCM(
                    unique_no=unique_no,
                    coupon_code=coupon_code,
                    store_code=GLOBAL_VARIABLES.get("store_code"),
                    billing_date=billing_date.get("billing_date").strftime("%Y-%m-%d")
                )
                try:
                    HO_API_URL = "http://192.168.10.81:8000"  # Consider making this configurable
                    async with httpx.AsyncClient() as client:
                        response = await client.post(
                            f"{HO_API_URL}/update-employee-coupon-ho/",
                            json=update_model.model_dump()
                        )
                        if response.status_code == 200:
                            print(f"Coupon {coupon_code} updated in HO successfully.")
                        else:
                            print(f"HO update failed with status {response.text}")
                            # raise Exception(f"HO Error: {response.text}")
                except Exception as e:
                    print(f"HO API call failed: {e}")
                    # raise HTTPException(
                    #     status_code=404,
                    #     detail=f"Coupon {coupon_code} not found in POS or HO."
                    # )
        else:
            print("No valid discount record found for coupon fallback.")

    # return {"message": "Coupon update process completed."}



async def calculate_amounts_corporate_coupon(unit_price, cgst_percent, sgst_percent):
    """
    Calculate net_amount, cgst_amount, sgst_amount, gross_amount, total_amount, and related values
    based on unit price, quantity, and tax percentages.
    """

    def to_decimal(value):
        if value is None:
            return Decimal("0.00")
        try:
            return Decimal(str(value))
        except (InvalidOperation, ValueError):
            return Decimal("0.00")

    # Convert and round inputs
    item_unit_price = to_decimal(unit_price).quantize(
        Decimal("0.00000000000000000001"),  # 20 decimal places
        rounding=ROUND_DOWN
    )
    unit_price = to_decimal(unit_price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # quantity = int(item_quantity)
    cgst_percent = to_decimal(cgst_percent)
    sgst_percent = to_decimal(sgst_percent)

    # Calculate net amount
    net_amount = unit_price
    net_amount_round = net_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Calculate tax amounts
    cgst_amount = (net_amount * cgst_percent / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    sgst_amount = (net_amount * sgst_percent / Decimal("100")).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Combined tax
    actual_tax_amount = cgst_amount + sgst_amount
    round_tax_amount = actual_tax_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Gross amount
    gross_amount = net_amount + actual_tax_amount
    gross_amount_round = gross_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Total amount (same as gross here unless you have additional logic)
    # total_amount = (net_amount).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Rounding difference
    rounding_difference = (gross_amount - gross_amount_round).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    return {
        "unit_price": unit_price,
        "item_unit_price": item_unit_price,
        "net_amount": net_amount_round,
        "cgst_amount": cgst_amount,
        "sgst_amount": sgst_amount,
        "gross_amount": gross_amount_round,
        # "total_amount": total_amount,
        "actual_tax_amount": actual_tax_amount,
        "round_tax_amount": round_tax_amount,
        "net_amount_round": net_amount_round,
        "rounding_diffreance": rounding_difference,
        "gross_amount_round": gross_amount_round
    }


async def apply_corporate_coupon_if_exists(unique_no: str, db: AsyncSession):
    """
    If a corporate coupon is applied to this transaction, re-apply the discount logic to all sales entries.
    Call this after any cart modification (add/update/remove item/deal/quantity).
    """
    # from pos_central.models import CouponMaster, TransactionSalesEntryPosBilling
    # from sqlalchemy import select, func
    # from decimal import Decimal, ROUND_HALF_UP
    # import datetime
    # import pytz

    # 1. Check for active corporate coupon for this transaction
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    today = now.date()
    coupon_stmt = select(CouponMaster).where(
        CouponMaster.issued_unique_no == unique_no,
        CouponMaster.status == 'active',
        CouponMaster.expiry_date >= today,
        CouponMaster.coupon_type.in_(["percentage", "amount"]),
    )
    coupon_result = await db.execute(coupon_stmt)
    coupon_entry = coupon_result.scalar_one_or_none()
    if not coupon_entry:
        print("no active coupon here")
        return  # No active corporate coupon, nothing to do

    # 2. Get all non-voided sales entries for this transaction
    pos_sales_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided"
    )
    pos_sales_entry_result = await db.execute(pos_sales_stmt)
    pos_sales_entry = pos_sales_entry_result.scalars().all()
    if not pos_sales_entry:
        return  # No items to update

    # 3. Calculate total net amount
    total_amount_sum = sum(Decimal(entry.net_amount or 0) for entry in pos_sales_entry)
    # if not total_amount_sum or (coupon_entry.min_bill_value and total_amount_sum < coupon_entry.min_bill_value):
    #     return  # Bill value not enough for coupon

    # 4. Calculate discount
    cap_amount = coupon_entry.coupon_cap or Decimal("0")
    if coupon_entry.coupon_type == 'percentage':
        coupon_percentage = Decimal(coupon_entry.coupon_cap_percentage or 0) / Decimal("100")
        discount_in_percentage = coupon_percentage * total_amount_sum
        min_discount_applied = min(discount_in_percentage, cap_amount)
    else:
        min_discount_applied = Decimal(coupon_entry.amount or 0)

    if not min_discount_applied or min_discount_applied <= 0:
        return

    print("min_discount_applied", min_discount_applied)

    ratio = min_discount_applied / total_amount_sum

    # 5. Apply discount proportionally to all items
    for entry in pos_sales_entry:
        # Calculate new net amount after discount
        amount = Decimal(entry.net_amount or 0) * (Decimal("1") - ratio)
        total_amount = amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        # Recalculate all amounts using the helper
        corporate_amounts = await calculate_amounts_corporate_coupon(
            total_amount, entry.cgst_percent, entry.sgst_percent
        )
        entry.net_amount = corporate_amounts["net_amount"]
        entry.gross_amount = corporate_amounts["gross_amount"]
        entry.cgst_amount = corporate_amounts["cgst_amount"]
        entry.sgst_amount = corporate_amounts["sgst_amount"]
        entry.total_amount = corporate_amounts["gross_amount"]  # or net_amount if that's your logic
        entry.round_gross_amount = corporate_amounts["gross_amount_round"]
        entry.round_tax_amount = corporate_amounts["round_tax_amount"]
        entry.actual_tax_amount = corporate_amounts["actual_tax_amount"]
        entry.rounding = corporate_amounts["rounding_diffreance"]
        entry.roundvalue_post_disc = corporate_amounts["net_amount_round"]
        db.add(entry)
    await db.commit()
    # Optionally refresh entries if needed
    # for entry in pos_sales_entry:
    #     await db.refresh(entry)
    return


from cryptography.fernet import Fernet

# Generate a key (do this once and store it securely)
# key = Fernet.generate_key()
# print(key.decode())  # Save this key securely

# Use your saved key here
 # Replace with your actual key
key = GLOBAL_VARIABLES.get('key')
fernet = Fernet(key.encode())

def encrypt_data(phone_number: str) -> str:
    return fernet.encrypt(phone_number.encode()).decode()

def decrypt_data(token: str) -> str:
    return fernet.decrypt(token.encode()).decode()


async def log_manager_action(
    db: AsyncSession,
    manager_code: Optional[str],
    manager_name: Optional[str],
    store_code: Optional[str],
    unique_number: Optional[str] = None,
    line_no: Optional[str] = None,
    item_code: Optional[str] = None,
    deal_no: Optional[str] = None,
    # existing flags (backward compatible)
    void_line: bool = False,
    void_transaction: bool = False,
    void_payment: bool = False,
    apply_coupon: bool = False,
    apply_discount: bool = False,
    void_add_on: bool = False,
    void_deal: bool = False,
    add_scrap: bool = False,
    add_employee_meal: bool = False,
    create_birthday_coupon: bool = False,
    apply_ee: bool = False,
    void_transaction_dispatcher: bool = False,
    sos_item: bool = False,
    till_assign: bool = False,
    till_close: bool = False,
    user_id: Optional[str] = None,
    mac_id: Optional[str] = None,
    # 🔹 new flexible option
    extra_actions: Optional[dict] = None,
):
    """Logs a manager action with optional flags or dynamic extra actions."""

    now = datetime.now()
    login_date = now.date()
    login_time = now.time()


    store_code = await db.scalar(select(StoreMaster.store_code))

    # 🔹 Define a mapping for standard flags
    FLAG_REASON_MAP = {
        "void_line": f"Voided line transaction: Line No. {line_no}, Item Code: {item_code}",
        "void_transaction": f"Voided entire transaction: Unique Number {unique_number}",
        "void_payment": f"Voided payment: Line No. {line_no}",
        "apply_coupon": f"Applied coupon: Coupon Code {item_code}",
        "apply_discount": f"Applied discount to cart: Discount Code {item_code}",
        "void_add_on": f"Voided add-on: Add-on No. {item_code}",
        "void_deal": f"Voided deal item: Deal No. {deal_no}",
        "add_scrap": f"Added scrap item to cart: Item Code {item_code}",
        "add_employee_meal": f"Added employee meal to cart: Item Code {item_code}",
        "create_birthday_coupon": "Created Advance voucher",
        "apply_ee": f"Applied employee empowerment: Item Code {item_code}",
        "void_transaction_dispatcher": f"Void Transaction For Dispatcher: Unique Number {unique_number}",
        "sos_item": f"Sos item is added to the cart: Item Code {item_code}",
        "till_assign": f"Till assigned to user {user_id} with MAC ID {mac_id}",
        "till_close": f"Till unassigned to user {user_id} with MAC ID {mac_id}",
    }

    # Build reasons
    reasons = []

    # 🔹 Check all existing boolean flags dynamically
    for flag, message in FLAG_REASON_MAP.items():
        if locals().get(flag):  # check if the flag is True
            reasons.append(message)

    # 🔹 Handle new dynamic actions
    if extra_actions:
        for action, description in extra_actions.items():
            reasons.append(f"{action}: {description}")

    reason_str = " | ".join(reasons) if reasons else "Action Not Specified"

    # Save log
    log_entry = ManagerActionLog(
        unique_number=unique_number,
        manager_code=manager_code,
        manager_name=manager_name,
        login_date=login_date,
        login_time=login_time,
        line_no=line_no if line_no else None,
        reason=reason_str,
        store_code=store_code,
    )

    db.add(log_entry)
    await db.commit()
    await db.refresh(log_entry)

    # Fetch latest log (for confirmation)
    result = await db.execute(
        select(ManagerActionLog)
        .order_by(desc(ManagerActionLog.login_date), desc(ManagerActionLog.login_time))
        .limit(1)
    )
    latest_log = result.scalar_one_or_none()

    return latest_log


async def get_billing_date(db: AsyncSession) -> dict:
    stmt = select(StoreMaster)
    result = await db.execute(stmt)
    store = result.scalars().first()

    billing_date = store.business_date if store and store.business_date else None

    return {
        "billing_date": billing_date,
        "employee_meal_count": store.max_employee_meals,
        "store_code": store.store_code,
        "print_max_count": store.max_print_count
        }



async def calculate_and_update_pos_header_billing_advance_voucher(
    db: AsyncSession,
    unique_no: Optional[str] =None,

) -> dict:
    """
    Aggregates all sales entries for a transaction, updates the transaction header with totals,
    and returns a summary for the API response. Designed for reuse in any context where
    recalculation of the POS header is needed.
    """

    # 1. Fetch all non-voided sales entries for the transaction
    stmt = select(
        TransactionSalesEntry.item_quantity,
        TransactionSalesEntry.item_code,
        TransactionSalesEntry.line_no,
        TransactionSalesEntry.net_amount,
        TransactionSalesEntry.cgst_amount,
        TransactionSalesEntry.sgst_amount,
        TransactionSalesEntry.gross_amount,
        TransactionSalesEntry.rounded_discount,
        TransactionSalesEntry.roundvalue_post_disc,
        TransactionSalesEntry.actual_tax_amount,
        TransactionSalesEntry.round_tax_amount,
        TransactionSalesEntry.round_gross_amount,
        TransactionSalesEntry.total_amount,
        TransactionSalesEntry.employee_code,
    ).where(
        TransactionSalesEntry.unique_number == unique_no,
        TransactionSalesEntry.status != "voided",
    )
    result = await db.execute(stmt)
    sales_entries = result.all()

    if not sales_entries:
        raise HTTPException(
            status_code=404, detail="No sales entries found for this transaction"
        )

    # 2. Initialize totals for aggregation
    total_quantity = 0
    total_items = 0
    total_net_amount = Decimal("0")
    total_cgst = Decimal("0")
    total_sgst = Decimal("0")
    total_gross = Decimal("0")
    total_rounded_discount = Decimal("0")
    total_roundvalue_post_disc = Decimal("0")
    total_round_tax_amount = Decimal("0")
    total_actual_tax_amount = Decimal("0")
    total_round_gross_amount = Decimal("0")
    _total_amount = Decimal("0")

    # 3. Track unique items for item count
    unique_items = set()

    # 4. Aggregate all sales entry values
    for (
        item_quantity,
        item_code,
        line_no,
        net_amount,
        cgst_amount,
        sgst_amount,
        gross_amount,
        rounded_discount,
        roundvalue_post_disc,
        actual_tax_amount,
        round_tax_amount,
        round_gross_amount,
        total_amount,
        employee_code,
    ) in sales_entries:
        # Track total item count (per item line)
        unique_items.add(item_code)
        # Sum total quantity
        total_quantity += item_quantity or 0
        total_net_amount += net_amount or Decimal("0")
        total_cgst += cgst_amount or Decimal("0")
        total_sgst += sgst_amount or Decimal("0")
        total_gross += gross_amount or Decimal("0")
        total_rounded_discount += rounded_discount or Decimal("0")
        total_roundvalue_post_disc += roundvalue_post_disc or Decimal("0")
        total_round_tax_amount += round_tax_amount or Decimal("0")
        total_actual_tax_amount += actual_tax_amount or Decimal("0")
        total_round_gross_amount += round_gross_amount or Decimal("0")
        _total_amount += total_amount or Decimal("0")
        # if not employee_code and user_id:
        #     update_stmt = (
        #         update(TransactionSalesEntryPosBilling)
        #         .where(
        #             TransactionSalesEntryPosBilling.unique_number == unique_no,
        #             TransactionSalesEntryPosBilling.line_no == line_no,
        #         )
        #         .values(employee_code=user_id)
        #     )
        #     await db.execute(update_stmt)

    total_items = len(unique_items)
    # 5. Ensure there are valid items and quantities
    if total_items == 0 or total_quantity == 0:
        raise HTTPException(
            status_code=404, detail="No sales entries found for this transaction"
        )

    # 6. Fetch the transaction header to update
    header_stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == unique_no
    )
    header_result = await db.execute(header_stmt)
    header = header_result.scalar_one_or_none()

    if not header:
        raise HTTPException(status_code=404, detail="Transaction header not found")

    current_time = datetime.now().strftime("%H:%M:%S")

    # 7. Calculate rounding difference for gross amount
    rounded_total_due = total_gross.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    rounding_difference = rounded_total_due - total_gross

    # 8. Update header fields with calculated totals
    total_discount = header.total_discount_amount or Decimal("0")
    header.total_quantity_in_bill = total_quantity
    header.total_items_in_bill = total_items
    header.total_net_amount = total_net_amount
    header.cgst_amount = total_cgst
    header.sgst_amount = total_sgst
    header.gross_amount = total_gross
    # header.time_when_payment_started = current_time
    header.payment = rounded_total_due
    header.rounding = rounding_difference
    header.rounded_discount = total_rounded_discount
    header.roundvalue_post_disc = total_roundvalue_post_disc
    header.actual_tax_amount = total_actual_tax_amount
    header.round_tax_amount = total_round_tax_amount
    header.round_gross_amount = total_round_gross_amount
    header.total_amount = _total_amount
    # if not header.mac_id:
    #     header.mac_id = mac_id
    # if not header.employee_code:
    #     header.employee_code = user_id

    await db.commit()
    await db.refresh(header)

    # 9. Fetch all payment entries for the transaction
    payment_entries = await get_payment_entries_by_transaction(unique_no, db)
    taxes = float(total_cgst) + float(total_sgst)
    total_paid_after = sum(p["payment"] for p in payment_entries)
    remaining_amount = float(
        max(
            Decimal("0.00"),
            header.gross_amount - Decimal(str(total_paid_after)),
        )
    )

    # 10. Return a summary dict for the API response
    return {
        "message": "Start Payment successfully",
        "totals": {
            "sub_total": float(total_net_amount),
            "discount": float(total_discount),
            "net_amount": float(total_net_amount),
            "taxes": taxes,
            "total_amount": round(total_gross, 2),
            "gross_amount": float(total_gross),
            "time_when_payment_started": header.time_when_payment_started,
            "item_count": header.total_items_in_bill,
            "quantity": header.total_quantity_in_bill,
            "remaining_amount": round(remaining_amount, 2),
            "rounding": float(rounding_difference),
            "payment_entries": payment_entries,
        },
    }


async def set_missing_bump_times(
    db: AsyncSession,
    *,
    now_ts: datetime | None = None,
) -> Dict[str, int]:
    """
    Fill NULL bump-time columns with *now_ts*.

    • DISPATCHER channels      → kds_dispatcher_bump_time, kds_bump_time
    • NON-DISPATCHER channels  → kds_bump_time, presenter_bump_time,
                                 order_ready_bump_time
    • DRIVE-THRU channels      → kds_drive_thru_bump_time, kds_bump_time

    A row is updated if **any** of the columns in its group is NULL.
    Returns counts per column plus a grand total.
    """
    if now_ts is None:
        now_ts = datetime.now(pytz.timezone("Asia/Kolkata"))

    totals: dict[str, int] = {}
    Model = TransactionHeaderDisplay  # alias

    # ── helper to run one column update ---------------------------------
    async def _fill(col_name: str, channels: set[str], tag: str) -> int:
        q = (
            update(Model)
            .where(
                Model.channel.in_(channels),
                getattr(Model, col_name).is_(None),
            )
            .values({col_name: now_ts})
        )
        res = await db.execute(q)
        cnt = res.rowcount or 0
        totals[tag] = cnt
        return cnt

    # ── 1. DISPATCHER ---------------------------------------------------
    for col in ("kds_dispatcher_bump_time", "kds_bump_time"):
        await _fill(col, DISPATCHER_CHANNELS, f"dispatcher_{col}")

    # ── 2. NON-DISPATCHER ----------------------------------------------
    for col in (
        "kds_bump_time",
        "presenter_bump_time",
        "order_ready_bump_time",
    ):
        await _fill(col, NON_DISPATCHER_CHANNELS, f"non_dispatcher_{col}")

    # ── 3. DRIVE-THRU ---------------------------------------------------
    for col in ("kds_drive_thru_bump_time", "kds_bump_time"):
        await _fill(col, DRIVE_THRU_CHANNELS, f"drive_thru_{col}")

    # ── commit & summary ------------------------------------------------
    await db.commit()
    totals["total_rows"] = sum(v for k, v in totals.items())
    return totals



async def reload_card(
    data: dict,
    db: AsyncSession,
    request: Request = None
):
    logger.info("=== Reload Card API called ===")
    logger.info(f"Incoming data: {data}")
    print("data", data)
    current_time = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = current_time.strftime("%H:%M:%S.%f")[:-3]
    mac_id = request.headers.get('Mac-Id') if request else None
    logger.info(f"Current time: {current_time}, MAC ID: {mac_id}")

    # Step 2: Get store info
    logger.info("Fetching store info from database...")
    get_store = await db.execute(select(StoreMaster))
    store_data = get_store.scalars().first()

    if not store_data:
        logger.error("Store not configured in database.")
        raise HTTPException(status_code=404, detail="Store not configured")

    logger.info(f"Store found: {store_data.store_code}")

    # Step 3: Prepare request payload
    payload = {
        "accessKey": store_data.access_key,
        "store_key": store_data.store_key,
        "cardNo": data.get("cardNo"),
        "PIN": data.get("PIN"),
        "amount": data.get("amount"),
        "receiptNo": "RELOAD123",
        "reqId": "REQ789",
        "setTrackData": data.get("setTrackData"),
    }

    logger.info(f"Prepared payload for ValueDesign Reload API: {payload}")

    # Step 4: Call external VD API with retry (3 attempts)
    response = None
    for attempt in range(1, 4):
        try:
            logger.info(f"Attempt {attempt}: Sending reload request...")
            async with httpx.AsyncClient(timeout=10) as client:
                response = await client.post(
                    "https://at.valuedesign.co.in/vdapi/reload/",
                    # "http://cards.vdwebapi.com/vdapi/reload/",
                    json=payload,
                )
            if response.status_code == 200:
                print(f"Reload API call successful on attempt {attempt}")
                logger.info(f"Reload API call successful on attempt {attempt}")
                break
            else:
                print(f"Attempt {attempt} failed with status {response.status_code}")
                logger.warning(f"Attempt {attempt} failed with status {response.status_code}")
        except httpx.RequestError as e:
            print(f"Attempt {attempt} failed with error: {e}")
            logger.error(f"Attempt {attempt} failed with error: {e}")

        if attempt < 3:
            await asyncio.sleep(1)

    # After 3 attempts, if still not success
    if not response or response.status_code != 200:
        print("Reload API called 3 times but not responding with 200")
        logger.error("Reload API failed after 3 attempts (non-200 response).")
        raise HTTPException(status_code=502, detail="Reload API not responding after 3 attempts")

    logger.info(f"API Response Status: {response.status_code}")

    # Step 5: Process response
    try:
        response_data = response.json() if response.status_code == 200 else {}
        logger.info(f"Raw response JSON: {response_data}")
    except Exception as e:
        logger.error(f"Error parsing response JSON: {e}")
        print("Error parsing response:", e)
        raise HTTPException(status_code=500, detail="Invalid JSON response")

    card_data = response_data[0] if isinstance(response_data, list) and response_data else {}
    logger.info(f"Processed card data: {card_data}")

    # Step 6: Convert expiry date
    expiry_date_raw = card_data.get("getExpiryDate")
    expiry_date = (
        datetime.strptime(expiry_date_raw, "%Y%m%d").strftime("%Y-%m-%d")
        if expiry_date_raw else None
    )
    logger.info(f"Converted expiry date: {expiry_date}")

    # Step 7: Log to DB
    db.add(
        ValueDesignCardActionLogs(
            unique_number=data.get("unique_no"),
            action="reload",
            store_code=store_data.store_code,
            request_timestamp=current_time,
            http_status_code=response.status_code,
            result_code=card_data.get("resultCode"),
            marketing_message=card_data.get("getMarketingMessage"),
            card_no=card_data.get("getCardNo"),
            card_status=card_data.get("getCardStatus"),
            expiry_date=expiry_date,
            balance_basic=Decimal(card_data.get("balanceBasic", "0.00")),
            balance_bonus=Decimal(card_data.get("balanceBonus", "0.00")),
            balance_total=Decimal(card_data.get("balanceTotal", "0.00")),
            bonus_given=Decimal(card_data.get("bonusGiven", "0.00")),
            bonus_withdraw=Decimal(card_data.get("bonusWithdraw", "0.00")),
            deal_no=card_data.get("dealNo"),
            receipt_no=card_data.get("receiptNo"),
            value_deposit=Decimal(card_data.get("valueDeposit", "0.00")),
            value_deposit_cancel=Decimal(card_data.get("valueDepositCancel", "0.00")),
            value_send_back=card_data.get("valueSendBack"),
            value_withdraw=Decimal(card_data.get("valueWithdraw", "0.00")),
            value_withdraw_cancel=Decimal(card_data.get("valueWithdrawCancel", "0.00")),
            number_of_coupons=card_data.get("getNumberOfCoupons")
        )
    )
    logger.info("Reload action data added to ValueDesignCardActionLogs table.")
    print("reload data added to the cart.")

    logger.info("=== Reload Card API completed successfully ===\n")
    return {"status": "logged", "card_data": card_data, "http_status": response.status_code}


async def calculate_amounts_scrap(unit_price, item_quantity, cgst_percent, sgst_percent):
    """
    Calculate net_amount, cgst_amount, sgst_amount, gross_amount, total_amount, and related values
    based on unit price, quantity, and tax percentages.
    """

    def to_decimal(value):
        if value is None:
            return Decimal("0.00")
        try:
            return Decimal(str(value))
        except (InvalidOperation, ValueError):
            return Decimal("0.00")

    # Convert and round inputs
    
    item_unit_price = to_decimal(unit_price).quantize(
        Decimal("0.00000000000000000001"),  # 20 decimal places
        rounding=ROUND_DOWN
    )
    unit_price = to_decimal(unit_price).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    quantity = int(item_quantity)
    cgst_percent = to_decimal(cgst_percent)
    sgst_percent = to_decimal(sgst_percent)

    # Calculate net amount
    # net_amount = unit_price * quantity
    total = unit_price * quantity
    net_amount = total
    net_amount_round = net_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
    # Calculate tax amounts
    cgst_amount = (net_amount * cgst_percent / Decimal("100"))
    sgst_amount = (net_amount * sgst_percent / Decimal("100"))

    # Combined tax
    actual_tax_amount = cgst_amount + sgst_amount
    round_tax_amount = actual_tax_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Gross amount
    gross_amount = net_amount + actual_tax_amount
    gross_amount_round = gross_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Total amount (same as gross here unless you have additional logic)
    total_amount = total.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    # Rounding difference
    rounding_difference = (gross_amount - gross_amount_round).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    return {
        "unit_price": unit_price,
        "item_unit_price": item_unit_price,
        "net_amount": net_amount_round,
        "cgst_amount": cgst_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
        "sgst_amount": sgst_amount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
        "gross_amount": gross_amount_round,
        "total_amount": total_amount,
        "actual_tax_amount": actual_tax_amount,
        "round_tax_amount": round_tax_amount,
        "net_amount_round": net_amount_round,
        "rounding_diffreance": rounding_difference,
        "gross_amount_round": gross_amount_round
    }


async def process_advance_or_gc_payment(
    db: AsyncSession,
    unique_number: str,
    receipt_no: str,
    billing_header,
    payment_total: float,
    payment_entries: list,
    billing_date,
    billing_end_dt,
    is_change_back: bool = True
):
    # Step 1: Latest items subquery
    latest_items_subq = (
        select(
            ItemMaster.item_category_code,
            func.max(ItemMaster.last_date_modified).label("latest_modified")
        )
        .where(
            ItemMaster.item_category_code.ilike("%Advance Voucher%")
            | ItemMaster.item_category_code.ilike("%Gift Card%")
        )
        .group_by(ItemMaster.item_category_code)
        .subquery()
    )

    # Step 2: Fetch latest modified records
    latest_items_stmt = (
        select(ItemMaster)
        .join(
            latest_items_subq,
            (ItemMaster.item_category_code == latest_items_subq.c.item_category_code)
            & (ItemMaster.last_date_modified == latest_items_subq.c.latest_modified)
        )
    )

    result = await db.execute(latest_items_stmt)
    items = result.scalars().all()

    ITEM_TENDER_MAP = {}

    # Step 3: Build tender map dynamically
    for item in items:
        key = item.item_category_code.lower().strip()
        if key in ITEM_TENDER_MAP:
            continue

        tender_stmt = (
            select(TenderMaster)
            .where(
                TenderMaster.tender_name.ilike(f"%{item.item_category_code}%"),
                TenderMaster.tender_grouping.ilike("%Purchase%"),
                # TenderMaster.active_on_pos==True
                )
        )
        tender_result = await db.execute(tender_stmt)
        tender = tender_result.scalar_one_or_none()
        if not tender:
            raise HTTPException(status_code=404,detail="Tender not found.")

        tender_name = tender.tender_name if tender else item.item_description
        tender_code = tender.tender_id if tender else None

        ITEM_TENDER_MAP[key] = {
            "item_code": item.item_no,
            "tender_name": tender_name,
            "tender_code": tender_code,
        }

    print("ITEM_TENDER_MAP:", ITEM_TENDER_MAP)

    # Step 4: Fetch sales entries
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
    )
    sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()
    print(f"Found {len(sales_entries)} sales entries")

    temp_amount = 0
    tender_details = {}

    # Step 5: Match entries to ITEM_TENDER_MAP
    for entry in sales_entries:
        for tender_key, tender_data in ITEM_TENDER_MAP.items():
            if entry.item_code == tender_data["item_code"] and entry.status != 'voided':
                print(f"Matched entry {entry.item_code} → {tender_data['tender_name']}")
                temp_amount += entry.round_gross_amount
                tender_details = tender_data
                break
        else:
            print(f"No tender match for item_code: {entry.item_code}")

    # Step 6: Adjust payments
    max_line_number = max([int(i.line_no) for i in payment_entries], default=0)
    billing_header.payment = payment_total - temp_amount

    if is_change_back:
        payment_total = billing_header.gross_amount

    rounding_difference = payment_total - billing_header.gross_amount
    billing_header.rounding = rounding_difference
    print(f"Calculated payment_total: {payment_total}, Rounding diff: {rounding_difference}")

    db.add(billing_header)
    await db.commit()

    # Step 7: Insert tender payment entry if applicable
    if temp_amount > 0 and tender_details:
        print(f"Adding tender payment for {tender_details['tender_name']} amount={temp_amount}")
        payment_object = TransactionPaymentEntryPosBilling(
            unique_number=payment_entries[0].unique_number,
            line_no=max_line_number + 1,
            receipt_no=receipt_no,
            bill_no=payment_entries[0].bill_no,
            store_code=payment_entries[0].store_code,
            billing_end_date=billing_date,
            time=billing_end_dt.time(),
            employee_code=payment_entries[0].employee_code,
            tender_code=tender_details["tender_code"],
            tender_name=tender_details["tender_name"],
            payment=-temp_amount,
            change_back=payment_entries[0].change_back,
            status=payment_entries[0].status,
            pos_terminal_no=payment_entries[0].pos_terminal_no,
            pos_terminal_no_created_on=payment_entries[0].pos_terminal_no_created_on,
            rounding=Decimal(str(payment_entries[0].rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
            coupon_unique_number=payment_entries[0].coupon_unique_number or None,
            gift_card_no=payment_entries[0].gift_card_no or None
        )
        db.add(payment_object)
        await db.commit()
        print(f"{tender_details['tender_name']} payment entry added.")

    # Fetch all updated payment entries
    payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == unique_number
    )
    payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()
    print("A")

    # Clone entries into TransactionPaymentEntry
    # db.add_all([
    #     TransactionPaymentEntry(
    #         unique_number=entry.unique_number,
    #         line_no=entry.line_no,
    #         receipt_no=receipt_no,
    #         bill_no=entry.bill_no,
    #         store_code=entry.store_code,
    #         billing_end_date=billing_date,
    #         time=billing_end_dt.time(),
    #         employee_code=entry.employee_code,
    #         tender_code=entry.tender_code,
    #         tender_name=entry.tender_name,
    #         payment=entry.payment,
    #         change_back=entry.change_back,
    #         status=entry.status,
    #         pos_terminal_no=entry.pos_terminal_no,
    #         pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
    #         rounding=Decimal(str(entry.rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
    #         coupon_unique_number=entry.coupon_unique_number or None,
    #         gift_card_no=entry.gift_card_no or None
    #     )
    #     for entry in payment_entries
    # ])
    # print("B")
    # Clone and clean sales entries
    # db.add_all([
    #     TransactionSalesEntry(
    #         unique_number=sale.unique_number,
    #         line_no=sale.line_no,
    #         receipt_no=receipt_no,
    #         bill_no=sale.bill_no,
    #         store_code=sale.store_code,
    #         billing_end_date=billing_date,
    #         time=sale.time,
    #         employee_code=sale.employee_code,
    #         item_code = ITEM_TENDER_MAP[sale.item_code]["item_code"] if sale.item_code in ITEM_TENDER_MAP else sale.item_code,
    #         item_description=sale.item_description,
    #         item_unit_price=0 if sale.item_code in ITEM_TENDER_MAP else sale.item_unit_price,
    #         item_quantity=sale.item_quantity,
    #         item_discount_percent=sale.item_discount_percent or 0,
    #         item_discount_amount=sale.item_discount_amount or 0,
    #         manager_code=sale.manager_code,
    #         item_manual_discount_percent=sale.item_manual_discount_percent or 0,
    #         item_manual_discount_amount=sale.item_manual_discount_amount or 0,
    #         cgst_percent=sale.cgst_percent,
    #         cgst_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.cgst_amount,
    #         sgst_percent=sale.sgst_percent,
    #         sgst_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.sgst_amount,
    #         net_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.net_amount,
    #         total_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.total_amount,
    #         gross_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.gross_amount,
    #         deal_no=sale.deal_no or None,
    #         deal_line_no=sale.deal_line_no or None,
    #         deal_modifier_added_amount=sale.deal_modifier_added_amount or 0,
    #         deal_modifier_code=sale.deal_modifier_code or "",
    #         status=sale.status,
    #         item_modifier=sale.item_modifier or 0,
    #         channel=sale.channel,
    #         pos_terminal_no=sale.pos_terminal_no,
    #         pos_terminal_no_created_on=sale.pos_terminal_no_created_on,
    #         add_on_no=sale.add_on_no,
    #         add_on_line_no=sale.add_on_line_no,
    #         rounding=0 if sale.item_code in ITEM_TENDER_MAP else sale.rounding,
    #         rounded_discount=0 if sale.item_code in ITEM_TENDER_MAP else sale.rounded_discount,
    #         roundvalue_post_disc=0 if sale.item_code in ITEM_TENDER_MAP else sale.roundvalue_post_disc,
    #         actual_tax_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.actual_tax_amount,
    #         round_tax_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.round_tax_amount,
    #         round_gross_amount=0 if sale.item_code in ITEM_TENDER_MAP else sale.round_gross_amount,
    #     )
    #     for sale in sales_entries
    # ])
    # print("C")
    # await db.commit()
    print("D")
    print("Cloned final payment and sales entries")

AllowedAction = Literal["Bump", "Recall"]

async def insert_display_log(
    unique_number: str,
    source: str,
    action: AllowedAction,
    db: AsyncSession,
) -> None:
    """
    Insert a new log row into SF_PXL_Display_Logs with the current IST time.
    No updates — only inserts.
    """
    # Normalize action just in case the caller sends 'bump'/'recall'
    action_norm = action.strip().capitalize()
    if action_norm not in ("Bump", "Recall"):
        raise HTTPException(status_code=400, detail="action must be 'Bump' or 'Recall'")

    # Fetch the single store row (store_code, business_date)
    row = await db.execute(
        select(StoreMaster.store_code, StoreMaster.business_date).limit(1)
    )
    store = row.first()
    if not store:
        raise HTTPException(status_code=500, detail="StoreMaster has no row")
    store_code, business_date = store

    # Current time in Asia/Kolkata for TIME column
    ist = pytz.timezone("Asia/Kolkata")
    # now_ist_time = datetime.now(ist).time().replace(tzinfo=None)
    now_ist_time = datetime.now(pytz.timezone("Asia/Kolkata"))

    # Create and stage the new log row
    db.add(
        DisplayLogs(
            transaction_number=unique_number,
            store_code=store_code,
            source=source,
            business_date=business_date,
            action=action_norm,
            event_timestamp=now_ist_time,
        )
    )

    # Flush so PK/constraints are checked now; commit is left to the caller
    await db.flush()


async def fetch_gc_balance(db: AsyncSession, data, payload: dict, action: str):
    """
    Fetch gift card balance from external API and update GiftCardMaster table.

    Args:
        db (AsyncSession): Database session
        data: Request object containing cardNo, PIN, unique_no, etc.
        payload (dict): Payload to send to external API
        action (str): Action type, e.g., 'reload'

    Returns:
        dict: Contains status, raw card data, and success message
    """
    print("[DEBUG] Payload sent to API:", payload)

    # Step 1: Call external API with retry logic
    response = None
    for attempt in range(1, 4):
        try:
            async with httpx.AsyncClient() as client:
                response = await client.post(
                    "https://at.valuedesign.co.in/vdapi/getBalance/",
                    # "http://cards.vdwebapi.com/vdapi/getBalance/",
                    json=payload,
                )
            if response.status_code == 200:
                print(f"API call successful on attempt {attempt}")
                break
            else:
                print(f"Attempt {attempt} failed with status {response.status_code}")
        except httpx.RequestError as e:
            print(f"Attempt {attempt} failed with error: {e}")

        if attempt < 3:
            await asyncio.sleep(1)

    # After 3 attempts, if still not success
    if not response or response.status_code != 200:
        print("API called 3 times but not responding with 200")
        raise HTTPException(status_code=502, detail="Request could not be processed right now. Please try again.")

    # Step 2: Process response
    print(f"Response Status: {response.status_code}")
    print(f"Response Headers: {response.headers}")
    print(f"Raw Response Text: {response.text}")

    try:
        response_json = response.json()
    except Exception as e:
        print("Error parsing response:", e)
        raise HTTPException(status_code=502, detail="Invalid JSON response from card API")

    # Handle dict OR list response
    if isinstance(response_json, list):
        card_data = response_json[0] if response_json else {}
    elif isinstance(response_json, dict):
        card_data = response_json
    else:
        card_data = {}

    if not card_data:
        raise HTTPException(status_code=502, detail="Empty or invalid response from card API")

    print("card_data:", card_data)

    # Step 3: Determine card status
    result_code = card_data.get("resultCode")
    if result_code == "17":
        raise HTTPException(status_code=404, detail="Card number is invalid.")

    if result_code == "310":
        card_status = "not activated"
    elif card_data.get('getCardStatus') == 'A':
        card_status = "activated"
    else:
        card_status = "not activated"

    # Step 4: Extract properties with safe defaults
    single_use = 1 if card_data.get("oneTimeRedemption") == 'Yes' else 0
    reloadable = 1 if card_data.get("Reloadable") == 'Yes' else 0
    balance_total = card_data.get("balanceTotal", 0)

    # Step 5: Validate reload action
    print("card_status", card_status)
    if not reloadable and card_data == 'activated':
        print("inside this")
        raise HTTPException(status_code=400, detail="Card cannot be reloaded.")

    # Step 6: Update or insert into DB
    current_time = datetime.now()
    stmt = select(GiftCardMaster).where(GiftCardMaster.card_no == data.cardNo)
    gift_card_result = await db.execute(stmt)
    existing_gift_card = gift_card_result.scalar_one_or_none()

    if existing_gift_card:
        print("Updating existing gift card record...")
        existing_gift_card.amount = balance_total
        existing_gift_card.timestamp = current_time
        existing_gift_card.pin_no = data.PIN
        existing_gift_card.is_single_use = single_use
        existing_gift_card.is_reloadable = reloadable
        existing_gift_card.status = card_status
        existing_gift_card.unique_number = data.unique_no
        existing_gift_card.withdraw_amount = None
        existing_gift_card.total_bill_amount = None
    else:
        print("Inserting new gift card record...")
        db.add(
            GiftCardMaster(
                unique_number=data.unique_no,
                card_no=data.cardNo,
                amount=data.amount,
                pin_no=data.PIN,
                status=card_status,
                is_single_use=single_use,
                is_reloadable=reloadable,
                timestamp=current_time,
                withdraw_amount = None,
                total_bill_amount = None
            )
        )

    # Step 7: Return structured result
    print("Gift card record processed successfully.")
    return {
        "success": True,
        "message": "Balance fetch attempted.",
        "card_data": card_data,
        "status": card_status,
    }


async def active_card(
    data: dict,
    db: AsyncSession,
    request: Request = None
):
    logger.info("=== Active Card API called ===")
    logger.info(f"Incoming data: {data}")
    print("dataaaaaaaa", data)
    current_time = datetime.now(pytz.timezone("Asia/Kolkata"))

    # Step 1: Get store info
    logger.info("Fetching store info from database...")
    print(1)
    get_store = await db.execute(select(StoreMaster))
    store_data = get_store.scalars().first()

    if not store_data:
        logger.error("Store not configured in database.")
        raise HTTPException(status_code=404, detail="Store not configured")
    print(2)
    logger.info(f"Store found: {store_data.store_code}")

    # Step 2: Prepare request payload
    payload = {
        "accessKey": store_data.access_key,
        "store_key": store_data.store_key,
        "cardNo": data.get("cardNo"),
        "PIN": data.get("PIN"),
        "amount": data.get("amount"),
        "receiptNo": "ACTIVATION123",
        "reqId": "REQ456",
        "setTrackData": data.get("setTrackData")
    }
    print(3)
    logger.info(f"Prepared payload for ValueDesign API: {payload}")

    # Step 3: Retry mechanism (max 3 attempts)
    response = None
    for attempt in range(1, 4):
        try:
            logger.info(f"Attempt {attempt}: Sending API request...")
            async with httpx.AsyncClient() as client:
                response = await client.post(
                    "https://at.valuedesign.co.in/vdapi/activation/",
                    # "http://cards.vdwebapi.com/vdapi/activation/",
                    json=payload,
                )
            if response.status_code == 200:
                logger.info(f"API call successful on attempt {attempt}")
                print(f"API call successful on attempt {attempt}")
                break
            else:
                logger.warning(f"Attempt {attempt} failed with status {response.status_code}")
                print(f"Attempt {attempt} failed with status {response.status_code}")
        except httpx.RequestError as e:
            logger.error(f"Attempt {attempt} failed with error: {e}")
            print(f"Attempt {attempt} failed with error: {e}")

        if attempt < 3:
            await asyncio.sleep(1)

    # After 3 attempts, if still not success
    if not response or response.status_code != 200:
        logger.error("API called 3 times but did not return 200 OK.")
        print("API called 3 times but not responding with 200")
        return {"status": "failed", "message": "API not responding after 3 attempts"}

    print(4)
    logger.info(f"API Response Status: {response.status_code}")

    try:
        response_data = response.json()
        logger.info(f"Raw response JSON: {response_data}")
    except Exception as e:
        logger.error(f"Error parsing JSON response: {e}")
        print("Error parsing response:", e)
        return {"status": "failed", "message": "Invalid JSON response"}

    print("response_data", response_data)

    # Step 3.5: Handle dict OR list
    if isinstance(response_data, list):
        card_data = response_data[0] if response_data else {}
    elif isinstance(response_data, dict):
        card_data = response_data
    else:
        card_data = {}

    print("Card_data", card_data)
    logger.info(f"Processed card data: {card_data}")

    # Step 4: Convert expiry date
    expiry_date_raw = card_data.get("getExpiryDate")
    expiry_date = (
        datetime.strptime(expiry_date_raw, "%Y%m%d").strftime("%Y-%m-%d")
        if expiry_date_raw else None
    )
    logger.info(f"Converted expiry date: {expiry_date}")

    db.add(
        ValueDesignCardActionLogs(
            unique_number=data.get("unique_no"),
            action="activate",
            store_code=store_data.store_code,
            request_timestamp=current_time,
            http_status_code=response.status_code,
            result_code=card_data.get("resultCode"),
            marketing_message=card_data.get("getMarketingMessage"),
            card_no=card_data.get("getCardNo"),
            card_status=card_data.get("getCardStatus"),
            expiry_date=expiry_date,
            balance_basic=Decimal(card_data.get("balanceBasic", "0.00")),
            balance_bonus=Decimal(card_data.get("balanceBonus", "0.00")),
            balance_total=Decimal(card_data.get("balanceTotal", "0.00")),
            bonus_given=Decimal(card_data.get("bonusGiven", "0.00")),
            bonus_withdraw=Decimal(card_data.get("bonusWithdraw", "0.00")),
            deal_no=card_data.get("dealNo"),
            receipt_no=card_data.get("receiptNo"),
            value_deposit=Decimal(card_data.get("valueDeposit", "0.00")),
            value_deposit_cancel=Decimal(card_data.get("valueDepositCancel", "0.00")),
            value_send_back=card_data.get("valueSendBack"),
            value_withdraw=Decimal(card_data.get("valueWithdraw", "0.00")),
            value_withdraw_cancel=Decimal(card_data.get("valueWithdrawCancel", "0.00")),
            number_of_coupons=card_data.get("getNumberOfCoupons")
        )
    )
    logger.info("Card activation data added to ValueDesignCardActionLogs table.")
    print("data added to the value design card action.")

    logger.info("=== Active Card API completed successfully ===\n")
    return {
        "status": "logged",
        "card_data": card_data,
        "http_status": response.status_code
    }


async def withdraw_card(
    data: dict,
    db: AsyncSession,
    request: Request = None
):
    logger.info("=== Withdraw Card API called ===")
    logger.info(f"Incoming data: {data}")
    print("dataaaaaaaa", data)
    current_time = datetime.now(pytz.timezone("Asia/Kolkata"))

    # Step 1: Get store info
    logger.info("Fetching store info from database...")
    print(1)
    get_store = await db.execute(select(StoreMaster))
    store_data = get_store.scalars().first()

    if not store_data:
        logger.error("Store not configured in database.")
        raise HTTPException(status_code=404, detail="Store not configured")
    print(2)
    logger.info(f"Store found: {store_data.store_code}")

    # Step 2: Prepare request payload
    payload = {
        "accessKey": store_data.access_key,
        "store_key": store_data.store_key,
        "cardNo": data.get("cardNo"),
        "PIN": data.get("PIN"),
        "amount": data.get("amount"),
        "total_bill_amount": data.get("total_bill_amount", ""),
        "receiptNo": "REDEEM123",
        "reqId": "REQ101",
        "setTrackData": data.get("setTrackData")
    }
    print(3)
    logger.info(f"Prepared payload for withdraw API: {payload}")

    # Step 3: Retry mechanism (max 3 attempts)
    response = None
    for attempt in range(1, 4):
        try:
            logger.info(f"Attempt {attempt}: Sending withdraw API request...")
            async with httpx.AsyncClient() as client:
                response = await client.post(
                    "https://at.valuedesign.co.in/vdapi/withdraw/",
                    # "http://cards.vdwebapi.com/vdapi/withdraw/",
                    json=payload,
                )
            if response.status_code == 200:
                logger.info(f"API call successful on attempt {attempt}")
                print(f"API call successful on attempt {attempt}")
                break
            else:
                logger.warning(f"Attempt {attempt} failed with status {response.status_code}")
                print(f"Attempt {attempt} failed with status {response.status_code}")
        except httpx.RequestError as e:
            logger.error(f"Attempt {attempt} failed with error: {e}")
            print(f"Attempt {attempt} failed with error: {e}")

        if attempt < 3:
            await asyncio.sleep(1)

    # After 3 attempts, if still not success
    if not response or response.status_code != 200:
        logger.error("API called 3 times but did not return 200 OK.")
        print("API called 3 times but not responding with 200")
        return {"status": "failed", "message": "API not responding after 3 attempts"}

    print(4)
    logger.info(f"API Response Status: {response.status_code}")

    try:
        response_data = response.json()
        logger.info(f"Raw response JSON: {response_data}")
    except Exception as e:
        logger.error(f"Error parsing JSON response: {e}")
        print("Error parsing response:", e)
        return {"status": "failed", "message": "Invalid JSON response"}

    print("response_data", response_data)

    # Step 3.5: Handle dict OR list
    if isinstance(response_data, list):
        card_data = response_data[0] if response_data else {}
    elif isinstance(response_data, dict):
        card_data = response_data
    else:
        card_data = {}

    print("Card_data", card_data)
    logger.info(f"Processed card data: {card_data}")

    # Step 4: Convert expiry date
    expiry_date_raw = card_data.get("getExpiryDate")
    expiry_date = (
        datetime.strptime(expiry_date_raw, "%Y%m%d").strftime("%Y-%m-%d")
        if expiry_date_raw else None
    )
    logger.info(f"Converted expiry date: {expiry_date}")

    db.add(
        ValueDesignCardActionLogs(
            unique_number=data.get("unique_no"),
            action="withdraw",
            store_code=store_data.store_code,
            request_timestamp=current_time,
            http_status_code=response.status_code,
            result_code=card_data.get("resultCode"),
            marketing_message=card_data.get("getMarketingMessage"),
            card_no=card_data.get("getCardNo"),
            card_status=card_data.get("getCardStatus"),
            expiry_date=expiry_date,
            balance_basic=Decimal(card_data.get("balanceBasic", "0.00")),
            balance_bonus=Decimal(card_data.get("balanceBonus", "0.00")),
            balance_total=Decimal(card_data.get("balanceTotal", "0.00")),
            bonus_given=Decimal(card_data.get("bonusGiven", "0.00")),
            bonus_withdraw=Decimal(card_data.get("bonusWithdraw", "0.00")),
            deal_no=card_data.get("dealNo"),
            receipt_no=card_data.get("receiptNo"),
            value_deposit=Decimal(card_data.get("valueDeposit", "0.00")),
            value_deposit_cancel=Decimal(card_data.get("valueDepositCancel", "0.00")),
            value_send_back=card_data.get("valueSendBack"),
            value_withdraw=Decimal(card_data.get("valueWithdraw", "0.00")),
            value_withdraw_cancel=Decimal(card_data.get("valueWithdrawCancel", "0.00")),
            number_of_coupons=card_data.get("getNumberOfCoupons")
        )
    )
    logger.info("Withdraw action data added to ValueDesignCardActionLogs table.")
    print("data added to the value design card action.")

    get_gc_card = await db.execute(select(GiftCardMaster).where(GiftCardMaster.card_no == data.get("cardNo")))
    gift_card_result = get_gc_card.scalar_one_or_none()

    if gift_card_result:
        logger.info(f"Gift card found in master: {gift_card_result.card_no}, current status: {gift_card_result.status}")
        if gift_card_result.status == 'withdraw':
            gift_card_result.status = "claim"
            await db.commit()
            logger.info(f"Gift card {gift_card_result.card_no} status updated to 'claim'")

    print("done...")
    logger.info("Withdraw card operation completed successfully.")
    logger.info("=== Withdraw Card API completed ===\n")

    return {
        "status": "logged",
        "card_data": card_data,
        "http_status": response.status_code
    }
    

async def get_manager_name(
    db: AsyncSession,
    manager_id: Optional[str] =None
    ):

    manager_name = (await db.execute(select(UserMaster.user_name).where(
        UserMaster.user_id == manager_id
    ))).scalar_one_or_none()

    return manager_name


async def mask_name(name: str) -> str:
    if not name:
        return ""
    name = name.strip()
    length = len(name)
    
    if length == 1:
        return name  # single char name
    if length == 2:
        return name[0] + "*"  # mask second char

    masked = name[0]  # keep first char
    # alternate between * and original char
    show_char = False  # first middle char will be *
    
    for ch in name[1:]:
        if show_char:
            masked += ch
        else:
            masked += "*"
        show_char = not show_char  # toggle for next character

    return masked


async def reprit_log_func(
    db: AsyncSession,
    unique_number: str,
    cashier_id: str,
    mac_id: str,
    manager_id: Optional[str]=None,
):
    # Get store data
    result = await db.execute(select(StoreMaster))
    store_data = result.scalars().first()

    if not store_data:
        print("Failed to add the reprint data in table - Store not found")
        return {"message": "Failed to add the reprint data in table - Store not found"}

    # Get current date and time
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    reprint_time = now.strftime("%H:%M:%S")
    reprint_date = now.date()

    # Create reprint log entry
    add_reprint_log = ReprintLogs(
        cashier_id=cashier_id,
        reprint_time=reprint_time,
        reprint_date=reprint_date,
        manager_id= manager_id if manager_id else None,
        unique_no=unique_number,
        store_code=store_data.store_code,
        mac_id=mac_id
    )

    # Add and commit
    db.add(add_reprint_log)
    await db.commit()
    print("Data added successfully to the reprint logs table")
    return {"message": "Data added successfully to the reprint logs table"}