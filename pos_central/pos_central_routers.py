from fastapi import (
    APIRouter,
    BackgroundTasks,
    Depends,
    HTTPException,
    Query,
    UploadFile,
    File,
    Request,
    Header,
)
from dispatcher.models import DispatcherClosedOrder, DispatcherOrder, OrderServStagHeader
from dispatcher.services.business_logic import get_store_master, process_order_serv_order
from dispatcher.services.hardware_integration import print_delivery_kot
from pos_central.template_helpers import build_receipt_blocks_pos_billing_web_delivery, build_receipt_blocks_pos_billing_web_delivery_transaction, build_void_line_blocks, receipt_block_handler, void_line_block_handler, void_transaction_block_handler
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import false, insert, literal, select, func, exists, delete, and_, or_, not_
from config.database import get_app_db
from pos_central.payments import close_payment, process_payment_entry
from .models import *
from .schema import *
from .services import create_transaction_header
from .helper import *
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from access_management.models import *
from access_management.local_authentication import (
    get_current_user,
    decode_token,
    get_user_cart_status,
)

from access_management.local_authentication import check_permissions, get_manager_user
from sqlalchemy.exc import IntegrityError
from sqlalchemy.exc import SQLAlchemyError
from master_management.models import *
from config.enum import GLOBAL_VARIABLES
from pos_central.helper import get_modifier_taxes
from zoneinfo import ZoneInfo
import pytz
from pos_central.discount_helper import (
    apply_discount_to_sales_entries,
    build_base_payment_entry,
    end_payment_logic,
    reset_discount_on_sales_entries,
    start_payment_logic,
)
from fastapi import status
from dateutil.relativedelta import relativedelta
from pos_central.reports import process_checkwise_tenderwise
import logging
import os
from logging.handlers import TimedRotatingFileHandler




router = APIRouter()

current_dir = os.getcwd()
print("current_dir", current_dir)
log_dir = os.path.join(current_dir, "logs")
print("log_dir", log_dir)
os.makedirs(log_dir, exist_ok=True)
log_file = os.path.join(log_dir, "cancellation_order_serve.log")
print("log_file", log_file)

cancellation_logger = logging.getLogger("cancellation_order_serve")
cancellation_logger.setLevel(logging.DEBUG)

if not cancellation_logger.handlers:
    handler = TimedRotatingFileHandler(
        log_file, when="midnight", interval=1, backupCount=10, encoding="utf-8"
    )
    formatter = logging.Formatter("%(asctime)s - [%(levelname)s] - %(message)s")
    handler.setFormatter(formatter)
    cancellation_logger.addHandler(handler)

    # Optional: also show in console
    console_handler = logging.StreamHandler()
    console_handler.setFormatter(formatter)
    cancellation_logger.addHandler(console_handler)

# --- Helper Functions ---


async def get_transaction_header(db: AsyncSession, unique_no: str):
    stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == unique_no
    )
    result = await db.execute(stmt)
    return result.scalar_one_or_none()


async def get_dispatcher_order(db: AsyncSession, unique_no: str):
    stmt = select(DispatcherOrder).where(
        DispatcherOrder.unique_number == unique_no
    )
    result = await db.execute(stmt)
    return result.scalar_one_or_none()

# async def get_max_line_no(db: AsyncSession, unique_no: str):
#     stmt = select(func.max(TransactionSalesEntryPosBilling.line_no)).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_no
#     )
#     result = await db.execute(stmt)
#     return result.scalar()

# def calculate_new_line_no(max_line_no, line_no_threshold=6000):
#     if max_line_no is None:
#         return 1000
#     elif max_line_no >= line_no_threshold:
#         return ((max_line_no // 1000) + 1) * 1000
#     else:
#         return max_line_no + 1000

# async def get_single_cart_item(db: AsyncSession, unique_no: str, line_no: int):
#     stmt = select(TransactionSalesEntryPosBilling).filter(
#         TransactionSalesEntryPosBilling.unique_number == unique_no,
#         TransactionSalesEntryPosBilling.line_no == line_no,
#         TransactionSalesEntryPosBilling.deal_no == None,
#         TransactionSalesEntryPosBilling.deal_line_no == None,
#     )
#     result = await db.execute(stmt)
#     items = result.scalars().all()
#     if not items:
#         raise HTTPException(status_code=404, detail="Item not found in the database")
#     if len(items) > 1:
#         raise HTTPException(status_code=400, detail="Multiple items found for the given identifiers. Data integrity issue.")
#     return items[0]

# --- Endpoints ---


@router.get("/check-build-date")
def check_build_date(
):
    print("inside the check build date.")
    
    # Get current datetime
    
    return {"message": f"akash build date: {'06-09-2025 time - 11:45am'}"}

@router.post(
    "/create-transaction-header-pos-billing/", dependencies=[Depends(check_permissions)]
)
async def create_transaction(
    data: TransactionHeaderPosBillingSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """Create a new transaction header."""
    obj = {
        "employee_code": current_user.get("user_id"),
        "pos_terminal_no": current_user.get("short_code"),
        "mac_id": current_user.get("mac_id"),
        "short_code": current_user.get("short_code")
    }

    new_transaction = await create_transaction_header(db, data, obj)
    return {
        "transaction_number": new_transaction.get("transaction_number"),
        "bill_no": new_transaction.get("bill_no"),
        "message": "Transaction Created",
    }


@router.get("/get-pos-header-details/", dependencies=[Depends(check_permissions)])
async def get_transaction_details(
    unique_no: str, db: AsyncSession = Depends(get_app_db)
):
    """Get transaction header details."""
    try:
        query = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
        result = await db.execute(query)
        header = result.scalars().first()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction header not found")

        # Format the response
        response = {
            "status": "success",
            "transaction_header": {
                "transaction_number": header.transaction_number,
                "bill_no": header.bill_no,
                "store_code": header.store_code,
                "total_quntity": header.total_quantity_in_bill,
                "total_items": header.total_items_in_bill,
                "total_net_amount": header.total_net_amount,
                "gross_amount": header.gross_amount,
                "sgst_amount": header.sgst_amount,
                "cgst_amount": header.cgst_amount,
                "pos_terminal_no": header.pos_terminal_no,
                "employee_code": header.employee_code,
                "manager_code": header.manager_code,
                "channel": header.channel,
            },
        }

        return response

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching transaction details: {str(e)}"
        )


def to_decimal(value):
    if value is None:
        return Decimal("0.00")
    try:
        return Decimal(str(value))
    except (InvalidOperation, ValueError):
        return Decimal("0.00")


async def recalculate_and_update(
    item, unit_price, quantity, cgst_percent, sgst_percent, time_str
):
    from .helper import calculate_amounts

    amounts = await calculate_amounts(unit_price, quantity, cgst_percent, sgst_percent)
    item.item_quantity = quantity
    item.cgst_amount = Decimal(str(amounts["cgst_amount"]))
    item.sgst_amount = Decimal(str(amounts["sgst_amount"]))
    item.net_amount = Decimal(str(amounts["net_amount"]))
    item.gross_amount = Decimal(str(amounts["gross_amount"]))
    item.total_amount = Decimal(str(amounts["total_amount"]))
    item.actual_tax_amount = Decimal(str(amounts["actual_tax_amount"]))
    item.round_tax_amount = Decimal(str(amounts["round_tax_amount"]))
    item.roundvalue_post_disc = Decimal(str(amounts["net_amount_round"]))
    item.rounding = Decimal(str(amounts["rounding_diffreance"]))
    item.round_gross_amount = Decimal(str(amounts["gross_amount_round"]))
    item.time = time_str
    return item


@router.post("/add-items-to-cart/", dependencies=[Depends(check_permissions)])
async def add_items_to_cart_details(
    data: TransactionSalesEntryPosBillingItemSchema,
    db: AsyncSession = Depends(get_app_db),
):
    try:
        entries = await get_transaction_header(db, data.unique_no)
        if not entries:
            raise HTTPException(status_code=404, detail="Transaction not found")

        await get_employeemeal_validation(db=db, unique_no=data.unique_no)
        await get_scrap_validation(db=db, unique_no=data.unique_no)

        item_details = await get_item_details_with_price(
            entries.store_code, data.item_code, entries.channel, db
        )
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        time_str = now.strftime("%H:%M:%S.%f")[:-3]

        # await validate_item_availability(
        #     type="Item",
        #     validation_id=get_deal_entry.validation_id,
        #     time_bound_id=get_deal_entry.time_bound_id,
        #     db=db
        # )

        existing_items = (
            (
                await db.execute(
                    select(TransactionSalesEntryPosBilling).where(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.item_code == data.item_code,
                        TransactionSalesEntryPosBilling.status != "voided",
                        TransactionSalesEntryPosBilling.deal_no == None,
                        TransactionSalesEntryPosBilling.deal_line_no == None,
                    )
                )
            )
            .scalars()
            .all()
        )

        added_items = []

        for existing_item in existing_items:
            if existing_item.item_quantity >= 999:
                raise HTTPException(
                    status_code=400, detail="Item quantity cannot exceed 999."
                )

            existing_addons = (
                (
                    await db.execute(
                        select(TransactionSalesEntryPosBilling).where(
                            TransactionSalesEntryPosBilling.unique_number
                            == data.unique_no,
                            TransactionSalesEntryPosBilling.add_on_line_no
                            == str(existing_item.line_no),
                            TransactionSalesEntryPosBilling.status != "voided",
                        )
                    )
                )
                .scalars()
                .all()
            )

            if not data.add_on_no and not existing_addons:
                await recalculate_and_update(
                    existing_item,
                    item_details["item_price"],
                    existing_item.item_quantity + 1,
                    item_details["cgst_percent"],
                    item_details["sgst_percent"],
                    time_str,
                )
                db.add(existing_item)
                added_items.append(existing_item)
                break

            elif data.add_on_no and existing_addons:
                existing_addon_codes = {
                    a.add_on_no: a.item_quantity for a in existing_addons
                }
                if set(existing_addon_codes) == set(data.add_on_no):
                    await recalculate_and_update(
                        existing_item,
                        item_details["item_price"],
                        existing_item.item_quantity + 1,
                        item_details["cgst_percent"],
                        item_details["sgst_percent"],
                        time_str,
                    )
                    db.add(existing_item)
                    added_items.append(existing_item)

                    for addon in existing_addons:
                        if addon.item_quantity >= 999:
                            raise HTTPException(
                                status_code=400,
                                detail="Item quantity cannot exceed 999.",
                            )

                        addon_details = await get_addon_details(
                            addon_no=addon.add_on_no,
                            store_code=entries.store_code,
                            reference_value=data.item_code,
                            channel=entries.channel,
                            db=db,
                        )
                        # print("addons dat", json.dumps(addon_details,indent=4))

                        await recalculate_and_update(
                            addon,
                            addon_details["price_excl_taxes"],
                            addon.item_quantity + 1,
                            addon_details["cgst_percent"],
                            addon_details["sgst_percent"],
                            time_str,
                        )
                        db.add(addon)
                        added_items.append(addon)
                    break

        else:
            item_line_no = await get_next_line_no(data.unique_no, db)
            main_amounts = await calculate_amounts(
                item_details["item_price"],
                1,
                item_details["cgst_percent"],
                item_details["sgst_percent"],
            )

            new_item = TransactionSalesEntryPosBilling(
                unique_number=data.unique_no,
                line_no=item_line_no,
                bill_no=entries.bill_no,
                receipt_no=entries.receipt_no,
                store_code=entries.store_code,
                pos_terminal_no=entries.pos_terminal_no,
                pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                employee_code=entries.employee_code,
                item_code=data.item_code,
                item_description=item_details["item_description"],
                item_unit_price=main_amounts["item_unit_price"],
                item_quantity=1,
                manager_code=entries.manager_code,
                item_modifier=False,
                channel=entries.channel,
                cgst_percent=item_details["cgst_percent"],
                cgst_amount=main_amounts["cgst_amount"],
                sgst_percent=item_details["sgst_percent"],
                sgst_amount=main_amounts["sgst_amount"],
                time=time_str,
                net_amount=main_amounts["net_amount"],
                gross_amount=main_amounts["gross_amount"],
                total_amount=main_amounts["total_amount"],
                actual_tax_amount=main_amounts["actual_tax_amount"],
                round_tax_amount=main_amounts["round_tax_amount"],
                roundvalue_post_disc=main_amounts["net_amount_round"],
                rounding=main_amounts["rounding_diffreance"],
                round_gross_amount=main_amounts["gross_amount_round"],
            )
            db.add(new_item)
            added_items.append(new_item)

            if data.add_on_no:
                for addon_code, quantity in data.add_on_no.items():

                    addon_details = await get_addon_details(
                        addon_no=addon_code,
                        store_code=entries.store_code,
                        reference_value=data.item_code,
                        channel=entries.channel,
                        db=db,
                    )

                    if addon_details["multiple_row"]:
                        try:
                            deal_details = await fetch_default_deal_items(
                                addon_code, entries.store_code, entries.channel, db
                            )
                            adjusted_items = await deal_item_price_calculation(
                                deal_details, db
                            )
                        except Exception as e:
                            raise HTTPException(
                                status_code=500,
                                detail=f"Error fetching deal details: {str(e)}",
                            )
                        first_line_no = None
                        for def_item in adjusted_items:
                            def_qty = def_item.get("min_qty", 1)
                            def_amounts = await calculate_amounts(
                                def_item["adjusted_price"],
                                def_qty,
                                def_item["cgst_percent"],
                                def_item["sgst_percent"],
                            )
                            new_line_no = await get_next_line_no(data.unique_no, db)
                            first_line_no = first_line_no or new_line_no

                            db.add(
                                TransactionSalesEntryPosBilling(
                                    unique_number=data.unique_no,
                                    line_no=new_line_no,
                                    bill_no=entries.bill_no,
                                    receipt_no=entries.receipt_no,
                                    store_code=entries.store_code,
                                    pos_terminal_no=entries.pos_terminal_no,
                                    pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                                    employee_code=entries.employee_code,
                                    item_code=def_item["item_id"],
                                    item_description=def_item["item_description"],
                                    item_quantity=def_qty,
                                    # item_unit_price=Decimal(def_item["adjusted_price"]),
                                    item_unit_price=Decimal(def_item["item_unit_price"]),
                                    manager_code=entries.manager_code,
                                    item_modifier=False,
                                    channel=entries.channel,
                                    cgst_percent=def_item["cgst_percent"],
                                    cgst_amount=def_amounts["cgst_amount"],
                                    sgst_percent=def_item["sgst_percent"],
                                    sgst_amount=def_amounts["sgst_amount"],
                                    time=time_str,
                                    deal_no=addon_code,
                                    deal_line_no=first_line_no,
                                    net_amount=def_amounts["net_amount"],
                                    gross_amount=def_amounts["gross_amount"],
                                    total_amount=def_amounts["total_amount"],
                                    round_tax_amount=def_amounts["round_tax_amount"],
                                    actual_tax_amount=def_amounts["actual_tax_amount"],
                                    roundvalue_post_disc=def_amounts[
                                        "net_amount_round"
                                    ],
                                    rounding=def_amounts["rounding_diffreance"],
                                    round_gross_amount=def_amounts[
                                        "gross_amount_round"
                                    ],
                                    add_on_no=addon_code,
                                    add_on_line_no=str(item_line_no),
                                    deal_mod_size_group=def_item["deal_mod_size_group"],
                                    deal_mod_size_index=def_item["deal_mod_size_index"],
                                )
                            )

                    else:
                        addon_amounts = await calculate_amounts(
                            addon_details["price_excl_taxes"],
                            quantity,
                            addon_details["cgst_percent"],
                            addon_details["sgst_percent"],
                        )
                        addon_line_no = await get_next_line_no(data.unique_no, db)
                        db.add(
                            TransactionSalesEntryPosBilling(
                                unique_number=data.unique_no,
                                line_no=addon_line_no,
                                bill_no=entries.bill_no,
                                receipt_no=entries.receipt_no,
                                store_code=entries.store_code,
                                pos_terminal_no=entries.pos_terminal_no,
                                pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                                employee_code=entries.employee_code,
                                item_code=addon_details["addon_no"],
                                item_description=addon_details["description"],
                                item_unit_price=addon_amounts["item_unit_price"],
                                item_quantity=quantity,
                                manager_code=entries.manager_code,
                                item_modifier=False,
                                channel=entries.channel,
                                cgst_percent=addon_details["cgst_percent"],
                                cgst_amount=addon_amounts["cgst_amount"],
                                sgst_percent=addon_details["sgst_percent"],
                                sgst_amount=addon_amounts["sgst_amount"],
                                time=time_str,
                                net_amount=addon_amounts["net_amount"],
                                gross_amount=addon_amounts["gross_amount"],
                                total_amount=addon_amounts["total_amount"],
                                actual_tax_amount=addon_amounts["actual_tax_amount"],
                                round_tax_amount=addon_amounts["round_tax_amount"],
                                roundvalue_post_disc=addon_amounts["net_amount_round"],
                                add_on_no=addon_details["addon_no"],
                                add_on_line_no=str(item_line_no),
                                rounding=addon_amounts["rounding_diffreance"],
                                round_gross_amount=addon_amounts["gross_amount_round"],
                            )
                        )

        await db.commit()
        for item in added_items:
            await db.refresh(item)

        # await apply_corporate_coupon_if_exists(data.unique_no, db)
        get_user_cart = await get_user_cart_status(entries.employee_code, db)
        return {
            "message": "Item added to cart successfully",
            "get_user_cart": get_user_cart,
            "line_no": added_items[0].line_no if added_items else None,
        }

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")

    finally:
        await db.close()


@router.post("/add-deals-to-cart/", dependencies=[Depends(check_permissions)])
async def add_deals_to_cart_details(
    data: TransactionSalesEntryPosBillingDealSchema,
    db: AsyncSession = Depends(get_app_db),
):
    """Add a deal to the cart with optional add-ons."""
    # Fetch transaction header
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction header not found")

    await get_employeemeal_validation(db=db, unique_no=data.unique_no)
    await get_scrap_validation(db=db, unique_no=data.unique_no)
    get_deal_header = select(DealHeader).where(
        # DealHeader.channel == entries.channel,
        DealHeader.deal_no
        == data.deal_no
    )
    get_result = await db.execute(get_deal_header)
    get_deal_entry = get_result.scalar_one_or_none()

    if not get_deal_entry:
        raise HTTPException(status_code=404, detail="Deal not found")

    # await validate_item_availability(
    #     type="Deal",
    #     validation_id=get_deal_entry.validation_id,
    #     time_bound_id=get_deal_entry.time_bound_id,
    #     db=db
    # )

    try:
        # Fetch deal details and calculate adjusted prices
        # print("inside this deal")
        deal_details = await fetch_default_deal_items(
            data.deal_no, entries.store_code, entries.channel, db=db
        )

        # print("deal_details", json.dumps(deal_details, indent=4))
        adjusted_items = await deal_item_price_calculation(deal_details, db=db)
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching deal details: {str(e)}"
        )

    # Get current time
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = now.strftime("%H:%M:%S.%f")[:-3]

    # Initialize variables
    total_deal_price = 0
    response_data = []
    deal_quantity = 1
    found_match = False

    # Get existing entries for the deal
    stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.deal_no == data.deal_no,
        TransactionSalesEntryPosBilling.status != "voided",
        # TransactionSalesEntryPosBilling.employee_code == entries.employee_code,
    )
    result = await db.execute(stmt)
    existing_deal_entries = result.scalars().all()

    # Group existing deals by deal_line_no
    deal_groups = {}
    for entry in existing_deal_entries:
        if entry.deal_line_no not in deal_groups:
            deal_groups[entry.deal_line_no] = []
        deal_groups[entry.deal_line_no].append(entry)

    # Check for existing deals with matching add-ons
    for deal_line_no, deal_entries in deal_groups.items():
        # Check if any entry in the deal group has item_modifier=True
        has_modified_items = any(entry.item_modifier for entry in deal_entries)

        # If deal has modified items, skip this group and create new entries
        if has_modified_items:
            continue

        # Get all add-ons for this deal
        addon_query = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.add_on_line_no == str(deal_line_no),
            TransactionSalesEntryPosBilling.status != "voided",
        )
        addon_result = await db.execute(addon_query)
        deal_addons = addon_result.scalars().all()

        # If no add-ons in request and no add-ons in existing deal
        if not data.add_on_no and not deal_addons:
            # Update quantities for all items in the deal
            for entry in deal_entries:
                if entry.item_quantity >= 999:
                    raise HTTPException(
                        status_code=500, detail=f"Item can not be more then 999."
                    )
                entry.item_quantity += 1
                deal_quantity = entry.item_quantity

                # Find matching item in adjusted_items
                matching_item = next(
                    (
                        item
                        for item in adjusted_items
                        if item["item_id"] == entry.item_code
                    ),
                    None,
                )
                if matching_item:
                    # Recalculate amounts with new quantity
                    item_amount = await calculate_amounts(
                        matching_item["adjusted_price"],
                        entry.item_quantity,
                        matching_item["cgst_percent"],
                        matching_item["sgst_percent"],
                    )

                    # Update entry with new amounts
                    entry.cgst_amount = Decimal(str(item_amount["cgst_amount"]))
                    entry.sgst_amount = Decimal(str(item_amount["sgst_amount"]))
                    entry.net_amount = Decimal(str(item_amount["net_amount"]))
                    entry.gross_amount = Decimal(str(item_amount["gross_amount"]))
                    entry.total_amount = Decimal(str(item_amount["total_amount"]))
                    entry.roundvalue_post_disc = Decimal(
                        str(item_amount["net_amount_round"])
                    )
                    entry.rounding = Decimal(str(item_amount["rounding_diffreance"]))
                    entry.actual_tax_amount = Decimal(
                        str(item_amount["actual_tax_amount"])
                    )
                    entry.round_tax_amount = Decimal(
                        str(item_amount["round_tax_amount"])
                    )
                    entry.round_gross_amount = Decimal(
                        str(item_amount["gross_amount_round"])
                    )
                    entry.time = time_str

                    db.add(entry)
                    total_deal_price += float(entry.net_amount)

            found_match = True
            break

        # If we have add-ons in request, check if they match existing add-ons
        elif data.add_on_no and deal_addons:
            existing_addon_codes = {
                addon.add_on_no: addon.item_quantity for addon in deal_addons
            }
            # print("existing set ", set(existing_addon_codes.keys()))
            if set(existing_addon_codes.keys()) == set(data.add_on_no.keys()):
                # Update quantities for all items in the deal
                for entry in deal_entries:
                    if entry.item_quantity >= 999:
                        raise HTTPException(
                            status_code=400, detail="Deal quantity cannot exceed 999."
                        )
                    entry.item_quantity += 1
                    deal_quantity = entry.item_quantity

                    # Find matching item in adjusted_items
                    matching_item = next(
                        (
                            item
                            for item in adjusted_items
                            if item["item_id"] == entry.item_code
                        ),
                        None,
                    )
                    if matching_item:
                        # Recalculate amounts with new quantity
                        item_amount = await calculate_amounts(
                            matching_item["adjusted_price"],
                            entry.item_quantity,
                            matching_item["cgst_percent"],
                            matching_item["sgst_percent"],
                        )

                        # Update entry with new amounts
                        entry.cgst_amount = Decimal(str(item_amount["cgst_amount"]))
                        entry.sgst_amount = Decimal(str(item_amount["sgst_amount"]))
                        entry.net_amount = Decimal(str(item_amount["net_amount"]))
                        entry.gross_amount = Decimal(str(item_amount["gross_amount"]))
                        entry.total_amount = Decimal(str(item_amount["total_amount"]))
                        entry.roundvalue_post_disc = Decimal(
                            str(item_amount["net_amount_round"])
                        )
                        entry.rounding = Decimal(
                            str(item_amount["rounding_diffreance"])
                        )
                        entry.actual_tax_amount = Decimal(
                            str(item_amount["actual_tax_amount"])
                        )
                        entry.round_tax_amount = Decimal(
                            str(item_amount["round_tax_amount"])
                        )
                        entry.round_gross_amount = Decimal(
                            str(item_amount["gross_amount_round"])
                        )
                        entry.time = time_str

                        db.add(entry)
                        total_deal_price += float(entry.net_amount)

                # Update add-on quantities
                for addon in deal_addons:
                    if addon.item_quantity >= 999:
                        raise HTTPException(
                            status_code=400, detail="Item quantity cannot exceed 999."
                        )
                    addon.item_quantity += 1

                    # Get add-on details
                    addon_details = await get_addon_details(
                        addon_no=addon.add_on_no,
                        store_code=entries.store_code,
                        reference_value=data.deal_no,
                        channel=entries.channel,
                        db=db,
                    )

                    # Recalculate add-on amounts
                    addon_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        addon.item_quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )

                    addon.cgst_amount = Decimal(str(addon_amount["cgst_amount"]))
                    addon.sgst_amount = Decimal(str(addon_amount["sgst_amount"]))
                    addon.net_amount = Decimal(str(addon_amount["net_amount"]))
                    addon.gross_amount = Decimal(str(addon_amount["gross_amount"]))
                    addon.total_amount = Decimal(str(addon_amount["total_amount"]))
                    addon.roundvalue_post_disc = Decimal(
                        str(addon_amount["net_amount_round"])
                    )
                    addon.rounding = Decimal(str(addon_amount["rounding_diffreance"]))
                    addon.actual_tax_amount = Decimal(
                        str(addon_amount["actual_tax_amount"])
                    )
                    addon.round_tax_amount = Decimal(
                        str(addon_amount["round_tax_amount"])
                    )
                    addon.round_gross_amount = Decimal(
                        str(addon_amount["gross_amount_round"])
                    )
                    addon.time = time_str

                    db.add(addon)
                    total_deal_price += float(addon_amount["net_amount"])

                found_match = True
                break

    # If no match found, create new deal entry
    if not found_match:
        # Create new deal entry
        stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no
        )
        result = await db.execute(stmt)
        existing_entries = result.scalars().all()
        line_no = max((entry.line_no for entry in existing_entries), default=0)
        deal_line_no = line_no + 1000

        # Create new entries for each item in the deal
        new_entries = []
        first_item_line_no = None  # Store the first item's line number
        for i, item in enumerate(adjusted_items, start=1):
            item_line_no = line_no + (i * 1000)
            if first_item_line_no is None:
                first_item_line_no = item_line_no  # Store the first item's line number


            item_amount = await calculate_amounts(
                item["adjusted_price"], 1, item["cgst_percent"], item["sgst_percent"]
            )

            new_entry = TransactionSalesEntryPosBilling(
                unique_number=data.unique_no,
                line_no=item_line_no,
                bill_no=entries.bill_no,
                receipt_no=entries.receipt_no,
                store_code=entries.store_code,
                pos_terminal_no=entries.pos_terminal_no,
                pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                employee_code=entries.employee_code,
                item_code=item["item_id"],
                item_description=item["item_description"],
                # item_unit_price=item["adjusted_price"],
                item_unit_price=item["item_unit_price"],
                # item_regular_price=item["adjusted_price"],
                manager_code=entries.manager_code,
                item_modifier=False,
                channel=entries.channel,
                deal_no=deal_details["deal_no"],
                deal_line_no=deal_line_no,
                time=time_str,
                cgst_percent=item["cgst_percent"],
                cgst_amount=item_amount.get("cgst_amount", 0),
                sgst_percent=item["sgst_percent"],
                sgst_amount=item_amount.get("sgst_amount", 0),
                net_amount=item["adjusted_price"],
                gross_amount=item_amount.get("gross_amount", 0),
                total_amount=item_amount.get("total_amount", 0),
                round_tax_amount=item_amount.get("round_tax_amount", 0),
                actual_tax_amount=item_amount.get("actual_tax_amount", 0),
                roundvalue_post_disc=item_amount.get("net_amount_round", 0),
                rounding=item_amount.get("rounding_diffreance", 0),
                round_gross_amount=item_amount.get("gross_amount_round", 0),
                item_quantity=1,
                deal_mod_size_group=item["deal_mod_size_group"],
                deal_mod_size_index=item["deal_mod_size_index"],
            )
            new_entries.append(new_entry)
            total_deal_price += float(item_amount.get("total_amount", 0))
        db.add_all(new_entries)

        # Handle add-ons if present
        if data.add_on_no:
            for add_on_no, quantity in data.add_on_no.items():
                # Create new add-on entry
                # print("gettting hereeeeeeee")

                addon_details = await get_addon_details(
                    addon_no=add_on_no,
                    store_code=entries.store_code,
                    reference_value=data.deal_no,
                    channel=entries.channel,
                    db=db,
                )

                first_line_no = None  # To store the first item's line number
                if addon_details["multiple_row"]:
                    try:
                        deal_details = await fetch_default_deal_items(
                            add_on_no, entries.store_code, entries.channel, db
                        )
                        adjusted_items = await deal_item_price_calculation(
                            deal_details, db
                        )
                    except Exception as e:
                        raise HTTPException(
                            status_code=500,
                            detail=f"Error fetching deal details: {str(e)}",
                        )
                    for def_items in adjusted_items:
                        # Create new default item entry
                        item_amount = await calculate_amounts(
                            def_items["adjusted_price"],
                            def_items.get("min_qty", 1),  # Use min_qty or default to 1
                            def_items["cgst_percent"],
                            def_items["sgst_percent"],
                        )

                        # Get next line number
                        new_line_no = await get_next_line_no(data.unique_no, db)

                        # Store the first line number if not set
                        if first_line_no is None:
                            first_line_no = new_line_no

                        # Build the new entry
                        new_entry = TransactionSalesEntryPosBilling(
                            unique_number=data.unique_no,
                            line_no=new_line_no,
                            bill_no=entries.bill_no,
                            receipt_no=entries.receipt_no,
                            store_code=entries.store_code,
                            pos_terminal_no=entries.pos_terminal_no,
                            pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                            employee_code=entries.employee_code,
                            item_code=def_items["item_id"],
                            item_description=def_items["item_description"],
                            item_quantity=def_items.get("min_qty", 1),
                            # item_unit_price=Decimal(def_items["adjusted_price"]),
                            item_unit_price=Decimal(def_items["item_unit_price"]),
                            manager_code=entries.manager_code,
                            item_modifier=False,
                            channel=entries.channel,
                            cgst_percent=def_items["cgst_percent"],
                            cgst_amount=item_amount["cgst_amount"],
                            sgst_percent=def_items["sgst_percent"],
                            sgst_amount=item_amount["sgst_amount"],
                            time=time_str,
                            deal_no=add_on_no,
                            deal_line_no=first_line_no,  # Use the first line number
                            net_amount=item_amount["net_amount"],
                            gross_amount=item_amount["gross_amount"],
                            total_amount=item_amount["total_amount"],
                            round_tax_amount=item_amount["round_tax_amount"],
                            actual_tax_amount=item_amount["actual_tax_amount"],
                            roundvalue_post_disc=item_amount["net_amount_round"],
                            rounding=item_amount["rounding_diffreance"],
                            round_gross_amount=item_amount["gross_amount_round"],
                            add_on_no=add_on_no,
                            add_on_line_no=str(
                                first_item_line_no
                            ),
                            deal_mod_size_group=def_items["deal_mod_size_group"],
                            deal_mod_size_index=def_items["deal_mod_size_index"],
                                # Use the first deal item's line number
                        )

                        db.add(new_entry)
                        new_entries.append(new_entry)
                        total_deal_price += float(item_amount["net_amount"])
                else:
                    addon_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )

                    new_addon_line_no = await get_next_line_no(data.unique_no, db)

                    addon_entry = TransactionSalesEntryPosBilling(
                        unique_number=data.unique_no,
                        line_no=new_addon_line_no,
                        bill_no=entries.bill_no,
                        receipt_no=entries.receipt_no,
                        store_code=entries.store_code,
                        pos_terminal_no=entries.pos_terminal_no,
                        pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                        employee_code=entries.employee_code,
                        item_code=addon_details["addon_no"],
                        item_description=addon_details["description"],
                        item_unit_price=Decimal(str(addon_amount["item_unit_price"])),
                        item_quantity=quantity,
                        manager_code=entries.manager_code,
                        item_modifier=False,
                        channel=entries.channel,
                        cgst_percent=addon_details["cgst_percent"],
                        cgst_amount=Decimal(str(addon_amount["cgst_amount"])),
                        sgst_percent=addon_details["sgst_percent"],
                        sgst_amount=Decimal(str(addon_amount["sgst_amount"])),
                        time=time_str,
                        net_amount=Decimal(str(addon_amount["net_amount"])),
                        gross_amount=Decimal(str(addon_amount["gross_amount"])),
                        total_amount=Decimal(str(addon_amount["total_amount"])),
                        round_tax_amount=Decimal(str(addon_amount["round_tax_amount"])),
                        actual_tax_amount=Decimal(
                            str(addon_amount["actual_tax_amount"])
                        ),
                        roundvalue_post_disc=Decimal(
                            str(addon_amount["net_amount_round"])
                        ),
                        rounding=Decimal(str(addon_amount["rounding_diffreance"])),
                        round_gross_amount=Decimal(
                            str(addon_amount["gross_amount_round"])
                        ),
                        add_on_no=addon_details["addon_no"],
                        add_on_line_no=str(
                            first_item_line_no
                        ),  # Use the first deal item's line number
                    )

                    db.add(addon_entry)
                    new_entries.append(addon_entry)
                    total_deal_price += float(addon_amount["net_amount"])

    try:
        await db.commit()

    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to save changes to database: {str(e)}"
        )

    get_user_cart = await get_user_cart_status(entries.employee_code, db)
    return {
        "message": "Deal added to cart successfully",
        "deal_price": total_deal_price,
        "deal_no": data.deal_no,
        "deal_name": get_deal_entry.deal_description,
        "deal_quantity": deal_quantity,
        # "items": response_data,
        "get_user_cart": get_user_cart,
        "line_no": deal_line_no if "deal_line_no" in locals() else None,
    }


# @router.put("/void-item-and-deals/", dependencies=[Depends(check_permissions)])
# async def void_items_addon_and_deals(
#     data: VoidLine,
#     db: AsyncSession = Depends(get_app_db),
#     # current_user: dict = Depends(get_current_user),
#     request: Request = None,  # to access headers manually
# ):
#     entries = await get_transaction_header(db, data.unique_no)
#     if not entries:
#         raise HTTPException(status_code=404, detail="Transaction header not found")

#     # Check if payment has started
#     if entries.time_when_payment_started:
#         # If payment has started, manager token is required
#         manager_token = request.headers.get("X-Manager-Token", None)
#         if not manager_token:
#             raise HTTPException(
#                 status_code=403,
#                 detail="Manager access required to void items after payment has started",
#             )
#         # Manually get manager user from token
#         try:
#             current_manager = await get_manager_user(manager_token)
#         except Exception as e:
#             raise HTTPException(status_code=403, detail="Invalid manager token")
#     else:
#         # Before payment, only employee access is allowed (current_user already validated)
#         current_manager = None
#     # Check if payment has started
#     print("current_manager", current_manager)

#     try:
#         voucher_stmt = select(CouponMaster).where(CouponMaster.issued_unique_no == data.unique_no,CouponMaster.status!='voided')
#         voucher_result = await db.execute(voucher_stmt)
#         voucher_entries = voucher_result.scalars().all()
#         if voucher_entries:
#             # Restore voucher status
#             for entry in voucher_entries:
#                 entry.status = "active"
#                 db.add(entry)  # ensure update is tracked

#             # Delete discount record(s)
#             delete_discount_entry = delete(TransactionDiscountRecords).where(
#                 TransactionDiscountRecords.unique_number == data.unique_no
#             )
#             await db.execute(delete_discount_entry)
#             # Commit everything together
#             await db.commit()
#     except:
#         pass
#     """Void an item, deal, or add-on in the cart."""
#     query = select(TransactionSalesEntryPosBilling).filter(
#         TransactionSalesEntryPosBilling.unique_number == data.unique_no
#     )
#     result = await db.execute(query)
#     item_entries = result.scalars().all()
#     if not item_entries:
#         raise HTTPException(
#             status_code=404, detail="Unique number not found in the database"
#         )
#     # Void by item
#     if data.type == "item":
#         if not data.line_no:
#             return {"status": "error", "message": "Item line number is required"}

#         # First, find the main item
#         query = select(TransactionSalesEntryPosBilling).filter(
#             TransactionSalesEntryPosBilling.unique_number == data.unique_no,
#             TransactionSalesEntryPosBilling.line_no == data.line_no,
#         )
#         result = await db.execute(query)
#         item_entry = result.scalars().first()

#         if not item_entry:
#             return {
#                 "status": "error",
#                 "message": "No matching record found for the provided unique number and line number",
#             }

#         if item_entry.status == "voided":
#             return {"status": "error", "message": "Item is already voided"}

#         voucher_stmt = select(CouponMaster).where(
#             CouponMaster.issued_unique_no == data.unique_no,
#             CouponMaster.status != 'voided'
#         )
#         voucher_result = await db.execute(voucher_stmt)
#         voucher_entries = voucher_result.scalars().all()

#         if voucher_entries:
#             for entry in voucher_entries:
#                 entry.status = "voided"
#                 if current_manager:
#                     manager_data = await log_manager_action(
#                         db=db,
#                         unique_number=data.unique_no,
#                         void_line = True,
#                         apply_coupon=True,
#                         item_code=data.item_code,
#                         line_no = data.line_no,
#                         manager_code= current_manager.get("user_id"),
#                         manager_name= current_manager.get("user_name"),
#                         store_code=entries.store_code,
#                     )
#                 db.add(entry)
#             await db.commit()

#         # Find all add-ons linked to this item
#         addon_query = select(TransactionSalesEntryPosBilling).filter(
#             TransactionSalesEntryPosBilling.unique_number == data.unique_no,
#             TransactionSalesEntryPosBilling.add_on_line_no == data.line_no,
#             TransactionSalesEntryPosBilling.status != "voided",
#         )
#         addon_result = await db.execute(addon_query)
#         addon_entries = addon_result.scalars().all()

#         # Void all add-ons first
#         voided_addons = []
#         for addon in addon_entries:
#             addon.status = "voided"
#             if current_manager:
#                 manager_data = await log_manager_action(
#                     db=db,
#                     unique_number=data.unique_no,
#                     void_line = True,
#                     line_no = addon.line_no,
#                     item_code=addon.item_code,
#                     manager_code= current_manager.get("user_id"),
#                     manager_name= current_manager.get("user_name"),
#                     store_code=entries.store_code,
#                     )
#                 addon.manager_code = manager_data.manager_code
#             db.add(addon)
#             voided_addons.append(
#                 {
#                     "line_no": addon.line_no,
#                     "item_code": addon.item_code,
#                     "add_on_no": addon.add_on_no,
#                 }
#             )

#         # Then void the main item
#         item_entry.status = "voided"

#         try:
#             if current_manager:
#                 print("inside this current manager",current_manager)
#                 try:
#                     if current_manager:
#                         manager_data = await log_manager_action(
#                             db=db,
#                             unique_number=data.unique_no,
#                             void_line = True,
#                             line_no = item_entry.line_no,
#                             item_code = item_entry.item_code,
#                             manager_code= current_manager.get("user_id"),
#                             manager_name= current_manager.get("user_name"),
#                             store_code=entries.store_code,
#                             )
#                         item_entry.manager_code = manager_data.manager_code
#                 except:
#                     item_entry.manager_code = None

#             db.add(item_entry)
#             await db.commit()
#             get_user_cart = await get_user_cart_status(entries.employee_code, db)
#             return {
#                 "status": "success",
#                 "message": f"Item and {len(voided_addons)} add-ons voided successfully",
#                 "get_user_cart": get_user_cart,
#                 "voided_item": {
#                     "line_no": item_entry.line_no,
#                     "item_code": item_entry.item_code,
#                 },
#                 "voided_addons": voided_addons,
#             }
#         except Exception as e:
#             await db.rollback()
#             raise HTTPException(
#                 status_code=500, detail=f"Failed to void item and add-ons: {str(e)}"
#             )

#     # Void by deal
#     elif data.type == "deal":
#         if not data.deal_no or not data.deal_line_no:
#             return {
#                 "status": "error",
#                 "message": "Deal number and deal line number are required",
#             }

#         # First find all items in the deal
#         query = select(TransactionSalesEntryPosBilling).filter(
#             TransactionSalesEntryPosBilling.unique_number == data.unique_no,
#             TransactionSalesEntryPosBilling.deal_no == data.deal_no,
#             TransactionSalesEntryPosBilling.deal_line_no == data.deal_line_no,
#         )
#         result = await db.execute(query)
#         item_entries = result.scalars().all()

#         if not item_entries:
#             return {
#                 "status": "error",
#                 "message": "No matching records found for the provided unique number, deal number, and deal line number",
#             }

#         # Find all add-ons linked to this deal
#         addon_query = select(TransactionSalesEntryPosBilling).filter(
#             TransactionSalesEntryPosBilling.unique_number == data.unique_no,
#             TransactionSalesEntryPosBilling.add_on_line_no == data.deal_line_no,
#             TransactionSalesEntryPosBilling.status != "voided",
#         )
#         addon_result = await db.execute(addon_query)
#         addon_entries = addon_result.scalars().all()

#         # Track voided items and add-ons
#         voided_items = []
#         voided_addons = []
#         updated_count = 0

#         # Void all deal items
#         for item_entry in item_entries:
#             if item_entry.status != "voided":
#                 item_entry.status = "voided"
#                 if current_manager:
#                     manager_data = await log_manager_action(
#                         db=db,
#                         unique_number=data.unique_no,
#                         void_line = True,
#                         void_deal=True,
#                         deal_no=data.deal_no,
#                         line_no = item_entry.line_no,
#                         item_code = item_entry.item_code,
#                         manager_code= current_manager.get("user_id"),
#                         manager_name= current_manager.get("user_name"),
#                         store_code=entries.store_code,
#                         )
#                     if manager_data:
#                         item_entry.manager_code = manager_data.manager_code
#                 db.add(item_entry)
#                 updated_count += 1
#                 voided_items.append(
#                     {
#                         "line_no": item_entry.line_no,
#                         "item_code": item_entry.item_code,
#                         "deal_no": item_entry.deal_no,
#                         "deal_line_no": item_entry.deal_line_no,
#                     }
#                 )

#         # Void all associated add-ons
#         for addon in addon_entries:
#             addon.status = "voided"
#             if current_manager:
#                 manager_data = await log_manager_action(
#                     db=db,
#                     unique_number=data.unique_no,
#                     void_line = True,
#                     void_add_on=True,
#                     line_no = item_entry.line_no,
#                     item_code = item_entry.item_code,
#                     manager_code= current_manager.get("user_id"),
#                     manager_name= current_manager.get("user_name"),
#                     store_code=entries.store_code,
#                 )
#                 if manager_data:
#                     addon.manager_code = manager_data.manager_code
#             db.add(addon)
#             voided_addons.append(
#                 {
#                     "line_no": addon.line_no,
#                     "item_code": addon.item_code,
#                     "add_on_no": addon.add_on_no,
#                 }
#             )
#         if data.deal_no:
#             try:
#                 stmt = select(EmployeeMeal).where(
#                     EmployeeMeal.unique_number == data.unique_no,
#                     EmployeeMeal.line_no == data.deal_line_no,
#                 )
#                 result = await db.execute(stmt)
#                 all_entries = result.scalar_one()
#                 if all_entries:
#                     await db.delete(all_entries)
#                     # await db.commit()

#             except:
#                 pass

#         if updated_count > 0 or voided_addons:
#             try:
#                 await db.commit()
#                 get_user_cart = await get_user_cart_status(entries.employee_code, db)
#                 return {
#                     "status": "success",
#                     "message": f"{updated_count} deal items and {len(voided_addons)} add-ons voided successfully",
#                     "get_user_cart": get_user_cart,
#                     "voided_items": voided_items,
#                     "voided_addons": voided_addons,
#                 }
#             except Exception as e:
#                 await db.rollback()
#                 raise HTTPException(
#                     status_code=500, detail=f"Failed to void deal and add-ons: {str(e)}"
#                 )

#         return {"status": "info", "message": "All items are already voided"}

#     return {"status": "error", "message": "Invalid type. Must be 'item' or 'deal'"}


@router.put("/void-item-and-deals/", dependencies=[Depends(check_permissions)])
async def void_items_addon_and_deals(
    data: VoidLine,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None,  # to access headers manually
):
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction header not found")

    # Check if payment has started
    if entries.time_when_payment_started:
        # If payment has started, manager token is required
        manager_token = request.headers.get("X-Manager-Token", None)
        if not manager_token:
            raise HTTPException(
                status_code=403,
                detail="Manager access required to void items after payment has started",
            )
        # Manually get manager user from token
        try:
            current_manager = await get_manager_user(manager_token)
        except Exception as e:
            raise HTTPException(status_code=403, detail="Invalid manager token")
    else:
        # Before payment, only employee access is allowed (current_user already validated)
        current_manager = None
    # Check if payment has started
    print("current_manager", current_manager)

    try:
        voucher_stmt = select(CouponMaster).where(CouponMaster.issued_unique_no == data.unique_no,CouponMaster.status!='voided')
        voucher_result = await db.execute(voucher_stmt)
        voucher_entries = voucher_result.scalars().all()
        if voucher_entries:
            # Restore voucher status
            for entry in voucher_entries:
                entry.status = "active"
                db.add(entry)  # ensure update is tracked

            # Delete discount record(s)
            delete_discount_entry = delete(TransactionDiscountRecords).where(
                TransactionDiscountRecords.unique_number == data.unique_no
            )
            await db.execute(delete_discount_entry)
            # Commit everything together
            await db.commit()
    except:
        pass
    """Void an item, deal, or add-on in the cart."""
    query = select(TransactionSalesEntryPosBilling).filter(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no
    )
    result = await db.execute(query)
    item_entries = result.scalars().all()
    if not item_entries:
        raise HTTPException(
            status_code=404, detail="Unique number not found in the database"
        )
    # Void by item
    if data.type == "item":
        if not data.line_no:
            return {"status": "error", "message": "Item line number is required"}

        # First, find the main item
        query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.line_no == data.line_no,
        )
        result = await db.execute(query)
        item_entry = result.scalars().first()

        if not item_entry:
            return {
                "status": "error",
                "message": "No matching record found for the provided unique number and line number",
            }

        if item_entry.status == "voided":
            return {"status": "error", "message": "Item is already voided"}

        voucher_stmt = select(CouponMaster).where(
            CouponMaster.issued_unique_no == data.unique_no,
            CouponMaster.status != 'voided'
        )
        voucher_result = await db.execute(voucher_stmt)
        voucher_entries = voucher_result.scalars().all()

        if voucher_entries:
            for entry in voucher_entries:
                entry.status = "voided"
                if current_manager:
                    manager_data = await log_manager_action(
                        db=db,
                        unique_number=data.unique_no,
                        void_line = True,
                        apply_coupon=True,
                        item_code=data.item_code,
                        line_no = data.line_no,
                        manager_code= current_manager.get("user_id"),
                        manager_name= current_manager.get("user_name"),
                        store_code=entries.store_code,
                    )
                db.add(entry)
            await db.commit()

        # Find all add-ons linked to this item
        addon_query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.add_on_line_no == data.line_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        addon_result = await db.execute(addon_query)
        addon_entries = addon_result.scalars().all()

        # Void all add-ons first
        voided_addons = []
        for addon in addon_entries:
            addon.status = "voided"
            if current_manager:
                manager_data = await log_manager_action(
                    db=db,
                    unique_number=data.unique_no,
                    void_line = True,
                    line_no = addon.line_no,
                    item_code=addon.item_code,
                    manager_code= current_manager.get("user_id"),
                    manager_name= current_manager.get("user_name"),
                    store_code=entries.store_code,
                    )
                addon.manager_code = manager_data.manager_code
            db.add(addon)
            voided_addons.append(
                {
                    "line_no": addon.line_no,
                    "item_code": addon.item_code,
                    "add_on_no": addon.add_on_no,
                }
            )

        # Then void the main item
        item_entry.status = "voided"

        try:
            if current_manager:
                print("inside this current manager",current_manager)
                try:
                    if current_manager:
                        manager_data = await log_manager_action(
                            db=db,
                            unique_number=data.unique_no,
                            void_line = True,
                            line_no = item_entry.line_no,
                            item_code = item_entry.item_code,
                            manager_code= current_manager.get("user_id"),
                            manager_name= current_manager.get("user_name"),
                            store_code=entries.store_code,
                            )
                        item_entry.manager_code = manager_data.manager_code
                except:
                    item_entry.manager_code = None

            db.add(item_entry)

            # NEW: collect the precise lines voided in this operation
            voided_line_nos = [addon.line_no for addon in addon_entries]  # NEW
            voided_line_nos.append(item_entry.line_no)                    # NEW

            await db.commit()

            to_print = await void_line_block_handler(
                db=db,
                transaction_no=data.unique_no,
                line_nos=voided_line_nos,
                current_user=current_user,         # existing employee from Depends
                current_manager=current_manager,   # None unless manager token validated
            )

            get_user_cart = await get_user_cart_status(entries.employee_code, db)
            resp = {
                "status": "success",
                "message": f"Item and {len(voided_addons)} add-ons voided successfully",
                "get_user_cart": get_user_cart,
                "voided_item": {
                    "line_no": item_entry.line_no,
                    "item_code": item_entry.item_code,
                },
                "voided_addons": voided_addons,
            }
            if to_print is not None:
                resp["to_print"] = to_print
            return resp
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Failed to void item and add-ons: {str(e)}"
            )

    # Void by deal
    elif data.type == "deal":
        if not data.deal_no or not data.deal_line_no:
            return {
                "status": "error",
                "message": "Deal number and deal line number are required",
            }

        # First find all items in the deal
        query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.deal_no == data.deal_no,
            TransactionSalesEntryPosBilling.deal_line_no == data.deal_line_no,
        )
        result = await db.execute(query)
        item_entries = result.scalars().all()

        if not item_entries:
            return {
                "status": "error",
                "message": "No matching records found for the provided unique number, deal number, and deal line number",
            }

        # Find all add-ons linked to this deal
        addon_query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.add_on_line_no == data.deal_line_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        addon_result = await db.execute(addon_query)
        addon_entries = addon_result.scalars().all()

        # Track voided items and add-ons
        voided_items = []
        voided_addons = []
        updated_count = 0

        # Void all deal items
        for item_entry in item_entries:
            if item_entry.status != "voided":
                item_entry.status = "voided"
                if current_manager:
                    manager_data = await log_manager_action(
                        db=db,
                        unique_number=data.unique_no,
                        void_line = True,
                        void_deal=True,
                        deal_no=data.deal_no,
                        line_no = item_entry.line_no,
                        item_code = item_entry.item_code,
                        manager_code= current_manager.get("user_id"),
                        manager_name= current_manager.get("user_name"),
                        store_code=entries.store_code,
                        )
                    if manager_data:
                        item_entry.manager_code = manager_data.manager_code
                db.add(item_entry)
                updated_count += 1
                voided_items.append(
                    {
                        "line_no": item_entry.line_no,
                        "item_code": item_entry.item_code,
                        "deal_no": item_entry.deal_no,
                        "deal_line_no": item_entry.deal_line_no,
                    }
                )

        # Void all associated add-ons
        for addon in addon_entries:
            addon.status = "voided"
            if current_manager:
                manager_data = await log_manager_action(
                    db=db,
                    unique_number=data.unique_no,
                    void_line = True,
                    void_add_on=True,
                    line_no = item_entry.line_no,
                    item_code = item_entry.item_code,
                    manager_code= current_manager.get("user_id"),
                    manager_name= current_manager.get("user_name"),
                    store_code=entries.store_code,
                )
                if manager_data:
                    addon.manager_code = manager_data.manager_code
            db.add(addon)
            voided_addons.append(
                {
                    "line_no": addon.line_no,
                    "item_code": addon.item_code,
                    "add_on_no": addon.add_on_no,
                }
            )
        if data.deal_no:
            try:
                stmt = select(EmployeeMeal).where(
                    EmployeeMeal.unique_number == data.unique_no,
                    EmployeeMeal.line_no == data.deal_line_no,
                )
                result = await db.execute(stmt)
                all_entries = result.scalar_one()
                if all_entries:
                    await db.delete(all_entries)
                    # await db.commit()

            except:
                pass

        if updated_count > 0 or voided_addons:
            try:
                # NEW: gather the exact line numbers we just voided
                voided_line_nos = [x["line_no"] for x in voided_items] + [x["line_no"] for x in voided_addons]  # NEW

                await db.commit()

                to_print = await void_line_block_handler(
                    db=db,
                    transaction_no=data.unique_no,
                    line_nos=voided_line_nos,
                    current_user=current_user,
                    current_manager=current_manager,
                )

                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                resp = {
                    "status": "success",
                    "message": f"{updated_count} deal items and {len(voided_addons)} add-ons voided successfully",
                    "get_user_cart": get_user_cart,
                    "voided_items": voided_items,
                    "voided_addons": voided_addons,
                }
                if to_print is not None:
                    resp["to_print"] = to_print
                return resp
            except Exception as e:
                await db.rollback()
                raise HTTPException(
                    status_code=500, detail=f"Failed to void deal and add-ons: {str(e)}"
                )

        return {"status": "info", "message": "All items are already voided"}

    return {"status": "error", "message": "Invalid type. Must be 'item' or 'deal'"}


@router.put("/void-transaction/", dependencies=[Depends(check_permissions)])
async def void_transaction(
    data: VoideTransactionSchema,
    db: AsyncSession = Depends(get_app_db),
    request: Request = None,
    current_user: dict = Depends(get_current_user)
):
    """Void all items in a transaction and transfer to permanent tables."""
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction header not found")
    
    user_id=current_user["user_id"]

    manager_token = request.headers.get("X-Manager-Token", None)
    disptacher_mac_id = request.headers.get("Mac-Id") 
    if not manager_token:
        raise HTTPException(
            status_code=403,
            detail="Manager access required to void items after payment has started",
        )
    # Manually get manager user from token

    current_manager = await get_manager_user(manager_token)
    billing_date = await get_billing_date(db)

    def create_reason_log(header, reason, current_date, current_time):
        return TransactionReasonLog(
            reason_text=reason,
            unique_number=data.unique_no,
            type="Void Transaction",
            date=billing_date.get("billing_date"),
            time=current_time,
            employee_code=header.employee_code,
            manager_code=header.manager_code,
            pos_terminal=header.pos_terminal_no,
            line_no=0,
        )

    try:
        if not data.reason:
            raise HTTPException(status_code=400, detail="Reason is required")

        if data.is_dispatcher_order:
            print("getting this or")
            dispatcher_order = await get_dispatcher_order(db, data.unique_no)
            external_order_id = None
            try:
                stmt = select(OrderServStagHeader.external_order_id).where(
                    OrderServStagHeader.order_id == dispatcher_order.order_serv_order_id
                )
                result = await db.execute(stmt)
                external_order_id = result.scalar_one_or_none()
            except:
                external_order_id = None
                print("external order id not found in the SF_PXL_Transaction_Order_Serv_Header table")


            if not dispatcher_order:
                raise HTTPException(status_code=404, detail="Dispatcher order not found.")
            if dispatcher_order.mfr == True and dispatcher_order.is_aggregator == True:
                raise HTTPException(status_code=400, detail="Cannot void aggregator where MFR is done.")

            try:
                cancellation_logger.info("Inside the try block")

                if data.rejection_id and dispatcher_order:
                    cancellation_logger.info(
                        f"Initiating cancellation flow for channel '{dispatcher_order.channel}' with rejection ID '{data.rejection_id}'"
                    )

                    select_agg_channel = select(AggregatorReasons).where(
                        AggregatorReasons.channel == dispatcher_order.channel,
                        AggregatorReasons.rejection_message_id == data.rejection_id
                    )
                    select_agg = await db.execute(select_agg_channel)
                    select_agg_result = select_agg.scalars().first()

                    if not select_agg_result:
                        cancellation_logger.error(
                            f"No matching aggregator record found for channel '{dispatcher_order.channel}' and rejection_id '{data.rejection_id}'"
                        )
                        raise HTTPException(status_code=404, detail="Aggregator configuration not found")

                    url = select_agg_result.agg_url
                    headers = {select_agg_result.api_key: select_agg_result.api_value}

                    payload = {
                        "pos_order_id": external_order_id,
                        "orderserv_order_id": dispatcher_order.order_serv_order_id,
                        "external_order_id": external_order_id,
                        "store": entries.store_code,
                        "channel": entries.channel,
                        "pos_cancel_datetime": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                        "reason_for_rejection": data.reason,
                        "rejection_message_id": data.rejection_id
                    }

                    cancellation_logger.debug(f"Prepared cancellation payload: {payload}")
                    cancellation_logger.info(f"Sending cancellation request to {url}")

                    response_data = {}
                    max_retries = 3
                    print("mmanager id", current_manager.get("user_id"))

                    for attempt in range(1, max_retries + 1):
                        try:
                            cancellation_logger.info(f"Attempt {attempt}/{max_retries} to send cancellation request")

                            async with httpx.AsyncClient(timeout=30) as client:
                                response = await client.post(url, json=payload, headers=headers)

                            response_data = response.json()
                            cancellation_logger.info(f"Received response: {response_data}")

                            if (
                                response.status_code == 200 and
                                response_data.get("status") == "success" and
                                "received store cancellation request" in response_data.get("message", "").lower()
                            ):
                                cancellation_logger.info(f"Successful response received on attempt {attempt}")
                                break  # Stop retrying on success
                            else:
                                cancellation_logger.warning(
                                    f"Attempt {attempt} failed (status {response.status_code}): {response_data}"
                                )

                        except Exception as inner_e:
                            cancellation_logger.warning(f"Attempt {attempt} raised an exception: {inner_e}")

                    # Final response validation after all retries
                    if (
                        response_data.get("code") == 200 and
                        response_data.get("status") == "success" and
                        "received store cancellation request" in response_data.get("message", "").lower()
                    ):
                        log_entry = OrderServeCancellationLogs(
                            unique_number=data.unique_no,
                            order_serve_order_id=dispatcher_order.order_serv_order_id,
                            bill_no=getattr(entries, "bill_no", None),
                            store_code=entries.store_code,
                            manager_id=current_manager.get("user_id"),
                            manager_name=getattr(entries, "manager_name", None),
                            employee_id=user_id,
                            employee_name=getattr(entries, "employee_name", None),
                            url=url,
                            payload=json.dumps(payload),
                            response_data=json.dumps(response_data),
                            store_cancellation=True,
                            customer_cancellation=False,
                            reason_for_cancellation=data.reason
                        )
                        db.add(log_entry)
                        await db.commit()
                        cancellation_logger.info(f"Cancellation request accepted by OrderServ for Order ID: {external_order_id}")
                    else:
                        cancellation_logger.warning(
                            f"All retry attempts failed for Order ID: {external_order_id}. Final response: {response_data}"
                        )
                        print("getting here 1")
                        error_log = OrderServeCancellationLogs(
                            unique_number=external_order_id,
                            order_serve_order_id=dispatcher_order.order_serv_order_id,
                            bill_no=getattr(entries, "bill_no", None),
                            store_code=entries.store_code,
                            url=url,
                            payload=json.dumps(payload),
                            response_data=json.dumps(response_data),
                            store_cancellation=True,
                            customer_cancellation=False,
                            manager_id=current_manager.get("user_id"),
                            error_message="Cancellation API returned failure response after retries",
                            reason_for_cancellation=data.reason
                        )
                        db.add(error_log)
                        await db.commit()

            except Exception as e:
                cancellation_logger.exception(
                    f"Failed to process cancellation for Order ID: {getattr(dispatcher_order, 'order_serv_order_id', 'UNKNOWN')}. Error: {str(e)}"
                )
                print("getting here 2")
                error_log = OrderServeCancellationLogs(
                    unique_number=getattr(entries, "unique_number", None),
                    order_serve_order_id=getattr(dispatcher_order, "order_serv_order_id", None),
                    bill_no=getattr(entries, "bill_no", None),
                    store_code=getattr(entries, "store_code", None),
                    url=locals().get("url"),
                    payload=json.dumps(locals().get("payload")) if "payload" in locals() else None,
                    error_message=str(e),
                    store_cancellation=True,
                    customer_cancellation=False,
                    manager_id=current_manager.get("user_id"),
                    reason_for_cancellation=getattr(data, "reason", None)
                )
                db.add(error_log)
                await db.commit()

            new_closed_order = DispatcherClosedOrder(
                actual_order_timestamp=dispatcher_order.actual_order_timestamp,
                unique_number=dispatcher_order.unique_number,
                check_no=dispatcher_order.check_no,
                order_time=dispatcher_order.order_time,
                amount=dispatcher_order.amount,
                paid=dispatcher_order.paid,
                channel=dispatcher_order.channel,
                order_status="voided",
                order_landing_time=dispatcher_order.order_landing_time,
                aggregator_order_id=dispatcher_order.aggregator_order_id,
                order_serv_order_id=dispatcher_order.order_serv_order_id,
                receipt_no=dispatcher_order.receipt_no,
                mfr=dispatcher_order.mfr,
                mfr_time=dispatcher_order.mfr_time,
                is_aggregator=dispatcher_order.is_aggregator,
               
            )
            db.add(new_closed_order)
            await db.delete(dispatcher_order)
            # await db.commit()
            # return {"success": "dispatcher void-transaction"}

        # Remove EmployeeMeal entries
        try:
            stmt = select(EmployeeMeal).where(EmployeeMeal.unique_number == data.unique_no)
            result = await db.execute(stmt)
            all_entries = result.scalars().all()
            if all_entries:
                for entry in all_entries:
                    await db.delete(entry)
            await db.commit()
        except Exception as e:
            print(f"Error deleting EmployeeMeal entries: {e}")
            await db.rollback()

        # Void CouponMaster entries
        voucher_stmt = select(CouponMaster).where(CouponMaster.issued_unique_no == data.unique_no,CouponMaster.status!='voided')
        voucher_result = await db.execute(voucher_stmt)
        voucher_entries = voucher_result.scalars().all()
        if voucher_entries:
            for entry in voucher_entries:
                entry.status = "active"
            await db.commit()
        else:
            try:
                select_discount=await db.execute(select(TransactionDiscountRecords).where(
                    TransactionDiscountRecords.unique_number==data.unique_no))
                discount_result = select_discount.scalar_one_or_none()
                if discount_result:
                    HO_API_URL = "http://192.168.10.81:8000"
                    # HO_API_URL = "http://localhost:7000"
                    async with httpx.AsyncClient() as client:
                        response = await client.post(
                            f"{HO_API_URL}/void-coupon/", json={"unique_no":data.unique_no,"coupon_code":discount_result.coupon_Master_Id}
                        )
                    if response.status_code == 200:
                        print(f"Coupon voided in HO successfully.")
            except Exception as e:
                pass

        current_datetime = datetime.now(pytz.timezone("Asia/Kolkata"))
        current_date = current_datetime.date()
        current_time = current_datetime.strftime("%H:%M:%S")

        # Fetch transaction header and sales entries in one go
        header_query = select(TransactionHeaderPosBilling).where(TransactionHeaderPosBilling.transaction_number == data.unique_no)
        header_result = await db.execute(header_query)
        header = header_result.scalars().first()
        if not header:
            raise HTTPException(status_code=404, detail="Transaction header not found")

        sales_query = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            # TransactionSalesEntryPosBilling.status != "voided"
        )
        sales_result = await db.execute(sales_query)
        sales_entries = sales_result.scalars().all()

        sales_payment_query = select(TransactionPaymentEntryPosBilling).where(
            TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
            TransactionPaymentEntryPosBilling.status != "voided"
        )
        sales_payment_result = await db.execute(sales_payment_query)
        sales_payment_entries = sales_payment_result.scalars().all()
        

        # If no sales entries, transfer header only
        if not sales_entries:
            new_header = TransactionHeader(
                transaction_number=header.transaction_number,
                bill_no=header.bill_no,
                store_code=header.store_code,
                pos_terminal_no=header.pos_terminal_no,
                pos_terminal_no_created_on=header.pos_terminal_no_created_on,
                mac_id=header.mac_id if header.mac_id else disptacher_mac_id,
                receipt_no=header.receipt_no,
                billing_start_date=billing_date.get("billing_date"),
                billing_end_date=billing_date.get("billing_date") or current_date,
                billing_start_time=header.billing_start_time,
                billing_end_time=header.billing_end_time or current_time,
                employee_code=header.employee_code if header.employee_code else user_id,
                time_when_payment_started=header.time_when_payment_started or time(0, 0, 0),
                time_when_payment_ended=header.time_when_payment_ended or time(0,0,0),
                total_quantity_in_bill=header.total_quantity_in_bill or 0,
                total_items_in_bill=header.total_items_in_bill or 0,
                total_discount_amount=header.total_discount_amount or 0,
                total_manual_discount_amount=header.total_manual_discount_amount or 0,
                total_system_discount_amount=header.total_system_discount_amount or 0,
                total_net_amount=header.total_net_amount or 0,
                cgst_amount=header.cgst_amount or 0,
                sgst_amount=header.sgst_amount or 0,
                gross_amount=header.gross_amount or 0,
                payment=header.payment or 0,
                status="voided",  # overriding as per your requirement
                manager_code=header.manager_code if header.manager_code else current_manager.get("user_id"),
                mobile_number=header.mobile_number or " ",
                channel=header.channel,
                total_amount=header.total_amount or 0,
                rounding=header.rounding or 0,
                rounded_discount=header.rounded_discount or 0,
                roundvalue_post_disc=header.roundvalue_post_disc or 0,
                actual_tax_amount=header.actual_tax_amount or 0,
                round_tax_amount=header.round_tax_amount or 0,
                round_gross_amount=header.round_gross_amount or 0,
                # retrieved_from_receipt_number=None,   # temp table does not have this
                # is_refund=False,                      # temp table missing → default False
                # print_count=0,                        # temp table missing → default 0
                vehicle_no=header.vehicle_no if header.vehicle_no else None,
                park_time=header.park_time if header.park_time else None,
                retrieve_park_time=header.retrieve_park_time if header.retrieve_park_time else None,
                system_date=header.system_date or current_date,
                retrieved_on_mac_id=header.retrieved_on_mac_id if header.retrieved_on_mac_id else None,
                created_by=header.created_by if header.created_by else None,
                pos_mac_id_created_on=header.pos_mac_id_created_on if header.pos_mac_id_created_on else None,
            )
            db.add(new_header)
            db.add(create_reason_log(header, data.reason, current_date, current_time))
            await db.commit()
            await db.execute(delete(TransactionHeaderPosBilling).where(TransactionHeaderPosBilling.transaction_number == data.unique_no))
            await db.commit()

            to_print = await void_transaction_block_handler(
                db=db,
                transaction_no=data.unique_no,
                current_user=current_user,         # existing employee from Depends
                current_manager=current_manager,   # None unless manager token validated
            )

            try:
                await process_checkwise_tenderwise(data.unique_no, db)
            except Exception as e:
                print(f"[ERROR] Failed to update checkwise tenderwise: {e}")
            

            return {
                "status": "success",
                "message": "Empty transaction header transferred to permanent table and deleted successfully",
                "deleted_at": {"date": str(current_date), "time": current_time},
                "to_print": to_print,
            }

        # Aggregate sales entry values
        stmt = select(
            TransactionSalesEntryPosBilling.item_quantity,
            TransactionSalesEntryPosBilling.item_code,
            TransactionSalesEntryPosBilling.line_no,
            TransactionSalesEntryPosBilling.net_amount,
            TransactionSalesEntryPosBilling.cgst_amount,
            TransactionSalesEntryPosBilling.sgst_amount,
            TransactionSalesEntryPosBilling.gross_amount,
            TransactionSalesEntryPosBilling.rounded_discount,
            TransactionSalesEntryPosBilling.roundvalue_post_disc,
            TransactionSalesEntryPosBilling.actual_tax_amount,
            TransactionSalesEntryPosBilling.round_tax_amount,
            TransactionSalesEntryPosBilling.round_gross_amount,
            TransactionSalesEntryPosBilling.total_amount,
            TransactionSalesEntryPosBilling.item_manual_discount_amount
        ).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        result = await db.execute(stmt)
        sales_entries_result = result.all()

        # Aggregate totals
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
        total_discount_amount = Decimal("0")
        unique_items = set()
        for (
            item_quantity, item_code, line_no, net_amount, cgst_amount, sgst_amount, gross_amount,
            rounded_discount, roundvalue_post_disc, actual_tax_amount, round_tax_amount,
            round_gross_amount, total_amount, item_manual_discount_amount
        ) in sales_entries_result:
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
            total_discount_amount += item_manual_discount_amount or Decimal("0")

        total_items = len(unique_items)
        # if total_items == 0 or total_quantity == 0:
        #     raise HTTPException(status_code=404, detail="No sales entries found for this transaction")

        # Update all sales entries to voided
        updated_count = 0
        for entry in sales_entries:
            if entry.status != "voided":
                entry.status = "voided"
                db.add(entry)
                updated_count += 1

        # Update header with new totals
        rounded_total_due = total_gross.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        # rounding_difference = rounded_total_due - total_gross
        header.total_discount_amount = total_discount_amount
        header.total_quantity_in_bill = total_quantity
        header.total_items_in_bill = total_items
        header.total_net_amount = total_net_amount
        header.cgst_amount = total_cgst
        header.sgst_amount = total_sgst
        header.gross_amount = total_gross
        # header.payment = rounded_total_due
        # header.rounding = rounding_difference
        header.rounded_discount = total_rounded_discount
        header.roundvalue_post_disc = total_roundvalue_post_disc
        header.actual_tax_amount = total_actual_tax_amount
        header.round_tax_amount = total_round_tax_amount
        header.round_gross_amount = total_round_gross_amount
        header.total_amount = _total_amount
        header.billing_end_date = billing_date.get("billing_date")
        header.billing_end_time = current_time
        header.manager_code = current_manager.get("user_id")
        db.add(header)
        await db.commit()
        await db.refresh(header)

        # Transfer to permanent tables
        new_header = TransactionHeader(
            transaction_number=header.transaction_number,
            bill_no=header.bill_no,
            store_code=header.store_code,
            pos_terminal_no=header.pos_terminal_no,
            pos_terminal_no_created_on=header.pos_terminal_no_created_on,
            mac_id=header.mac_id if header.mac_id else disptacher_mac_id,
            receipt_no=header.receipt_no,
            billing_start_date=billing_date.get("billing_date"),
            billing_end_date=billing_date.get("billing_date") or current_date,
            billing_start_time=header.billing_start_time,
            billing_end_time=header.billing_end_time or current_time,
            employee_code=header.employee_code if header.employee_code else user_id,
            time_when_payment_started=header.time_when_payment_started or time(0, 0, 0),
            time_when_payment_ended=header.time_when_payment_ended or time(0, 0, 0),
            total_quantity_in_bill=header.total_quantity_in_bill or 0,
            total_items_in_bill=header.total_items_in_bill or 0,
            total_discount_amount=header.total_discount_amount or 0,
            total_manual_discount_amount=header.total_manual_discount_amount or 0,
            total_system_discount_amount=header.total_system_discount_amount or 0,
            total_net_amount=header.total_net_amount or 0,
            cgst_amount=header.cgst_amount or 0,
            sgst_amount=header.sgst_amount or 0,
            gross_amount=header.gross_amount or 0,
            payment=header.payment or 0,
            status="voided",  # overriding as per your requirement
            manager_code=header.manager_code if header.manager_code else current_manager.get("user_id"),
            mobile_number=header.mobile_number or "",
            channel=header.channel,
            total_amount=header.total_amount or 0,
            rounding=header.rounding or 0,
            rounded_discount=header.rounded_discount or 0,
            roundvalue_post_disc=header.roundvalue_post_disc or 0,
            actual_tax_amount=header.actual_tax_amount or 0,
            round_tax_amount=header.round_tax_amount or 0,
            round_gross_amount=header.round_gross_amount or 0,
            # retrieved_from_receipt_number=None,   # temp table does not have this
            # is_refund=False,                      # temp table missing → default False
            # print_count=0,                        # temp table missing → default 0
            vehicle_no=header.vehicle_no if header.vehicle_no else None,
            park_time=header.park_time if header.park_time else None,
            retrieve_park_time=header.retrieve_park_time if header.retrieve_park_time else None,
            system_date=header.system_date or current_date,
            retrieved_on_mac_id=header.retrieved_on_mac_id if header.retrieved_on_mac_id else None,
            created_by=header.created_by if header.created_by else None,
            pos_mac_id_created_on=header.pos_mac_id_created_on if header.pos_mac_id_created_on else None,
        )
        db.add(new_header)

        # Transfer all sales entries to permanent table
        for entry in sales_entries:
            new_sales = TransactionSalesEntry(
                unique_number=entry.unique_number,
                line_no=entry.line_no,
                receipt_no=header.receipt_no,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                billing_end_date=entry.billing_end_date or current_date,
                time=entry.time,
                employee_code=entry.employee_code if entry.employee_code else user_id,
                item_code=entry.item_code,
                item_description=entry.item_description,
                item_unit_price=entry.item_unit_price,
                item_quantity=entry.item_quantity,
                item_discount_percent=entry.item_discount_percent or 0,
                item_discount_amount=entry.item_discount_amount or 0,
                manager_code=header.manager_code if header.manager_code else current_manager.get("user_id"),
                item_manual_discount_percent=entry.item_manual_discount_percent or 0,
                item_manual_discount_amount=entry.item_manual_discount_amount or 0,
                cgst_percent=entry.cgst_percent,
                cgst_amount=entry.cgst_amount,
                sgst_percent=entry.sgst_percent,
                sgst_amount=entry.sgst_amount,
                net_amount=entry.net_amount,
                total_amount=entry.total_amount,
                gross_amount=entry.gross_amount,
                deal_no=entry.deal_no or " ",
                deal_line_no=entry.deal_line_no or " ",
                deal_modifier_added_amount=entry.deal_modifier_added_amount or 0,
                deal_modifier_code=entry.deal_modifier_code or 0,
                status="voided",
                item_modifier=entry.item_modifier or 0,
                channel=entry.channel,
                add_on_no=entry.add_on_no,
                add_on_line_no=entry.add_on_line_no,
                rounding=entry.rounding,
                rounded_discount=entry.rounded_discount,
                roundvalue_post_disc=entry.roundvalue_post_disc,
                actual_tax_amount=entry.actual_tax_amount,
                round_tax_amount=entry.round_tax_amount,
                round_gross_amount=entry.round_gross_amount
            )
            db.add(new_sales)
        
        if sales_payment_entries:
            for pm in sales_payment_entries:
                new_payment= TransactionPaymentEntry(
                    unique_number=pm.unique_number,
                    line_no=pm.line_no,
                    receipt_no=pm.receipt_no,
                    bill_no=pm.bill_no,
                    store_code=pm.store_code,
                    billing_end_date=pm.billing_end_date,
                    time=pm.time, 
                    employee_code=pm.employee_code if pm.employee_code else user_id,
                    tender_code=pm.tender_code,
                    tender_name=pm.tender_name,
                    payment=pm.payment,
                    change_back=pm.change_back,
                    status='voided',
                    pos_terminal_no=pm.pos_terminal_no,
                    pos_terminal_no_created_on=pm.pos_terminal_no_created_on,
                    rounding=pm.rounding,
                    coupon_unique_number=pm.coupon_unique_number,

                )
                db.add(new_payment)
        
        # added by gomathi 30-08-2025 remove from display tables
        # Delete from display tables where unique number
        # await db.execute(
        #     delete(TransactionHeaderDisplay).where(TransactionHeaderDisplay.unique_number == data.unique_no)
        # )
        # await db.execute(
        #     delete(TransactionSalesDisplay).where(TransactionSalesDisplay.unique_number == data.unique_no)
        # )
        # ended gomathi
        await db.execute(
        update(TransactionHeaderDisplay)
        .where(
            TransactionHeaderDisplay.unique_number == data.unique_no,
            TransactionHeaderDisplay.is_voided == false()   # compiles to 0 on MSSQL
        )
        .values(is_voided=True)  # compiles to 1 for BIT
        )
        db.add(create_reason_log(header, data.reason, current_date, current_time))
        await db.commit()
        
        # Call checkwise tenderwise processor
        try:
            await process_checkwise_tenderwise(data.unique_no, db)
        except Exception as e:
            print(f"[ERROR] Failed to update checkwise tenderwise: {e}")

        void_disptacher= False
        void_transaction_flag= True
        unique_number = data.unique_no
        try:
            if data.is_dispatcher_order == True:
                void_disptacher = True
                unique_number = dispatcher_order.unique_number
                void_transaction_flag =False

            manager_data = await log_manager_action(
                db=db,
                unique_number=unique_number,
                void_transaction_dispatcher=void_disptacher,
                void_transaction=void_transaction_flag,
                # line_no = item_entry.line_no,
                # item_code = entry.coupon_number,
                manager_code= current_manager.get("user_id"),
                manager_name= current_manager.get("user_name"),
                store_code=GLOBAL_VARIABLES.get("store_code"),
            )
        except Exception as e:
            print(f"[ERROR] Manager data not found — {e}")

        # Delete from temporary tables
        await db.execute(delete(TransactionSalesEntryPosBilling).where(TransactionSalesEntryPosBilling.unique_number == data.unique_no))
        await db.execute(delete(TransactionHeaderPosBilling).where(TransactionHeaderPosBilling.transaction_number == data.unique_no))
        await db.commit()

        to_print = await void_transaction_block_handler(
                db=db,
                transaction_no=data.unique_no,
                current_user=current_user,         # existing employee from Depends
                current_manager=current_manager,   # None unless manager token validated
            )
        
        # print(to_print)
            
        return {
            "status": "success",
            "message": f"Transaction voided successfully. {updated_count} items voided and transferred to permanent tables.",
            "voided_at": {"date": str(current_date), "time": current_time},
            "to_print": to_print,
        }

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Failed to void transaction: {str(e)}")


@router.put("/update-deal-modifier-in-cart/", dependencies=[Depends(check_permissions)])
async def update_items_in_cart(
    data: UpdateItemsInCart,
    user_data: dict = Depends(get_current_user),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Step 1: Fetch the existing item entry
        query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.line_no == data.line_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        result = await db.execute(query)
        item_entry = result.scalars().first()

        if not item_entry:
            raise HTTPException(
                status_code=404, detail="Item not found in the database."
            )

        # Step 2: If item_code is different, update the item entry
        if data.item_code and data.item_code != item_entry.item_code:
            try:
                # Fetch new item details
                item_details = await get_modifier_taxes(
                    store_code=item_entry.store_code,
                    item_no=data.item_code,
                    channel=item_entry.channel,
                    db=db,
                )
                if not item_details:
                    raise HTTPException(
                        status_code=404,
                        detail=f"No item with id {data.item_code} found in database",
                    )
            except Exception as e:
                raise HTTPException(
                    status_code=500, detail=f"Error fetching item details: {str(e)}"
                )

            # Step 3: Get modifier price from DealModifiers
            try:
                price_query = select(DealModifiers.modifier_price_excl_taxes).where(
                    DealModifiers.deal_no == data.deal_no,
                    DealModifiers.item_no == data.item_code,
                    DealModifiers.modifier_no == data.modifier_id,
                )
                result = await db.execute(price_query)
                modifier_price = result.scalar_one_or_none()

                if modifier_price is None:
                    raise HTTPException(
                        status_code=404,
                        detail=f"No modifier found for deal_no='{data.deal_no}' and item_code='{data.item_code} and mod_id='{data.modifier_id}'",
                    )
            except Exception as e:
                raise HTTPException(
                    status_code=500, detail=f"Error fetching modifier price: {str(e)}"
                )

            # Step 4: Recalculate amounts
            try:
                item_amount = await calculate_amounts(
                    modifier_price,
                    1,
                    item_details["cgst_percent"],
                    item_details["sgst_percent"],
                )
            except Exception as e:
                raise HTTPException(
                    status_code=500, detail=f"Error calculating amounts: {str(e)}"
                )

            # Step 5: Update item entry
            # previous_modifier_amount = item_entry.deal_modifier_added_amount or 0

            # item_entry.item_code = data.item_code
            # item_entry.item_description = item_details.get("item_description", item_entry.item_description)
            # item_entry.cgst_percent = item_details.get("cgst_percent", item_entry.cgst_percent)
            # item_entry.cgst_amount = item_details.get("cgst_amount", item_entry.cgst_amount)
            # item_entry.sgst_percent = item_details.get("sgst_percent", item_entry.sgst_percent)
            # item_entry.sgst_amount = item_details.get("sgst_amount", item_entry.sgst_amount)
            # item_entry.item_modifier = True

            # item_entry.deal_modifier_added_amount = modifier_price

            # # Correct recalculations using old value
            # item_entry.net_amount = item_entry.net_amount - previous_modifier_amount + item_amount["net_amount"]
            # item_entry.gross_amount = item_entry.gross_amount - previous_modifier_amount + item_amount["gross_amount"]
            # item_entry.total_amount = item_entry.total_amount - previous_modifier_amount + item_amount["total_amount"]

            # item_entry.item_quantity = 1
            # item_entry.line_no = str(int(data.line_no) + 1)
            # item_entry.time = datetime.now(pytz.timezone("Asia/Kolkata").strftime('%H:%M:%S.%f')[:-3]

            # Step 5: Update item entry with detailed debug logging

            # Step 5: Update item entry (with correct modifier tax handling)

            # Base values before change
            # Ensure all percent values are Decimal
            cgst_percent = Decimal(item_details.get("cgst_percent") or 0)
            sgst_percent = Decimal(item_details.get("sgst_percent") or 0)

            # Get base values (item without modifier)
            base_net = (item_entry.item_unit_price or Decimal("0")) * Decimal(
                item_entry.item_quantity or 1
            )
            base_cgst = (base_net * cgst_percent) / Decimal("100")
            base_sgst = (base_net * sgst_percent) / Decimal("100")

            # Get previous modifier values (if any)
            previous_modifier_amount = item_entry.deal_modifier_added_amount or Decimal(
                "0"
            )
            previous_modifier_cgst = (
                previous_modifier_amount * cgst_percent
            ) / Decimal("100")
            previous_modifier_sgst = (
                previous_modifier_amount * sgst_percent
            ) / Decimal("100")

            # print(f"[DEBUG] Base Net: {base_net}")
            # print(f"[DEBUG] Base CGST: {base_cgst}")
            # print(f"[DEBUG] Base SGST: {base_sgst}")
            # print(f"[DEBUG] Previous Modifier: {previous_modifier_amount}")
            # print(f"[DEBUG] Previous Modifier CGST: {previous_modifier_cgst}")
            # print(f"[DEBUG] Previous Modifier SGST: {previous_modifier_sgst}")

            # Get new modifier amount and calculate taxes
            new_modifier_amount = Decimal(modifier_price)
            new_modifier_cgst = (new_modifier_amount * cgst_percent) / Decimal("100")
            new_modifier_sgst = (new_modifier_amount * sgst_percent) / Decimal("100")

            # print(f"[DEBUG] New Modifier: {new_modifier_amount}")
            # print(f"[DEBUG] New Modifier CGST: {new_modifier_cgst}")
            # print(f"[DEBUG] New Modifier SGST: {new_modifier_sgst}")

            # Final recalculated values
            item_entry.total_amount = (base_net + new_modifier_amount).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.net_amount = (base_net + new_modifier_amount).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.cgst_amount = (base_cgst + new_modifier_cgst).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.sgst_amount = (base_sgst + new_modifier_sgst).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.gross_amount = (
                item_entry.net_amount + item_entry.cgst_amount + item_entry.sgst_amount
            ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            item_entry.roundvalue_post_disc = item_entry.net_amount.quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )

            # Update modifier tracking fields
            item_entry.deal_modifier_added_amount = new_modifier_amount.quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.deal_modifier_code = (
                data.modifier_id
            )  # Store selected modifier_id if available
            item_entry.item_modifier = True

            # Update other metadata fields
            item_entry.item_code = data.item_code
            item_entry.item_description = item_details.get(
                "item_description", item_entry.item_description
            )
            item_entry.cgst_percent = cgst_percent
            item_entry.sgst_percent = sgst_percent
            item_entry.actual_tax_amount = (
                item_entry.cgst_amount + item_entry.sgst_amount
            )
            item_entry.round_tax_amount = item_entry.actual_tax_amount.quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            item_entry.round_gross_amount = (
                item_entry.roundvalue_post_disc + item_entry.round_tax_amount
            )
            item_entry.rounding = (
                item_entry.gross_amount - item_entry.round_gross_amount
            )
            item_entry.item_quantity = 1
            item_entry.line_no = str(int(data.line_no) + 1)
            item_entry.time = datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                "%H:%M:%S.%f"
            )[:-3]

        # Step 6: Commit and return
        db.add(item_entry)
        try:
            await db.commit()
            await db.refresh(item_entry)
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Failed to update item in database: {str(e)}"
            )

        employee_code = user_data.get("user_id")
        get_user_cart = await get_user_cart_status(employee_code, db)

        return {
            "status": "success",
            "message": "Item updated successfully",
            "get_user_cart": get_user_cart,
            "updated_item": {
                "item_code": item_entry.item_code,
                "item_description": item_entry.item_description,
                "cgst_percent": str(item_entry.cgst_percent),
                "cgst_amount": str(item_entry.cgst_amount),
                "sgst_percent": str(item_entry.sgst_percent),
                "sgst_amount": str(item_entry.sgst_amount),
                "line_no": str(item_entry.line_no),
                "time": item_entry.time,
                "net_amount": float(item_entry.net_amount),
            },
        }

    except HTTPException as e:
        raise e
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@router.post("/add-on-to-item-or-deal/", dependencies=[Depends(check_permissions)])
async def add_on_to_item_or_deal(
    data: AddOnToItemDealSchema,
    db: AsyncSession = Depends(get_app_db),
):
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction header not found")

    await get_employeemeal_validation(db=db, unique_no=data.unique_no)
    await get_scrap_validation(db=db, unique_no=data.unique_no)

    if data.type == "Item":
        # Fetch the existing item entry
        query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.item_code == data.item_code,
            TransactionSalesEntryPosBilling.line_no == data.line_no,
            TransactionSalesEntryPosBilling.deal_no.is_(None),
            TransactionSalesEntryPosBilling.deal_line_no.is_(None),
            TransactionSalesEntryPosBilling.status != "voided",
        )
        result = await db.execute(query)
        item_entry = result.scalars().first()
        if not item_entry:
            raise HTTPException(
                status_code=404, detail="Item not found in the database."
            )

        added_items = []
        for add_on_no, quantity in data.add_on_no.items():
            # Check if add-on already exists with same item_code, line_no and add_on_no
            existing_addon_query = select(TransactionSalesEntryPosBilling).filter(
                TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                TransactionSalesEntryPosBilling.add_on_line_no == item_entry.line_no,
                TransactionSalesEntryPosBilling.add_on_no.in_(
                    list(data.add_on_no.keys())
                ),
                TransactionSalesEntryPosBilling.status != "voided",
            )
            existing_addon_result = await db.execute(existing_addon_query)
            existing_addons = existing_addon_result.scalars().all()

            # Fetch addon details
            addon_details = await get_addon_details(
                addon_no=add_on_no,
                store_code=entries.store_code,
                reference_value=data.item_code,
                channel=entries.channel,
                db=db,
            )

            first_line_no = None
            if addon_details["multiple_row"]:
                print("inside the if")
                try:
                    deal_details = await fetch_default_deal_items(
                        add_on_no, entries.store_code, entries.channel, db
                    )
                    adjusted_items = await deal_item_price_calculation(deal_details, db)
                except Exception as e:
                    raise HTTPException(
                        status_code=500, detail=f"Error fetching deal details: {str(e)}"
                    )
                for def_items in adjusted_items:
                    print('def item id',def_items["item_id"])
                    existing_default_query = select(
                        TransactionSalesEntryPosBilling
                    ).filter(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.item_code == def_items["item_id"],
                        TransactionSalesEntryPosBilling.status != "voided",
                        TransactionSalesEntryPosBilling.add_on_line_no == data.line_no 
                    )
                    existing_default_result = await db.execute(existing_default_query)
                    existing_default = existing_default_result.scalar_one_or_none()

                    if existing_default:
                        existing_default.item_quantity += 1
                        item_amount = await calculate_amounts(
                            def_items["adjusted_price"],
                            existing_default.item_quantity,
                            def_items["cgst_percent"],
                            def_items["sgst_percent"],
                        )
                        existing_default.cgst_amount = item_amount["cgst_amount"]
                        existing_default.sgst_amount = item_amount["sgst_amount"]
                        existing_default.net_amount = item_amount["net_amount"]
                        existing_default.gross_amount = item_amount["gross_amount"]
                        existing_default.total_amount = item_amount["total_amount"]
                        existing_default.actual_tax_amount = item_amount[
                            "actual_tax_amount"
                        ]
                        existing_default.round_tax_amount = item_amount[
                            "round_tax_amount"
                        ]
                        existing_default.rounding = item_amount["rounding_diffreance"]
                        existing_default.roundvalue_post_disc = item_amount[
                            "net_amount_round"
                        ]
                        existing_default.round_gross_amount = item_amount[
                            "gross_amount_round"
                        ]

                        existing_default.time = datetime.now(
                            pytz.timezone("Asia/Kolkata")
                        ).strftime("%H:%M:%S.%f")[:-3]
                        db.add(existing_default)
                        added_items.append(existing_default)
                    else:
                        item_amount = await calculate_amounts(
                            def_items["adjusted_price"],
                            def_items.get("min_qty", 1),
                            def_items["cgst_percent"],
                            def_items["sgst_percent"],
                        )
                        new_line_no = await get_next_line_no(data.unique_no, db)
                        if first_line_no is None:
                            first_line_no = new_line_no
                        new_entry = TransactionSalesEntryPosBilling(
                            unique_number=data.unique_no,
                            line_no=new_line_no,
                            bill_no=entries.bill_no,
                            receipt_no=entries.receipt_no,
                            store_code=entries.store_code,
                            pos_terminal_no=entries.pos_terminal_no,
                            pos_terminal_no_created_on=header.pos_terminal_no_created_on,
                            employee_code=header.employee_code,
                            item_code=def_items["item_id"],
                            item_description=def_items["item_description"],
                            item_quantity=def_items.get("min_qty", 1),
                            # item_unit_price=Decimal(def_items["adjusted_price"]),
                            item_unit_price=Decimal(def_items["item_unit_price"]),
                            # manager_code=entries.manager_code,
                            item_modifier=False,
                            channel=entries.channel,
                            cgst_percent=def_items["cgst_percent"],
                            cgst_amount=item_amount["cgst_amount"],
                            sgst_percent=def_items["sgst_percent"],
                            sgst_amount=item_amount["sgst_amount"],
                            time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                                "%H:%M:%S.%f"
                            )[:-3],
                            deal_no=add_on_no,
                            deal_line_no=first_line_no,
                            net_amount=item_amount["net_amount"],
                            gross_amount=item_amount["gross_amount"],
                            total_amount=item_amount["total_amount"],
                            add_on_no=add_on_no,
                            add_on_line_no=str(new_line_no),
                            actual_tax_amount=item_amount["actual_tax_amount"],
                            round_tax_amount=item_amount["round_tax_amount"],
                            rounding=item_amount["rounding_diffreance"],
                            round_gross_amount=item_amount["gross_amount_round"],
                            roundvalue_post_disc=item_amount["net_amount_round"],
                            deal_mod_size_group=def_items["deal_mod_size_group"],
                            deal_mod_size_index=def_items["deal_mod_size_index"],
                        )
                        db.add(new_entry)
                        added_items.append(new_entry)
            else:
                print("inside the eles part")
                matching_addon = next(
                    (ea for ea in existing_addons if ea.add_on_no == add_on_no), None
                )
                if matching_addon:
                    matching_addon.item_quantity += 1
                    item_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        matching_addon.item_quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )
                    matching_addon.cgst_amount = item_amount["cgst_amount"]
                    matching_addon.sgst_amount = item_amount["sgst_amount"]
                    matching_addon.net_amount = item_amount["net_amount"]
                    matching_addon.gross_amount = item_amount["gross_amount"]
                    matching_addon.total_amount = item_amount["total_amount"]
                    matching_addon.actual_tax_amount = item_amount["actual_tax_amount"]
                    matching_addon.round_tax_amount = item_amount["round_tax_amount"]
                    matching_addon.rounding = item_amount["rounding_diffreance"]
                    matching_addon.round_gross_amount = item_amount[
                        "gross_amount_round"
                    ]
                    matching_addon.roundvalue_post_disc = item_amount[
                        "net_amount_round"
                    ]
                    matching_addon.time = datetime.now(
                        pytz.timezone("Asia/Kolkata")
                    ).strftime("%H:%M:%S.%f")[:-3]
                    db.add(matching_addon)
                    added_items.append(matching_addon)
                else:
                    item_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )
                    new_line_no = await get_next_line_no(data.unique_no, db)
                    addon_entry = TransactionSalesEntryPosBilling(
                        unique_number=item_entry.unique_number,
                        line_no=str(new_line_no),
                        bill_no=item_entry.bill_no,
                        receipt_no=entries.receipt_no,
                        store_code=item_entry.store_code,
                        pos_terminal_no=item_entry.pos_terminal_no,
                        pos_terminal_no_created_on=item_entry.pos_terminal_no_created_on,
                        time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                            "%H:%M:%S.%f"
                        )[:-3],
                        employee_code=item_entry.employee_code,
                        item_code=addon_details["addon_no"],
                        item_description=addon_details["description"],
                        item_unit_price=item_amount["item_unit_price"],
                        item_quantity=quantity,
                        cgst_percent=addon_details["cgst_percent"],
                        sgst_percent=addon_details["sgst_percent"],
                        cgst_amount=item_amount["cgst_amount"],
                        sgst_amount=item_amount["sgst_amount"],
                        net_amount=item_amount["net_amount"],
                        gross_amount=item_amount["gross_amount"],
                        total_amount=item_amount["total_amount"],
                        actual_tax_amount=item_amount["actual_tax_amount"],
                        round_tax_amount=item_amount["round_tax_amount"],
                        rounding=item_amount["rounding_diffreance"],
                        round_gross_amount=item_amount["gross_amount_round"],
                        roundvalue_post_disc=item_amount["net_amount_round"],
                        manager_code=item_entry.manager_code,
                        channel=item_entry.channel,
                        add_on_no=add_on_no,
                        add_on_line_no=item_entry.line_no,
                        item_modifier=False,
                        deal_mod_size_group=def_items["deal_mod_size_group"],
                        deal_mod_size_index=def_items["deal_mod_size_index"],
                    )
                    db.add(addon_entry)
                    added_items.append(addon_entry)

        try:
            await db.commit()
            for item in added_items:
                await db.refresh(item)
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Failed to add addons: {str(e)}"
            )

        get_user_cart = await get_user_cart_status(entries.employee_code, db)
        return {
            "status": "success",
            "message": "Addons added successfully",
            "get_user_cart": get_user_cart,
            "line_no": added_items[0].line_no if added_items else None,
        }

    elif data.type == "Deal":
        if not data.deal_no or not data.deal_line_no:
            raise HTTPException(
                status_code=400,
                detail="deal_no and deal_line_no are required for deal type",
            )

        # Fetch the existing deal entry
        query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.deal_no == data.deal_no,
            TransactionSalesEntryPosBilling.line_no == data.deal_line_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        result = await db.execute(query)
        deal_entry = result.scalars().first()
        if not deal_entry:
            raise HTTPException(
                status_code=404, detail="Deal item not found in the database."
            )

        added_items = []
        for add_on_no, quantity in data.add_on_no.items():
            # Fetch addon details
            addon_details = await get_addon_details(
                addon_no=add_on_no,
                store_code=entries.store_code,
                reference_value=data.deal_no,
                channel=entries.channel,
                db=db,
            )

            first_line_no = None  # To store first default item's line number

            if addon_details["multiple_row"]:
                try:
                    deal_details = await fetch_default_deal_items(
                        add_on_no, entries.store_code, entries.channel, db
                    )
                    adjusted_items = await deal_item_price_calculation(deal_details, db)
                except Exception as e:
                    raise HTTPException(
                        status_code=500, detail=f"Error fetching deal details: {str(e)}"
                    )
                for def_items in adjusted_items:
                    # Check if the default item already exists
                    existing_default_query = select(
                        TransactionSalesEntryPosBilling
                    ).filter(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.add_on_line_no
                        == deal_entry.line_no,
                        TransactionSalesEntryPosBilling.item_code
                        == def_items["item_id"],
                        TransactionSalesEntryPosBilling.status != "voided",
                    )
                    existing_default_result = await db.execute(existing_default_query)
                    existing_defaults = existing_default_result.scalars().all()

                    found = False
                    for existing_default in existing_defaults:
                        if existing_default.item_code == def_items["item_id"]:
                            existing_default.item_quantity += 1

                            item_amount = await calculate_amounts(
                                def_items["adjusted_price"],
                                existing_default.item_quantity,
                                def_items["cgst_percent"],
                                def_items["sgst_percent"],
                            )

                            existing_default.cgst_amount = item_amount["cgst_amount"]
                            existing_default.sgst_amount = item_amount["sgst_amount"]
                            existing_default.net_amount = item_amount["net_amount"]
                            existing_default.gross_amount = item_amount["gross_amount"]
                            existing_default.total_amount = item_amount["total_amount"]
                            existing_default.actual_tax_amount = item_amount[
                                "actual_tax_amount"
                            ]
                            existing_default.round_tax_amount = item_amount[
                                "round_tax_amount"
                            ]
                            existing_default.rounding = item_amount[
                                "rounding_diffreance"
                            ]
                            existing_default.roundvalue_post_disc = item_amount[
                                "net_amount_round"
                            ]
                            existing_default.round_gross_amount = item_amount[
                                "gross_amount_round"
                            ]
                            existing_default.time = datetime.now(
                                pytz.timezone("Asia/Kolkata")
                            ).strftime("%H:%M:%S.%f")[:-3]

                            db.add(existing_default)
                            added_items.append(existing_default)
                            found = True
                            break

                    if not found:
                        item_amount = await calculate_amounts(
                            def_items["adjusted_price"],
                            def_items.get("min_qty", 1),
                            def_items["cgst_percent"],
                            def_items["sgst_percent"],
                        )

                        new_line_no = await get_next_line_no(data.unique_no, db)
                        if first_line_no is None:
                            first_line_no = new_line_no

                        new_entry = TransactionSalesEntryPosBilling(
                            unique_number=data.unique_no,
                            line_no=new_line_no,
                            bill_no=deal_entry.bill_no,
                            receipt_no=entries.receipt_no,
                            store_code=deal_entry.store_code,
                            pos_terminal_no=deal_entry.pos_terminal_no,
                            pos_terminal_no_created_on=deal_entry.pos_terminal_no_created_on,
                            employee_code=deal_entry.employee_code,
                            item_code=def_items["item_id"],
                            item_description=def_items["item_description"],
                            item_quantity=def_items.get("min_qty", 1),
                            # item_unit_price=Decimal(def_items["adjusted_price"]),
                            item_unit_price=Decimal(def_items["item_unit_price"]),
                            manager_code=deal_entry.manager_code,
                            item_modifier=False,
                            channel=deal_entry.channel,
                            cgst_percent=def_items["cgst_percent"],
                            cgst_amount=item_amount["cgst_amount"],
                            sgst_percent=def_items["sgst_percent"],
                            sgst_amount=item_amount["sgst_amount"],
                            time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                                "%H:%M:%S.%f"
                            )[:-3],
                            deal_no=add_on_no,
                            deal_line_no=first_line_no,
                            net_amount=item_amount["net_amount"],
                            gross_amount=item_amount["gross_amount"],
                            total_amount=item_amount["total_amount"],
                            actual_tax_amount=item_amount["actual_tax_amount"],
                            round_tax_amount=item_amount["round_tax_amount"],
                            rounding=item_amount["rounding_diffreance"],
                            round_gross_amount=item_amount["gross_amount_round"],
                            roundvalue_post_disc=item_amount["net_amount_round"],
                            add_on_line_no=deal_entry.line_no,
                            deal_mod_size_group=def_items["deal_mod_size_group"],
                            deal_mod_size_index=def_items["deal_mod_size_index"],
                        )

                        db.add(new_entry)
                        added_items.append(new_entry)

            else:
                # For single-row add-on
                existing_addon_query = select(TransactionSalesEntryPosBilling).filter(
                    TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                    TransactionSalesEntryPosBilling.add_on_line_no
                    == deal_entry.line_no,
                    TransactionSalesEntryPosBilling.item_code == add_on_no,
                    TransactionSalesEntryPosBilling.status != "voided",
                )
                existing_addon_result = await db.execute(existing_addon_query)
                existing_addons = existing_addon_result.scalars().all()

                found = False
                for existing_addon in existing_addons:
                    if existing_addon.item_code == add_on_no:
                        existing_addon.item_quantity += 1
                        item_amount = await calculate_amounts(
                            addon_details["price_excl_taxes"],
                            existing_addon.item_quantity,
                            addon_details["cgst_percent"],
                            addon_details["sgst_percent"],
                        )

                        existing_addon.cgst_amount = item_amount["cgst_amount"]
                        existing_addon.sgst_amount = item_amount["sgst_amount"]
                        existing_addon.net_amount = item_amount["net_amount"]
                        existing_addon.gross_amount = item_amount["gross_amount"]
                        existing_addon.total_amount = item_amount["total_amount"]
                        existing_addon.actual_tax_amount = item_amount[
                            "actual_tax_amount"
                        ]
                        existing_addon.round_tax_amount = item_amount[
                            "round_tax_amount"
                        ]
                        existing_addon.rounding = item_amount["rounding_diffreance"]
                        existing_addon.round_gross_amount = item_amount[
                            "gross_amount_round"
                        ]
                        existing_addon.roundvalue_post_disc = item_amount[
                            "net_amount_round"
                        ]
                        existing_addon.time = datetime.now(
                            pytz.timezone("Asia/Kolkata")
                        ).strftime("%H:%M:%S.%f")[:-3]

                        db.add(existing_addon)
                        added_items.append(existing_addon)
                        found = True
                        break

                if not found:
                    item_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )

                    new_line_no = await get_next_line_no(data.unique_no, db)

                    new_entry = TransactionSalesEntryPosBilling(
                        unique_number=deal_entry.unique_number,
                        line_no=new_line_no,
                        bill_no=deal_entry.bill_no,
                        receipt_no=entries.receipt_no,
                        store_code=deal_entry.store_code,
                        pos_terminal_no=deal_entry.pos_terminal_no,
                        pos_terminal_no_created_on=deal_entry.pos_terminal_no_created_on,
                        time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                            "%H:%M:%S.%f"
                        )[:-3],
                        employee_code=deal_entry.employee_code,
                        item_code=add_on_no,
                        item_description=addon_details["description"],
                        # item_unit_price=Decimal(addon_details["price_excl_taxes"]).quantize(Decimal('0.01')),
                        # item_unit_price=Decimal(addon_details["price_excl_taxes"]),
                        item_unit_price=item_amount["item_unit_price"],
                        item_quantity=quantity,
                        cgst_percent=addon_details["cgst_percent"],
                        sgst_percent=addon_details["sgst_percent"],
                        cgst_amount=item_amount["cgst_amount"],
                        sgst_amount=item_amount["sgst_amount"],
                        net_amount=item_amount["net_amount"],
                        gross_amount=item_amount["gross_amount"],
                        total_amount=item_amount["total_amount"],
                        actual_tax_amount=item_amount["actual_tax_amount"],
                        round_tax_amount=item_amount["round_tax_amount"],
                        rounding=item_amount["rounding_diffreance"],
                        round_gross_amount=item_amount["gross_amount_round"],
                        roundvalue_post_disc=item_amount["net_amount_round"],
                        manager_code=deal_entry.manager_code,
                        channel=deal_entry.channel,
                        deal_no=None,
                        deal_line_no=None,
                        add_on_line_no=deal_entry.line_no,
                        item_modifier=False,
                        #deal_mod_size_group=def_items["deal_mod_size_group"],
                        #deal_mod_size_index=def_items["deal_mod_size_index"],
                    )

                    db.add(new_entry)
                    added_items.append(new_entry)

        try:
            await db.commit()
            for item in added_items:
                await db.refresh(item)
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Failed to add addons to deal: {str(e)}"
            )

        get_user_cart = await get_user_cart_status(entries.employee_code, db)
        return {
            "status": "success",
            "message": "Addons added to deal successfully",
            "get_user_cart": get_user_cart,
            "line_no": added_items[0].line_no if added_items else None,
        }

    elif data.type == "POS Menu Category":
        # print("inside the pos menu category")
        added_items = []

        # Fetch header for the transaction
        stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == data.unique_no
        )
        result = await db.execute(stmt)
        header = result.scalars().first()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction not found")

        for add_on_no, quantity in data.add_on_no.items():
            # Fetch addon details
            addon_details = await get_addon_details(
                addon_no=add_on_no,
                store_code=entries.store_code,
                reference_value=data.item_code,
                channel=entries.channel,
                db=db,
            )
            first_line_no = None  # To store the first item's line number

            if addon_details["multiple_row"]:
                # print("getting the multple rowww")
                try:
                    deal_details = await fetch_default_deal_items(
                        add_on_no, entries.store_code, entries.channel, db
                    )
                    adjusted_items = await deal_item_price_calculation(deal_details, db)
                except Exception as e:
                    raise HTTPException(
                        status_code=500, detail=f"Error fetching deal details: {str(e)}"
                    )
                for def_items in adjusted_items:
                    # Fetch existing addon entries with item_code
                    existing_addon_query = select(
                        TransactionSalesEntryPosBilling
                    ).filter(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.deal_no == add_on_no,
                        TransactionSalesEntryPosBilling.status != "voided",
                        TransactionSalesEntryPosBilling.add_on_line_no == None,
                        TransactionSalesEntryPosBilling.item_code
                        == def_items["item_id"],
                    )
                    existing_addon_result = await db.execute(existing_addon_query)
                    existing_addons = existing_addon_result.scalars().all()

                    found = False
                    for existing_default in existing_addons:
                        if existing_default.item_code == def_items["item_id"]:
                            # Update existing item
                            existing_default.item_quantity += 1
                            item_amount = await calculate_amounts(
                                def_items["adjusted_price"],
                                existing_default.item_quantity,
                                def_items["cgst_percent"],
                                def_items["sgst_percent"],
                            )

                            existing_default.cgst_amount = item_amount["cgst_amount"]
                            existing_default.sgst_amount = item_amount["sgst_amount"]
                            existing_default.net_amount = item_amount["net_amount"]
                            existing_default.gross_amount = item_amount["gross_amount"]
                            existing_default.total_amount = item_amount["total_amount"]
                            existing_default.actual_tax_amount = item_amount[
                                "actual_tax_amount"
                            ]
                            existing_default.round_tax_amount = item_amount[
                                "round_tax_amount"
                            ]
                            existing_default.rounding = item_amount[
                                "rounding_diffreance"
                            ]
                            existing_default.round_gross_amount = item_amount[
                                "gross_amount_round"
                            ]
                            existing_default.roundvalue_post_disc = item_amount[
                                "net_amount_round"
                            ]
                            existing_default.time = datetime.now(
                                pytz.timezone("Asia/Kolkata")
                            ).strftime("%H:%M:%S.%f")[:-3]

                            db.add(existing_default)
                            added_items.append(existing_default)
                            found = True
                            break

                    if not found:
                        # Insert new item
                        item_amount = await calculate_amounts(
                            def_items["adjusted_price"],
                            def_items.get("min_qty", 1),
                            def_items["cgst_percent"],
                            def_items["sgst_percent"],
                        )

                        new_line_no = await get_next_line_no(data.unique_no, db)
                        if first_line_no is None:
                            first_line_no = new_line_no

                        new_entry = TransactionSalesEntryPosBilling(
                            unique_number=data.unique_no,
                            line_no=new_line_no,
                            bill_no=header.bill_no,
                            receipt_no=entries.receipt_no,
                            store_code=header.store_code,
                            pos_terminal_no=header.pos_terminal_no,
                            pos_terminal_no_created_on=header.pos_terminal_no_created_on,
                            employee_code=header.employee_code,
                            item_code=def_items["item_id"],
                            item_description=def_items["item_description"],
                            item_quantity=def_items.get("min_qty", 1),
                            # item_unit_price=Decimal(def_items["adjusted_price"]),
                            item_unit_price=Decimal(def_items["item_unit_price"]),
                            manager_code=header.manager_code,
                            item_modifier=False,
                            channel=header.channel,
                            cgst_percent=def_items["cgst_percent"],
                            cgst_amount=item_amount["cgst_amount"],
                            sgst_percent=def_items["sgst_percent"],
                            sgst_amount=item_amount["sgst_amount"],
                            time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                                "%H:%M:%S.%f"
                            )[:-3],
                            deal_no=add_on_no,
                            deal_line_no=first_line_no,
                            net_amount=item_amount["net_amount"],
                            gross_amount=item_amount["gross_amount"],
                            total_amount=item_amount["total_amount"],
                            actual_tax_amount=item_amount["actual_tax_amount"],
                            round_tax_amount=item_amount["round_tax_amount"],
                            roundvalue_post_disc=item_amount["net_amount_round"],
                            rounding=item_amount["rounding_diffreance"],
                            round_gross_amount=item_amount["gross_amount_round"],
                            deal_mod_size_group=def_items["deal_mod_size_group"],
                            deal_mod_size_index=def_items["deal_mod_size_index"],
                        )

                        db.add(new_entry)
                        added_items.append(new_entry)
            else:
                # print("inside the elsee part")
                # Non-multiple row case
                existing_addon_query = select(TransactionSalesEntryPosBilling).filter(
                    TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                    # TransactionSalesEntryPosBilling.deal_no == add_on_no,
                    TransactionSalesEntryPosBilling.status != "voided",
                    TransactionSalesEntryPosBilling.add_on_line_no == None,
                    TransactionSalesEntryPosBilling.item_code == add_on_no,
                )
                existing_addon_result = await db.execute(existing_addon_query)
                existing_addons = existing_addon_result.scalars().all()

                found = False
                for existing_addon in existing_addons:
                    existing_addon.item_quantity += 1
                    item_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        existing_addon.item_quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )

                    existing_addon.cgst_amount = item_amount["cgst_amount"]
                    existing_addon.sgst_amount = item_amount["sgst_amount"]
                    existing_addon.net_amount = item_amount["net_amount"]
                    existing_addon.gross_amount = item_amount["gross_amount"]
                    existing_addon.total_amount = item_amount["total_amount"]
                    existing_addon.actual_tax_amount = item_amount["actual_tax_amount"]
                    existing_addon.round_tax_amount = item_amount["round_tax_amount"]
                    existing_addon.rounding = item_amount["rounding_diffreance"]
                    existing_addon.round_gross_amount = item_amount[
                        "gross_amount_round"
                    ]
                    existing_addon.roundvalue_post_disc = item_amount[
                        "net_amount_round"
                    ]
                    existing_addon.time = datetime.now(
                        pytz.timezone("Asia/Kolkata")
                    ).strftime("%H:%M:%S.%f")[:-3]

                    db.add(existing_addon)
                    added_items.append(existing_addon)
                    found = True
                    break

                if not found:
                    # Create new entry
                    item_amount = await calculate_amounts(
                        addon_details["price_excl_taxes"],
                        quantity,
                        addon_details["cgst_percent"],
                        addon_details["sgst_percent"],
                    )

                    new_line_no = await get_next_line_no(data.unique_no, db)
                    if first_line_no is None:
                        first_line_no = new_line_no

                    new_entry = TransactionSalesEntryPosBilling(
                        unique_number=data.unique_no,
                        line_no=new_line_no,
                        bill_no=header.bill_no,
                        receipt_no=entries.receipt_no,
                        store_code=header.store_code,
                        pos_terminal_no=header.pos_terminal_no,
                        pos_terminal_no_created_on=header.pos_terminal_no_created_on,
                        employee_code=header.employee_code,
                        item_code=add_on_no,
                        item_description=addon_details["description"],
                        item_quantity=quantity,
                        # item_unit_price=Decimal(addon_details["price_excl_taxes"]).quantize(Decimal('0.01')),
                        item_unit_price=item_amount["item_unit_price"],
                        manager_code=header.manager_code,
                        item_modifier=False,
                        channel=header.channel,
                        cgst_percent=addon_details["cgst_percent"],
                        cgst_amount=item_amount["cgst_amount"],
                        sgst_percent=addon_details["sgst_percent"],
                        sgst_amount=item_amount["sgst_amount"],
                        time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                            "%H:%M:%S.%f"
                        )[:-3],
                        net_amount=item_amount["net_amount"],
                        gross_amount=item_amount["gross_amount"],
                        total_amount=item_amount["total_amount"],
                        actual_tax_amount=item_amount["actual_tax_amount"],
                        round_tax_amount=item_amount["round_tax_amount"],
                        rounding=item_amount["rounding_diffreance"],
                        round_gross_amount=item_amount["gross_amount_round"],
                        roundvalue_post_disc=item_amount["net_amount_round"],
                        #deal_mod_size_group=def_items["deal_mod_size_group"],
                        #deal_mod_size_index=def_items["deal_mod_size_index"],
                    )

                    db.add(new_entry)
                    added_items.append(new_entry)

        try:
            await db.commit()
            for item in added_items:
                await db.refresh(item)
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Failed to add items: {str(e)}"
            )
        get_user_cart = await get_user_cart_status(entries.employee_code, db)
        return {
            "status": "success",
            "message": "POS Menu Category items added successfully",
            "get_user_cart": get_user_cart,
            "add_on_description": addon_details.get("description", ""),
            "line_no": added_items[0].line_no if added_items else None,
        }
    else:
        raise HTTPException(
            status_code=400,
            detail="Invalid type. Must be 'Item', 'deal', or 'POS Menu Category'.",
        )


@router.put("/update-quantity/", dependencies=[Depends(check_permissions)])
async def update_quantity(
    data: UpdateQuantityOfItemSchema,
    db: AsyncSession = Depends(get_app_db),
):
    # print("calling this apissss-------------")
    try:
        if data.quantity > 1000:
            raise HTTPException(
                status_code=500, detail=f"Quantity should be less than or equal to 1000"
            )

        if data.quantity == 0:
            raise HTTPException(
                status_code=500, detail=f"Quntity should be between 1 to 999"
            )
        # Get transaction header with proper error handling
        try:
            entries = await get_transaction_header(db, data.unique_no)
            if not entries:
                raise HTTPException(status_code=404, detail="Transaction not found")
        except Exception as e:
            raise HTTPException(
                status_code=500, detail=f"Error fetching transaction header: {str(e)}"
            )

        if data.type == "item":
            try:
                item_details = await get_item_details_with_price(
                    entries.store_code, data.item_code, entries.channel, db=db
                )
                item_amount = await calculate_amounts(
                    item_details["item_price"],
                    data.quantity,
                    item_details["cgst_percent"],
                    item_details["sgst_percent"],
                )
            except HTTPException:
                raise
            except Exception as e:
                raise HTTPException(
                    status_code=500,
                    detail=f"Error while fetching item details: {str(e)}",
                )

            # Check for existing item (non-deal, non-modifier)
            try:
                result = await db.execute(
                    select(TransactionSalesEntryPosBilling).where(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.item_code == data.item_code,
                        TransactionSalesEntryPosBilling.line_no == data.line_no,
                        TransactionSalesEntryPosBilling.deal_no == None,
                        TransactionSalesEntryPosBilling.deal_line_no == None,
                        TransactionSalesEntryPosBilling.status != "voided",
                    )
                )
                existing_item = result.scalars().first()
            except Exception as e:
                raise HTTPException(
                    status_code=500, detail=f"Error fetching item: {str(e)}"
                )

            if existing_item:
                try:
                    unit_price = Decimal(item_details["item_price"])
                    now = datetime.now(pytz.timezone("Asia/Kolkata"))
                    time_str = now.strftime("%H:%M:%S.%f")[:-3]

                    item_amount = await calculate_amounts(
                    item_details["item_price"],
                    data.quantity,
                    item_details["cgst_percent"],
                    item_details["sgst_percent"],
                        )

                    # Update tax amounts
                    existing_item.cgst_amount = item_amount['cgst_amount']
                    existing_item.sgst_amount = item_amount['sgst_amount']

                    existing_item.time = time_str
                    existing_item.item_quantity = data.quantity

                    # Update amounts
                    existing_item.net_amount = item_amount["net_amount"]
                    existing_item.gross_amount = item_amount["gross_amount"]
                    existing_item.total_amount = item_amount["total_amount"]
                    existing_item.roundvalue_post_disc = item_amount["net_amount_round"]
                    existing_item.rounding = item_amount["rounding_diffreance"]
                    existing_item.actual_tax_amount = item_amount["actual_tax_amount"]
                    existing_item.round_tax_amount = item_amount["round_tax_amount"]
                    existing_item.round_gross_amount = item_amount["gross_amount_round"]

                    db.add(existing_item)
                    await db.commit()
                    await db.refresh(existing_item)
                    get_user_cart = await get_user_cart_status(
                        entries.employee_code, db
                    )
                    return {
                        "status": "success",
                        "message": "Item quantity updated successfully.",
                        "get_user_cart": get_user_cart,
                        # "updated_item": {
                        #     "item_code": existing_item.item_code,
                        #     "item_description": existing_item.item_description,
                        #     "quantity": existing_item.item_quantity,
                        #     "item_line_no": existing_item.line_no,
                        #     "unit_price": str(unit_price),
                        #     "cgst_amount": str(existing_item.cgst_amount),
                        #     "sgst_amount": str(existing_item.sgst_amount),
                        #     "net_amount": str(existing_item.net_amount),
                        #     "gross_amount": str(existing_item.gross_amount),
                        #     "total_amount": str(existing_item.total_amount),
                        #     "time": existing_item.time,
                        # },
                    }
                except Exception as e:
                    await db.rollback()
                    raise HTTPException(
                        status_code=500,
                        detail=f"Failed to update item quantity: {str(e)}",
                    )
            else:
                raise HTTPException(
                    status_code=404, detail="Item not found in transaction"
                )

        elif data.type == "deal":
            if not data.deal_no or not data.deal_line_no:
                raise HTTPException(
                    status_code=400,
                    detail="Deal number and deal line number are required for deal type",
                )

            try:
                # Get all items in the deal
                result = await db.execute(
                    select(TransactionSalesEntryPosBilling).where(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.deal_no == data.deal_no,
                        TransactionSalesEntryPosBilling.deal_line_no
                        == data.deal_line_no,
                        TransactionSalesEntryPosBilling.status != "voided",
                    )
                )
                deal_items = result.scalars().all()
            except Exception as e:
                raise HTTPException(
                    status_code=500, detail=f"Error fetching deal items: {str(e)}"
                )

            if not deal_items:
                raise HTTPException(
                    status_code=404, detail="Deal not found in transaction"
                )

            updated_items = []
            now = datetime.now(pytz.timezone("Asia/Kolkata"))
            time_str = now.strftime("%H:%M:%S.%f")[:-3]
            total_deal_amount = Decimal("0")

            deal_details = await fetch_default_deal_items(
            data.deal_no, entries.store_code, entries.channel, db=db
                )

            adjusted_items = await deal_item_price_calculation(deal_details, db=db)
            # print("adjusted_items", adjusted_items)
            try:
                for index, item in enumerate(deal_items, start=0):
                    try:
                        # Get item details for each item in the deal
                        # item_details = await get_item_details_with_price(
                        #     entries.store_code, item.item_code, entries.channel, db=db
                        # )
                        # print("item_details", json.dumps(item_details,indent=4))

                        # adjusted_items_map = {item["item_id"]: item for item in adjusted_items}
                        modifier_amount = item.deal_modifier_added_amount if item.deal_modifier_added_amount else 0
                        item_amount = await calculate_amounts(
                            adjusted_items[index]["adjusted_price"] + modifier_amount,
                            data.quantity,
                            adjusted_items[index]["cgst_percent"],
                            adjusted_items[index]["sgst_percent"],
                        )
                        # print("item_amount", item_amount)

                        # Get the original net amount for single quantity
                        original_net_amount = item_amount["net_amount"]

                        # Calculate new amounts based on quantity
                        item.net_amount = original_net_amount
                        item.roundvalue_post_disc = item_amount["net_amount_round"]

                        # Calculate tax amounts based on net amount
                        item.cgst_amount = item_amount["cgst_amount"]
                        item.sgst_amount = item_amount["sgst_amount"]

                        # Calculate gross and total amounts
                        item.gross_amount = item_amount["gross_amount"]
                        item.total_amount = item_amount["total_amount"]
                        item.actual_tax_amount = item_amount["actual_tax_amount"]
                        item.round_tax_amount = item_amount["round_tax_amount"]
                        item.round_gross_amount = item_amount["gross_amount_round"]

                        item.time = time_str
                        item.item_quantity = data.quantity

                        db.add(item)
                        total_deal_amount += item.total_amount

                        updated_items.append(
                            {
                                "item_code": item.item_code,
                                "item_description": item.item_description,
                                "quantity": item.item_quantity,
                                "item_line_no": item.line_no,
                                "unit_price": str(item.item_unit_price),
                                "cgst_amount": str(item.cgst_amount),
                                "sgst_amount": str(item.sgst_amount),
                                "net_amount": str(item.net_amount),
                                "gross_amount": str(item.gross_amount),
                                "total_amount": str(item.total_amount),
                                "time": item.time,
                            }
                        )
                    except Exception as e:
                        raise HTTPException(
                            status_code=500,
                            detail=f"Failed to update deal item {item.item_code}: {str(e)}",
                        )

                await db.commit()
                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                return {
                    "status": "success",
                    "message": "Deal quantity updated successfully.",
                    "get_user_cart": get_user_cart,
                    "deal_total": str(total_deal_amount),
                    "updated_items": updated_items,
                }
            except Exception as e:
                await db.rollback()
                raise HTTPException(
                    status_code=500,
                    detail=f"Failed to update deal quantities: {str(e)}",
                )

        elif data.type == "add_on":
            # print("inside this----------------------------")
            try:
                stmt = select(TransactionSalesEntryPosBilling).where(
                    TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                    TransactionSalesEntryPosBilling.add_on_no == data.add_on_no,
                    TransactionSalesEntryPosBilling.line_no == data.line_no,
                    TransactionSalesEntryPosBilling.status != "voided",
                )
                result = await db.execute(stmt)
                existing_addon = result.scalar_one_or_none()
                # print("existing_addon", existing_addon)

                # stmt_item = select(TransactionSalesEntryPosBilling).where(
                #     TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                #     TransactionSalesEntryPosBilling.line_no
                #     == data.item_code,  # Double-check this logic
                #     TransactionSalesEntryPosBilling.status != "voided",
                # )
                # stmt_item_result = await db.execute(stmt_item)
                # existing_stmt_item = stmt_item_result.scalar_one_or_none()

                if not existing_addon:
                    raise Exception("Add-on or base item not found")

                item_details = await get_item_details_with_price(
                    entries.store_code, data.add_on_no, entries.channel, db=db
                )
                # print("item_details found",item_details)
                item_amount = await calculate_amounts(
                    item_details["item_price"],
                    data.quantity,
                    item_details["cgst_percent"],
                    item_details["sgst_percent"],
                )
                # print("item_amount", item_amount)

                # stmt = select(ItemAddOns).where(
                #     ItemAddOns.item_no == existing_stmt_item.item_code,
                #     ItemAddOns.addon_no == data.add_on_no,
                # )
                # result = await db.execute(stmt)
                # addon = result.scalar_one_or_none()

                # if not addon:
                #     raise Exception("Add-on details not found in master")

                # print("getting inside the existing add on")
                # unit_price = Decimal(str(item_amount["item_price"]))
                now = datetime.now(pytz.timezone("Asia/Kolkata"))
                time_str = now.strftime("%H:%M:%S.%f")[:-3]
                existing_addon.cgst_amount = item_amount["cgst_amount"]
                existing_addon.sgst_amount = item_amount["sgst_amount"]
                existing_addon.net_amount = item_amount["net_amount"]
                existing_addon.gross_amount = item_amount["gross_amount"]
                existing_addon.total_amount = item_amount["total_amount"]
                existing_addon.actual_tax_amount = item_amount["actual_tax_amount"]
                existing_addon.round_tax_amount = item_amount["round_tax_amount"]
                existing_addon.rounding = item_amount["rounding_diffreance"]
                existing_addon.roundvalue_post_disc = item_amount["net_amount_round"]
                existing_addon.round_gross_amount = item_amount["gross_amount_round"]

                existing_addon.time = time_str

                existing_addon.item_quantity = data.quantity

                db.add(existing_addon)
                await db.commit()
                await db.refresh(existing_addon)

                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                return {
                    "status": "success",
                    "message": "Add-on quantity updated successfully.",
                    "get_user_cart": get_user_cart,
                    # "updated_item": {
                    #     "item_code": existing_addon.item_code,
                    #     "item_description": existing_addon.item_description,
                    #     "quantity": existing_addon.item_quantity,
                    #     "item_line_no": existing_addon.line_no,
                    #     "unit_price": str(unit_price),
                    #     "cgst_percent": str(existing_addon.cgst_percent),
                    #     "cgst_amount": str(existing_addon.cgst_amount),
                    #     "sgst_percent": str(existing_addon.sgst_percent),
                    #     "sgst_amount": str(existing_addon.sgst_amount),
                    #     "net_amount": str(existing_addon.net_amount),
                    #     "gross_amount": str(existing_addon.gross_amount),
                    #     "total_amount": str(existing_addon.total_amount),
                    #     "time": existing_addon.time,
                    # },
                }

            except Exception as e:
                # print("inside the except:", str(e))
                try:
                    result = await db.execute(
                        select(TransactionSalesEntryPosBilling).where(
                            TransactionSalesEntryPosBilling.unique_number
                            == data.unique_no,
                            TransactionSalesEntryPosBilling.deal_no == data.deal_no,
                            TransactionSalesEntryPosBilling.deal_line_no
                            == data.deal_line_no,
                            TransactionSalesEntryPosBilling.status != "voided",
                        )
                    )
                    deal_items = result.scalars().all()
                except Exception as e:
                    raise HTTPException(
                        status_code=500, detail=f"Error fetching deal items: {str(e)}"
                    )

                if not deal_items:
                    raise HTTPException(
                        status_code=404, detail="Deal not found in transaction"
                    )

                updated_items = []
                now = datetime.now(pytz.timezone("Asia/Kolkata"))
                time_str = now.strftime("%H:%M:%S.%f")[:-3]
                total_deal_amount = Decimal("0")
                
                deal_details = await fetch_default_deal_items(
                data.deal_no, entries.store_code, entries.channel, db=db
                    )
                    # print("deal_details", json.dumps(deal_details, indent=4))
                adjusted_items = await deal_item_price_calculation(deal_details, db=db)

                for index,item in enumerate(deal_items,start=0):
                    try:
                        # item_details = await get_item_details_with_price(
                        #     entries.store_code, item.item_code, entries.channel, db=db
                        # )
                        # adjusted_items_map = {item["item_id"]: item for item in adjusted_items}
                        modifier_amount = item.deal_modifier_added_amount if item.deal_modifier_added_amount else 0
                        item_amount = await calculate_amounts(
                            adjusted_items[index]["adjusted_price"] + modifier_amount,
                            data.quantity,
                            adjusted_items[index]["cgst_percent"],
                            adjusted_items[index]["sgst_percent"],
                        )

                        # Get the original net amount for single quantity
                        original_net_amount = item_amount["net_amount"]

                        # Calculate new amounts based on quantity
                        item.net_amount = original_net_amount
                        item.roundvalue_post_disc = item_amount["net_amount_round"]

                        # Calculate tax amounts based on net amount
                        item.cgst_amount = item_amount["cgst_amount"]
                        item.sgst_amount = item_amount["sgst_amount"]

                        # Calculate gross and total amounts
                        item.gross_amount = item_amount["gross_amount"]
                        item.total_amount = item_amount["total_amount"]
                        item.actual_tax_amount = item_amount["actual_tax_amount"]
                        item.round_tax_amount = item_amount["round_tax_amount"]
                        item.round_gross_amount = item_amount["gross_amount_round"]

                        item.time = time_str
                        item.item_quantity = data.quantity

                        db.add(item)
                        total_deal_amount += item.total_amount

                        updated_items.append(
                            {
                                "item_code": item.item_code,
                                "item_description": item.item_description,
                                "quantity": item.item_quantity,
                                "item_line_no": item.line_no,
                                "unit_price": str(item.item_unit_price),
                                "cgst_amount": str(item.cgst_amount),
                                "sgst_amount": str(item.sgst_amount),
                                "net_amount": str(item.net_amount),
                                "gross_amount": str(item.gross_amount),
                                "total_amount": str(item.total_amount),
                                "time": item.time,
                            }
                        )

                    except Exception as e:
                        raise HTTPException(
                            status_code=500,
                            detail=f"Failed to update deal item {item.item_code}: {str(e)}",
                        )

                await db.commit()
                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                return {
                    "status": "success",
                    "message": "Deal quantity updated successfully.",
                    "get_user_cart": get_user_cart,
                    "deal_total": str(total_deal_amount),
                    "updated_items": updated_items,
                }

        elif data.type == "SCRAP":
            # print("inside this scrap")
            try:
                # Get the scrap item
                result = await db.execute(
                    select(TransactionSalesEntryPosBilling).where(
                        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                        TransactionSalesEntryPosBilling.line_no == data.line_no,
                        TransactionSalesEntryPosBilling.status != "voided",
                    )
                )
                scrap_item = result.scalar_one_or_none()

                if not scrap_item:
                    raise HTTPException(
                        status_code=404, detail="Scrap item not found in transaction"
                    )

                # Calculate new price by multiplying existing price with quantity
                existing_price = Decimal(scrap_item.item_unit_price)
                new_price = existing_price * data.quantity
                # print("new_price----------", new_price)

                # Calculate new amounts with GST
                item_amount = await calculate_amounts(
                    existing_price,
                    data.quantity,
                    scrap_item.cgst_percent,  # Access attribute directly
                    scrap_item.sgst_percent,  # Access attribute directly
                )

                now = datetime.now(pytz.timezone("Asia/Kolkata"))
                time_str = now.strftime("%H:%M:%S.%f")[:-3]

                # Update scrap item
                scrap_item.item_quantity = data.quantity
                scrap_item.item_unit_price = existing_price
                # scrap_item.item_regular_price = str(new_price)
                scrap_item.net_amount = item_amount["net_amount"]
                scrap_item.cgst_amount = item_amount["cgst_amount"]
                scrap_item.sgst_amount = item_amount["sgst_amount"]
                scrap_item.gross_amount = item_amount["gross_amount"]
                scrap_item.total_amount = item_amount["total_amount"]
                scrap_item.roundvalue_post_disc = item_amount["net_amount_round"]
                scrap_item.rounding = item_amount["rounding_diffreance"]
                scrap_item.actual_tax_amount = item_amount["actual_tax_amount"]
                scrap_item.round_tax_amount = item_amount["round_tax_amount"]
                scrap_item.round_gross_amount = item_amount["gross_amount_round"]
                scrap_item.time = time_str

                db.add(scrap_item)
                await db.commit()
                await db.refresh(scrap_item)
                get_user_cart = await get_user_cart_status(entries.employee_code, db)

                return {
                    "status": "success",
                    "message": "Scrap item quantity updated successfully.",
                    "get_user_cart": get_user_cart,
                    # "updated_item": {
                    #     "item_code": scrap_item.item_code,
                    #     "item_description": scrap_item.item_description,
                    #     "quantity": scrap_item.item_quantity,
                    #     "item_line_no": scrap_item.line_no,
                    #     "unit_price": str(new_price),
                    #     "cgst_amount": str(scrap_item.cgst_amount),
                    #     "sgst_amount": str(scrap_item.sgst_amount),
                    #     "net_amount": str(scrap_item.net_amount),
                    #     "gross_amount": str(scrap_item.gross_amount),
                    #     "total_amount": str(scrap_item.total_amount),
                    #     "time": scrap_item.time,
                    # },
                }
            except Exception as e:
                await db.rollback()
                raise HTTPException(
                    status_code=500,
                    detail=f"Failed to update scrap item quantity: {str(e)}",
                )

        else:
            raise HTTPException(
                status_code=400,
                detail="Invalid type. Must be either 'item', 'deal', 'add_on', or 'SCRAP'",
            )

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")
    finally:
        # Ensure connection is properly closed
        await db.close()


@router.put("/remove-add-on/", dependencies=[Depends(check_permissions)])
async def remove_add_on(
    data: RemoveItemOrAddOnSchema, db: AsyncSession = Depends(get_app_db)
):
    # Find the add-on entry by unique_no, line_no, and add_on_no, and not already voided
    query = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.line_no == data.line_no,
        TransactionSalesEntryPosBilling.add_on_no == data.add_on_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    result = await db.execute(query)
    addon_entry = result.scalars().first()

    if not addon_entry:
        raise HTTPException(
            status_code=404, detail="Add-on not found or already voided."
        )

    # Set status as voided
    addon_entry.status = "voided"
    db.add(addon_entry)
    try:
        await db.commit()
        await db.refresh(addon_entry)
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Failed to void add-on: {str(e)}")

    return {
        "status": "success",
        "message": "Add-on voided successfully",
        # "voided_addon": {
        #     "unique_no": addon_entry.unique_number,
        #     "line_no": addon_entry.line_no,
        #     "add_on_no": addon_entry.add_on_no,
        #     "status": addon_entry.status
        # }
    }


@router.get("/get-unqiueno-deals-and-items/", dependencies=[Depends(check_permissions)])
async def get_unqiueno_deals_and_items(
    unique_no: str, employee_code: str, db: AsyncSession = Depends(get_app_db)
):
    # Fetch all items and deals for the given unique_no and employee_code
    query = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.employee_code == employee_code,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    result = await db.execute(query)
    entries = result.scalars().all()

    if not entries:
        raise HTTPException(
            status_code=404,
            detail="No deals or items found for the provided unique number and employee code.",
        )

    # Separate deals and items, include price
    deals = []
    items = []
    for entry in entries:
        entry_data = {
            "item_code": entry.item_code,
            "item_description": entry.item_description,
            "line_no": entry.line_no,
            "item_quantity": entry.item_quantity,
            "status": entry.status,
            "time": entry.time,
            "price": (
                float(entry.item_unit_price)
                if entry.item_unit_price is not None
                else 0.0
            ),
        }
        if entry.deal_no:
            entry_data.update(
                {
                    "deal_no": entry.deal_no,
                    "deal_line_no": entry.deal_line_no,
                }
            )
            deals.append(entry_data)
        else:
            items.append(entry_data)

    return {
        "unique_no": unique_no,
        "employee_code": employee_code,
        "deals": deals,
        "items": items,
    }


@router.put("/upgrade-deal/", dependencies=[Depends(check_permissions)])
async def upgrade_deal(
    data: UpgradeDealSchema,
    db: AsyncSession = Depends(get_app_db)
):
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")
    if not data.deal_no or not data.unique_no:
        raise HTTPException(status_code=400, detail="deal_no and unique_no are required.")

    try:
        # First check if the deal has any modifiers
        modifiers_check = await db.execute(
            select(DealModifiers).where(
                DealModifiers.deal_no == data.deal_no
            )
        )
        deal_modifiers = modifiers_check.scalars().all()

        if not deal_modifiers:
            raise HTTPException(
                status_code=400, 
                detail="This deal does not have any modifiers."
            )

        # Check if any modifier doesn't have an upgrade value
        # modifiers_without_upgrade = [mod for mod in deal_modifiers if mod.upgrade is None]
        # if modifiers_without_upgrade:
        #     raise HTTPException(
        #         status_code=400, 
        #         detail="Upgrade is not available for this Deal."
        #     )

        # Fetch all billing entries for the deal
        stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.deal_no == data.deal_no,
            TransactionSalesEntryPosBilling.deal_line_no == data.deal_line_no,
            TransactionSalesEntryPosBilling.status != 'voided'
        )
        result = await db.execute(stmt)
        billing_entries = result.scalars().all()

        if not billing_entries:
            raise HTTPException(status_code=404, detail="No deal items found to upgrade.")

        # Check if all items have quantity > 1
        all_items_quantity_greater_than_one = all(entry.item_quantity > 1 for entry in billing_entries)

        # Get deal details for original prices
        deal_details = await fetch_default_deal_items(data.deal_no, entries.store_code, entries.channel, db=db)
        adjusted_items = await deal_item_price_calculation(deal_details, db=db)

        # Create lookup for original prices
        original_prices = {item["item_id"]: item["adjusted_price"] for item in adjusted_items}

        # Fetch all modifiers for the deal in one query
      
        # all_modifiers = deal_modifiers

        # Build lookup maps
        modifiers_by_item = {mod.item_no: mod for mod in deal_modifiers}
        default_modifiers = {
            mod.modifier_no: mod
            for mod in deal_modifiers
            if mod.default_selection == 1
        }
        
        updated_entries = []

        for entry in billing_entries:
            current_modifier = modifiers_by_item.get(entry.item_code)
            if not current_modifier:
                continue

            next_item_code = await get_next_item_code(entry.deal_no,entry.deal_mod_size_index,entry.deal_mod_size_group, db)
            if not next_item_code:
                # Try getting default selection in the same modifier group
                default_modifier = default_modifiers.get(current_modifier.modifier_no)
                if not default_modifier:
                    continue
                next_item_code = default_modifier.item_no

            # Get the next item's description
            desc_entry = await db.scalar(
                select(ItemMaster).where(ItemMaster.item_no == next_item_code)
            )
            if not desc_entry:
                raise HTTPException(
                    status_code=404,
                    detail=f"Description not found for item {next_item_code}"
                )

            next_modifier = modifiers_by_item.get(next_item_code)
            if not next_modifier:
                raise HTTPException(
                    status_code=404,
                    detail=f"Modifier not found for item {next_item_code}"
                )
            modifier_price = Decimal("0")
            try:
                # Keep the original regular price
                regular_price = entry.item_unit_price if entry.item_unit_price else Decimal(str(original_prices.get(next_item_code, 0)))
                
                # Check if we're going back to default selection
                if next_modifier.default_selection == 1:
                    # Reset to regular price
                    entry.deal_modifier_added_amount = Decimal('0')
                    entry.item_modifier = False
                    entry.deal_modifier_code = None
                else:
                    # Set modifier price
                    modifier_price = Decimal(str(next_modifier.modifier_price_excl_taxes)) if next_modifier.modifier_price_excl_taxes is not None else Decimal('0')
                    # Multiply modifier price by quantity if all items have quantity > 1
                    if all_items_quantity_greater_than_one:
                        entry.deal_modifier_added_amount = modifier_price * entry.item_quantity
                        entry.deal_modifier_code = next_modifier.modifier_no
                    else:
                        entry.deal_modifier_added_amount = modifier_price
                        entry.deal_modifier_code = next_modifier.modifier_no
                    entry.item_modifier = True

                # Always calculate item_unit_price as regular_price + deal_modifier_added_amount
                print("modifier_price", modifier_price)
                item_price = regular_price + modifier_price
                # entry.item_unit_price = item_price

                # Use calculate_amounts for all calculations
                amounts = await calculate_amounts(
                    item_price,
                    entry.item_quantity,
                    entry.cgst_percent,
                    entry.sgst_percent
                )
                entry.net_amount = amounts["net_amount"]
                entry.cgst_amount = amounts["cgst_amount"]
                entry.sgst_amount = amounts["sgst_amount"]
                entry.gross_amount = amounts["gross_amount"]
                entry.total_amount = amounts["total_amount"]
                entry.roundvalue_post_disc = amounts["net_amount_round"]
                entry.rounding = amounts["rounding_diffreance"]
                entry.actual_tax_amount = amounts["actual_tax_amount"]
                entry.round_tax_amount = amounts["round_tax_amount"]
                entry.round_gross_amount = amounts["gross_amount_round"]

                entry.item_code = next_item_code
                entry.item_description = desc_entry.item_description
                if entry.deal_mod_size_index == 3:
                    entry.deal_mod_size_index = 1
                else:

                    entry.deal_mod_size_index += 1
            except (TypeError, ValueError) as e:
                raise HTTPException(status_code=500, detail=f"Error calculating prices: {str(e)}")

            db.add(entry)
            
            updated_entries.append({
                "unique_no": entry.unique_number,
                "deal_no": entry.deal_no,
                "line_no": entry.line_no,
                "item_code": entry.item_code,
                "item_description": entry.item_description,
                "deal_added_amount": float(entry.deal_modifier_added_amount),
                "regular_price": float(regular_price),
                "new_unit_price": float(entry.item_unit_price),
                "net_amount": float(entry.net_amount),
                "gross_amount": float(entry.gross_amount),
                "cgst_amount": float(entry.cgst_amount),
                "sgst_amount": float(entry.sgst_amount),
            })

        await db.commit()
        get_user_cart = await get_user_cart_status(entries.employee_code, db)
        return {
            "status": "success",
            "message": "Deal items upgraded successfully",
            "upgraded_entries": updated_entries,
            "get_user_cart":get_user_cart
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"An unexpected error occurred: {str(e)}")


@router.get("/get-all-cart-details/", dependencies=[Depends(check_permissions)])
async def get_all_cart_details(unique_no: str, db: AsyncSession = Depends(get_app_db)):
    """Get all items in the cart with their types (deal, add-on, or item)."""
    try:
        # Fetch all items for the given unique number
        query = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == unique_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        result = await db.execute(query)
        items = result.scalars().all()

        if not items:
            raise HTTPException(status_code=404, detail="No items found in cart")

        # Initialize totals
        total_net_amount = Decimal("0")
        total_cgst_amount = Decimal("0")
        total_sgst_amount = Decimal("0")
        total_gross_amount = Decimal("0")
        total_items = 0
        total_quantity = 0

        # Process items and categorize them
        cart_items = []
        for item in items:
            # Determine item type
            item_type = "item"
            if item.deal_no:
                item_type = "deal"
            elif item.add_on_no:
                item_type = "add_on"

            # Add to totals
            total_net_amount += item.net_amount or Decimal("0")
            total_cgst_amount += item.cgst_amount or Decimal("0")
            total_sgst_amount += item.sgst_amount or Decimal("0")
            total_gross_amount += item.gross_amount or Decimal("0")
            total_items += 1
            total_quantity += item.item_quantity or 0

            # Create item response
            item_data = {
                "unique_number": item.unique_number,
                "line_no": item.line_no,
                "item_code": item.item_code,
                "item_description": item.item_description,
                "item_unit_price": float(item.item_unit_price or 0),
                "item_quantity": item.item_quantity,
                "cgst_percent": float(item.cgst_percent or 0),
                "cgst_amount": float(item.cgst_amount or 0),
                "sgst_percent": float(item.sgst_percent or 0),
                "sgst_amount": float(item.sgst_amount or 0),
                "net_amount": float(item.net_amount or 0),
                "gross_amount": float(item.gross_amount or 0),
                "total_amount": float(item.total_amount or 0),
                "time": item.time,
                "type": item_type,
            }

            # Add deal-specific fields if it's a deal
            if item.deal_no:
                item_data.update(
                    {"deal_no": item.deal_no, "deal_line_no": item.deal_line_no}
                )

            # Add add-on specific fields if it's an add-on
            if item.add_on_no:
                item_data.update(
                    {"add_on_no": item.add_on_no, "add_on_line_no": item.add_on_line_no}
                )

            cart_items.append(item_data)

        # Group items by type
        grouped_items = {
            "deals": [item for item in cart_items if item["type"] == "deal"],
            "add_ons": [item for item in cart_items if item["type"] == "add_on"],
            "items": [item for item in cart_items if item["type"] == "item"],
        }

        return {
            "status": "success",
            "message": "Cart details retrieved successfully",
            "cart_summary": {
                "total_items": total_items,
                "total_quantity": total_quantity,
                "total_net_amount": float(total_net_amount),
                "total_cgst_amount": float(total_cgst_amount),
                "total_sgst_amount": float(total_sgst_amount),
                "total_gross_amount": float(total_gross_amount),
            },
            "cart_items": grouped_items,
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error retrieving cart details: {str(e)}"
        )
    finally:
        await db.close()


@router.post("/transfer-transaction/", dependencies=[Depends(check_permissions)])
async def transfer_transaction(
    data: TransferTransectionSchema,
    db: AsyncSession = Depends(get_app_db),
):

    try:
        # Get current date and time
        current_datetime = datetime.now(pytz.timezone("Asia/Kolkata"))
        current_date = current_datetime.date()
        current_time = current_datetime.strftime("%H:%M:%S")

        # Get transaction header
        header_query = select(TransactionHeaderPosBilling).filter(
            TransactionHeaderPosBilling.transaction_number == data.unique_no
        )
        header_result = await db.execute(header_query)
        header = header_result.scalars().first()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction header not found")

        # Get all sales entries
        sales_query = select(TransactionSalesEntryPosBilling).filter(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no
        )
        sales_result = await db.execute(sales_query)
        sales_entries = sales_result.scalars().all()

        if not sales_entries:
            raise HTTPException(
                status_code=404, detail="No sales entries found for this transaction"
            )

        # First update all sales entries to voided status and add billing end date
        updated_count = 0
        for entry in sales_entries:
            # if entry.status != 'voided':
            # entry.status = 'voided'
            entry.billing_end_date = current_date
            entry.time = current_time
            db.add(entry)
            updated_count += 1

        # Update header with billing end date and time
        header.billing_end_date = current_date
        header.billing_end_time = current_time
        db.add(header)

        # Commit the status updates first
        await db.commit()

        # Now create new header in permanent table
        new_header = TransactionHeader(
            transaction_number=header.transaction_number,
            bill_no=header.bill_no,
            store_code=header.store_code,
            receipt_no=header.receipt_no,
            billing_start_date=header.billing_start_date,
            billing_end_date=current_date,  # Use current date
            billing_start_time=header.billing_start_time,
            billing_end_time=current_time,  # Use current time
            employee_code=header.employee_code,
            time_when_payment_started=header.time_when_payment_started,
            time_when_payment_ended=current_time,  # Use current time
            total_quantity_in_bill=header.total_quantity_in_bill,
            total_items_in_bill=header.total_items_in_bill,
            total_discount_amount=header.total_discount_amount,
            total_manual_discount_amount=header.total_manual_discount_amount,
            total_system_discount_amount=header.total_system_discount_amount,
            total_net_amount=header.total_net_amount,
            cgst_amount=header.cgst_amount,
            sgst_amount=header.sgst_amount,
            gross_amount=header.gross_amount,
            payment=header.payment,
            status=header.status,
            manager_code=header.manager_code,
            mobile_number=header.mobile_number,
            channel=header.channel,
        )
        db.add(new_header)

        # Create new sales entries in permanent table
        for entry in sales_entries:
            new_sales = TransactionSalesEntry(
                unique_number=entry.unique_number,
                line_no=entry.line_no,
                receipt_no=entry.receipt_no,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                billing_end_date=current_date,  # Use current date
                time=current_time,  # Use current time
                employee_code=entry.employee_code,
                item_code=entry.item_code,
                item_description=entry.item_description,
                item_unit_price=entry.item_unit_price,
                item_quantity=entry.item_quantity,
                item_discount_percent=entry.item_discount_percent,
                item_discount_amount=entry.item_discount_amount,
                manager_code=entry.manager_code,
                item_manual_discount_percent=entry.item_manual_discount_percent,
                item_manual_discount_amount=entry.item_manual_discount_amount,
                cgst_percent=entry.cgst_percent,
                cgst_amount=entry.cgst_amount,
                sgst_percent=entry.sgst_percent,
                sgst_amount=entry.sgst_amount,
                net_amount=entry.net_amount,
                total_amount=entry.total_amount,
                gross_amount=entry.gross_amount,
                deal_no=entry.deal_no,
                deal_line_no=entry.deal_line_no,
                deal_modifier_added_amount=entry.deal_modifier_added_amount,
                deal_modifier_code=entry.deal_modifier_code,
                status=entry.status,
                item_modifier=entry.item_modifier,
                channel=entry.channel,
                add_on_no=entry.add_on_no,
                add_on_line_no=entry.add_on_line_no,
            )
            db.add(new_sales)

        # Commit the transfer to permanent tables
        await db.commit()

        # Delete from temporary tables
        await db.execute(
            delete(TransactionSalesEntryPosBilling).where(
                TransactionSalesEntryPosBilling.unique_number == data.unique_no
            )
        )
        await db.execute(
            delete(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == data.unique_no
            )
        )
        await db.commit()

        return {
            "status": "success",
            "message": f"Transaction voided successfully. {updated_count} items voided and transferred to permanent tables.",
            "voided_at": {"date": str(current_date), "time": current_time},
        }

    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to void transaction: {str(e)}"
        )
    finally:
        await db.close()


@router.put("/add-phone-number/", dependencies=[Depends(check_permissions)])
async def add_phone_number(
    data: MobileNumberSchema, db: AsyncSession = Depends(get_app_db)
):
    try:
        import re
        header_query = select(TransactionHeaderPosBilling).filter(
            TransactionHeaderPosBilling.transaction_number == data.unique_no
        )
        header_result = await db.execute(header_query)
        header = header_result.scalars().first()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction header not found")
            
        if data.mobile_no:
            pattern = r'^(?:\+91[\-\s]?|91[\-\s]?)?[6-9]\d{9}$'
            if not re.match(pattern, data.mobile_no):
                raise HTTPException(status_code=400, detail="Invalid mobile number")
            cleaned_mobile = re.sub(r'^(?:\+91[\-\s]?|91[\-\s]?)', '', data.mobile_no)

            mobile_no = encrypt_data(cleaned_mobile)
            if len(set(cleaned_mobile)) == 1:
                raise HTTPException(status_code=400, detail="Invalid mobile number")

            # Check: Sequential ascending or descending (like 1234567890 or 9876543210)
            ascending = ''.join(str((int(cleaned_mobile[0]) + i) % 10) for i in range(10))
            descending = ''.join(str((int(cleaned_mobile[0]) - i) % 10) for i in range(10))

            if cleaned_mobile == ascending or cleaned_mobile == descending:
                raise HTTPException(status_code=400, detail="Invalid mobile number")

            # Step 4: Encrypt cleaned number
            mobile_no = encrypt_data(cleaned_mobile)
            header.mobile_number = mobile_no
        if data.vehicle_no:
            header.vehicle_no = data.vehicle_no
        db.add(header)
        await db.commit()

        return {"message": "mobile number added successfully"}
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to add mobile number: {str(e)}"
        )
    finally:
        await db.close()


@router.post("/update-addons/", dependencies=[Depends(check_permissions)])
async def update_add_on(data: UpdateAddOn, db: AsyncSession = Depends(get_app_db)):
    try:
        # Get transaction header
        entries = await get_transaction_header(db, data.unique_no)
        if not entries:
            raise HTTPException(status_code=404, detail="Transaction not found")

        # Check for existing add-on
        get_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.add_on_no == data.add_on_no,
            TransactionSalesEntryPosBilling.add_on_line_no == data.item_line_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        get_stmt_result = await db.execute(get_stmt)
        existing_addon = get_stmt_result.scalar_one_or_none()

        # Get add-on details
        addon_details = await get_addon_details(
            addon_no=data.add_on_no,
            # reference_type=data.type,
            reference_value=data.add_on_line_no,
            channel=entries.channel,
            db=db,
        )

        if existing_addon:
            # Update existing add-on
            existing_addon.item_quantity += 1
            quantity = existing_addon.item_quantity

            # Calculate new amounts
            item_amount = await calculate_amounts(
                addon_details["price_excl_taxes"],
                quantity,
                addon_details["cgst_percent"],
                addon_details["sgst_percent"],
            )

            # Update amounts
            existing_addon.cgst_amount = item_amount["cgst_amount"]
            existing_addon.sgst_amount = item_amount["sgst_amount"]
            existing_addon.net_amount = item_amount["net_amount"]
            existing_addon.gross_amount = item_amount["gross_amount"]
            existing_addon.total_amount = item_amount["total_amount"]
            existing_addon.time = datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                "%H:%M:%S.%f"
            )[:-3]

            db.add(existing_addon)
            try:
                await db.commit()
                await db.refresh(existing_addon)
                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                return {
                    "status": "success",
                    "message": "Add-on quantity updated successfully",
                    "get_user_cart": get_user_cart,
                    "updated_addon": {
                        "item_code": existing_addon.item_code,
                        "item_description": existing_addon.item_description,
                        "quantity": existing_addon.item_quantity,
                        "item_line_no": existing_addon.line_no,
                        "unit_price": str(existing_addon.item_unit_price),
                        "cgst_amount": str(existing_addon.cgst_amount),
                        "sgst_amount": str(existing_addon.sgst_amount),
                        "net_amount": str(existing_addon.net_amount),
                        "gross_amount": str(existing_addon.gross_amount),
                        "total_amount": str(existing_addon.total_amount),
                        "time": existing_addon.time,
                    },
                }
            except Exception as e:
                await db.rollback()
                raise HTTPException(
                    status_code=500, detail=f"Failed to update add-on: {str(e)}"
                )

        else:
            # Create new add-on entry
            item_amount = await calculate_amounts(
                addon_details["price_excl_taxes"],
                1,
                addon_details["cgst_percent"],
                addon_details["sgst_percent"],
            )

            # Get next line number
            new_line_no = await get_next_line_no(data.unique_no, db)

            # Create new add-on entry
            new_addon = TransactionSalesEntryPosBilling(
                unique_number=data.unique_no,
                line_no=new_line_no,
                bill_no=entries.bill_no,
                store_code=entries.store_code,
                pos_terminal_no=entries.pos_terminal_no,
                pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                time=datetime.now(pytz.timezone("Asia/Kolkata")).strftime(
                    "%H:%M:%S.%f"
                )[:-3],
                employee_code=entries.employee_code,
                item_code=addon_details["addon_no"],
                item_description=addon_details["description"],
                item_unit_price=item_amount["item_unit_price"],
                item_quantity=1,
                cgst_percent=addon_details["cgst_percent"],
                sgst_percent=addon_details["sgst_percent"],
                cgst_amount=item_amount["cgst_amount"],
                sgst_amount=item_amount["sgst_amount"],
                net_amount=item_amount["net_amount"],
                gross_amount=item_amount["gross_amount"],
                total_amount=item_amount["total_amount"],
                manager_code=entries.manager_code,
                channel=entries.channel,
                add_on_no=addon_details["addon_no"],
                add_on_line_no=data.item_line_no,
                item_modifier=False,
            )

            db.add(new_addon)
            try:
                await db.commit()
                await db.refresh(new_addon)
                get_user_cart = await get_user_cart_status(entries.employee_code, db)
                return {
                    "status": "success",
                    "message": "New add-on added successfully",
                    "get_user_cart": get_user_cart,
                    "new_addon": {
                        "item_code": new_addon.item_code,
                        "item_description": new_addon.item_description,
                        "quantity": new_addon.item_quantity,
                        "item_line_no": new_addon.line_no,
                        "unit_price": str(new_addon.item_unit_price),
                        "cgst_amount": str(new_addon.cgst_amount),
                        "sgst_amount": str(new_addon.sgst_amount),
                        "net_amount": str(new_addon.net_amount),
                        "gross_amount": str(new_addon.gross_amount),
                        "total_amount": str(new_addon.total_amount),
                        "time": new_addon.time,
                    },
                }
            except Exception as e:
                await db.rollback()
                raise HTTPException(
                    status_code=500, detail=f"Failed to add new add-on: {str(e)}"
                )

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")
    finally:
        await db.close()


@router.get("/get-void-transaction-reasons/", dependencies=[Depends(check_permissions)])
async def get_note_options(db: AsyncSession = Depends(get_app_db)):
    try:
        void_transaction_reasons = GLOBAL_VARIABLES.get("void_transaction_reasons")
        if not void_transaction_reasons:
            raise HTTPException(
                status_code=400, detail="Void Transaction reasons are not configured."
            )

        return {
            "message": "Void Transaction Reasons fetched successfully",
            "void_transaction_reasons": void_transaction_reasons,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Something went wrong:  {e}")


@router.get("/get-note-options/", dependencies=[Depends(check_permissions)])
async def get_note_options(db: AsyncSession = Depends(get_app_db)):
    try:
        note_options = GLOBAL_VARIABLES.get("note_options")
        if not note_options:
            raise HTTPException(
                status_code=400, detail="Note options are not configured."
            )

        return {
            "message": "Note options fetched successfully",
            "note_options": note_options,
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Something went wrong:  {e}")


@router.post("/update-transaction-channel/", dependencies=[Depends(check_permissions)])
async def UpdateTransactionChannel(
    data: UpdateTransactionSchema, db: AsyncSession = Depends(get_app_db)
):
    await fetch_employee_meal(db=db, unique_no=data.unique_no)
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    if entries.channel == data.order_type:
        raise HTTPException(
            status_code=400,
            detail=f"Transaction is Already in {data.order_type.upper()}",
        )

    # Get all sales entries for this transaction
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    sales_result = await db.execute(sales_entries_stmt)
    existing_sales_entries = sales_result.scalars().all()

    # Separate deal items from regular items
    deal_entries_map = {}
    item_entries = []
    for entry in existing_sales_entries:
        if (
            entry.deal_no is not None
            and entry.deal_line_no is not None
            and entry.add_on_no is None
            and entry.add_on_line_no is None
        ):
            key = (entry.deal_no, entry.deal_line_no)
            if key not in deal_entries_map:
                deal_entries_map[key] = []
            deal_entries_map[key].append(entry)
        else:
            item_entries.append(entry)

    # Process regular items
    item_description = ""
    # print("item_entries", item_entries)
    for entry in item_entries:
        if entry.item_code:
            try:
                select_item = select(ItemMaster).where(
                    ItemMaster.item_no == entry.item_code
                )
                item_result = await db.execute(select_item)
                item_result_entries = item_result.scalar_one_or_none()
                if not item_result_entries:
                    raise HTTPException(
                        status_code=404, detail=f"Item not Found in item master"
                    )
                item_description = item_result_entries.item_description
                price_entry = await get_store_pricing_item(
                    store_code=entries.store_code,
                    addon_no=entry.item_code,
                    channel=data.order_type,
                    db=db,
                )
                if not price_entry:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Item '{item_description}' not available in {data.order_type} channel",
                    )

                item_amount = await calculate_amounts(
                    unit_price=price_entry.price_excl_taxes,
                    item_quantity=entry.item_quantity,
                    cgst_percent=item_result_entries.cgst_tax,
                    sgst_percent=item_result_entries.sgst_tax,
                )

                entry.item_unit_price = Decimal(str(price_entry.price_excl_taxes))
                entry.net_amount = item_amount["net_amount"]
                entry.cgst_amount = item_amount["cgst_amount"]
                entry.sgst_amount = item_amount["sgst_amount"]
                entry.gross_amount = item_amount["gross_amount"]
                entry.total_amount = item_amount["total_amount"]
                entry.roundvalue_post_disc = item_amount["net_amount_round"]
                entry.rounding = item_amount["rounding_diffreance"]
                entry.actual_tax_amount = item_amount["actual_tax_amount"]
                entry.round_tax_amount = item_amount["round_tax_amount"]
                entry.round_gross_amount = item_amount["gross_amount_round"]
                entry.channel = data.order_type
                db.add(entry)

            except HTTPException as e:
                if e.status_code == 404:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Item '{item_description}' not available in {data.order_type} channel",
                    )
                raise e

    # Process deals
    for (deal_no, _), entries_in_deal in deal_entries_map.items():
        try:
            deal_details = await fetch_default_deal_items(
                deal_no, entries.store_code, data.order_type, db=db
            )
            adjusted_items = await deal_item_price_calculation(deal_details, db=db)

            adjusted_items_map = {item["item_id"]: item for item in adjusted_items}

            
            for entry in entries_in_deal:
                if entry.item_code in adjusted_items_map:
                    adj_item = adjusted_items_map[entry.item_code]
                    modifier_price = entry.deal_modifier_added_amount if entry.deal_modifier_added_amount else 0
                    item_amount = await calculate_amounts(
                        unit_price=adj_item["adjusted_price"] + modifier_price,
                        item_quantity=entry.item_quantity,
                        cgst_percent=adj_item["cgst_percent"],
                        sgst_percent=adj_item["sgst_percent"],
                    )

                    entry.item_unit_price = Decimal(str(adj_item["adjusted_price"]))
                    entry.net_amount = item_amount["net_amount"]
                    entry.cgst_amount = item_amount["cgst_amount"]
                    entry.sgst_amount = item_amount["sgst_amount"]
                    entry.gross_amount = item_amount["gross_amount"]
                    entry.total_amount = item_amount["total_amount"]
                    entry.roundvalue_post_disc = item_amount["net_amount_round"]
                    entry.rounding = item_amount["rounding_diffreance"]
                    entry.actual_tax_amount = item_amount["actual_tax_amount"]
                    entry.round_tax_amount = item_amount["round_tax_amount"]
                    entry.round_gross_amount = item_amount["gross_amount_round"]
                    entry.channel = data.order_type
                    db.add(entry)

        except HTTPException as e:
            deal_header_stmt = select(DealHeader.deal_description).where(
                DealHeader.deal_no == deal_no
            )
            deal_desc_res = await db.execute(deal_header_stmt)
            deal_desc = deal_desc_res.scalar_one_or_none() or f"Deal {deal_no}"

            if e.status_code == 404:
                raise HTTPException(
                    status_code=404,
                    detail=f"Could not update channel. {deal_desc} or one of its items is not available in '{data.order_type}' channel. Original error: {e.detail}",
                )
            raise e

    # Update channel in header
    entries.channel = data.order_type
    db.add(entries)

    try:
        await db.commit()
        get_user_cart = await get_user_cart_status(
            db=db, employee_code=entries.employee_code
        )
        return {
            "message": f"Transaction channel updated to {data.order_type} successfully",
            "get_user_cart": get_user_cart,
        }
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to update transaction channel: {str(e)}"
        )


@router.post("/add-scrap-item/", dependencies=[Depends(check_permissions)])
async def add_scrap(
    data: AddScarpSchema,
    db: AsyncSession = Depends(get_app_db),
    current_manager: dict = Depends(get_manager_user),
):
    try:
        # print("current_manager", current_manager)
        await fetch_employee_meal(db=db, unique_no=data.unique_no)
        # 1. Check if transaction exists
        entries = await get_transaction_header(db, data.unique_no)
        if not entries:
            raise HTTPException(status_code=404, detail="Transaction not found")

        # 2. Get all sales entries for the transaction
        sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == data.unique_no,
            TransactionSalesEntryPosBilling.status != "voided",
        )
        sales_entries = await db.execute(sales_entries_stmt)
        existing_items = sales_entries.scalars().all()

        # 3. If there are existing items, validate their categories
        if existing_items:
            for item in existing_items:
                # Get item details from ItemMaster
                item_stmt = select(ItemMaster).where(
                    ItemMaster.item_no == item.item_code,
                    ItemMaster.item_category_code == 'SCRAP'
                )
                item_result = await db.execute(item_stmt)
                item_details = item_result.scalar_one_or_none()

                if not item_details:
                    raise HTTPException(
                        status_code=404,
                        detail=f"Item {item.item_code} not found Item Master.",
                    )

                # Check if existing item is not a scrap item
                if item_details.pos_menu_category != data.category:
                    raise HTTPException(
                        status_code=400,
                        detail="Cannot add scrap items to a transaction with non-scrap items. Please void or complete the existing transaction first.",
                    )

        # 4. Check if item already exists in transaction
        # existing_item_stmt = select(TransactionSalesEntryPosBilling).where(
        #     TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        #     TransactionSalesEntryPosBilling.item_code == data.item_code,
        #     TransactionSalesEntryPosBilling.status != 'voided'
        # )
        # existing_item_result = await db.execute(existing_item_stmt)
        # existing_item = existing_item_result.scalar_one_or_none()

        # 5. Get item details from ItemMaster
        item_stmt = select(ItemMaster).where(
            ItemMaster.item_no == data.item_code,
            ItemMaster.item_category_code == 'SCRAP'
        )
        item_result = await db.execute(item_stmt)
        item_details = item_result.scalar_one_or_none()

        if not item_details:
            raise HTTPException(
                status_code=404,
                detail=f"Item {data.item_code} not found in item master",
            )
        _Q2 = lambda d: d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        unit_price = _Q2(Decimal(data.scrap_item_price)/(1+Decimal(item_details.sgst_tax)/100+Decimal(item_details.cgst_tax)/100))

        # 6. Calculate amounts with GST
        item_amount = await calculate_amounts_scrap(
            unit_price,
            data.quantity,
            item_details.cgst_tax,
            item_details.sgst_tax,
        )

        current_datetime = datetime.now(pytz.timezone("Asia/Kolkata"))
        current_time = current_datetime.strftime("%H:%M:%S")

        # if existing_item:
        # Update existing item
        # existing_item.item_quantity = data.quantity
        # existing_item.net_amount = item_amount["net_amount"]
        # existing_item.cgst_amount = item_amount["cgst_amount"]
        # existing_item.sgst_amount = item_amount["sgst_amount"]
        # existing_item.gross_amount = item_amount["gross_amount"]
        # existing_item.total_amount = item_amount["total_amount"]
        # db.add(existing_item)
        # else:
        # Create new item
        new_line_no = await get_next_line_no(data.unique_no, db)
        new_scrap = TransactionSalesEntryPosBilling(
            unique_number=data.unique_no,
            line_no=new_line_no,
            bill_no=entries.bill_no,
            receipt_no=entries.receipt_no,
            store_code=entries.store_code,
            pos_terminal_no=entries.pos_terminal_no,
            pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
            time=current_time,
            employee_code=entries.employee_code,
            item_code=data.item_code,
            item_description=item_details.item_description,
            item_unit_price=unit_price,
            # item_regular_price=data.scrap_item_price,
            item_quantity=data.quantity,
            cgst_percent=item_details.cgst_tax,
            sgst_percent=item_details.sgst_tax,
            cgst_amount=item_amount["cgst_amount"],
            sgst_amount=item_amount["sgst_amount"],
            net_amount=item_amount["net_amount"],
            gross_amount=item_amount["gross_amount"],
            total_amount=item_amount["total_amount"],
            roundvalue_post_disc=item_amount["net_amount_round"],
            rounding=item_amount["rounding_diffreance"],
            actual_tax_amount=item_amount["actual_tax_amount"],
            round_tax_amount=item_amount["round_tax_amount"],
            round_gross_amount=item_amount["gross_amount_round"],
            channel=entries.channel,
            manager_code=current_manager.get("user_id"),
        )
        db.add(new_scrap)

        await db.commit()
        try:
            manager_data = await log_manager_action(
                db=db,
                unique_number=data.unique_no,
                add_scrap=True,
                # line_no = item_entry.line_no,
                item_code = data.item_code,
                manager_code= current_manager.get("user_id"),
                manager_name= current_manager.get("user_name"),
                store_code=entries.store_code,
            )
        except:
            print("Manger data is not found")
        get_user_cart = await get_user_cart_status(
            employee_code=entries.employee_code, db=db
        )

        return {
            "success": "Scrap item added successfully",
            "get_user_cart": get_user_cart,
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to add scrap item: {str(e)}"
        )
    finally:
        await db.close()


@router.get("/fetch-addons/")
async def fetch_addons(
    addon_no: str, store_code: str, channel: str, db: AsyncSession = Depends(get_app_db)
):
    get_addons = await fetch_default_addons_items(
        addon_no=addon_no, store_code=store_code, channel=channel, db=db
    )
    return {"addons": get_addons}


@router.post("/add-employee-meal/", dependencies=[Depends(check_permissions)])
async def add_employee_meal(
    data: AddEmployeeMealSchema,
    db: AsyncSession = Depends(get_app_db),
    current_manager: dict = Depends(get_manager_user)
):
    try:
        entries = await get_transaction_header(db, data.unique_no)
        if not entries:
            raise HTTPException(status_code=404, detail="Transaction not found")

        await get_scrap_validation(db=db, unique_no=data.unique_no)
        await fetch_employee_meal(db=db, unique_no=data.unique_no, employee_code=data.employee_code)
        await notemployee_meal(db=db, unique_no=data.unique_no)

        if not data.employee_code:
            raise HTTPException(status_code=400, detail="Employee code is required")

        select_user = select(UserMaster).where(UserMaster.user_id == data.employee_code)
        user_result = await db.execute(select_user)
        user_entries = user_result.scalar_one_or_none()

        if not user_entries:
            raise HTTPException(status_code=400, detail="User not found")

        if data.input_type != "Employee":
            raise HTTPException(
                status_code=400, detail="Invalid input type. Must be 'Employee'"
            )

        get_deal_header = select(DealHeader).where(
            DealHeader.deal_no == data.deal_no, DealHeader.is_employee_meal == True
        )
        get_result = await db.execute(get_deal_header)
        get_deal_entry = get_result.scalar_one_or_none()

        if not get_deal_entry:
            raise HTTPException(status_code=404, detail="Employee meal deal not found")

        try:
            deal_details = await fetch_default_deal_items(
                data.deal_no, entries.store_code, entries.channel, db=db
            )
            adjusted_items = await deal_item_price_calculation(deal_details, db=db)
        except Exception as e:
            raise HTTPException(
                status_code=500, detail=f"Error fetching deal details: {str(e)}"
            )

        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        time_str = now.strftime("%H:%M:%S.%f")[:-3]
        today = now.date()
        billing_date = await get_billing_date(db)


        # Step 1: Check existing meals count
        meal_count_query = (
            select(func.count())
            .select_from(EmployeeMeal)
            .where(
                EmployeeMeal.employee_code == data.employee_code,
                EmployeeMeal.billing_date == billing_date.get("billing_date"),
            )
        )
        meal_count_result = await db.execute(meal_count_query)
        existing_meal_count = meal_count_result.scalar() or 0
        max_employee_meal_count = billing_date.get("employee_meal_count")
        if existing_meal_count >= max_employee_meal_count:
            raise HTTPException(
                status_code=400,
                detail=f"Meal limit reached: {max_employee_meal_count} meals already used today",
            )

        # Step 2: Add items to billing
        next_line = await get_next_line_no(data.unique_no, db)

        new_entries = []
        total_deal_price = 0
        item_line_no = str(int(next_line))

        for i, item in enumerate(adjusted_items, start=1):
            item_amount = await calculate_amounts(
                item["adjusted_price"], 1, item["cgst_percent"], item["sgst_percent"]
            )

            new_entry = TransactionSalesEntryPosBilling(
                unique_number=data.unique_no,
                line_no=item_line_no,
                bill_no=entries.bill_no,
                receipt_no=entries.receipt_no,
                store_code=entries.store_code,
                pos_terminal_no=entries.pos_terminal_no,
                pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
                item_code=item["item_id"],
                item_description=item["item_description"],
                item_unit_price=item["item_unit_price"],
                # item_regular_price=item["adjusted_price"],
                manager_code=entries.manager_code,
                employee_code=entries.employee_code,
                item_modifier=False,
                channel=entries.channel,
                deal_no=deal_details["deal_no"],
                deal_line_no=next_line,
                time=time_str,
                cgst_percent=item["cgst_percent"],
                cgst_amount=item_amount.get("cgst_amount", 0),
                sgst_percent=item["sgst_percent"],
                sgst_amount=item_amount.get("sgst_amount", 0),
                net_amount=item["adjusted_price"],
                gross_amount=item_amount.get("gross_amount", 0),
                total_amount=item_amount.get("total_amount", 0),
                item_quantity=1,
                rounding=0.0,
                roundvalue_post_disc=0.0,
                actual_tax_amount=0.0,
                round_tax_amount=0.0,
                round_gross_amount=0.0,
            )
            new_entries.append(new_entry)
            total_deal_price += float(item_amount.get("total_amount", 0))
            item_line_no = str(int(next_line) + (i * 1000))

        # Step 3: Add corresponding EmployeeMeal entry for current deal
        employee_meal_entry = EmployeeMeal(
            line_no=next_line,
            employee_code=data.employee_code,
            unique_number=data.unique_no,
            bill_no=entries.bill_no,
            billing_date=billing_date.get("billing_date"),
            deal_no=data.deal_no,
        )
        new_entries.append(employee_meal_entry)

        # Step 4: Add entries for any previous deals if not already in EmployeeMeal
        sales_entries_query = (
            select(
                TransactionSalesEntryPosBilling.deal_no,
                TransactionSalesEntryPosBilling.deal_line_no,
            )
            .where(
                TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                TransactionSalesEntryPosBilling.status != "voided",
                TransactionSalesEntryPosBilling.deal_no.isnot(None),
            )
            .distinct()
        )
        sales_entries_result = await db.execute(sales_entries_query)
        unique_deals = sales_entries_result.fetchall()

        for deal_no, deal_line_no in unique_deals:
            emp_meal_query = select(EmployeeMeal).where(
                EmployeeMeal.deal_no == deal_no, EmployeeMeal.line_no == deal_line_no
            )
            emp_result = await db.execute(emp_meal_query)
            existing_meals = emp_result.scalars().all()
            if not existing_meals:
                new_entries.append(
                    EmployeeMeal(
                        line_no=deal_line_no,
                        employee_code=data.employee_code,
                        unique_number=data.unique_no,
                        bill_no=entries.bill_no,
                        billing_date=today,
                        deal_no=deal_no,
                    )
                )

        db.add_all(new_entries)
        await db.commit()

        try:
            manager_data = await log_manager_action(
                db=db,
                unique_number=data.unique_no,
                add_employee_meal=True,
                item_code=data.deal_no,
                # line_no = item_entry.line_no,
                # item_code = entry.coupon_number,
                manager_code= current_manager.get("user_id"),
                manager_name= current_manager.get("user_name"),
                store_code=entries.store_code,
            )
        except:
            print("Manger data is not found")

        get_user_cart = await get_user_cart_status(entries.employee_code, db)

        return {
            "message": "Employee meal deal added successfully",
            "deal_no": data.deal_no,
            "deal_description": get_deal_entry.deal_description,
            "total_amount": total_deal_price,
            "get_user_cart": get_user_cart,
        }

    except HTTPException as he:
        await db.rollback()
        raise he
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Failed to add employee meal: {str(e)}"
        )
    finally:
        await db.close()


import httpx


@router.post("/pay-employee-meal/", dependencies=[Depends(check_permissions)])
async def pay_employee_meal(
    data: pay_employee_meal_schema,
    request: Request,
    db: AsyncSession = Depends(get_app_db),
    current_user=Depends(get_current_user)
):
    try:
        pos_header_billing = await get_transaction_header(db, data.unique_no)

        if not pos_header_billing:
            raise HTTPException(status_code=404, detail="Transaction not found")

        stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
            TransactionPaymentEntryPosBilling.unique_number == data.unique_no
        )
        result = await db.execute(stmt)
        max_line_no = result.scalar()
        next_line_no = (max_line_no or 0) + 1
        current_time = datetime.now(pytz.timezone("Asia/Kolkata"))
        # 1. Get all EmployeeMeal entries for the given unique_no
        # payment_method = TransactionPaymentEntryPosBilling(
        #     unique_number=data.unique_no,
        #     line_no=next_line_no,
        #     receipt_no=pos_header_billing.receipt_no,
        #     bill_no=pos_header_billing.bill_no,
        #     store_code=pos_header_billing.store_code,
        #     pos_terminal_no=pos_header_billing.pos_terminal_no,
        #     pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
        #     billing_end_date=current_time.date(),
        #     time=current_time.time(),
        #     employee_code=pos_header_billing.employee_code,
        #     tender_code="1",
        #     tender_name="Cash",
        #     payment=0.0,
        #     change_back=False,
        #     rounding=0.0,
        #     status="sales",
        # )

        # db.add(payment_method)
        # await db.commit()

        stmt = select(EmployeeMeal).where(EmployeeMeal.unique_number == data.unique_no)
        result = await db.execute(stmt)
        all_entries = result.scalars().all()

        # 2. Identify entries to delete
        valid_line_nos = set(data.line_no)
        entries_to_delete = [
            entry for entry in all_entries if entry.line_no not in valid_line_nos
        ]

        # 3. Delete invalid entries
        for entry in entries_to_delete:
            await db.delete(entry)

        await db.commit()

        auth_header = request.headers.get("authorization")
        mac_id = request.headers.get("Mac-Id")
        headers = {}
        if auth_header:
            headers["authorization"] = auth_header
        if mac_id:
            headers["Mac-Id"] = mac_id
        payload = {"unique_no": data.unique_no}

        await checkout_employee_meal(unique_no=data.unique_no,current_user=current_user,db=db,mac_id=mac_id)

        try:
            await process_checkwise_tenderwise(data.unique_no, db, is_employee_meal=True)
        except Exception as e:
            print(f"Error updating checkwise tenderwise: {e}")

        # async with httpx.AsyncClient() as client:

        #     start_payment_response = await client.post(
        #         "http://localhost:8000/checkout-employee-meal/",
        #         json=payload,
        #         headers=headers,
        #     )
        #     if start_payment_response.status_code != 200:
        #         raise HTTPException(
        #             status_code=500,
        #             detail=f"Failed Employee meal: {start_payment_response.text}",
        #         )

        try:
            blocks = await receipt_block_handler(
                title='TAX INVOICE',
                version="ORIGINAL",
                transaction_no=data.unique_no,
                db=db,
            )
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        except Exception as exc:
            raise HTTPException(500, f"Template rendering failed: {exc}") from exc

        return {
            "message": "entries deleted successfully",
            "deleted_line_nos": [e.line_no for e in entries_to_delete],
            "to_print": blocks
        }

    except HTTPException as he:
        await db.rollback()
        raise he
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Error processing employee meal: {str(e)}"
        )
    finally:
        await db.close()


# @router.post(
#     "/checkout-employee-meal/",
# )
async def checkout_employee_meal(
    unique_no: str,
    current_user: dict,
    db: AsyncSession = Depends(get_app_db),
    mac_id=None
):
    STATIC_TENDER_CODE = 1
    STATIC_TENDER_NAME = "Cash"
    STATIC_PAYMENT_AMOUNT = Decimal("0.00")
    # unique_no = payload.unique_no

    try:
        async with (
            db.begin_nested() if db.in_transaction() else db.begin()
        ):  # ① one atomic TX
            # a) start-payment
            await start_payment_logic(unique_no, db)

            # b) insert zero-amount payment row
            next_ln = (
                (
                    await db.scalar(
                        select(
                            func.max(TransactionPaymentEntryPosBilling.line_no)
                        ).where(
                            TransactionPaymentEntryPosBilling.unique_number == unique_no
                        )
                    )
                )
                or 0
            ) + 1

            header = await db.scalar(
                select(TransactionHeaderPosBilling).where(
                    TransactionHeaderPosBilling.transaction_number == unique_no
                )
            )
            if header is None:
                raise HTTPException(
                    status.HTTP_404_NOT_FOUND, "Transaction header not found"
                )
            # header.rounding = 0.0
            # header.roundvalue_post_disc=0.0
            # header.actual_tax_amount=0.0
            # header.round_tax_amount=0.0
            # header.round_gross_amount=0.0

            db.add(
                TransactionPaymentEntryPosBilling(
                    **build_base_payment_entry(
                        unique_no=unique_no,
                        next_line_no=next_ln,
                        pos_header=header,
                        employee_code=current_user["user_id"],
                    ),
                    tender_code=STATIC_TENDER_CODE,
                    tender_name=STATIC_TENDER_NAME,
                    payment=STATIC_PAYMENT_AMOUNT,
                    change_back=False,
                    rounding=0.0,
                )
            )

            # c) end-payment
            await end_payment_logic(unique_no, db, current_user)
            # await db.commit()
            # → commit or rollback handled by context-manager
    except HTTPException:  # ② keep original FastAPI errors
        raise
    except SQLAlchemyError as db_exc:  # ③ DB-specific fallback
        # optional: log db_exc
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            f"Database error during checkout: {db_exc}",
        )
    except Exception as exc:  # ④ unexpected bugs
        # optional: log exc
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            f"Checkout employee empowerment failed: {exc}",
        )

    return {
        "message": "Payment/Checkout processed successfully.",
        "unique_no": unique_no,
    }


@router.post("/create-birthday-coupon/", dependencies=[Depends(check_permissions)])
async def BirthdayPartyAndCoupons(
    data: BirthdayPartyCouponsSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    current_manager: dict = Depends(get_manager_user)
):

    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    # Get coupon length from enum
    # from config.enum import GLOBAL_VARIABLES
    coupon_length = int(GLOBAL_VARIABLES.get("birthday_coupon_count", 12))
    prefix = f"{GLOBAL_VARIABLES.get("store_code")}{current_user.get('short_code')}"
    import random, string
    select_item = (
    await db.execute(
            select(ItemMaster)
            .where(ItemMaster.item_category_code == 'Advance Voucher')
            .order_by(desc(ItemMaster.last_date_modified))
        )
    ).scalars().first()
    if not select_item:
        raise HTTPException(status_code=404, detail="Advance voucher category not found.")

    def generate_coupon_code():
        random_part_length = coupon_length - len(prefix)
        random_part = "".join(random.choices(string.digits, k=random_part_length))
        return prefix + random_part

    coupon_code = generate_coupon_code()

    from datetime import datetime

    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = now.strftime("%H:%M:%S.%f")[:-3]
    today = now.date()

    # Ensure only one coupon per unique_no (optional: enforce in DB or here)
    # from pos_central.models import CouponMaster
    existing_coupon_query = await db.execute(
        select(CouponMaster).where(
            CouponMaster.issued_unique_no == data.unique_no,
            CouponMaster.status.in_(["active", "in-progress"]),
        )
    )
    existing_coupons = existing_coupon_query.scalars().all()
    if existing_coupons:
        raise HTTPException(
            status_code=400,
            detail="Birthday coupon already issued for this transaction.",
        )

    # Dynamically determine next line_no for this unique_no
    max_line_no_query = await db.execute(
        select(func.max(cast(CouponMaster.line_no, Integer)))
    )
    max_line_no = max_line_no_query.scalar()
    next_line_no = str(int(max_line_no) + 1) if max_line_no is not None else "1"
    # print("next_line_no", next_line_no)

    # Set expiry date (e.g., 30 days from now)

    expiry_date = today + relativedelta(months=6)

    # Import MyEnum for redemption_type
    # from pos_central.models import MyEnum

    # Create coupon entry
    new_coupon = CouponMaster(
        issued_unique_no=data.unique_no,
        coupon_no=coupon_code,
        amount=data.coupon_amount,
        expiry_date=expiry_date,
        issued_store_code=entries.store_code,
        issued_date=today,
        redemption_store_code=None,
        redemption_unique_number=None,
        redemption_date=None,
        redemption=False,
        redemption_type=MyEnum.offline,
        created_by=current_user.get("user_id"),
        creation_date=today,
        min_bill_value=None,
        coupon_cap=None,
        coupon_type="amount",
        coupon_description=select_item.item_description,
        line_no=next_line_no,
        coupon_cap_percentage=None
    )
    db.add(new_coupon)
    await db.commit()
    await db.refresh(new_coupon)

    # Add entry to TransactionSalesEntryPosBilling for the coupon
    item_line_no = await get_next_line_no(data.unique_no, db)

    coupon_sales_entry = TransactionSalesEntryPosBilling(
        unique_number=data.unique_no,
        line_no=item_line_no,
        bill_no=entries.bill_no,
        receipt_no=entries.receipt_no,
        store_code=entries.store_code,
        pos_terminal_no=entries.pos_terminal_no,
        pos_terminal_no_created_on=entries.pos_terminal_no_created_on,
        time=time_str,
        employee_code=entries.employee_code,
        item_code=select_item.item_no,
        item_description=select_item.item_description,
        item_unit_price=data.coupon_amount,
        item_quantity=1,
        cgst_percent=0, 
        sgst_percent=0,
        cgst_amount=0,
        sgst_amount=0,
        net_amount=data.coupon_amount,
        gross_amount=data.coupon_amount,
        total_amount=data.coupon_amount,
        actual_tax_amount=0,
        round_tax_amount=0,
        rounding=0,
        round_gross_amount=data.coupon_amount,
        manager_code=entries.manager_code,
        channel=entries.channel,
        roundvalue_post_disc=data.coupon_amount,
        item_modifier=False,
    )
    db.add(coupon_sales_entry)
    await db.commit()
    await db.refresh(coupon_sales_entry)

    try:
        manager_data = await log_manager_action(
            db=db,
            unique_number=data.unique_no,
            create_birthday_coupon=True,
            # line_no = item_entry.line_no,
            # item_code = data.coupon_number,
            manager_code= current_manager.get("user_id"),
            manager_name= current_manager.get("user_name"),
            store_code=entries.store_code,
        )
    except:
        print("Manger data is not found")
    get_user_cart= await get_user_cart_status(entries.employee_code, db)

    return {
        "status": "success",
        "message": "Advance coupon created successfully.",
        "coupon_code": coupon_code,
        "expiry_date": str(expiry_date),
        "get_user_cart": get_user_cart
    }


# --- Helper for redeeming birthday coupon ---
async def _redeem_birthday_coupon_logic(data, request, db, current_user, background_tasks, entries=None, coupon_entry=None):
    if entries is None:
        entries = await get_transaction_header(db, data.unique_no)
        if not entries:
            raise HTTPException(status_code=404, detail="Transaction not found")
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    today = now.date()
    if coupon_entry is None:
        coupon_stmt = select(CouponMaster).where(
            CouponMaster.coupon_no == data.coupon_code,
            CouponMaster.status == 'active',
            CouponMaster.expiry_date >= today,
            CouponMaster.redemption_type == 'offline',

            or_(
                CouponMaster.issued_store_code == data.store_code,
                CouponMaster.issued_store_code.is_(None)
            )
        )
        coupon_result = await db.execute(coupon_stmt)
        coupon_entry = coupon_result.scalar_one_or_none()
        if not coupon_entry:
            raise HTTPException(status_code=400, detail="Coupon not found.")
    else:
        coupon_entry.status ='redeemed-in-progress'
        await db.commit()

   

    # Validation: Check if payment entry already exists for this unique_no and tender_code
    existing_payment_stmt = select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
        TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
        TransactionPaymentEntryPosBilling.status == "sales",
    )
    existing_payment_result = await db.execute(existing_payment_stmt)
    existing_payment = existing_payment_result.scalar_one_or_none()
    if existing_payment:
        return {
            "message": "Payment entry already exists for this transaction.",
            "line_no": existing_payment.line_no,
        }

    stmt = select(TenderMaster).where(
        TenderMaster.tender_id == data.tender_id
    )   
    result = await db.execute(stmt)
    tender_master = result.scalar_one_or_none()

    existing_sales_payment_stmt = select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
        TransactionPaymentEntryPosBilling.status == "sales",
        TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
    )
    existing_sales_payment_result = await db.execute(existing_sales_payment_stmt)
    existing_sales_payment = existing_sales_payment_result.scalar_one_or_none()

    if existing_sales_payment:
        # If a 'sales' entry exists, do not add a new one
        return {
            "message": "Payment entry already exists for this transaction.",
            "line_no": existing_sales_payment.line_no,
        }

    # Otherwise, proceed to add the new payment entry as before
    stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no
    )
    result = await db.execute(stmt)
    max_line_no = result.scalar()
    next_line_no = (max_line_no or 0) + 1
    meta_data={
        "coupon_entry_issued_unique_no": coupon_entry.issued_unique_no,
    }

    payment_entry= await process_payment_entry(db, data, current_user, entries, tender_master, next_line_no, coupon_entry.amount, background_tasks, use_kolkata_tz=False, meta_data=meta_data)
    return payment_entry


@router.post("/redeem-birthday-coupon/", dependencies=[Depends(check_permissions)])
async def redeem_birthday_coupon(
    data: PayRedeemBirthdayCoupon,
    request: Request,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    return await _redeem_birthday_coupon_logic(data, request, db, current_user,background_tasks)

# check-redeem-birthday-coupon
# redeem-birthday-coupon
@router.post("/check-redeem-birthday-coupon/", dependencies=[Depends(check_permissions)])
async def check_redeem_birthday_coupon(
    data: PayRedeemBirthdayCoupon,
    request: Request,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    background_tasks: BackgroundTasks = BackgroundTasks()
):
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    today = now.date()
    coupon_stmt = select(CouponMaster).where(
        CouponMaster.coupon_no == data.coupon_code,
        CouponMaster.status =='active',
        CouponMaster.expiry_date >= today,
        CouponMaster.redemption_type == 'offline',
        or_(
            CouponMaster.issued_store_code == data.store_code,
            CouponMaster.issued_store_code.is_(None)
        )
    )
    coupon_result = await db.execute(coupon_stmt)
    coupon_entry = coupon_result.scalars().first()

    if not coupon_entry:
        raise HTTPException(status_code=400, detail="Coupon not found.")
    

    # Validation: Check if payment entry already exists for this unique_no and tender_code
    existing_payment_stmt = select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
        # TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
        TransactionPaymentEntryPosBilling.status == "sales",
    )
    existing_payment_result = await db.execute(existing_payment_stmt)
    existing_payment = existing_payment_result.scalar_one_or_none()
    if existing_payment:
        raise HTTPException(
            status_code=400,
            detail="Coupon already exists for this transaction."
        )

    stmt = select(TenderMaster).where(
        TenderMaster.tender_id == data.tender_id
    )   
    result = await db.execute(stmt)
    tender_master = result.scalar_one_or_none()

    existing_sales_payment_stmt = select(TransactionPaymentEntryPosBilling).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
        TransactionPaymentEntryPosBilling.status == "sales",
        TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
    )
    existing_sales_payment_result = await db.execute(existing_sales_payment_stmt)
    existing_sales_payment = existing_sales_payment_result.scalar_one_or_none()

    if existing_sales_payment:
        # If a 'sales' entry exists, do not add a new one
        return {
            "message": "Payment entry already exists for this transaction.",
            "line_no": existing_sales_payment.line_no,
        }

    # Otherwise, proceed to add the new payment entry as before
    # stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
    #     TransactionPaymentEntryPosBilling.unique_number == data.unique_no
    # )
    # result = await db.execute(stmt)
    # max_line_no = result.scalar()
    # next_line_no = (max_line_no or 0) + 1
    # meta_data={
    #     "coupon_entry_issued_unique_no": coupon_entry.issued_unique_no,
    # }
    # Calculate total coupon payments for this coupon in this transaction
    total_payments = select(func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)).where(
        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
        TransactionPaymentEntryPosBilling.status == "sales",
    )
    total_payment_result = await db.execute(total_payments)
    total_payment = total_payment_result.scalar() or 0
    # Calculate remaining value
    remaining = (coupon_entry.amount or 0)-((entries.round_gross_amount or 0) - total_payment)
    # If remaining > 0, tell user to add more items, else allow to continue
    if remaining > 0:
        return {
            "status": "Waiting for user input.",
            "message": f"You have ₹{remaining:.2f} value left from this coupon, please add more items.",
            "remaining_amount": float(remaining),
            "add_more_items": True,
            "coupon_code": data.coupon_code,
            "tender_id": data.tender_id,
            "tender_name": data.tender_name
        }
    else:
        return await _redeem_birthday_coupon_logic(data, request, db, current_user, background_tasks, entries=entries, coupon_entry=coupon_entry)


import uuid

async def get_total_bill_amount(db: AsyncSession, unique_no: str) -> Decimal:
    stmt = select(
        func.sum(
            (TransactionSalesEntryPosBilling.item_unit_price +
             func.coalesce(TransactionSalesEntryPosBilling.deal_modifier_added_amount, literal(0))) *
            TransactionSalesEntryPosBilling.item_quantity
        )
    ).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided"
    )
    return (await db.execute(stmt)).scalar() or Decimal("0.0")


@router.post("/apply-corporate-coupon-discount/", dependencies=[Depends(check_permissions)])
async def apply_corporate_coupon_discount(
    data: ApplyCoporateCouponDiscount,
    request: Request,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    current_manager: dict = Depends(get_manager_user)
):
    now = datetime.now(pytz.timezone("Asia/Kolkata")).date()

    # 1. Validate transaction header
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    # 2. Validate bill has items
    total_amount = await get_total_bill_amount(db, data.unique_no)
    if total_amount is None or Decimal(str(total_amount)) <= 0:
        raise HTTPException(
            status_code=409,
            detail="Please add item to the cart."
        )

    

    # 4. Fetch coupon (POS check)
    coupon_stmt = select(CouponMaster).where(
        CouponMaster.coupon_no == data.coupon_code,
        CouponMaster.expiry_date >= now,
        CouponMaster.redemption_type == 'offline',
    )
    result = await db.execute(coupon_stmt)
    coupon_entry = result.scalar_one_or_none()

    if not coupon_entry:
        # Not found in POS, fallback to HO
        coupon_entry = None
    else:
        # 5. Expiry check
        if coupon_entry.expiry_date < now:
            raise HTTPException(status_code=400, detail="Coupon expired")

        # 6. Status checks
        if coupon_entry.status == "redeemed":
            raise HTTPException(
                status_code=409,
                detail="Coupon already redeemed.")

        if coupon_entry.status == "redeemed-in-progress":
            raise HTTPException(
                status_code=409,
                detail="Coupon redemption is already in progress.")

        if coupon_entry.status != "active":
            raise HTTPException(
                status_code=409,
                detail=f"Coupon is not valid. Current status: {coupon_entry.status}"
            )

        # 3. Check if discount already applied
        check_discount = await db.scalar(
            select(func.count()).select_from(TransactionDiscountRecords).where(
                TransactionDiscountRecords.unique_number == data.unique_no
            )
        )
        if check_discount >= 1:
            raise HTTPException(
                status_code=409,
                detail="Discount already applied."
            )

        # 7. Min bill value check
        if coupon_entry.min_bill_value is not None and total_amount < Decimal(str(coupon_entry.min_bill_value)):
            raise HTTPException(
                status_code=400,
                detail=f"Bill value must be greater than {coupon_entry.min_bill_value}."
            )

        # 8. Redeem coupon locally
        coupon_entry.issued_unique_no = data.unique_no
        coupon_entry.status = "redeemed-in-progress"
        db.add(coupon_entry)
        await db.commit()
        await db.refresh(coupon_entry)

        coupon_entry = {
            "coupon_no": coupon_entry.coupon_no,
            "coupon_type": coupon_entry.coupon_type,
            "coupon_cap": coupon_entry.coupon_cap,
            "coupon_cap_percentage": coupon_entry.coupon_cap_percentage,
            "amount": coupon_entry.amount,
            "coupon_description": coupon_entry.coupon_description,
            "min_bill_value": coupon_entry.min_bill_value,
        }

    if not coupon_entry:
        print("inside thie coupon entry.")
        # Step 4: Try HO
        HO_API_URL = "http://192.168.10.81:8000/fetch-employee-coupon/"
        # HO_API_URL = "http://localhost:7000/fetch-employee-coupon/"
        try:
            async with httpx.AsyncClient() as client:
                response = await client.get(
                    HO_API_URL,
                    params={"coupon_code": data.coupon_code, "store_code": entries.store_code}
                )
                if response.status_code == 200:
                    coupon_data = response.json()

                    # Extra validations
                    min_bill_value = coupon_data.get("min_bill_value")

                    if coupon_data.get("redeemed"):
                        raise HTTPException(status_code=409, detail="Coupon already redeemed.")

                    if coupon_data.get("redeemed_in_progress"):
                        raise HTTPException(status_code=409, detail="Coupon redemption is already in progress..")
                    
                    check_discount = await db.scalar(
                        select(func.count()).select_from(TransactionDiscountRecords).where(
                            TransactionDiscountRecords.unique_number == data.unique_no
                        )
                    )
                    if check_discount >= 1:
                        raise HTTPException(
                            status_code=409,
                            detail="Discount already applied."
                        )

                    # if total_amount < Decimal(str(coupon_data["min_bill_value"]) or '0'):
                    if total_amount < Decimal(str(min_bill_value) if min_bill_value not in (None, "", "None") else Decimal("0")):
                        raise HTTPException(
                            status_code=400,
                            detail=f"Bill value must be greater than {coupon_data['min_bill_value']}."
                        )

                    # Update HO system
                    update_url = "http://192.168.10.81:8000/update-unique-no-ho/"
                    # update_url = "http://localhost:7000/update-unique-no-ho/"
                    update_resp = await client.post(update_url, json=data.model_dump())

                    if update_resp.status_code != 200:
                        raise HTTPException(
                            status_code=500,
                            detail=f"Failed to update coupon in HO. Status: {update_resp.status_code}, Message: {update_resp.text}"
                        )

                    coupon_entry = coupon_data
                else:
                    raise HTTPException(status_code=400, detail="Coupon not found in HO or POS")

        except httpx.RequestError as exc:
            raise HTTPException(status_code=500, detail=f"HO server error: {exc}")

    # Step 5: Calculate discount
    cap_amount = Decimal(str(coupon_entry["coupon_cap"] or 0))
    if coupon_entry["coupon_type"] == "percentage":
        discount_percentage = Decimal(str(coupon_entry["coupon_cap_percentage"])) / Decimal("100")
        calculated_discount = discount_percentage * total_amount
        applied_discount = min(calculated_discount, cap_amount)
    else:
        applied_discount = Decimal(str(coupon_entry["amount"] or 0))

    ratio = applied_discount / total_amount

    # # Step 6: Update sales entries
    # sales_stmt = select(TransactionSalesEntryPosBilling).where(
    #     TransactionSalesEntryPosBilling.unique_number == data.unique_no,
    #     TransactionSalesEntryPosBilling.status != "voided"
    # )
    # sales_entries = (await db.execute(sales_stmt)).scalars().all()

    # for entry in sales_entries:
    #     amount_after_discount = Decimal(entry.net_amount) * (1 - ratio)
    #     rounded_amount = amount_after_discount.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

    #     computed = await calculate_amounts_corporate_coupon(
    #         rounded_amount, entry.cgst_percent, entry.sgst_percent
    #     )

    #     deal_price = entry.deal_modifier_added_amount or 0
    #     total_price = (entry.item_unit_price + deal_price) * entry.item_quantity
    #     entry.net_amount = computed["net_amount"]
    #     entry.gross_amount = computed["gross_amount"]
    #     entry.cgst_amount = computed["cgst_amount"]
    #     entry.sgst_amount = computed["sgst_amount"]
    #     entry.round_gross_amount = computed["gross_amount_round"]
    #     entry.round_tax_amount = computed["round_tax_amount"]
    #     entry.actual_tax_amount = computed["actual_tax_amount"]
    #     entry.rounding = computed["rounding_diffreance"]
    #     entry.roundvalue_post_disc = computed["net_amount_round"]
    #     entry.item_discount_percent = coupon_entry.get("coupon_cap_percentage")
    #     entry.item_discount_amount = total_price - computed["net_amount"]

    #     db.add(entry)

    # Step 7: Insert discount record
    existing_discount = await db.execute(
        select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number == data.unique_no
        )
    )
    if not existing_discount.scalar_one_or_none():
        discount_record = TransactionDiscountRecords(
            unique_number=data.unique_no,
            type_of_discount=coupon_entry["coupon_type"],
            discount_perc=coupon_entry.get("coupon_cap_percentage") if coupon_entry["coupon_type"] == "percentage" else Decimal("0"),
            discount_amount=Decimal("0.0") if coupon_entry["coupon_type"] == "percentage" else applied_discount,
            discount_description=coupon_entry["coupon_description"],
            discount_amount_equivalent=Decimal("0.0"),
            discount_id=str(uuid.uuid4()),
            discount_header_id=None,
            category="corporate employee",
            discount_cap=coupon_entry["coupon_cap"],
            min_bill_value=coupon_entry["min_bill_value"],
            is_active=True,
            coupon_Master_Id=coupon_entry["coupon_no"],
            receipt_no=entries.receipt_no,
        )
        db.add(discount_record)

    await db.commit()
    get_user_cart = await get_user_cart_status(entries.employee_code, db)
    
    try:
        coupon_desc = ""
        if coupon_entry:
            if coupon_entry.coupon_description == "Employee Discount":
                coupon_desc = "corporate coupon"
            else:
                coupon_desc = "advance voucher"

        extra_action = {
            coupon_desc: f"Apply for the {coupon_desc}. Coupon code: {data.coupon_code}"
        }

        await log_manager_action(
            db=db,
            manager_code=current_manager.get("user_id"),
            manager_name=current_manager.get("user_name"),
            unique_number=data.unique_no,
            extra_actions=extra_action,
            store_code=None
        )

    except Exception as e:
        print(f"Failed to add manager log for the {coupon_desc}: {e}")

    return {
        "success": True,
        "discount_applied": True,
        "get_user_cart": get_user_cart
    }


@router.get('/health/')
async def check_health(db: AsyncSession = Depends(get_app_db)):
    return {"status": True}


@router.put("/add-parking-details/", dependencies=[Depends(check_permissions)])
async def add_parking_details(
    data: AddParkingDetails,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
):
    # Step 1: Fetch transaction header
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    mac_id = request.headers.get('mac_id')
    user_id = current_user.get("user_id")
    billing_date = await get_billing_date(db)
    
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = now.strftime("%H:%M:%S.%f")[:-3]

    # Step 2: Update transaction header
    entries.park_time = time_str
    entries.retrieved_on_mac_id = None
    entries.mac_id = ""
    entries.employee_code = ""

    # Step 3: Get employee name
    emp_name_stmt = (
        select(UserMaster.user_name)
        .where(UserMaster.user_id == str(user_id))
        .limit(1)
    )
    employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""

    # Step 4: Get sales entries
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.status == 'Sales'
    )
    sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()
    
    for entry in sales_entries:
        entry.employee_code = ""

    # Step 5: Get existing display entries
    display_entries_stmt = select(TransactionSalesDisplay).where(
        TransactionSalesDisplay.unique_number == data.unique_no
    )
    display_entries = (await db.execute(display_entries_stmt)).scalars().all()
    existing_pairs = {(entry.unique_number, entry.line_no) for entry in display_entries}

    new_entries = []
    for sale in sales_entries:
        pair = (sale.unique_number, sale.line_no)
        if pair not in existing_pairs:
            new_entries.append(
                TransactionSalesDisplay(
                    unique_number=sale.unique_number,
                    bill_no=sale.bill_no,
                    store_code=sale.store_code,
                    pos_terminal_no=current_user.get("short_code"),
                    receipt_no=entries.receipt_no,
                    line_no=sale.line_no,
                    item_code=sale.item_code,
                    item_description=sale.item_description,
                    item_quantity=sale.item_quantity,
                    channel=sale.channel,
                )
            )

    if new_entries:
        db.add_all(new_entries)

    # Step 7: Recalculate totals from display
    updated_display_stmt = select(TransactionSalesDisplay).where(
        TransactionSalesDisplay.unique_number == data.unique_no
    )
    updated_sales_display = (await db.execute(updated_display_stmt)).scalars().all()
    total_quantity = sum(entry.item_quantity for entry in updated_sales_display)
    total_items = len(updated_sales_display)

    # Step 8: Insert or update TransactionHeaderDisplay
    header_display_stmt = select(TransactionHeaderDisplay).where(
        TransactionHeaderDisplay.unique_number == data.unique_no
    )
    existing_header_display = (await db.execute(header_display_stmt)).scalar_one_or_none()

    if existing_header_display:
        existing_header_display.item_quantity = total_quantity
        existing_header_display.items = total_items
        existing_header_display.status = "KDS"
        existing_header_display.employee_name = employee_name
        existing_header_display.customer_phone_no = entries.mobile_number
    else:
        new_header_display = TransactionHeaderDisplay(
            unique_number=data.unique_no,
            bill_no=entries.bill_no,
            store_code=entries.store_code,
            pos_terminal_no=current_user.get("short_code"),
            receipt_no=entries.receipt_no,
            billing_end_date=billing_date.get("billing_date"),
            billing_end_time=time_str,
            kds_bump_time=None,
            presenter_bump_time=None,
            employee_name=employee_name,
            employee_code=str(user_id),
            channel=entries.channel,
            status="KDS",
            customer_phone_no=entries.mobile_number,
            item_quantity=total_quantity,
            items=total_items,
        )
        db.add(new_header_display)

    # Final commit
    await db.commit()

    return {"success": "Vehicle parked."}


@router.put("/retrieve-parking-details/", dependencies=[Depends(check_permissions)])
async def retrieve_parking_details(
    data: AddParkingDetails,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
):
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    mac_id = request.headers.get("Mac-Id")
    user_id = current_user.get("user_id")

    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = now.strftime("%H:%M:%S.%f")[:-3]

    if entries.employee_code:
        raise HTTPException(status_code=404, detail="Transaction already open in another terminal.")
    
    # Update header table
    entries.retrieve_park_time = time_str
    entries.retrieved_on_mac_id = mac_id
    entries.mac_id = mac_id
    entries.employee_code = user_id

    # Update all matching sales entries
    sales_entries = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.status != 'voided',
    )
    sales_result = await db.execute(sales_entries)
    sales = sales_result.scalars().all()

    for entry in sales:
        entry.employee_code = user_id  # Update in-memory

    # Commit all changes in a single transaction
    await db.commit()

    get_user_cart = await get_user_cart_status(user_id, db)
    return {
        "success": "Vehicle retrieved.",
        "get_user_cart": get_user_cart
    }


@router.get("/get-parking-details/", dependencies=[Depends(check_permissions)])
async def get_parking_details(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
):  
    get_parking = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.park_time.is_not(None),
        or_(
        TransactionHeaderPosBilling.retrieved_on_mac_id == request.headers.get("Mac-Id"),
        TransactionHeaderPosBilling.retrieved_on_mac_id.is_(None)
        )
    ).order_by(desc(TransactionHeaderPosBilling.park_time))
    result = await db.execute(get_parking)
    get_parking = result.scalars().all()
    obj_list = []
    for entry in get_parking:
        obj = {
            "bill_no": entry.bill_no,
            "employee_code": entry.created_by,
            "mac_id": entry.pos_mac_id_created_on,
            "billing_start_time": entry.billing_start_time,
            "unique_number": entry.transaction_number
        }
        obj_list.append(obj)
    return {"message":"success","obj_list":obj_list}


@router.post('/sos/', dependencies=[Depends(check_permissions)])
async def sos(
    data: SosSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
):  

    bussiness_date = await get_billing_date(db)

    result = await db.scalars(
        select(TransactionHeader).where(
            or_(
                TransactionHeader.receipt_no == data.receipt_no,
                TransactionHeader.retrieved_from_receipt_number == data.receipt_no
            ),
            TransactionHeader.billing_start_date == bussiness_date.get("billing_date"),
            TransactionHeader.status != 'voided'
        )
    )
    headers = result.all()

    if not headers:
        raise HTTPException(status_code=404, detail="Receipt number not found.")

    original = next((h for h in headers if h.receipt_no == data.receipt_no), None)
    redeemed = next((h for h in headers if h.retrieved_from_receipt_number == data.receipt_no), None)

    if redeemed:
        raise HTTPException(status_code=409, detail="Receipt number already redeemed.")

    if not original:
        raise HTTPException(status_code=404, detail="Receipt number not found.")

    if getattr(original, "round_gross_amount", 0) >= 1000:
        raise HTTPException(
            status_code=400,
            detail=f"Bill amount is above 1000. Cannot redeem."
        )

    return {"success":original}


@router.get('/unlisted-items/', dependencies=[Depends(check_permissions)])
async def unlisted_items(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
    ):
    query = (select(ItemMaster).join(
        FreeItemsMap,FreeItemsMap.hierarchy_id == ItemMaster.item_no
        ).where(FreeItemsMap.category_id==10,
                FreeItemsMap.is_active==1,
                FreeItemsMap.store_code==GLOBAL_VARIABLES.get("store_code"))
        )

    result = await db.execute(query)
    items = result.scalars().all()

    if not items:
        raise HTTPException(status_code=404, detail="Free Item not found.")

    free_items = {"sos": []}
    for fritem in items:
        free_items["sos"].append({"name": fritem.item_description, "id": fritem.item_no})

    return free_items

@router.post("/pay-sos-items/", dependencies=[Depends(check_permissions)])
async def pay_sos_items(
    data: PaySosItemSchema,
    request: Request,
    db: AsyncSession = Depends(get_app_db),
    current_user=Depends(get_current_user),
    current_manager: dict = Depends(get_manager_user)
    ):
    try:
        # 1. Validate Transaction Header
        try:
            pos_header_billing = await get_transaction_header(db, data.unique_no)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error fetching transaction header: {str(e)}")

        if not pos_header_billing:
            raise HTTPException(status_code=404, detail="Transaction not found")

        bussiness_date = await get_billing_date(db)
        result = await db.scalars(
            select(TransactionHeader).where(
                or_(
                    # TransactionHeader.receipt_no == data.receipt_no,
                    TransactionHeader.retrieved_from_receipt_number == data.receipt_no
                ),
                TransactionHeader.billing_start_date == bussiness_date.get("billing_date"),
            )
        )
        headers = result.all()

        # original = next((h for h in headers if h.receipt_no == data.receipt_no), None)
        redeemed = next((h for h in headers if h.retrieved_from_receipt_number == data.receipt_no), None)

        if redeemed:
            raise HTTPException(status_code=409, detail="Receipt number already redeemed.")


        # 2. Get Billing Date
        try:
            billing_date = await get_billing_date(db)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error fetching billing date: {str(e)}")

        mac_id = request.headers.get("Mac-Id")
        if not mac_id:
            raise HTTPException(status_code=400, detail="Missing 'Mac-Id' header")

        # 3. Validate Receipt Number
        try:
            check_receipt_no = await db.execute(
                select(TransactionHeader).where(
                    TransactionHeader.receipt_no == data.receipt_no,
                    TransactionHeader.billing_start_date == billing_date.get("billing_date"),
                )
            )
            check_receipt_result = check_receipt_no.scalar_one_or_none()
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error validating receipt number: {str(e)}")

        if not check_receipt_result:
            raise HTTPException(status_code=404, detail="Receipt number not found")

        # 4. Validate Item Pricing
        try:
            await get_item_details_with_price(
                pos_header_billing.store_code, data.item_code, data.channel, db
            )
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Invalid item pricing: {str(e)}")

        # 5. Ensure No Existing Active Items
        try:
            count_query = await db.execute(
                select(func.count())
                .select_from(TransactionSalesEntryPosBilling)
                .where(
                    TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                    TransactionSalesEntryPosBilling.status != "voided",
                )
            )
            row_count = count_query.scalar_one()
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error checking active items: {str(e)}")

        if row_count > 0:
            raise HTTPException(
                status_code=400,
                detail="Please void the current item before proceeding."
            )

        # 6. Apply Global Discount (for SOS item)

        if request is None or getattr(request, "app", None) is None:
            raise HTTPException(500, "Internal error: app not available on request.")
        
        transport = httpx.ASGITransport(app=request.app)
        try:
            async with httpx.AsyncClient(transport=transport, base_url="http://internal") as client:
                discount_response = await client.post(
                    "/transaction/apply-global-discount",
                    json={
                        "unique_number": data.unique_no,
                        "id": "10",
                        "single_item": True,
                        "item_code": data.item_code,
                    },
                    headers={
                        "Authorization": request.headers.get("Authorization"),
                        "Mac-Id": mac_id,
                        "X-Manager-Token": request.headers.get("X-Manager-Token"),
                    },
                )
        except httpx.RequestError as e:
            raise HTTPException(status_code=502, detail=f"Failed to connect to discount service: {str(e)}")

        if discount_response.status_code != 200:
            raise HTTPException(
                status_code=discount_response.status_code,
                detail=f"Discount service error: {discount_response.text}",
            )

        try:
            discount_result = discount_response.json()
        except ValueError:
            raise HTTPException(status_code=500, detail="Invalid JSON response from discount service")

        # 7. Start Payment
        try:
            async with httpx.AsyncClient(transport=transport,
                base_url="http://internal") as client:
                payment_start_response = await client.post(
                    "/start-payment/",
                    json={"unique_no": data.unique_no},
                    headers={
                        "Authorization": request.headers.get("Authorization"),
                        "Mac-Id": mac_id,
                        "current_user": json.dumps(current_user)
                    },
                )
        except httpx.RequestError as e:
            raise HTTPException(status_code=502, detail=f"Failed to connect to payment service: {str(e)}")

        if payment_start_response.status_code != 200:
            raise HTTPException(
                status_code=payment_start_response.status_code,
                detail=f"Payment service error: {payment_start_response.text}",
            )

        try:
            payment_start_result = payment_start_response.json()
            print("payment_start_result", payment_start_result)
        except ValueError:
            raise HTTPException(status_code=500, detail="Invalid JSON response from payment service")

        manager_data = await log_manager_action(
            db=db,
            unique_number=data.unique_no,
            sos_item=True,
            # line_no = item_entry.line_no,
            item_code = data.item_code,
            manager_code= current_manager.get("user_id"),
            manager_name= current_manager.get("user_name"),
            store_code=GLOBAL_VARIABLES.get("store_code"),
        )
        # 8. End Payment Logic (finalize transaction)
        try:
            await checkout_sos_items(
                data.unique_no,
                current_user,
                db,
                is_sos_item_flag=True,
                receipt_no = data.receipt_no,
                )
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error during checkout: {str(e)}")

        try:    
            await process_checkwise_tenderwise(data.unique_no, db)
        except Exception as e:
            print(f"Error updating checkwise tenderwise: {e}")
            
        response={
            "status": "success", 
            "message": "SOS item payment completed"
        }
        response["to_print"] = await receipt_block_handler(
            title="TAX INVOICE",
            version="ORIGINAL",
            transaction_no=data.unique_no,
            db=db,
        )
        return response

    except HTTPException:
        # re-raise custom errors
        raise
    except Exception as e:
        # catch-all for unexpected errors
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


async def checkout_sos_items(
    unique_no: str,
    current_user: dict,
    db: AsyncSession = Depends(get_app_db),
    is_sos_item_flag: bool=False,
    receipt_no: Optional[str]=None
):
    STATIC_TENDER_CODE = 1
    STATIC_TENDER_NAME = "Cash"
    STATIC_PAYMENT_AMOUNT = Decimal("0.00")
    # unique_no = payload.unique_no

    try:
        async with (
            db.begin_nested() if db.in_transaction() else db.begin()
        ):  # ① one atomic TX
            # a) start-payment
            # await start_payment_logic(unique_no, db)

            # b) insert zero-amount payment row
            next_ln = (
                (
                    await db.scalar(
                        select(
                            func.max(TransactionPaymentEntryPosBilling.line_no)
                        ).where(
                            TransactionPaymentEntryPosBilling.unique_number == unique_no
                        )
                    )
                )
                or 0
            ) + 1

            header = await db.scalar(
                select(TransactionHeaderPosBilling).where(
                    TransactionHeaderPosBilling.transaction_number == unique_no
                )
            )
            if header is None:
                raise HTTPException(
                    status.HTTP_404_NOT_FOUND, "Transaction header not found"
                )
            # header.rounding = 0.0
            # header.roundvalue_post_disc=0.0
            # header.actual_tax_amount=0.0
            # header.round_tax_amount=0.0
            # header.round_gross_amount=0.0

            db.add(
                TransactionPaymentEntryPosBilling(
                    **build_base_payment_entry(
                        unique_no=unique_no,
                        next_line_no=next_ln,
                        pos_header=header,
                        employee_code=current_user["user_id"],
                    ),
                    tender_code=STATIC_TENDER_CODE,
                    tender_name=STATIC_TENDER_NAME,
                    payment=STATIC_PAYMENT_AMOUNT,
                    change_back=False,
                    rounding=0.0,
                )
            )

            # c) end-payment
            await end_payment_logic(unique_no, db, current_user, is_sos_item_flag, receipt_no)
            # await close_payment(db,unique_no,current_user.get('short_code'))
            # await db.commit()
            # → commit or rollback handled by context-manager
    except HTTPException:  # ② keep original FastAPI errors
        raise
    except SQLAlchemyError as db_exc:  # ③ DB-specific fallback
        # optional: log db_exc
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            f"Database error during checkout: {db_exc}",
        )
    except Exception as exc:  # ④ unexpected bugs
        # optional: log exc
        raise HTTPException(
            status.HTTP_500_INTERNAL_SERVER_ERROR,
            f"Checkout employee empowerment failed: {exc}",
        )

    return {
        "message": "Payment/Checkout processed successfully.",
        "unique_no": unique_no,
    }


@router.put("/back-button/", dependencies=[Depends(check_permissions)])
async def back_button_api(
    data: AddParkingDetails,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request = None
):
    # Step 1: Fetch transaction header
    entries = await get_transaction_header(db, data.unique_no)
    if not entries:
        raise HTTPException(status_code=404, detail="Transaction not found")

    mac_id = request.headers.get('mac_id')
    user_id = current_user.get("user_id")
    billing_date = await get_billing_date(db)
    
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    time_str = now.strftime("%H:%M:%S.%f")[:-3]

    # Step 2: Update transaction header
    # entries.park_time = time_str
    # entries.retrieved_on_mac_id = None
    entries.mac_id = ""
    entries.employee_code = ""

    # Step 3: Get employee name
    emp_name_stmt = (
        select(UserMaster.user_name)
        .where(UserMaster.user_id == str(user_id))
        .limit(1)
    )
    employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""

    # Step 4: Get sales entries
    sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.status == 'Sales'
    )
    sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()
    
    for entry in sales_entries:
        entry.employee_code = ""

    # Step 5: Get existing display entries
    # display_entries_stmt = select(TransactionSalesDisplay).where(
    #     TransactionSalesDisplay.unique_number == data.unique_no
    # )
    # display_entries = (await db.execute(display_entries_stmt)).scalars().all()
    # existing_pairs = {(entry.unique_number, entry.line_no) for entry in display_entries}

    # new_entries = []
    # for sale in sales_entries:
    #     pair = (sale.unique_number, sale.line_no)
    #     if pair not in existing_pairs:
    #         new_entries.append(
    #             TransactionSalesDisplay(
    #                 unique_number=sale.unique_number,
    #                 bill_no=sale.bill_no,
    #                 store_code=sale.store_code,
    #                 pos_terminal_no=current_user.get("short_code"),
    #                 receipt_no=entries.receipt_no,
    #                 line_no=sale.line_no,
    #                 item_code=sale.item_code,
    #                 item_description=sale.item_description,
    #                 item_quantity=sale.item_quantity,
    #                 channel=sale.channel,
    #             )
    #         )

    # if new_entries:
    #     db.add_all(new_entries)

    # Step 7: Recalculate totals from display
    # updated_display_stmt = select(TransactionSalesDisplay).where(
    #     TransactionSalesDisplay.unique_number == data.unique_no
    # )
    # updated_sales_display = (await db.execute(updated_display_stmt)).scalars().all()
    # total_quantity = sum(entry.item_quantity for entry in updated_sales_display)
    # total_items = len(updated_sales_display)

    # Step 8: Insert or update TransactionHeaderDisplay
    # header_display_stmt = select(TransactionHeaderDisplay).where(
    #     TransactionHeaderDisplay.unique_number == data.unique_no
    # )
    # existing_header_display = (await db.execute(header_display_stmt)).scalar_one_or_none()

    # if existing_header_display:
    #     existing_header_display.item_quantity = total_quantity
    #     existing_header_display.items = total_items
    #     existing_header_display.status = "KDS"
    #     existing_header_display.employee_name = employee_name
    #     existing_header_display.customer_phone_no = entries.mobile_number
    # else:
    #     new_header_display = TransactionHeaderDisplay(
    #         unique_number=data.unique_no,
    #         bill_no=entries.bill_no,
    #         store_code=entries.store_code,
    #         pos_terminal_no=current_user.get("short_code"),
    #         receipt_no=entries.receipt_no,
    #         billing_end_date=billing_date.get("billing_date"),
    #         billing_end_time=time_str,
    #         kds_bump_time=None,
    #         presenter_bump_time=None,
    #         employee_name=employee_name,
    #         employee_code=str(user_id),
    #         channel=entries.channel,
    #         status="KDS",
    #         customer_phone_no=entries.mobile_number,
    #         item_quantity=total_quantity,
    #         items=total_items,
    #     )
    #     db.add(new_header_display)

    # Final commit
    await db.commit()

    return {"success": "Vehicle parked."}


async def get_next_item_code(deal_no, deal_mod_size_index,deal_mod_size_group, db:AsyncSession):
    if deal_mod_size_index == 3:
        deal_mod_size_index = 0
    stmt = select(DealLine).where(
        DealLine.deal_no == deal_no,
        DealLine.deal_mod_size_index == deal_mod_size_index+1,
        DealLine.deal_mod_size_group == deal_mod_size_group
    )
    result = await db.execute(stmt)
    line:DealLine = result.scalar_one_or_none()
    
    if not line:
        return None
    
    dealmodifiers = await db.execute(select(DealModifiers).where(DealModifiers.deal_no == deal_no, DealModifiers.modifier_no == line.hierarchy_id))
    modifiers = dealmodifiers.scalars().first()
    print(line.hierarchy_id)
    if not modifiers:
        return None
    
    return modifiers.item_no
     

import pandas as pd
import io

@router.get("/upload-coupons-from-file/")
async def upload_coupons_from_file(
    db: AsyncSession = Depends(get_app_db),
    # current_user: dict = Depends(get_current_user)
):
    try:
        # Read CSV from local path
        csv_path = "C:\BulkInsert\Sapphire_KFC_Coupons.csv"
        df = pd.read_csv(csv_path, header=None)

        # Prepare bulk insert data
        coupons = [{"coupon_code": str(code).strip()} for code in df[0].dropna()]

        if not coupons:
            raise HTTPException(status_code=400, detail="No valid coupon codes found in file")

        # Bulk insert into database
        stmt = insert(CouponStaging)
        await db.execute(stmt, coupons)
        await db.commit()

        return {
            "message": f"Inserted {len(coupons)} coupons successfully"
        }

    except FileNotFoundError:
        raise HTTPException(status_code=400, detail=f"CSV file not found at {csv_path}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


SECRET_KEY_VALUE = "GOMATHI@123"

@router.get("/to_print_olo_orders/{unique_number}")
async def to_print_olo_order(
        unique_number: str,
        db: AsyncSession = Depends(get_app_db),
        request: Request = None,
        x_api_key: str = Header(None)
    ):
    # Get store details
    if x_api_key != SECRET_KEY_VALUE:
        raise HTTPException(status_code=401, detail="Unauthorized")
    store_master: StoreMaster = await get_store_master(db)
    MAX_REPRINT_COUNT = int(store_master.max_print_count)
    print(f"[get_print_template] MAX_REPRINT_COUNT={MAX_REPRINT_COUNT}")

    stmt = (
        select(
            TransactionHeader,
            StoreMaster.max_print_count,
            StoreMaster,
            TransactionHeaderPosBilling
        )
        .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
        .where(
        or_(
            TransactionHeader.transaction_number == unique_number,
            TransactionHeaderPosBilling.transaction_number == unique_number
        )
    )
        .with_for_update(of=TransactionHeader)
        .limit(1)
    )
    row = (await db.execute(stmt)).first()

    if not row:
        print(f"[get_print_template] Transaction {unique_number} not found in DB")
        raise HTTPException(status_code=404, detail=f"Transaction {unique_number} not found")

    transaction_header, max_allowed, store, pos_billing = row
    header = transaction_header or pos_billing
    print("header", header)

    # Fetch dispatcher order
    dispatcher_order_stmt = (
        select(OrderServStagHeader)
        .where(
            OrderServStagHeader.external_order_id == header.receipt_no,
            # func.cast(OrderServStagHeader.order_date, Date) == header.billing_start_date,
        )
    )

    dispatcher_order_obj = (await db.execute(dispatcher_order_stmt)).scalar_one_or_none()
    print(f"[get_print_template] dispatcher_order_obj found? {bool(dispatcher_order_obj)}")

    if dispatcher_order_obj:
        
        if header.channel in ['SWIGGY', 'ZOMATO', 'MPIN-DEL']:
            print("[get_print_template] Handling WEB-DELIVERY channel")
            current_count = header.print_count or 0
            if current_count >= int(max_allowed):
                raise HTTPException(status_code=403, detail="Reprint Maximum limit reached.")
            try:
                web_delivery_blocks = await build_receipt_blocks_pos_billing_web_delivery_transaction(
                    dispatcher_order_obj.vendor_order_id,
                    dispatcher_order_obj.order_id,
                    unique_number,
                    db,
                )
                header.print_count = current_count + 1
                await db.commit()

                return {
                    "to_print": [web_delivery_blocks],
                    "message": "KOT Reprinted",
                    "status": "success",
                }
            except Exception as exc:
                print("[get_print_template] Delivery printer failed.")
                print("Error type:", type(exc).__name__)
                print("Error details:", str(exc))
                raise HTTPException(status_code=500, detail="Web delivery printing failed.")
        elif header.channel == 'WEB-DELIVERY':
            try:
                web_delivery_blocks = await build_receipt_blocks_pos_billing_web_delivery(
                    dispatcher_order_obj.vendor_order_id,
                    dispatcher_order_obj.order_id,
                    unique_number,
                    db,
                )
                print("web_delivery_blocks:", web_delivery_blocks)
                return {
                    "to_print": [web_delivery_blocks],
                    "message": "KOT Reprinted",
                    "status": "success",
                }
            except:
                pass
    return {"Message": "Print Failed "}