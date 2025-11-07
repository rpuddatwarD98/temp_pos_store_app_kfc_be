from datetime import datetime
from typing import Dict
from zoneinfo import ZoneInfo
from fastapi import APIRouter, Depends, HTTPException, Query, Request, status
import httpx
from pos_central.discount_at_checkout import _norm, add_grants_to_cart_via_internal_apis, collect_free_grants_from_map, make_free_grant_payload, parse_free_grant_payload, undo_free_grants_using_payload, validate_and_apply_discounts_at_checkout
from pos_central.multi_discount_helpers import add_free_items_or_deals_to_cart, apply_free_items_discount, enforce_stacking_policy, ensure_header_is_active, fetch_free_items_for_discount_for_cart, insert_discount_lines_for_items_for_latest, reapply_all_discounts_with_eligibility
from pos_central.template_helpers import ee_receipt_block_handler, get_kot_printer_name, kot_receipt_block_handler
from print_from_json.receipt_printer import print_receipt_from_json
from pydantic import BaseModel, condecimal
import pytz
from sqlalchemy import delete, desc, func, literal, select, insert, and_
from decimal import Decimal
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.exc import SQLAlchemyError
from config.database import get_app_db
from fastapi.concurrency import run_in_threadpool
from pos_central.discount_helper import (
    _Q2,
    apply_discount_to_sales_entries,
    build_base_payment_entry,
    end_payment_logic,
    reset_discount_on_sales_entries,
    start_payment_logic,
)
from pos_central.schema import (
    ApplyEEDiscountRequest,
    DiscountDeleteRequest,
    DiscountRequest,
    UniqueNumberSchema,
)
from access_management.local_authentication import (
    check_permissions,
    get_current_user,
    get_manager_user,
    get_user_cart_status,
)
from master_management.models import (
    DiscountHeader,
    DiscountLine,
    TransactionDiscountEntryPOSBilling,
    TransactionDiscountRecords,
)
from config.enum import GLOBAL_VARIABLES
from sqlalchemy.exc import IntegrityError
from sqlalchemy import func, update

from pos_central.models import (
    CouponMaster,
    TransactionHeader,
    TransactionHeaderPosBilling,
    TransactionPaymentEntryPosBilling,
    TransactionReasonLog,
    TransactionSalesEntryPosBilling,
)
from pos_central.helper import get_billing_date, log_manager_action
from decimal import Decimal, ROUND_HALF_UP
from pos_central.reports import process_checkwise_tenderwise


router = APIRouter(prefix="/transaction", tags=["Transaction"])


EE_DISCOUNT_ID = 6  # id of the predefined discount row
EE_CATEGORY = "Employee Empowerment"


MAX_TOTAL_DISCOUNT_PERCENT = Decimal("100.00")  # configurable cap


# *************************EMPLOYEE EMPOWERMENT********************************


# @router.post("/apply-emp-discount", dependencies=[Depends(check_permissions)])
# async def apply_ee_discount(
#     req: ApplyEEDiscountRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     """
#     Apply 100 % Employee-Empowerment discount **and**
#     record a reason row in `TransactionReasonLog`.
#     """
#     employee_code = current_user["user_id"]

#     # ------------------------------------------------------------------
#     # 0️⃣  Validate old_transaction_number
#     # ------------------------------------------------------------------
#     exists = await db.scalar(
#         select(1).where(
#             TransactionHeader.transaction_number == req.old_transaction_number
#         )
#     )
#     if not exists:
#         raise HTTPException(
#             status_code=404,
#             detail=f"Old transaction {req.old_transaction_number!r} not found.",
#         )

#     # ------------------------------------------------------------------
#     # 1️⃣  Fetch the discount definition (hard-coded id 6)
#     # ------------------------------------------------------------------
#     disc_hdr = await db.scalar(
#         select(DiscountHeader).where(DiscountHeader.discount_no == EE_DISCOUNT_ID)
#     )
#     if not disc_hdr or (disc_hdr.category or "").strip().lower() != EE_CATEGORY.lower():
#         raise HTTPException(500, "EE discount definition missing or has wrong category")

#     discount_type = "percentage"
#     discount_value_pct = Decimal("100")  # always full waiver
#     label = disc_hdr.discount_description
#     is_ee = True

#     # ------------------------------------------------------------------
#     # 2️⃣  Fetch cart items & compute pre-tax total
#     # ------------------------------------------------------------------
#     cart_items = (
#         (
#             await db.execute(
#                 select(TransactionSalesEntryPosBilling).where(
#                     TransactionSalesEntryPosBilling.unique_number == req.unique_number,
#                     TransactionSalesEntryPosBilling.status == "sales",
#                 )
#             )
#         )
#         .scalars()
#         .all()
#     )

#     if not cart_items:
#         raise HTTPException(400, "No sales items found in the cart.")

#     total_pre_tax = (
#         await db.scalar(
#             select(
#                 func.sum(
#                     (
#                         TransactionSalesEntryPosBilling.item_unit_price
#                         + func.coalesce(
#                             TransactionSalesEntryPosBilling.deal_modifier_added_amount,
#                             0,
#                         )
#                     )
#                     * TransactionSalesEntryPosBilling.item_quantity
#                 )
#             ).where(
#                 TransactionSalesEntryPosBilling.unique_number == req.unique_number,
#                 TransactionSalesEntryPosBilling.status == "sales",
#             )
#         )
#     ) or Decimal("0.00")

#     if total_pre_tax == 0:
#         raise HTTPException(400, "Cannot apply discount to a cart with total 0.")

#     # ------------------------------------------------------------------
#     # 3️⃣  Reject if any active discount already exists
#     # ------------------------------------------------------------------
#     if await db.scalar(
#         select(1).where(
#             TransactionDiscountRecords.unique_number == req.unique_number,
#             TransactionDiscountRecords.is_active == True,
#         )
#     ):
#         raise HTTPException(409, "A discount is already active for this cart.")

#     # ------------------------------------------------------------------
#     # 4️⃣  Prepare data for TransactionDiscountRecords
#     # ------------------------------------------------------------------
#     insert_disc = TransactionDiscountRecords(
#         unique_number=req.unique_number,
#         type_of_discount=discount_type,
#         discount_description=label,
#         discount_perc=discount_value_pct,  # 100 %
#         discount_amount=Decimal("0.00"),
#         discount_amount_equivalent=total_pre_tax,  # entire cart waived
#         category=EE_CATEGORY,
#         is_active=True,
#     )

#     # ------------------------------------------------------------------
#     # 5️⃣  Apply discount to each sales line (helper you already have)
#     # ------------------------------------------------------------------
#     try:
#         db.add(insert_disc)
#         await apply_discount_to_sales_entries(  # <- existing helper
#             unique_number=req.unique_number,
#             discount_type=discount_type,  # "percentage"
#             discount_value=discount_value_pct,  # 100
#             db=db,
#         )
#         await insert_discount_lines_for_items(  # <- existing helper
#             req.unique_number, insert_disc.__dict__, db
#         )

#         # 5b. update TransactionHeaderPosBilling.total_discount_amount
#         tot_disc = await db.scalar(
#             select(
#                 func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
#             ).where(
#                 TransactionSalesEntryPosBilling.unique_number == req.unique_number,
#                 TransactionSalesEntryPosBilling.status == "sales",
#             )
#         ) or Decimal("0.00")

#         await db.execute(
#             update(TransactionHeaderPosBilling)
#             .where(TransactionHeaderPosBilling.transaction_number == req.unique_number)
#             .values(total_discount_amount=tot_disc)
#         )

#         # ------------------------------------------------------------------
#         # 6️⃣  Insert reason-log row (line_no always 0)
#         # ------------------------------------------------------------------
#         hdr = await db.scalar(
#             select(TransactionHeaderPosBilling).where(
#                 TransactionHeaderPosBilling.transaction_number == req.unique_number
#             )
#         )
#         now = datetime.now(pytz.timezone("Asia/Kolkata"))
#         # db.add(TransactionReasonLog(
#         #     unique_number          = req.unique_number,
#         #     line_no                = 0,
#         #     type                   = "Employee Empowerment Discount",
#         #     reason_text            = req.reason_text,
#         #     employee_code          = hdr.employee_code,
#         #     manager_code           = hdr.manager_code,
#         #     pos_terminal           = hdr.pos_terminal_no,
#         #     date                   = now.date(),
#         #     time                   = now.time(),
#         #     old_transaction_number = req.old_transaction_number,
#         # ))

#         # Try to UPDATE first …
#         reason_result = await db.execute(
#             update(TransactionReasonLog)
#             .where(
#                 TransactionReasonLog.unique_number == req.unique_number,
#                 TransactionReasonLog.line_no == 0,
#                 TransactionReasonLog.type == "Employee Empowerment Discount",
#             )
#             .values(
#                 reason_text=req.reason_text,
#                 employee_code=hdr.employee_code,
#                 manager_code=hdr.manager_code,
#                 pos_terminal=hdr.pos_terminal_no,
#                 date=now.date(),
#                 time=now.time(),
#                 old_transaction_number=req.old_transaction_number,
#             )
#         )

#         # … if no rows were touched, INSERT instead.
#         if reason_result.rowcount == 0:  # <-- rowcount is 0 → nothing to update
#             db.add(
#                 TransactionReasonLog(
#                     unique_number=req.unique_number,
#                     line_no=0,
#                     type="Employee Empowerment Discount",
#                     reason_text=req.reason_text,
#                     employee_code=hdr.employee_code,
#                     manager_code=hdr.manager_code,
#                     pos_terminal=hdr.pos_terminal_no,
#                     date=now.date(),
#                     time=now.time(),
#                     old_transaction_number=req.old_transaction_number,
#                 )
#             )

#         await db.commit()

#     except Exception as exc:
#         await db.rollback()
#         raise HTTPException(500, f"Failed to apply EE discount: {exc}")

#     # ------------------------------------------------------------------
#     # 7️⃣  Return updated cart
#     # ------------------------------------------------------------------
#     cart_status = await get_user_cart_status(employee_code, db)
#     return {
#         "message": "Employee-Empowerment discount applied successfully.",
#         "discount_applied": {
#             "type": "percentage",
#             "value": "100",
#             "label": label,
#         },
#         "cart_status": cart_status,
#     }


@router.post("/apply-emp-discount", dependencies=[Depends(check_permissions)])
async def apply_ee_discount(
    req: ApplyEEDiscountRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    current_manager: dict = Depends(get_manager_user),
):
    """
    Apply 100 % Employee-Empowerment discount **and**
    record a reason row in `TransactionReasonLog`.
    """
    employee_code = current_user["user_id"]

    # ------------------------------------------------------------------
    # 0️⃣  Locate today’s TransactionHeader by bill_no  ⬅ NEW
    # ------------------------------------------------------------------

    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    today = now.date()  # server is already in Asia/Kolkata TZ
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]
    hdr_stmt = (
        select(TransactionHeader)
        .where(TransactionHeader.receipt_no == req.old_transaction_number)
        .order_by(
            desc(TransactionHeader.billing_end_date),
            desc(TransactionHeader.billing_end_time),
        )
        .limit(1)
    )
    txn_hdr = (await db.execute(hdr_stmt)).scalar_one_or_none()

    if not txn_hdr:
        raise HTTPException(
            404,
            f"Receipt number {req.old_transaction_number!r} not found in TransactionHeader.",
        )

    if txn_hdr.billing_end_date != billing_date:
        raise HTTPException(
            400,
            f"Receipt_no {req.old_transaction_number!r} is from "
            f"{txn_hdr.billing_end_date:%d-%b-%Y}; only current business day bills are eligible.",
        )

    receipt_no = txn_hdr.receipt_no  # ⬅ NEW

    # ------------------------------------------------------------------
    # 1️⃣  Ensure this receipt hasn’t already had EE / refund logged  ⬅ NEW
    # ------------------------------------------------------------------
    duplicate_reason = await db.scalar(
        select(1).where(
            TransactionReasonLog.old_transaction_number == receipt_no,
            TransactionReasonLog.type.in_(["Employee Empowerment Discount", "Refund"]),
            TransactionReasonLog.date == billing_date,
        )
    )
    if duplicate_reason:
        raise HTTPException(
            409,
            f"Receipt {receipt_no!r} already has an EE discount or refund record.",
        )

    # ------------------------------------------------------------------
    # 0️⃣  Validate old_transaction_number
    # ------------------------------------------------------------------

    # ------------------------------------------------------------------
    # 1️⃣  Fetch the discount definition (hard-coded id 6)
    # ------------------------------------------------------------------
    disc_hdr = await db.scalar(
        select(DiscountHeader).where(DiscountHeader.discount_no == EE_DISCOUNT_ID)
    )
    if not disc_hdr or (disc_hdr.category or "").strip().lower() != EE_CATEGORY.lower():
        raise HTTPException(500, "EE discount definition missing or has wrong category")

    discount_type = "percentage"
    discount_value_pct = Decimal("100")  # always full waiver
    label = disc_hdr.discount_description
    is_ee = True

    # ------------------------------------------------------------------
    # 2️⃣  Fetch cart items & compute pre-tax total
    # ------------------------------------------------------------------
    cart_items = (
        (
            await db.execute(
                select(TransactionSalesEntryPosBilling).where(
                    TransactionSalesEntryPosBilling.unique_number == req.unique_number,
                    TransactionSalesEntryPosBilling.status == "sales",
                )
            )
        )
        .scalars()
        .all()
    )

    if not cart_items:
        raise HTTPException(400, "No sales items found in the cart.")

    total_pre_tax = (
        await db.scalar(
            select(
                func.sum(
                    (
                        TransactionSalesEntryPosBilling.item_unit_price
                        + func.coalesce(
                            TransactionSalesEntryPosBilling.deal_modifier_added_amount,
                            0,
                        )
                    )
                    * TransactionSalesEntryPosBilling.item_quantity
                )
            ).where(
                TransactionSalesEntryPosBilling.unique_number == req.unique_number,
                TransactionSalesEntryPosBilling.status == "sales",
            )
        )
    ) or Decimal("0.00")

    if total_pre_tax == 0:
        raise HTTPException(400, "Cannot apply discount to a cart with total 0.")

    # ------------------------------------------------------------------
    # 3️⃣  Reject if any active discount already exists
    # ------------------------------------------------------------------
    if await db.scalar(
        select(1).where(
            TransactionDiscountRecords.unique_number == req.unique_number,
            TransactionDiscountRecords.is_active == True,
        )
    ):
        raise HTTPException(409, "A discount is already active for this cart.")

    # ------------------------------------------------------------------
    # 4️⃣  Prepare data for TransactionDiscountRecords
    # ------------------------------------------------------------------
    insert_disc = TransactionDiscountRecords(
        unique_number=req.unique_number,
        type_of_discount=discount_type,
        discount_description=label,
        discount_perc=discount_value_pct,  # 100 %
        discount_amount=Decimal("0.00"),
        discount_amount_equivalent=_Q2(total_pre_tax),  # entire cart waived
        category=EE_CATEGORY,
        is_active=True,
    )

    # ------------------------------------------------------------------
    # 5️⃣  Apply discount to each sales line (helper you already have)
    # ------------------------------------------------------------------
    try:
        db.add(insert_disc)
        await apply_discount_to_sales_entries(  # <- existing helper
            unique_number=req.unique_number,
            discount_type=discount_type,  # "percentage"
            discount_value=discount_value_pct,  # 100
            db=db,
        )
        await insert_discount_lines_for_items(  # <- existing helper
            req.unique_number, insert_disc.__dict__, db
        )

        # 5b. update TransactionHeaderPosBilling.total_discount_amount
        tot_disc = await db.scalar(
            select(
                func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
            ).where(
                TransactionSalesEntryPosBilling.unique_number == req.unique_number,
                TransactionSalesEntryPosBilling.status == "sales",
            )
        ) or Decimal("0.00")

        await db.execute(
            update(TransactionHeaderPosBilling)
            .where(TransactionHeaderPosBilling.transaction_number == req.unique_number)
            .values(total_discount_amount=tot_disc)
        )

        # ------------------------------------------------------------------
        # 6️⃣  Insert reason-log row (line_no always 0)
        # ------------------------------------------------------------------
        hdr = await db.scalar(
            select(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == req.unique_number
            )
        )
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        # db.add(TransactionReasonLog(
        #     unique_number          = req.unique_number,
        #     line_no                = 0,
        #     type                   = "Employee Empowerment Discount",
        #     reason_text            = req.reason_text,
        #     employee_code          = hdr.employee_code,
        #     manager_code           = hdr.manager_code,
        #     pos_terminal           = hdr.pos_terminal_no,
        #     date                   = now.date(),
        #     time                   = now.time(),
        #     old_transaction_number = req.old_transaction_number,
        # ))

        # Try to UPDATE first …
        reason_result = await db.execute(
            update(TransactionReasonLog)
            .where(
                TransactionReasonLog.unique_number == req.unique_number,
                TransactionReasonLog.line_no == 0,
                TransactionReasonLog.type == "Employee Empowerment Discount",
            )
            .values(
                reason_text=req.reason_text,
                employee_code=hdr.employee_code,
                manager_code=hdr.manager_code,
                pos_terminal=hdr.pos_terminal_no,
                # date=now.date(),
                date=billing_date,
                time=now.time(),
                old_transaction_number=receipt_no,
            )
        )

        # … if no rows were touched, INSERT instead.
        if reason_result.rowcount == 0:  # <-- rowcount is 0 → nothing to update
            db.add(
                TransactionReasonLog(
                    unique_number=req.unique_number,
                    line_no=0,
                    type="Employee Empowerment Discount",
                    reason_text=req.reason_text,
                    employee_code=hdr.employee_code,
                    manager_code=hdr.manager_code,
                    pos_terminal=hdr.pos_terminal_no,
                    # date=now.date(),
                    date=billing_date,
                    time=now.time(),
                    old_transaction_number=receipt_no,
                )
            )

        await db.commit()

    except Exception as exc:
        await db.rollback()
        raise HTTPException(500, f"Failed to apply EE discount: {exc}")

    # ------------------------------------------------------------------
    # 7️⃣  Return updated cart
    # ------------------------------------------------------------------
    try:
        manager_data = await log_manager_action(
            db=db,
            unique_number=req.unique_no,
            apply_ee=True,
            item_code=req.reason_text,
            # line_no = item_entry.line_no,
            # item_code = entry.coupon_number,
            manager_code=current_manager.get("user_id"),
            manager_name=current_manager.get("user_name"),
            store_code=hdr.store_code,
        )
    except:
        print("Manger data is not found")
    cart_status = await get_user_cart_status(employee_code, db)
    return {
        "message": "Employee-Empowerment discount applied successfully.",
        "discount_applied": {
            "type": "percentage",
            "value": "100",
            "label": label,
        },
        "cart_status": cart_status,
    }


# ****************************************WORKING V1 CODE*****************************************************

# @router.post("/apply-global-discount", dependencies=[Depends(check_permissions)])
# async def apply_discount(
#     request: DiscountRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
#     current_manager: dict = Depends(get_manager_user),
# ):
#     print("--- Discount Application Started ---")
#     employee_code = current_user["user_id"]

#     # ------------------------------------------------------------------
#     # 1️⃣  Resolve discount definition
#     # ------------------------------------------------------------------
#     min_bill_value = None  # defaults when custom discount is used
#     discount_cap = None
#     category = None
#     is_ee = False

#     if request.id != "0":  # ⇢ predefined discount
#         # -- fetch row where discount_no matches the provided id
#         stmt = select(DiscountHeader).where(
#             DiscountHeader.discount_no == int(request.id)
#         )
#         row = (await db.execute(stmt)).scalar_one_or_none()
#         if not row:
#             raise HTTPException(status_code=400, detail="Invalid discount ID provided.")
#         discount_header_id = str(request.id)
#         discount_type = row.type.lower()  # 'amount' | 'percentage'
#         discount_value = Decimal(str(row.value))
#         label = row.discount_description

#         # store additional rule values for later checks
#         min_bill_value = row.min_bill_value  # may be None
#         discount_cap = row.discount_cap
#         category = row.category
#         is_ee = bool(category and category.strip().lower() == EE_CATEGORY.lower())
#         if is_ee:
#             # EE must always be 100 %
#             discount_type = "percentage"
#             discount_value = Decimal("100")
#             min_bill_value = None  # ignore min-bill
#             discount_cap = None  # may be None (applies only to %)
#     else:  # ⇢ manager/custom discount
#         if not request.discount_type or request.discount_value is None:
#             raise HTTPException(
#                 status_code=400,
#                 detail="discount_type and discount_value required for custom discount.",
#             )
#         discount_header_id = "0"
#         discount_type = request.discount_type.lower()
#         discount_value = request.discount_value
#         label = request.label or "Manager Discretion"
#         # min_bill_value / discount_cap stay None
#     # ------------------------------------------------------------------

#     # ------------------------------------------------------------------
#     # 2b.  Abort if an active discount already exists for this cart
#     # ------------------------------------------------------------------
#     active_discount_stmt = select(1).where(
#         TransactionDiscountRecords.unique_number == request.unique_number,
#         TransactionDiscountRecords.is_active == True,
#     )
#     if (await db.execute(active_discount_stmt)).scalar_one_or_none():
#         raise HTTPException(
#             status_code=409,
#             detail="A discount is already active for this cart; multiple discounts are not permitted.",
#         )
#     # ------------------------------------------------------------------

#     # ------------------------------------------------------------------
#     # 2️⃣  Fetch cart items & compute pre-tax total
#     # ------------------------------------------------------------------
#     cart_stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     cart_items = (await db.execute(cart_stmt)).scalars().all()
#     if not cart_items:
#         raise HTTPException(status_code=400, detail="No sales items found in the cart.")

#     # total_pre_tax = sum(
#     #     (item.item_unit_price or Decimal("0")) * (item.item_quantity or 0)
#     #     for item in cart_items
#     # )

#     sales_total_stmt = select(
#         func.sum(
#             (
#                 TransactionSalesEntryPosBilling.item_unit_price
#                 + func.coalesce(
#                     TransactionSalesEntryPosBilling.deal_modifier_added_amount, 0
#                 )
#             )
#             * TransactionSalesEntryPosBilling.item_quantity
#         )
#     ).where(
#         TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     sales_total_result = await db.execute(sales_total_stmt)
#     total_pre_tax = sales_total_result.scalar() or Decimal("0.00")
#     if total_pre_tax == 0:
#         raise HTTPException(
#             status_code=400, detail="Cannot apply discount to a cart with total 0."
#         )

#     # ------------------------------------------------------------------
#     # 3️⃣  Enforce NEW business rules
#     # ------------------------------------------------------------------
#     # # 3a.  Minimum bill value (must be ≥ the threshold)
#     # if min_bill_value is not None and total_pre_tax < Decimal(min_bill_value):
#     #     raise HTTPException(
#     #         status_code=403,
#     #         detail=f"Cart value ({total_pre_tax}) is below the minimum bill value "
#     #                f"required for this discount ({min_bill_value})."
#     #     )

#     # # 3b.  Discount cap (percentage discounts only, compare amount-equivalent)
#     # if discount_type == "percentage" and discount_cap is not None:
#     #     discount_amount_equivalent = (total_pre_tax * discount_value) / Decimal("100")
#     #     if discount_amount_equivalent > Decimal(discount_cap):
#     #         raise HTTPException(
#     #             status_code=403,
#     #             detail=f"Calculated discount amount ({discount_amount_equivalent}) "
#     #                    f"exceeds the cap for this offer ({discount_cap})."
#     #         )
#     # # ------------------------------------------------------------------

#     # ------------------------------------------------------------------
#     # 3️⃣  Business rules – min-bill (unchanged) & discount-cap (UPDATED)
#     # ------------------------------------------------------------------

#     # 3a.  Minimum bill value (must be ≥ the threshold)

#     if (
#         not is_ee
#         and min_bill_value is not None
#         and total_pre_tax < Decimal(min_bill_value)
#     ):
#         raise HTTPException(
#             403,
#             f"Cart value ({total_pre_tax}) is below the minimum bill "
#             f"value required for this discount ({min_bill_value}).",
#         )

#     # 3b.  Discount cap (percentage discounts only, now CAP, not REJECT)
#     capped_discount_amount = None  # set only for percentage + cap
#     effective_percent_value = discount_value  # what we’ll pass to the helper

#     if discount_type == "percentage":
#         discount_amount_equivalent = (total_pre_tax * discount_value) / Decimal("100")

#         if is_ee:
#             # Full waiver ⇒ use the whole cart total
#             capped_discount_amount = discount_amount_equivalent
#             effective_percent_value = Decimal("100")
#         else:
#             if discount_cap is not None and discount_amount_equivalent > Decimal(
#                 discount_cap
#             ):
#                 capped_discount_amount = Decimal(discount_cap)
#                 effective_percent_value = (
#                     capped_discount_amount / total_pre_tax
#                 ) * Decimal("100")
#             else:
#                 capped_discount_amount = discount_amount_equivalent
#     else:  # amount discount
#         capped_discount_amount = discount_value

#     # if discount_type == "percentage" and discount_cap is not None:
#     #     # original amount-equivalent of the % discount
#     #     discount_amount_equivalent = (total_pre_tax * discount_value) / Decimal("100")

#     #     # If it breaches the cap, clamp it
#     #     if discount_amount_equivalent > Decimal(discount_cap):
#     #         capped_discount_amount = Decimal(discount_cap)
#     #         # derive the *effective* percentage that yields exactly the cap amount
#     #         effective_percent_value = (capped_discount_amount / total_pre_tax) * Decimal("100")
#     #     else:
#     #         capped_discount_amount = discount_amount_equivalent  # still store for records
#     # else:
#     #     # for amount discounts we treat the amount itself as “equivalent”
#     #     capped_discount_amount = discount_value  # type == "amount"
#     # ------------------------------------------------------------------

#     # ------------------------------------------------------------------
#     # 4️⃣  Protect against duplicate & cumulative-pct guard (UNCHANGED)
#     # ------------------------------------------------------------------
#     exists_stmt = select(TransactionDiscountRecords).where(
#         and_(
#             TransactionDiscountRecords.unique_number == request.unique_number,
#             TransactionDiscountRecords.type_of_discount == discount_type,
#             TransactionDiscountRecords.discount_description == label,
#             TransactionDiscountRecords.discount_perc
#             == (discount_value if discount_type == "percentage" else 0.00),
#             TransactionDiscountRecords.discount_amount
#             == (discount_value if discount_type == "amount" else 0.00),
#             TransactionDiscountRecords.is_active == True,
#         )
#     )
#     if (await db.execute(exists_stmt)).scalar_one_or_none():
#         raise HTTPException(
#             status_code=409,
#             detail="This discount has already been applied to the cart.",
#         )

#     existing_stmt = select(TransactionDiscountRecords).where(
#         TransactionDiscountRecords.unique_number == request.unique_number
#     )
#     existing_discounts = (await db.execute(existing_stmt)).scalars().all()

#     total_discount_amount = Decimal("0.00")
#     for disc in existing_discounts:
#         if disc.type_of_discount == "amount":
#             total_discount_amount += Decimal(disc.discount_amount or 0)
#         elif disc.type_of_discount == "percentage":
#             total_discount_amount += (
#                 total_pre_tax * Decimal(disc.discount_perc or 0) / Decimal("100")
#             )

#     # add the new discount we are about to apply
#     if discount_type == "amount":
#         total_discount_amount += discount_value
#     else:  # percentage
#         # total_discount_amount += (total_pre_tax * discount_value / Decimal("100"))
#         total_discount_amount += capped_discount_amount

#     if not is_ee:
#         projected_percent = (total_discount_amount / total_pre_tax) * Decimal("100")
#         if projected_percent > MAX_TOTAL_DISCOUNT_PERCENT:
#             raise HTTPException(
#                 status_code=403,
#                 detail=f"Cumulative discount exceeds {MAX_TOTAL_DISCOUNT_PERCENT}% of total cart value.",
#             )

#     # ------------------------------------------------------------------
#     # 5️⃣  Prepare data for TransactionDiscountRecords (UNCHANGED)
#     # ------------------------------------------------------------------
#     if discount_type == "amount":
#         discount_perc = Decimal("0.00")
#         discount_amt = discount_value
#         discount_amt_equivalent = discount_value
#     else:  # percentage
#         discount_perc = discount_value
#         discount_amt = Decimal("0.00")
#         discount_amt_equivalent = (total_pre_tax * discount_value) / Decimal("100")

#     insert_data = {
#         "unique_number": request.unique_number,
#         "type_of_discount": discount_type,
#         "discount_description": label,
#         "discount_perc": (
#             discount_value if discount_type == "percentage" else Decimal("0.00")
#         ),
#         "discount_amount": (
#             Decimal("0.00") if discount_type == "percentage" else discount_value
#         ),
#         "discount_amount_equivalent": capped_discount_amount,
#         "category": category,
#         "discount_cap": discount_cap,
#         "min_bill_value": min_bill_value,
#         "discount_header_id": discount_header_id,
#     }

#     # ------------------------------------------------------------------
#     # 6️⃣  Apply discount (DB inserts/updates) – EXACTLY AS BEFORE
#     # ------------------------------------------------------------------
#     try:
#         await db.execute(insert(TransactionDiscountRecords).values(**insert_data))
#         await apply_discount_to_sales_entries(
#             unique_number=request.unique_number,
#             discount_type=discount_type,
#             discount_value=effective_percent_value,
#             db=db,
#         )
#         await insert_discount_lines_for_items(request.unique_number, insert_data, db)

#         # from sqlalchemy import func, update
#         discount_sum_stmt = select(
#             func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
#         ).where(
#             TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#             TransactionSalesEntryPosBilling.status == "sales",
#         )
#         total_discount_amount_db = (
#             await db.execute(discount_sum_stmt)
#         ).scalar() or Decimal("0.00")

#         update_stmt = (
#             update(TransactionHeaderPosBilling)
#             .where(
#                 TransactionHeaderPosBilling.transaction_number == request.unique_number
#             )
#             .values(total_discount_amount=total_discount_amount_db)
#         )
#         await db.execute(update_stmt)

#         await db.commit()
#         cart_status = await get_user_cart_status(employee_code, db)

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(
#             status_code=500, detail=f"Failed to apply discount: {str(e)}"
#         )

#     print("--- Discount Application Completed ---")

#     try:
#         manager_data = await log_manager_action(
#             db=db,
#             unique_number=request.unique_no,
#             apply_discount=True,
#             item_code=request.id,
#             # line_no = item_entry.line_no,
#             # item_code = entry.coupon_number,
#             manager_code=current_manager.get("user_id"),
#             manager_name=current_manager.get("user_name"),
#             store_code=update_stmt.store_code,
#         )
#     except:
#         print("Manger data is not found")
#     return {
#         "message": f"{discount_type.capitalize()} discount applied successfully.",
#         "discount_applied": {
#             "type": discount_type,
#             "value": (
#                 str(capped_discount_amount)
#                 if discount_type == "percentage"
#                 else str(discount_value)
#             ),
#             "label": label,
#         },
#         "cart_status": cart_status,
#     }

# ****************************************END WORKING V1 CODE*****************************************************




# @router.post("/apply-global-discount", dependencies=[Depends(check_permissions)])
# async def apply_discount(
#     request: DiscountRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
#     current_manager: dict = Depends(get_manager_user),
#     http_request: Request = None,
# ):
#     print("--- Discount Application Started ---")
#     employee_code = current_user["user_id"]

#     # ------------------------------------------------------------------
#     # 1) Resolve discount definition
#     # ------------------------------------------------------------------
#     min_bill_value = None
#     discount_cap = None
#     category = None
#     is_ee = False

#     if request.id != "0":  # predefined discount
#         stmt = select(DiscountHeader).where(
#             DiscountHeader.discount_no == int(request.id)
#         )
#         row = (await db.execute(stmt)).scalar_one_or_none()
#         if not row:
#             raise HTTPException(status_code=400, detail="Invalid discount ID provided.")

#         ensure_header_is_active(row)
#         await enforce_stacking_policy(db, request.unique_number, row)

#         # Free Items route (handled separately)
#         if (row.category or "").strip().lower() == "free items":
#             result = await apply_free_items_discount(
#                 db=db,
#                 http_request=http_request,
#                 header=row,
#                 unique_number=request.unique_number,
#             )
#             cart_status = await get_user_cart_status(employee_code, db)
#             result["cart_status"] = cart_status
#             return result

#         discount_header_id = str(request.id)
#         discount_type = row.type.lower()  # 'amount' | 'percentage'
#         discount_value = Decimal(str(row.value))
#         label = row.discount_description

#         min_bill_value = row.min_bill_value
#         discount_cap = row.discount_cap
#         category = row.category
#         is_ee = bool(category and category.strip().lower() == EE_CATEGORY.lower())
#         if is_ee:
#             # EE must always be 100 %
#             discount_type = "percentage"
#             discount_value = Decimal("100")
#             min_bill_value = None
#             discount_cap = None
#     else:  # manager/custom discount (kept for backward compatibility)
#         if not request.discount_type or request.discount_value is None:
#             raise HTTPException(
#                 status_code=400,
#                 detail="discount_type and discount_value required for custom discount.",
#             )
#         discount_header_id = "0"
#         discount_type = request.discount_type.lower()
#         discount_value = request.discount_value
#         label = request.label or "Manager Discretion"

#     # ------------------------------------------------------------------
#     # 2) Fetch cart items & compute pre-tax total
#     # ------------------------------------------------------------------
#     cart_stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     cart_items = (await db.execute(cart_stmt)).scalars().all()
#     if not cart_items:
#         raise HTTPException(status_code=400, detail="No sales items found in the cart.")

#     sales_total_stmt = select(
#         func.sum(
#             (
#                 TransactionSalesEntryPosBilling.item_unit_price
#                 + func.coalesce(
#                     TransactionSalesEntryPosBilling.deal_modifier_added_amount, 0
#                 )
#             )
#             * TransactionSalesEntryPosBilling.item_quantity
#         )
#     ).where(
#         TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     total_pre_tax = (await db.execute(sales_total_stmt)).scalar() or Decimal("0.00")
#     if total_pre_tax == 0:
#         raise HTTPException(400, "Cannot apply discount to a cart with total 0.")

#     # Min-bill check (whole cart), skip for EE
#     if (not is_ee) and (min_bill_value is not None) and (total_pre_tax < Decimal(min_bill_value)):
#         raise HTTPException(
#             403,
#             f"Cart value ({total_pre_tax}) is below the minimum bill value "
#             f"required for this discount ({min_bill_value}).",
#         )

#     # ------------------------------------------------------------------
#     # 3) Duplicate & cumulative guards (unchanged)
#     # ------------------------------------------------------------------
#     exists_stmt = select(TransactionDiscountRecords).where(
#         and_(
#             TransactionDiscountRecords.unique_number == request.unique_number,
#             TransactionDiscountRecords.type_of_discount == discount_type,
#             TransactionDiscountRecords.discount_description == label,
#             TransactionDiscountRecords.discount_perc
#             == (discount_value if discount_type == "percentage" else 0.00),
#             TransactionDiscountRecords.discount_amount
#             == (discount_value if discount_type == "amount" else 0.00),
#             TransactionDiscountRecords.is_active == True,
#         )
#     )
#     if (await db.execute(exists_stmt)).scalar_one_or_none():
#         raise HTTPException(409, "This discount has already been applied to the cart.")

#     existing_stmt = select(TransactionDiscountRecords).where(
#         TransactionDiscountRecords.unique_number == request.unique_number
#     )
#     existing_discounts = (await db.execute(existing_stmt)).scalars().all()

#     total_discount_amount = Decimal("0.00")
#     for disc in existing_discounts:
#         if (disc.type_of_discount or "").lower() == "amount":
#             total_discount_amount += Decimal(disc.discount_amount or 0)
#         else:
#             total_discount_amount += (
#                 total_pre_tax * Decimal(disc.discount_perc or 0) / Decimal("100")
#             )

#     # Predictive cumulative guard (uses cart total)
#     if (discount_type or "").lower() == "amount":
#         total_discount_amount += discount_value
#     else:
#         # keep prior behavior here; recompute will do subset math later
#         projected_equiv = (total_pre_tax * discount_value) / Decimal("100")
#         # apply header cap approximation (cart-scope) if present
#         if (not is_ee) and (discount_cap is not None):
#             if projected_equiv > Decimal(discount_cap):
#                 projected_equiv = Decimal(discount_cap)
#         total_discount_amount += projected_equiv

#     if not is_ee:
#         projected_percent = (total_discount_amount / total_pre_tax) * Decimal("100")
#         if projected_percent > MAX_TOTAL_DISCOUNT_PERCENT:
#             raise HTTPException(
#                 403,
#                 f"Cumulative discount exceeds {MAX_TOTAL_DISCOUNT_PERCENT}% of total cart value.",
#             )

#     # ------------------------------------------------------------------
#     # 4) Prepare data for TransactionDiscountRecords
#     #     NOTE: discount_amount_equivalent is set to 0 here; the recompute
#     #           helper will overwrite it with the actual allocated amount.
#     # ------------------------------------------------------------------
#     insert_data = {
#         "unique_number": request.unique_number,
#         "type_of_discount": discount_type,
#         "discount_description": label,
#         "discount_perc": (discount_value if discount_type == "percentage" else Decimal("0.00")),
#         "discount_amount": (Decimal("0.00") if discount_type == "percentage" else discount_value),
#         "discount_amount_equivalent": Decimal("0.00"),  # actual applied value set during recompute
#         "category": category,
#         "discount_cap": discount_cap,
#         "min_bill_value": min_bill_value,
#         "discount_header_id": discount_header_id,
#     }

#     # ------------------------------------------------------------------
#     # 5) Apply discount (DB inserts/updates)
#     # ------------------------------------------------------------------
#     try:
#         latest_record = TransactionDiscountRecords(**insert_data)
#         db.add(latest_record)
#         await db.flush()

#         # Recompute + per-line allocation; also updates latest_record.discount_amount_equivalent
#         _ = await reapply_all_discounts_with_eligibility(db, request.unique_number)

#         # Insert audit rows for ONLY the latest discount’s contribution
#         await insert_discount_lines_for_items_for_latest(db, request.unique_number, latest_record)

#         # Update header total (sum of per-line manual discounts)
#         discount_sum_stmt = select(
#             func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
#         ).where(
#             TransactionSalesEntryPosBilling.unique_number == request.unique_number,
#             TransactionSalesEntryPosBilling.status == "sales",
#         )
#         total_discount_amount_db = (await db.execute(discount_sum_stmt)).scalar() or Decimal("0.00")

#         update_stmt = (
#             update(TransactionHeaderPosBilling)
#             .where(TransactionHeaderPosBilling.transaction_number == request.unique_number)
#             .values(total_discount_amount=total_discount_amount_db)
#         )
#         await db.execute(update_stmt)

#         # Ensure we read the updated amount_equivalent for the response
#         await db.refresh(latest_record)

#         await db.commit()
#         cart_status = await get_user_cart_status(employee_code, db)

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(500, f"Failed to apply discount: {str(e)}")

#     print("--- Discount Application Completed ---")

#     # Build a response that reflects what was ACTUALLY applied
#     applied_amount = Decimal(str(latest_record.discount_amount_equivalent or 0)).quantize(
#         Decimal("0.01"), rounding=ROUND_HALF_UP
#     )

#     try:
#         manager_data = await log_manager_action(
#             db=db,
#             unique_number=request.unique_no,
#             apply_discount=True,
#             item_code=request.id,
#             manager_code=current_manager.get("user_id"),
#             manager_name=current_manager.get("user_name"),
#             store_code=update_stmt.store_code,  # existing behavior
#         )
#     except Exception:
#         print("Manger data is not found")

#     return {
#         "message": f"{discount_type.capitalize()} discount applied successfully.",
#         "discount_applied": {
#             "type": discount_type,
#             # IMPORTANT: show the actual applied amount, not the cart-level estimate
#             "value": str(applied_amount),
#             "label": label,
#         },
#         "cart_status": cart_status,
#     }


@router.post("/apply-global-discount", dependencies=[Depends(check_permissions)])
async def apply_discount(
    request: DiscountRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    current_manager: dict = Depends(get_manager_user),
    http_request: Request = None,
):
    """
    NEW FLOW:
      • Create TransactionDiscountRecords (is_active = True) ONLY.
      • If category == 'Free Items': call internal endpoints to add free items/deals now.
      • Save the grants payload on the record.
      • Do NOT compute/apply discounts here; that happens at checkout.
    """
    print("--- Discount Creation Started ---")
    employee_code = current_user["user_id"]

    # -----------------------------
    # 1) Resolve discount metadata
    # -----------------------------
    min_bill_value = None
    discount_cap = None
    category = None
    is_ee = False

    if request.id == "0":
        # Custom/manager discount (kept for compatibility; no change in logic)
        if not request.discount_type or request.discount_value is None:
            raise HTTPException(400, "discount_type and discount_value required for custom discount.")
        discount_header_id = "0"
        discount_type = (request.discount_type or "").lower()
        discount_value = request.discount_value
        label = request.label or "Manager Discretion"
    else:
        stmt = select(DiscountHeader).where(DiscountHeader.discount_no == int(request.id))
        row = (await db.execute(stmt)).scalar_one_or_none()
        if not row:
            raise HTTPException(400, "Invalid discount ID provided.")

        ensure_header_is_active(row)
        await enforce_stacking_policy(db, request.unique_number, row)  # single-discount policy

        category = row.category
        discount_header_id = str(row.discount_no)
        discount_type = (row.type or "").lower()
        discount_value = Decimal(str(row.value))
        label = row.discount_description

        min_bill_value = row.min_bill_value
        discount_cap = row.discount_cap
        is_ee = bool(category and category.strip().lower() == EE_CATEGORY.lower())
        if is_ee:
            # EE is always 100%
            discount_type = "percentage"
            discount_value = Decimal("100")
            min_bill_value = None
            discount_cap = None

        # NEW: force Free Items to act like “100% of the granted subset”
        if _norm(category) == "free items":
            discount_type = "percentage"
            discount_value = Decimal("100")
            discount_cap = None  # don’t cap a free item

    # -----------------------------------
    # 2) Duplicate guard (active record)
    # -----------------------------------
    exists_stmt = select(TransactionDiscountRecords).where(
        and_(
            TransactionDiscountRecords.unique_number == request.unique_number,
            TransactionDiscountRecords.type_of_discount == discount_type,
            TransactionDiscountRecords.discount_description == label,
            TransactionDiscountRecords.discount_perc
                == (discount_value if discount_type == "percentage" else 0.00),
            TransactionDiscountRecords.discount_amount
                == (discount_value if discount_type == "amount" else 0.00),
            TransactionDiscountRecords.is_active == True,
        )
    )
    if (await db.execute(exists_stmt)).scalar_one_or_none():
        raise HTTPException(409, "This discount has already been created for the cart.")

    # ---------------------------------------------------------
    # 3) Create the record (amount_equivalent stays 0 for now)
    # ---------------------------------------------------------
    new_rec = TransactionDiscountRecords(
        unique_number=request.unique_number,
        type_of_discount=discount_type,
        discount_description=label,
        discount_perc=(discount_value if discount_type == "percentage" else Decimal("0.00")),
        discount_amount=(Decimal("0.00") if discount_type == "percentage" else discount_value),
        discount_amount_equivalent=Decimal("0.00"),
        category=category,
        discount_cap=discount_cap,
        min_bill_value=min_bill_value,
        discount_header_id=discount_header_id,
        is_active=True,
        free_grant_payload=None,   # set below if category == Free Items
    )
    db.add(new_rec)
    await db.flush()  # get generated discount_id
    new_rec_id = getattr(new_rec, "discount_id", None)

    # IMPORTANT: release locks before calling internal routes
    await db.commit()

    added_summary: Dict[str, int] = {"items_added": 0, "deals_added": 0}

    # ---------------------------------------------------------
    # 4) If "Free Items" → add items/deals now, then save payload
    # ---------------------------------------------------------
    if _norm(category) == "free items":
        try:
            if request.single_item:
                grants = await collect_free_grants_from_map(
                    db=db,
                    discount_id=str(discount_header_id),
                    unique_number=request.unique_number,
                    single_item=request.single_item,
                    item_code=request.item_code
                )
            else:
                grants = await collect_free_grants_from_map(
                    db=db,
                    discount_id=str(discount_header_id),
                    unique_number=request.unique_number
                )

            if not grants:
                # Business choice: fail or just create record without grants.
                # Earlier you preferred failing fast for missing config.
                raise HTTPException(404, "No free items/deals configured for this discount.")
            
            # call internal endpoints IN-PROCESS (no BASE_URL)
            added_summary = await add_grants_to_cart_via_internal_apis(
                http_request=http_request,
                unique_number=request.unique_number,
                grants=grants,
            )

            # persist the payload on the created record
            payload_json = make_free_grant_payload(grants)
            await db.execute(
                update(TransactionDiscountRecords)
                .where(TransactionDiscountRecords.discount_id == new_rec_id)
                .values(free_grant_payload=payload_json)
            )
            await db.commit()

        except Exception:
            # Atomicity: on any error while adding grants, remove the record
            await db.execute(
                delete(TransactionDiscountRecords)
                .where(TransactionDiscountRecords.discount_id == new_rec_id)
            )
            await db.commit()
            raise

    # -----------------------------------
    # 5) Respond (no discount applied yet)
    # -----------------------------------
    cart_status = await get_user_cart_status(employee_code, db)

    q_hdr = select(TransactionHeaderPosBilling.store_code).where(
        TransactionHeaderPosBilling.transaction_number == request.unique_number
    )
    store_code = (await db.execute(q_hdr)).scalar_one_or_none()

    try:
        manager_data = await log_manager_action(
            db=db,
            unique_number=request.unique_number,
            apply_discount=True,
            item_code=request.id,
            manager_code=current_manager.get("user_id"),
            manager_name=current_manager.get("user_name"),
            store_code=store_code if store_code else "",  # existing behavior
        )
    except Exception:
        print("Manager data is not found")

    print("--- Discount Creation Completed ---")
    return {
        "message": "Discount record created. Validation and application will happen at checkout.",
        "discount": {
            "id": new_rec_id,
            "type": discount_type,
            "label": label,
            "category": category,
        },
        "free_items_added": added_summary,  # zeros for non-free branch
        "cart_status": cart_status,
    }


@router.get(
    "/run-checkout-validation/{unique_number}",
    # dependencies=[Depends(check_permissions)],
)
async def run_checkout_validation_get(
    unique_number: str,
    db: AsyncSession = Depends(get_app_db),
    http_request: Request = None,
    remove_if_ineligible: bool = Query(
        False,
        description=(
            "If true, and the discount is not eligible, remove the discount and undo free grants."
        ),
    ),
):
    try:
        return await validate_and_apply_discounts_at_checkout(
            db=db,
            unique_number=unique_number,
            http_request=http_request,
            remove_if_ineligible=remove_if_ineligible
        )
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Checkout validation failed: {e}")

async def insert_discount_lines_for_items(
    unique_number: str, discount_data: dict, db: AsyncSession
):
    print("Inserting into TransactionDiscountEntryPOSBilling only for new discount...")

    sales_stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_result = await db.execute(sales_stmt)
    sales_items = sales_result.scalars().all()

    result = await db.execute(
        select(func.max(TransactionDiscountEntryPOSBilling.line_no)).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number
        )
    )
    max_line_no = result.scalar() or 0
    line_counter = max_line_no + 1000

    for item in sales_items:
        entry = TransactionDiscountEntryPOSBilling(
            unique_number=item.unique_number or "blank",
            bill_no=item.bill_no or "blank",
            store_code=item.store_code or "blank",
            pos_terminal_no=item.pos_terminal_no or "blank",
            pos_terminal_no_created_on=item.pos_terminal_no_created_on or "blank",
            receipt_no=item.receipt_no or "blank",
            line_no=line_counter,
            tse_line_no=item.line_no,
            item_no=item.item_code or "blank",
            type_of_discount=discount_data["type_of_discount"],
            discount_perc=item.item_manual_discount_percent,
            discount_amount=item.item_manual_discount_amount,
            # discount_perc=discount_data["discount_perc"],
            # discount_amount=discount_data["discount_amount"]
            status="active",
        )
        db.add(entry)
        line_counter += 1000

    print("Inserted discount lines only for latest discount.")




# @router.post("/delete-global-discount", dependencies=[Depends(check_permissions)])
# async def delete_discount(
#     req: DiscountDeleteRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     """
#     Remove the single active discount for a cart and reset all discount effects.
#     """
#     from .models import CouponMaster
#     from .schema import UpdateUniqueNumberCM
#     from datetime import date

#     employee_code = current_user["user_id"]
#     today = date.today()

#     try:
#         # 1️⃣ Fetch and verify the active discount record
#         disc_stmt = select(TransactionDiscountRecords).where(
#             TransactionDiscountRecords.unique_number == req.unique_number,
#             TransactionDiscountRecords.discount_id == req.discount_line_id,
#             TransactionDiscountRecords.is_active == True,
#         )
#         result = await db.execute(disc_stmt)
#         disc_obj = result.scalar_one_or_none()

#         if not disc_obj:
#             raise HTTPException(
#                 status_code=404,
#                 detail="Active discount not found for given unique_number / discount_line_id",
#             )

#         coupon_code = disc_obj.coupon_Master_Id

#         # 2️⃣ Check and reset coupon locally, if found
#         coupon_stmt = select(CouponMaster).where(
#             CouponMaster.coupon_no == coupon_code,
#             CouponMaster.status == "redeemed-in-progress",
#             CouponMaster.expiry_date >= today,
#         )
#         result = await db.execute(coupon_stmt)
#         coupon_entry = result.scalar_one_or_none()

#         if coupon_entry:
#             coupon_entry.issued_unique_no = None
#             coupon_entry.status = "active"
#             db.add(coupon_entry)
#             print(f"Coupon {coupon_code} reset locally.")
#         else:
#             # 3️⃣ If not found in POS, call HO to void coupon
#             update_model = UpdateUniqueNumberCM(
#                 unique_no=req.unique_number,
#                 coupon_code=coupon_code,
#                 store_code=GLOBAL_VARIABLES.get("store_code"),
#             )
#             try:
#                 HO_API_URL = "http://192.168.10.81:8000"
#                 async with httpx.AsyncClient() as client:
#                     response = await client.post(
#                         f"{HO_API_URL}/void-coupon/", json=update_model.model_dump()
#                     )
#                 if response.status_code == 200:
#                     print(f"Coupon {coupon_code} voided in HO successfully.")
#                 else:
#                     raise Exception(f"HO Error {response.status_code}: {response.text}")
#             except Exception as e:
#                 raise HTTPException(
#                     status_code=404,
#                     detail=f"Coupon {coupon_code} not found in POS or HO. Error: {e}",
#                 )

#         # 4️⃣ Delete the discount record
#         await db.execute(
#             delete(TransactionDiscountRecords).where(
#                 TransactionDiscountRecords.unique_number == req.unique_number,
#                 TransactionDiscountRecords.discount_id == req.discount_line_id,
#             )
#         )

#         # 5️⃣ Reset discount effects in sales entries
#         await reset_discount_on_sales_entries(req.unique_number, db)

#         # 6️⃣ Commit all changes
#         await db.commit()

#         # 7️⃣ Return updated cart status
#         cart_status = await get_user_cart_status(employee_code, db)

#     except HTTPException:
#         await db.rollback()
#         raise
#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(
#             status_code=400, detail=f"Failed to delete discount: {str(e)}"
#         )

#     return {"message": "Discount deleted successfully.", "cart_status": cart_status}


@router.post("/delete-global-discount", dependencies=[Depends(check_permissions)])
async def delete_discount(
    req: DiscountDeleteRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    http_request: Request = None,   # ← add this so we can call internal APIs
):
    """
    Remove the single active discount for a cart and reset all discount effects.
    If this was a 'Free Items' discount, also remove the granted free items/deals.
    """
    employee_code = current_user["user_id"]

    try:
        select_discount=await db.execute(select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number==req.unique_number))
        discount_result = select_discount.scalar_one_or_none()
        if discount_result:
            HO_API_URL = "http://192.168.10.81:8000"
            # HO_API_URL = "http://localhost:7000"
            async with httpx.AsyncClient() as client:
                response = await client.post(
                    f"{HO_API_URL}/void-coupon/", json={"unique_no":req.unique_number,"coupon_code":discount_result.coupon_Master_Id}
                )
            if response.status_code == 200:
                print(f"Coupon voided in HO successfully.")
    except Exception as e:
        pass

    try:
        voucher_stmt = select(CouponMaster).where(CouponMaster.issued_unique_no == req.unique_number,CouponMaster.status!='voided')
        voucher_result = await db.execute(voucher_stmt)
        voucher_entries = voucher_result.scalars().all()
        if voucher_entries:
            for entry in voucher_entries:
                entry.status = "active"
            await db.commit()
    except:
        pass

    try:
        # 1) Fetch the active discount record to delete
        disc_stmt = select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number == req.unique_number,
            TransactionDiscountRecords.discount_id == req.discount_line_id,
            TransactionDiscountRecords.is_active == True,
        )
        disc_obj = (await db.execute(disc_stmt)).scalar_one_or_none()
        if not disc_obj:
            raise HTTPException(
                status_code=404,
                detail="Active discount not found for given unique_number / discount_line_id",
            )

        # 2) If it's a Free Items discount, undo the grants first (atomicity)
        cat = (disc_obj.category or "").strip().lower()
        free_stats = None
        if cat == "free items":
            grants = await parse_free_grant_payload(disc_obj)  # returns List[Dict] or []
            if grants:
                try:
                    free_stats = await undo_free_grants_using_payload(
                        db=db,
                        http_request=http_request,           # ← passes headers to internal APIs
                        unique_number=req.unique_number,
                        grants=grants,
                    )
                    print(f"[DELETE] Free grants undone: {free_stats}")
                except Exception as e:
                    # Fail the whole deletion if we can't undo grants (prevents orphan lines)
                    raise HTTPException(502, f"Failed to remove free items/deals: {e}")

        # 3) Delete per-line discount audit rows for this cart (single-discount policy)
        await db.execute(
            delete(TransactionDiscountEntryPOSBilling).where(
                TransactionDiscountEntryPOSBilling.unique_number == req.unique_number
            )
        )

        # 4) Delete the discount record itself
        await db.execute(
            delete(TransactionDiscountRecords).where(
                TransactionDiscountRecords.unique_number == req.unique_number,
                TransactionDiscountRecords.discount_id == req.discount_line_id,
            )
        )

        # 5) Reset discount effects on sales entries (sets item_manual_* back to 0 and recalculates)
        await reset_discount_on_sales_entries(req.unique_number, db)

        # 6) Recompute and store header.total_discount_amount
        sum_q = select(
            func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount)
        ).where(
            TransactionSalesEntryPosBilling.unique_number == req.unique_number,
            TransactionSalesEntryPosBilling.status == "sales",
        )
        total_discount_amount_db = (await db.execute(sum_q)).scalar() or Decimal("0.00")

        await db.execute(
            update(TransactionHeaderPosBilling)
            .where(TransactionHeaderPosBilling.transaction_number == req.unique_number)
            .values(total_discount_amount=total_discount_amount_db)
        )

        # 7) Commit
        await db.commit()

        # 8) Return updated cart status
        cart_status = await get_user_cart_status(employee_code, db)

    except HTTPException:
        await db.rollback()
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=400, detail=f"Failed to delete discount: {e}")

    return {
        "message": "Discount deleted successfully.",
        "free_items_removed": free_stats or {},
        "cart_status": cart_status,
    }




@router.post(
    "/checkout-employee-empowerment",
    dependencies=[Depends(check_permissions)],
)
async def checkout_employee_empowerment(
    payload: UniqueNumberSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    request: Request=None
):
    STATIC_TENDER_CODE = 1
    STATIC_TENDER_NAME = "Cash"
    STATIC_PAYMENT_AMOUNT = Decimal("0.00")
    unique_no = payload.unique_no
    mac_id = request.headers.get("Mac-Id")

    # 🔒 1)  Validate Employee-Empowerment discount is present & active
    emp_disc = await db.scalar(
        select(TransactionDiscountRecords).where(
            TransactionDiscountRecords.unique_number == unique_no,
            TransactionDiscountRecords.category == "Employee Empowerment",
            TransactionDiscountRecords.is_active
            == literal(True),  # renders "= 1" on SQL Server
        )
    )

    if emp_disc is None:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=(
                "No active 'Employee Empowerment' discount record found for "
                f"unique_no={unique_no}."
            ),
        )

    try:
        # async with (
        #     db.begin_nested() if db.in_transaction() else db.begin()
        # ):  # ① one atomic TX
        # a) start-payment
        if db.in_transaction():
            await db.rollback()  # only reads so rollback is safe

        async with db.begin():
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
            
            store_code = header.store_code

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

        blocks = await ee_receipt_block_handler(
                version="ORIGINAL",
                transaction_no=unique_no,
                db=db,
            )
        
        kot_printer = await get_kot_printer_name(store_code, db)
        kot_blocks = await kot_receipt_block_handler(transaction_no=unique_no, db=db)
        try:
            await run_in_threadpool(print_receipt_from_json, kot_blocks, kot_printer)
        except Exception as exc:
            print("printer failed")
            print(str(exc))
            pass
        try:
            await process_checkwise_tenderwise(unique_no, db)
        except Exception as e:
            print(f"process_checkwise_tenderwise failed for {unique_no}: {e}")
            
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
        "to_print": blocks
    }

HIERARCHY_IDS = [
    "8000646", "8000647", "200089", "8001054", "8001055", "8000394", "200088",
    "8000851", "8001051", "8000395", "8000396", "8000397", "8000398", "8000648"
]


@router.post("/add-items-to-discounts/")
async def add_items_to_discounts(db: AsyncSession = Depends(get_app_db)):
    # Step 1: Get all unique discount numbers
    result = await db.execute(select(DiscountLine.discount_no).distinct())
    discount_nos = result.scalars().all()

    if not discount_nos:
        raise HTTPException(status_code=404, detail="No discount records found.")

    for discount_no in discount_nos:
        # Step 2: Get max line number for this discount_no
        result = await db.execute(
            select(func.max(DiscountLine.line_no)).where(DiscountLine.discount_no == discount_no)
        )
        max_line_no = result.scalar_one() or 0
        next_line_no = max_line_no + 1

        # Step 3: Get discount_type and discount_value from any existing row
        result = await db.execute(
            select(DiscountLine.discount_type, DiscountLine.discount_value)
            .where(DiscountLine.discount_no == discount_no)
            .limit(1)
        )
        row = result.first()
        if not row:
            print(f"⚠️ Skipping {discount_no}: no discount_type/value found.")
            continue

        discount_type, discount_value = row

        # Step 4: Insert 14 new rows for this discount_no
        for hierarchy_id in HIERARCHY_IDS:
            new_line = DiscountLine(
                discount_no=discount_no,
                line_no=next_line_no,
                item_heirarchy="Item",
                heirarchy_id=hierarchy_id,
                group_id="0",
                min_qty=1,
                max_qty=1,
                discount_type=discount_type,
                discount_value=Decimal(discount_value),
                include=False,
                exclude=True,
                last_date_modified=None,
                last_modified_by=None
            )
            db.add(new_line)

            print(
                f"✅ Added | discount_no={discount_no} | line_no={next_line_no} | "
                f"hierarchy_id={hierarchy_id} | type={discount_type} | value={discount_value}"
            )

            next_line_no += 1

    await db.commit()

    return {"message": "New entries added successfully for each discount_no."}