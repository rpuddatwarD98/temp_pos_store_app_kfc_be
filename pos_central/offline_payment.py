from fastapi import APIRouter, Depends, HTTPException, Query
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, exists, delete, and_, text
from config.database import get_app_db
from .models import *
from .schema import *
from .helper import *
from decimal import Decimal, ROUND_HALF_UP
from access_management.models import *
from access_management.local_authentication import (
    get_current_user,
    check_permissions,
    get_manager_user,
)
from master_management.models import *
from config.enum import (
    GLOBAL_VARIABLES,
)
from access_management.local_authentication import get_user_cart_status
from collections import defaultdict
from .pos_central_routers import get_transaction_header

router = APIRouter()


# @router.post("/add-payment-offline/", dependencies=[Depends(check_permissions)])
# async def add_payment_offline(
#     data: PaymentRequestSchema,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         payment_amount = Decimal(str(data.payment_amount))
#         if payment_amount <= 0:
#             raise HTTPException(
#                 status_code=400, detail="Payment amount must be greater than 0"
#             )

#         # Fetch transaction
#         pos_header_billing = await get_transaction_header(db, data.unique_no)

#         if not pos_header_billing:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         if pos_header_billing.time_when_payment_ended:
#             raise HTTPException(
#                 status_code=400, detail="Payment already completed for this transaction"
#             )

#         # Get tender info
#         stmt = select(TenderMaster).where(
#             and_(
#                 TenderMaster.tender_name == data.tender_name,
#                 TenderMaster.tender_id == data.tender_id,
#             )
#         )
#         result = await db.execute(stmt)
#         tender_master = result.scalar_one_or_none()

#         if not tender_master:
#             raise HTTPException(status_code=404, detail="Tender not found")

#         if "offline" in str(tender_master.payment_url).lower():
#             total_due = Decimal(pos_header_billing.gross_amount or 0)
#             min_allowed = Decimal(tender_master.min_amount_allowed or 0)
#             max_allowed = Decimal(tender_master.max_amount_allowed or 0)

#             # Get total payments made so far (exclude change back entries)
#             stmt = select(
#                 func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#             ).where(
#                 TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
#                 TransactionPaymentEntryPosBilling.change_back == False,
#                 TransactionPaymentEntryPosBilling.status != "voided",
#             )
#             result = await db.execute(stmt)
#             total_paid = result.scalar() or 0
#             remaining_amount = total_due - total_paid

#             # Validation for min and max amount allowed
#             if min_allowed > 0 and payment_amount < min_allowed:
#                 raise HTTPException(
#                     status_code=400,
#                     detail=f"Payment amount must be at least {min_allowed} for {tender_master.tender_name}",
#                 )

#             if max_allowed > 0 and payment_amount > max_allowed:
#                 raise HTTPException(
#                     status_code=400,
#                     detail=f"Payment amount cannot exceed {max_allowed} for {tender_master.tender_name}",
#                 )

#             # Validation for total due and remaining amount
#             if (
#                 payment_amount > total_due
#                 and tender_master.over_tender_allowed == False
#             ):
#                 raise HTTPException(
#                     status_code=400,
#                     detail=f"Payment amount cannot exceed total due amount of {round(total_due),2}",
#                 )
#             if remaining_amount >= 0.5 and payment_amount > remaining_amount and tender_master.over_tender_allowed == False:
#                 raise HTTPException(
#                     status_code=400,
#                     detail=f"Payment amount cannot exceed remaining amount of {round(remaining_amount,2)}",
#                 )
#             # change_back = total_paid - total_due
#             # rounded_change_back = change_back.quantize(Decimal('1'), rounding=ROUND_HALF_UP)
#             # rounding_difference = change_back - rounded_change_back

#             # Generate next line number
#             stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
#                 TransactionPaymentEntryPosBilling.unique_number == data.unique_no
#             )
#             result = await db.execute(stmt)
#             max_line_no = result.scalar()
#             next_line_no = (max_line_no or 0) + 1

#             current_time = datetime.now(pytz.timezone("Asia/Kolkata"))

#             # Add main payment entry
#             payment_entry = TransactionPaymentEntryPosBilling(
#                 unique_number=data.unique_no,
#                 line_no=next_line_no,
#                 receipt_no=pos_header_billing.receipt_no,
#                 bill_no=pos_header_billing.bill_no,
#                 store_code=pos_header_billing.store_code,
#                 pos_terminal_no=pos_header_billing.pos_terminal_no,
#                 pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#                 billing_end_date=current_time.date(),
#                 time=current_time.time(),
#                 employee_code=current_user.get("user_id"),
#                 tender_code=tender_master.tender_id,
#                 tender_name=tender_master.tender_name,
#                 payment=payment_amount,
#                 change_back=False,
#                 rounding=0.0,
#             )

#             db.add(payment_entry)
#             await db.commit()

#             payment_entries = await get_payment_entries_by_transaction(
#                 data.unique_no, db
#             )
#             total_paid_after = sum(p["payment"] for p in payment_entries)
#             remaining_amount = float(
#                 max(
#                     Decimal("0.00"),
#                     pos_header_billing.gross_amount - Decimal(str(total_paid_after)),
#                 )
#             )

#             if remaining_amount < Decimal("0.50"):
#                 remaining_amount = 0.0
#             else:
#                 remaining_amount = float(round(remaining_amount, 2))


#             return {
#                 "message": "Payment added successfully.",
#                 "details": {
#                     "sub_total": float(pos_header_billing.total_net_amount),
#                     "discount": float(pos_header_billing.total_discount_amount),
#                     "net_amount": float(pos_header_billing.total_net_amount),
#                     "taxes": float(pos_header_billing.cgst_amount)
#                     + float(pos_header_billing.sgst_amount),
#                     "total_amount": float(pos_header_billing.gross_amount),
#                     "item_count": pos_header_billing.total_items_in_bill,
#                     "quantity": pos_header_billing.total_quantity_in_bill,
#                     "remaining_amount": remaining_amount,
#                     "payment_entries": payment_entries,
#                 },
#             }
#         else:
#             raise HTTPException(
#                 status_code=400,
#                 detail="This tender type is not supported for offline payment",
#             )

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=str(e))


# # @router.post("/add-payment-online/", dependencies=[Depends(check_permissions)])
# # async def add_payment_online(
# #     # data: PaymentRequestSchema,
# #     db: AsyncSession = Depends(get_app_db),
# #     current_user: dict = Depends(get_current_user),
# # ):

# #     return {"detail": "online payment is not integrated"}
