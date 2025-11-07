from collections import defaultdict
from datetime import date, timedelta
from decimal import getcontext, Decimal, ROUND_HALF_UP

import logging
from fastapi.encoders import jsonable_encoder
from access_management.models import DeviceMaster, UserMaster
from dispatcher.services.business_logic import get_store_master
from master_management.models import DayPartMaster,ItemMaster, StoreAttributes, StoreChannelMaster, StoreMaster, TransactionDiscountEntry, TransactionDiscountRecords, DealHeader, DealLine, DealModifiers
from pos_central.get_transaction_routers import NON_REFUNDABLE_TENDERS
from pos_central.refund_helpers import normalise_payment_mode
from pos_central.schema import DetailedReceiptResponse, ItemEntry, PaginatedResponse, PaymentEntry, TenderSummarySchema, TransactionFilter, TransactionHeaderFilter, TransactionHeaderOut, TransactionHeaderResponse, VoidedLineEntry, round2
from pos_central.models import StoreStatementPostingSummary, StoreStatementPostingHeader, TransactionLogs, TillAssignUnassignLog
from pos_central.schema import DiscountReportResponse, TenderSummarySchema, TransactionFilter, TransactionHeaderOut, TenderPostingFilterSchema
from utils.aliases import TABLE_COLUMN_ALIAS
from value_design.models import ValueDesignCardEnquiryLogs
from .models import *
from .helper import *
from fastapi import (
    APIRouter,
    BackgroundTasks,
    Body,
    Depends,
    HTTPException,
    Path,
    Query,
    UploadFile,
    File,
    Request,
    Header,
)
from sqlalchemy import Numeric, Tuple, case, distinct, join, literal, literal_column, null, outerjoin, select, func, exists, delete, and_, or_, not_, true, union_all
from sqlalchemy import Numeric, case, distinct, insert, join, literal, literal_column, select, func, exists, delete, and_, or_, not_, true
from config.database import get_app_db, get_app_db_context
from access_management.local_authentication import (
    check_permissions,
    get_current_user,
    decode_token,
    get_manager_user,
    get_user_cart_status,
)
from sqlalchemy.sql import sqltypes
from typing import Union, Optional, List
from sqlalchemy import DateTime, literal
from fastapi import status
from sqlalchemy.sql.sqltypes import Numeric
from sqlalchemy import select, func, cast
from sqlalchemy.orm import aliased
from sqlalchemy import select, func, literal
from dispatcher.models import DispatcherChannelMapping, MfrOrderLogs, OrderServStagHeader, OrderServStagLine
from typing import Any, Union, Optional, List
from pos_central.template_helpers import mask_except_last4
from pos_central.sod_eod import q2
from pos_central.template_routers import build_bill_data
from sqlalchemy.orm import aliased
from pos_central.helper import decrypt_data
from apscheduler.schedulers.asyncio import AsyncIOScheduler

router = APIRouter(
    prefix="/manager",  
    tags=["Manager"]
)

# Global scheduler instance
scheduler = AsyncIOScheduler()

TABLE_ALIAS_MAP = {
    "transaction_header": (TransactionHeader, "transaction_number"),
    "transaction_header_display": (TransactionHeaderDisplay, "unique_number"),
    "sales_entry": (TransactionSalesEntry, "unique_number"),
    "sales_display": (TransactionSalesDisplay, "unique_number"),
    "payment_entry": (TransactionPaymentEntry, "unique_number"),
    "transaction_logs": (TransactionLogs, "unique_number"),
    "manager_actions_log": (ManagerActionLog, "unique_number"),
    "coupon_master": (CouponMaster, "issued_unique_no"),
    "transaction_discount_records": (TransactionDiscountRecords, "unique_number"),
    "transaction_discount_entry": (TransactionDiscountEntry, "unique_number"),
    "plutus_transaction_response": (PlutusTransactionResponse, "tracking_id"),
    "logs_value_card_action": (ValueDesignCardActionLogs, "unique_number"),
    "logs_value_card_enquiry": (ValueDesignCardEnquiryLogs, "unique_number"),
    "order_serv_header": (OrderServStagHeader, "unique_number"),
    "order_serv_line": (OrderServStagLine, "unique_number"),
    "reason_log": (TransactionReasonLog, "unique_number"),
    "gift_card": (GiftCardMaster, "unique_number"),
    "lambda_logs": (LambdaLogs, "unique_number"),
    "lambda_ebill": (LambdaEbill, "unique_number"),
    "transaction_logs": (TransactionLogs, "unique_number"),
    "transaction_payment_entry": (TransactionPaymentEntry, "unique_number"),
    "value_design_card_enquiry_log": (ValueDesignCardEnquiryLogs, "unique_number"),
    "value_design_card_action_log": (ValueDesignCardActionLogs, "unique_number"),
    "transaction_sales_entry": (TransactionSalesEntry, "unique_number"),
    "transaction_sales_display": (TransactionSalesDisplay, "unique_number"),
}


def get_time_diff(base_dt: Union[datetime, date], t1: Optional[time], t2: Optional[time]) -> Optional[time]:
    if t1 is None or t2 is None:
        return None

    # Ensure base_dt is a datetime, or convert date to datetime
    base_date = base_dt if isinstance(base_dt, date) and not isinstance(base_dt, datetime) else base_dt.date()

    dt1 = datetime.combine(base_date, t1)
    dt2 = datetime.combine(base_date, t2)
    delta = dt2 - dt1

    return (datetime.min + delta).time() if delta.total_seconds() >= 0 else None


# @router.get("/get-sos-checkwise-report/")
# async def get_sos_checkwise(
#     start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
#     end_date: date = Query(..., description="End date in YYYY-MM-DD"),
#     db: AsyncSession = Depends(get_app_db),
# ):
#     stmt = (
#         select(TransactionHeader, TransactionHeaderDisplay)
#         .outerjoin(
#             TransactionHeaderDisplay,
#             TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number
#         )
#         .where(
#             TransactionHeader.billing_start_date.between(start_date, end_date),
#             func.upper(TransactionHeader.status) == "SALES",
#             TransactionHeader.system_date.isnot(None)
#         )
#     )

#     result = await db.execute(stmt)
#     rows = result.all()

#     response = []
#     for a, b in rows:
#         base_date = a.system_date or datetime.today()

#         data = {
#             "Unique Number": a.transaction_number,
#             "Receipt No": a.receipt_no,
#             "Bill No": a.bill_no,
#             "System Date": a.system_date,
#             "Billing Date": a.billing_start_date,
#             "Channel": a.channel,
#             "CheckOpenTime": a.billing_start_time,
#             "store_code": a.store_code,
#             "OrderToConfirm": get_time_diff(base_date, a.billing_start_time, a.time_when_payment_started),
#             "ConfirmToPay": get_time_diff(base_date, a.time_when_payment_started, a.time_when_payment_ended),
#             "PayToPackTime": get_time_diff(base_date, a.time_when_payment_ended, b.order_ready_bump_time if b else None),
#             "PackToServeTime": get_time_diff(base_date, b.presenter_bump_time if b else None, b.order_ready_bump_time if b else None),
#             "GreetToPay": get_time_diff(base_date, a.billing_start_time, a.time_when_payment_ended),
#             "PayToServe": get_time_diff(base_date, a.billing_end_time, b.presenter_bump_time if b else None),
#             "GreetToServe": get_time_diff(base_date, a.billing_start_time, b.presenter_bump_time if b else None),
#         }
#         response.append(data)
#     result={
#         "length":len(response),
#         "data": response
#         }

#     return result

def calculate_time_diff(base_date, start_time, end_time):
    if not start_time or not end_time:
        return None

    # Combine date + time if needed
    if isinstance(start_time, datetime):
        start_dt = start_time
    else:
        start_dt = datetime.combine(base_date, start_time)

    if isinstance(end_time, datetime):
        end_dt = end_time
    else:
        end_dt = datetime.combine(base_date, end_time)

    diff = end_dt - start_dt

    # Format as HH:MM:SS without microseconds
    total_seconds = int(diff.total_seconds())
    hours = total_seconds // 3600
    minutes = (total_seconds % 3600) // 60
    seconds = total_seconds % 60
    return f"{hours:02}:{minutes:02}:{seconds:02}"


@router.get("/get-sos-checkwise-report/")
async def get_sos_checkwise(
    start_date: datetime = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: datetime = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Fetch transaction headers with display data
        stmt = (
            select(TransactionHeader, TransactionHeaderDisplay)
            .outerjoin(
                TransactionHeaderDisplay,
                TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number
            )
            .where(
                TransactionHeader.billing_start_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == 'SALES',
                TransactionHeader.system_date.isnot(None),
                TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "KIOSK-DI", "KIOSK-TA", "WEB DINE-IN", "WEB-TAKE"])
            )
        )
        result = await db.execute(stmt)
        rows = result.all()
        response = []

        for header, display in rows:
            base_date = header.system_date if header.system_date else datetime.today().date()

            order_to_confirm = calculate_time_diff(base_date, header.billing_start_time, header.time_when_payment_started)
            confirm_to_pay = calculate_time_diff(base_date, header.time_when_payment_started, header.time_when_payment_ended)
            pay_to_pack_time = calculate_time_diff(base_date, header.time_when_payment_ended, display.order_ready_bump_time if display else None)
            pack_to_serve_time = calculate_time_diff(base_date, display.presenter_bump_time if display else None, display.order_ready_bump_time if display else None)
            greet_to_pay = calculate_time_diff(base_date, header.billing_start_time, header.time_when_payment_ended)
            pay_to_serve = calculate_time_diff(base_date, header.billing_end_time, display.presenter_bump_time if display else None)
            greet_to_serve = calculate_time_diff(base_date, header.billing_start_time, display.presenter_bump_time if display else None)

            # Store Name
            store_name = None
            if header.store_code:
                store_obj = await db.execute(
                    select(StoreMaster.store_name).where(StoreMaster.store_code == header.store_code)
                )
                store_name = store_obj.scalar()

            response.append({
                "unique_number": header.transaction_number,
                "receipt_no": header.receipt_no,
                "bill_no": header.bill_no,
                # "system_date": header.system_date,
                "billing_date": header.billing_start_date,
                "channel": header.channel,
                "store_code": header.store_code,
                "check_open_time": header.billing_start_time,
                "order_to_confirm": order_to_confirm,
                "confirm_to_pay": confirm_to_pay,
                "pay_to_pack_time": pay_to_pack_time,
                "pack_to_serve_time": pack_to_serve_time,
                "greet_to_pay": greet_to_pay,
                "pay_to_serve": pay_to_serve,
                "greet_to_serve": greet_to_serve,
            })

        return {"length": len(response), "data": response}

    except Exception as e:
        return {"status": "error", "message": str(e), "data": []}

@router.get("/get-menumix-mixsales-report/")
async def get_menu_mix_and_mix_sales(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Exclusion items
        # exclusion_stmt = select(ItemMaster.item_no).where(
        #     (ItemMaster.item_category_code == "SCRAP")
        #     | (ItemMaster.item_description.in_(["Advance Voucher", "Gift Card"]))
        # )
        # exclusion_res = await db.execute(exclusion_stmt)
        # exclusion_items = [row[0] for row in exclusion_res.fetchall()]
        exclusion_stmt_report = select(ExclusionItemsReports.item_code).where(
            ExclusionItemsReports.is_active == True
        )
        exclusion_res_report = await db.execute(exclusion_stmt_report)
        exclusion_items = [row[0] for row in exclusion_res_report.fetchall()]
        print("exclusion_items", exclusion_items)

        # Total Sales (for % calculation)
        total_sales_stmt = select(
            func.coalesce(func.sum(TransactionSalesEntry.item_quantity), 0).label(
                "total_qty_sold"
            ),
            func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label(
                "total_net_amt"
            ),
        ).where(
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
            ~TransactionSalesEntry.item_code.in_(exclusion_items),
        )
        total_sales_res = await db.execute(total_sales_stmt)
        totals = total_sales_res.first()
        total_qty_sold, total_net_amt = totals.total_qty_sold, totals.total_net_amt

        # AlaCarte Items
        alacarte_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("ala_carte_qty"),
        ).where(
            (TransactionSalesEntry.deal_no == None)
            | (TransactionSalesEntry.deal_no == ""),
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.channel)

        alacarte_res = await db.execute(alacarte_stmt)
        alacarte_map = {
            (row.item_code, row.channel): row.ala_carte_qty
            for row in alacarte_res.fetchall()
        }

        # Deal Items
        deal_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("qty_sold_in_deal"),
        ).where(
            (TransactionSalesEntry.deal_no != None)
            & (TransactionSalesEntry.deal_no != ""),
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.channel)

        deal_res = await db.execute(deal_stmt)
        deal_map = {
            (row.item_code, row.channel): row.qty_sold_in_deal
            for row in deal_res.fetchall()
        }

        # --- 1️⃣ Deal-level aggregation ---
        deal_stmt = (
            select(
                TransactionSalesEntry.deal_no.label("item_code"),
                DealHeader.deal_description.label("item_description"),
                TransactionSalesEntry.channel,
                func.sum(TransactionSalesEntry.item_quantity).label("total_qty_sold"),
                func.sum(TransactionSalesEntry.net_amount).label("net_amt"),
                (
                    func.sum(TransactionSalesEntry.sgst_amount) + func.sum(TransactionSalesEntry.cgst_amount)
                ).label("total_tax"),
                func.sum(
                    case(
                        (
                            (TransactionSalesEntry.item_manual_discount_amount > 0)
                            & (TransactionSalesEntry.item_discount_amount > 0),
                            TransactionSalesEntry.item_manual_discount_amount,
                        ),
                        (TransactionSalesEntry.item_manual_discount_amount > 0, TransactionSalesEntry.item_manual_discount_amount),
                        (TransactionSalesEntry.item_discount_amount > 0, TransactionSalesEntry.item_discount_amount),
                        else_=0,
                    )
                ).label("disc_amt"),
            func.sum(TransactionSalesEntry.gross_amount).label("gross_amt"),
            )
            .join(DealHeader, DealHeader.deal_no == TransactionSalesEntry.deal_no)
            .where(
                func.upper(TransactionSalesEntry.status) == "SALES",
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                ((TransactionSalesEntry.deal_no.is_not(None)) & (TransactionSalesEntry.deal_no != "")),
                ~TransactionSalesEntry.item_code.in_(exclusion_items),
            )
            .group_by(TransactionSalesEntry.deal_no, DealHeader.deal_description, TransactionSalesEntry.channel)
        )

        deal_res = await db.execute(deal_stmt)
        deal_rows = deal_res.fetchall()

        deal_items_quantity_subq = (
            select(
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.deal_line_no,
                TransactionSalesEntry.channel,
                func.max(TransactionSalesEntry.item_quantity).label("quantity"),
            )
            .where(
                func.upper(TransactionSalesEntry.status) == "SALES",
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                TransactionSalesEntry.deal_no.is_not(None),
                TransactionSalesEntry.deal_no != "",
                ~TransactionSalesEntry.item_code.in_(exclusion_items),
            )
            .group_by(
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.deal_line_no,
                TransactionSalesEntry.channel,
            )
            .subquery()
        )

        deal_total_qty_stmt = (
            select(
                deal_items_quantity_subq.c.deal_no.label("deal_no"),
                deal_items_quantity_subq.c.channel.label("channel"),
                func.sum(deal_items_quantity_subq.c.quantity).label("deal_total_qty"),
            )
            .group_by(
                deal_items_quantity_subq.c.deal_no,
                deal_items_quantity_subq.c.channel,
            )
        )

        deal_total_qty_res = await db.execute(deal_total_qty_stmt)
        deal_total_qty_map = {
            (row.deal_no, row.channel): row.deal_total_qty
            for row in deal_total_qty_res.fetchall()
        }

        # --- 2️⃣ Ala Carte aggregation ---
        alacarte_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.item_description,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("total_qty_sold"),
            func.sum(TransactionSalesEntry.net_amount).label("net_amt"),
            (
                func.sum(TransactionSalesEntry.sgst_amount) + func.sum(TransactionSalesEntry.cgst_amount)
            ).label("total_tax"),
            func.sum(
                case(
                    (
                        (TransactionSalesEntry.item_manual_discount_amount > 0)
                        & (TransactionSalesEntry.item_discount_amount > 0),
                        TransactionSalesEntry.item_manual_discount_amount,
                    ),
                    (TransactionSalesEntry.item_manual_discount_amount > 0, TransactionSalesEntry.item_manual_discount_amount),
                    (TransactionSalesEntry.item_discount_amount > 0, TransactionSalesEntry.item_discount_amount),
                    else_=0,
                )
            ).label("disc_amt"),
            func.sum(TransactionSalesEntry.gross_amount).label("gross_amt"),
        ).where(
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
            ((TransactionSalesEntry.deal_no.is_(None)) | (TransactionSalesEntry.deal_no == "")),
            ~TransactionSalesEntry.item_code.in_(exclusion_items),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.item_description, TransactionSalesEntry.channel)

        alacarte_res = await db.execute(alacarte_stmt)
        alacarte_rows = alacarte_res.fetchall()

        # --- Combine both with item_type marker ---
        deal_item_codes = {(r.item_code, r.channel) for r in deal_rows}
        rows = deal_rows + alacarte_rows


        # Build Final Response
        final_result = []
        for r in rows:
            key = (r.item_code, r.channel)
            ala_carte_qty = alacarte_map.get(key, 0)
            qty_sold_in_deal = deal_map.get(key, 0)
            
            # Determine item type
            item_type = "Deal" if key in deal_item_codes else "Item"

            # Resolve accurate deal quantities (avoid double counting components)
            deal_total_qty = deal_total_qty_map.get(key) if item_type == "Deal" else None
            base_qty = r.total_qty_sold or 0
            total_qty_sold_value = deal_total_qty if deal_total_qty is not None else base_qty

            # fetch item master meta
            item_meta_stmt = select(ItemMaster).where(ItemMaster.item_no == r.item_code)
            meta_res = await db.execute(item_meta_stmt)
            meta = meta_res.scalar_one_or_none()

            percent_qty = (
                round((total_qty_sold_value / total_qty_sold) * 100, 2)
                if total_qty_sold
                else 0
            )
            percent_net = (
                round((r.net_amt / total_net_amt) * 100, 2) if total_net_amt else 0
            )

            final_result.append(
                {
                    "item_code": r.item_code,
                    "item_description": r.item_description,
                    "item_type": item_type,
                    "item_division_code": meta.item_division_code if meta else None,
                    "item_category_code": meta.item_category_code if meta else None,
                    "item_product_group": meta.item_product_group if meta else None,
                    "pos_menu_category": meta.pos_menu_category if meta else None,
                    "pos_menu_sub_category": meta.pos_menu_sub_category if meta else None,
                    "channel": r.channel,
                    "qty_sold_in_deal": qty_sold_in_deal,
                    "ala_carte_qty": ala_carte_qty,
                    "total_qty_sold": total_qty_sold_value,
                    "total_sales": float(r.net_amt),
                    "total_tax": float(r.total_tax),
                    "disc_amt": float(r.disc_amt),
                    "gross_amt": float(r.gross_amt),
                    "%_of_total_qty_sold": f"{percent_qty} %",
                    "%_of_total_net_sales": f"{percent_net} %",
                }
            )
        final_total_sales = sum(row["total_sales"] for row in final_result)

        # print("final_total_sales", final_total_sales)

        for row in final_result:
            if final_total_sales and row["total_qty_sold"]:
                plu_value = (row["total_qty_sold"] / final_total_sales) * 100000
                row["PLU"] = Decimal(plu_value).quantize(Decimal("0.00"), rounding=ROUND_HALF_UP)
            else:
                row["PLU"] = Decimal("0.00")

        return {"count": len(final_result), "data": final_result}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.get("/get-channelwise-item-sold-report/")
async def get_channelwise_item_sold_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Channel-wise Item Sold Report - separates Deals and À-la-carte Items
    """

    try:
        # Step 1: Deal Totals CTE - group by store and deal_no
        deal_totals_cte = (
            select(
                TransactionSalesEntry.store_code.label("store_code"),
                TransactionSalesEntry.deal_no.label("item_code"),
                func.cast(func.sum(TransactionSalesEntry.item_quantity), Numeric(16, 4)).label("qty"),
                func.cast(func.sum(TransactionSalesEntry.net_amount), Numeric(16, 4)).label("net_sales"),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                (TransactionSalesEntry.deal_no.isnot(None)) & (TransactionSalesEntry.deal_no != ""),
                func.upper(TransactionSalesEntry.status) == 'SALES', # Filter added by akash

            )
            .group_by(
                TransactionSalesEntry.store_code,
                TransactionSalesEntry.deal_no
            )
            .cte("deal_totals_cte")
        )

        # Step 2: À-la-carte Totals CTE - group by store and item_code
        alacarte_totals_cte = (
            select(
                TransactionSalesEntry.store_code.label("store_code"),
                TransactionSalesEntry.item_code.label("item_code"),
                func.cast(func.sum(TransactionSalesEntry.item_quantity), Numeric(16, 4)).label("qty"),
                func.cast(func.sum(TransactionSalesEntry.net_amount), Numeric(16, 4)).label("net_sales"),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                (TransactionSalesEntry.deal_no.is_(None)) | (TransactionSalesEntry.deal_no == ""),
                func.upper(TransactionSalesEntry.status) == 'SALES',
            )
            .group_by(
                TransactionSalesEntry.store_code,
                TransactionSalesEntry.item_code
            )
            .cte("alacarte_totals_cte")
        )

        # Step 3: Deal Query - group by store, deal_no, and channel
        deal_stmt = (
            select(
                TransactionSalesEntry.store_code.label("store_code"),
                func.coalesce(StoreMaster.store_name, "").label("store_name"),
                TransactionSalesEntry.deal_no.label("item_code"),
                func.coalesce(DealHeader.deal_description, "").label("item_description"),
                literal("Deal").label("item_type"),
                TransactionSalesEntry.channel.label("channel"),
                func.sum(TransactionSalesEntry.item_quantity).label("qty"),
                func.sum(TransactionSalesEntry.net_amount).label("net_sales"),
                func.round(
                    (
                        func.sum(TransactionSalesEntry.item_quantity) /
                        func.nullif(func.max(deal_totals_cte.c.qty), 0)
                    ) * 100, 2
                ).label("qty_percent"),
                func.round(
                    (
                        func.sum(TransactionSalesEntry.net_amount) /
                        func.nullif(func.max(deal_totals_cte.c.net_sales), 0)
                    ) * 100, 2
                ).label("net_sales_percent"),
            )
            .join(
                deal_totals_cte,
                (deal_totals_cte.c.store_code == TransactionSalesEntry.store_code) &
                (deal_totals_cte.c.item_code == TransactionSalesEntry.deal_no)
            )
            .outerjoin(StoreMaster, StoreMaster.store_code == TransactionSalesEntry.store_code)
            .outerjoin(DealHeader, DealHeader.deal_no == TransactionSalesEntry.deal_no)
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                (TransactionSalesEntry.deal_no.isnot(None)) & (TransactionSalesEntry.deal_no != ""),
                func.upper(TransactionSalesEntry.status) == 'SALES',

            )
            .group_by(
                TransactionSalesEntry.store_code,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.channel,
                StoreMaster.store_name,
                DealHeader.deal_description,
            )
        )

        # Step 4: À-la-carte Query - group by store, item_code, and channel
        alacarte_stmt = (
            select(
                TransactionSalesEntry.store_code.label("store_code"),
                func.coalesce(StoreMaster.store_name, "").label("store_name"),
                TransactionSalesEntry.item_code.label("item_code"),
                func.coalesce(ItemMaster.item_description, "").label("item_description"),
                literal("Item").label("item_type"),
                TransactionSalesEntry.channel.label("channel"),
                func.sum(TransactionSalesEntry.item_quantity).label("qty"),
                func.sum(TransactionSalesEntry.net_amount).label("net_sales"),
                func.round(
                    (
                        func.sum(TransactionSalesEntry.item_quantity) /
                        func.nullif(func.max(alacarte_totals_cte.c.qty), 0)
                    ) * 100, 2
                ).label("qty_percent"),
                func.round(
                    (
                        func.sum(TransactionSalesEntry.net_amount) /
                        func.nullif(func.max(alacarte_totals_cte.c.net_sales), 0)
                    ) * 100, 2
                ).label("net_sales_percent"),
            )
            .join(
                alacarte_totals_cte,
                (alacarte_totals_cte.c.store_code == TransactionSalesEntry.store_code) &
                (alacarte_totals_cte.c.item_code == TransactionSalesEntry.item_code)
            )
            .outerjoin(StoreMaster, StoreMaster.store_code == TransactionSalesEntry.store_code)
            .outerjoin(ItemMaster, ItemMaster.item_no == TransactionSalesEntry.item_code)
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                (TransactionSalesEntry.deal_no.is_(None)) | (TransactionSalesEntry.deal_no == ""),
                func.upper(TransactionSalesEntry.status) == 'SALES',
            )
            .group_by(
                TransactionSalesEntry.store_code,
                TransactionSalesEntry.item_code,
                TransactionSalesEntry.channel,
                StoreMaster.store_name,
                ItemMaster.item_description,
            )
        )

        # Step 5: Execute both queries
        deal_result = await db.execute(deal_stmt)
        deal_rows = deal_result.fetchall()

        alacarte_result = await db.execute(alacarte_stmt)
        alacarte_rows = alacarte_result.fetchall()

        # Step 6: Combine and sort results
        all_rows = list(deal_rows) + list(alacarte_rows)
        all_rows.sort(key=lambda r: (r.store_code, r.item_code))

        # Step 7: Format response
        final_result = [
            {
                "store_code": r.store_code,
                "store_name": r.store_name,
                "item_code": r.item_code,  # deal_no for deals, item_code for à-la-carte
                "item_description": r.item_description,
                "item_type": r.item_type,  # "Deal" or "Item"
                "channel": r.channel,
                "qty": float(r.qty) if r.qty else 0,
                "net_sales": float(r.net_sales) if r.net_sales else 0,
                "qty_percent": float(r.qty_percent) if r.qty_percent else 0,
                "net_sales_percent": float(r.net_sales_percent) if r.net_sales_percent else 0,
            }
            for r in all_rows
        ]

        return {"count": len(final_result), "data": final_result}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")
    


@router.get("/hourwise-sales-report/")
async def get_hourwise_sales_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Hourwise + Day Part Sales Report
    """
    # 1. Get Total Net Sales
    total_sales_result = await db.execute(
        select(func.sum(TransactionHeader.total_net_amount))
        .where(
            TransactionHeader.billing_start_date.between(start_date, end_date),
            func.upper(TransactionHeader.status) == "SALES"
        )
    )
    total_net_sales = total_sales_result.scalar() or 0

    if total_net_sales == 0:
        return {
            "total_net_sales": 0,
            "hourwise_report": [],
            "daypart_report": []
        }

    # 2. Hourwise Sales Report
    hour_expr = func.DATEPART(literal_column("HOUR"), TransactionHeader.billing_end_time)

    rows = await db.execute(
        select(
            hour_expr.label("hour"),
            func.sum(TransactionHeader.total_net_amount).label("net_amount"),
            func.count(TransactionHeader.transaction_number).label("transactions"),
        )
        .where(
            TransactionHeader.billing_end_date.between(start_date, end_date),
            func.upper(TransactionHeader.status) == "SALES",
        )
        .group_by(hour_expr)
    )
    raw = {int(r.hour): (float(r.net_amount or 0), int(r.transactions or 0)) for r in rows.all()}

    hourwise_report = []
    for h in range(24):  # 00..23
        net, txns = raw.get(h, (0.0, 0))
        apc = round(net / txns, 2) if txns else 0.0
        total_net_sales = float(total_net_sales)
        pct = round((net / total_net_sales) * 100, 2) if total_net_sales else 0.0
        hourwise_report.append({
            "hour": f"{h:02d}:00",
            "net_amount": net,
            "percent_sales": f"{pct:.2f} %",
            "transactions": txns,
            "apc": apc,
        })

    # 3. Day Part Report
    daypart_rows = await db.execute(select(DayPartMaster))
    dayparts = daypart_rows.scalars().all()

    daypart_report = []
    t = TransactionHeader.billing_end_time  # shorthand

    total_net_amount_sum = 0.0
    total_transactions_sum = 0
    total_percent_sum = 0.0 

    for dp in dayparts:
        # ✅ handle normal vs cross-midnight
        if dp.start_time <= dp.end_time:
            condition = and_(t >= dp.start_time, t <= dp.end_time)
        else:  # crosses midnight (e.g. 23:00–09:00)
            condition = or_(t >= dp.start_time, t <= dp.end_time)

        # Net Amount per Day Part
        net_result = await db.execute(
            select(func.sum(TransactionHeader.total_net_amount))
            .where(
                TransactionHeader.billing_end_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == "SALES",
                condition
            )
        )
        net_amount = net_result.scalar() or 0

        # Transactions per Day Part
        txn_result = await db.execute(
            select(func.count(func.distinct(TransactionHeader.transaction_number)))
            .where(
                TransactionHeader.billing_end_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == "SALES",
                condition
            )
        )
        transactions = txn_result.scalar() or 0

        net_amount_f = float(net_amount)
        total_net_sales_f = float(total_net_sales)

        # Added APC & Percent Sales calculation (same as hourwise)
        apc = round(net_amount_f / transactions, 2) if transactions else 0.0
        pct = round((net_amount_f / total_net_sales_f) * 100, 2) if total_net_sales else 0.0

        total_net_amount_sum += net_amount_f
        total_transactions_sum += transactions
        total_percent_sum += pct  # ✅ accumulate %

        # Extract Start Hour & End Hour
        start_hour = dp.start_time.strftime("%H") if dp.start_time else None
        end_hour = dp.end_time.strftime("%H") if dp.end_time else None

        daypart_report.append({
            "day_part_name": f"{dp.day_part_name} ({str(dp.start_time)} - {str(dp.end_time)})",
            "start_time": str(dp.start_time),
            "end_time": str(dp.end_time),
            "start_hour": start_hour,
            "end_hour": end_hour,
            "net_amount": float(net_amount),
            "transactions": transactions,
            "apc": apc,  # new field
            "percent_sales": f"{pct:.2f} %"  # new field
        })
        total_apc = round(total_net_amount_sum / total_transactions_sum, 2) if total_transactions_sum else 0.0
        total_pct = round(total_percent_sum, 2)

        total_row = {
            "day_part_name": "Total",
            "start_time": None,
            "end_time": None,
            "start_hour": None,
            "end_hour": None,
            "net_amount": round(total_net_amount_sum, 2),
            "transactions": total_transactions_sum,
            "apc": total_apc,
            "percent_sales": f"{total_pct:.2f} %"
        }

    daypart_report.sort(
        key=lambda x: (
            datetime.strptime(x["start_time"], "%H:%M:%S").time(),
            x["day_part_name"]
        )
    )
    daypart_report.append(total_row)
    return {
        "total_net_sales": float(total_net_sales),
        "hourwise_report": hourwise_report,
        "daypart_report": daypart_report
    }

@router.get("/hourlywise-channel-sales/")
async def get_hourlywise_channel_sales_report(
    start_date: datetime = Query(..., description="Start date for report"),
    end_date: datetime = Query(..., description="End date for report"),
    db: AsyncSession = Depends(get_app_db)
):
    # 1. Total Net Sales
    total_net_sales = await db.scalar(
        select(func.sum(TransactionHeader.total_net_amount))
        .where(
            TransactionHeader.billing_start_date.between(start_date, end_date),
            func.upper(TransactionHeader.status) == "SALES"
        )
    ) or 0

    hour_expr = func.left(TransactionHeader.billing_end_time, literal_column("2"))

    hourly_sales_result = await db.execute(
        select(
            hour_expr.label("Hourly"),
            TransactionHeader.channel.label("Channel"),
            func.round(func.sum(TransactionHeader.total_net_amount), 2).label("NetAmt"),
            (
                func.round(
                    (func.sum(TransactionHeader.total_net_amount) /
                     case(
                         (literal_column(str(total_net_sales)) == 0, 1),
                         else_=literal_column(str(total_net_sales))
                     )) * 100, 2
                )
            ).label("%Sales"),
            func.count(TransactionHeader.transaction_number).label("Transactions"),
            (
                func.round(
                    func.cast(func.sum(TransactionHeader.total_net_amount), Numeric(10, 2)) /
                    case(
                        (func.count(TransactionHeader.transaction_number) == 0, 1),
                        else_=func.count(TransactionHeader.transaction_number)
                    ), 2
                )
            ).label("APC")
        )
        .where(
            TransactionHeader.billing_start_date.between(start_date, end_date),
            func.upper(TransactionHeader.status) == "SALES"
        )
        .group_by(hour_expr, TransactionHeader.channel)
    )

    hourly_sales = [
        {**dict(row._mapping),
          "Hourly": f"{int(row._mapping['Hourly']):02d}:00",
          "%Sales": f"{round(row._mapping['%Sales'], 2)} %"
          }
        for row in hourly_sales_result.fetchall()
    ]

    # Fill missing hours (00–23) per channel
    channels_present = sorted({r["Channel"] for r in hourly_sales})
    sales_map = {(r["Hourly"], r["Channel"]): r for r in hourly_sales}
    filled_hourly_sales = []
    for ch in channels_present:
        for h in range(24):
            label = f"{h:02d}:00"
            row = sales_map.get((label, ch))
            if row is None:
                filled_hourly_sales.append({
                    "Hourly": label,
                    "Channel": ch,
                    "NetAmt": 0.0,
                    "%Sales": "0.0 %",
                    "Transactions": 0,
                    "APC": 0.0
                })
            else:
                filled_hourly_sales.append(row)

    filled_hourly_sales.sort(key=lambda x: (x["Channel"] or "", x["Hourly"]))
    hourly_sales = filled_hourly_sales

    # 3. Day Part Sales Report
    channels = list({row["Channel"] for row in hourly_sales})
    day_parts_result = await db.execute(select(DayPartMaster))
    day_parts = day_parts_result.scalars().all()

    daypart_sales = []
    # grand_total_net = 0
    # grand_total_txn = 0

    for channel in channels:
        channel_total_net = 0
        channel_total_txn = 0

        for dp in day_parts:
            sales_stmt = select(
                func.sum(TransactionHeader.total_net_amount).label("NetAmt"),
                func.count(func.distinct(TransactionHeader.transaction_number)).label("Transactions")
            ).where(
                TransactionHeader.channel == channel,
                TransactionHeader.billing_start_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == "SALES",
                or_(
                    TransactionHeader.billing_end_time.between(dp.start_time, dp.end_time),
                    and_(
                        dp.start_time > dp.end_time,
                        or_(
                            TransactionHeader.billing_end_time >= dp.start_time,
                            TransactionHeader.billing_end_time < dp.end_time
                        )
                    )
                )
            )

            sales_result = await db.execute(sales_stmt)
            net_amt, transactions = sales_result.first()
            net_amt = float(net_amt or 0)
            transactions = transactions or 0
            apc = net_amt / (transactions if transactions > 0 else 1)

            # accumulate per-channel totals
            channel_total_net += net_amt
            channel_total_txn += transactions

            daypart_sales.append({
                "Channel": channel,
                "Day Part Name": dp.day_part_name,
                "Start Time": dp.start_time,
                "End Time": dp.end_time,
                "NetAmt": round(net_amt, 2),
                "Transactions": transactions,
                "APC": round(apc, 2)
            })

        # Add per-channel total
        total_apc = channel_total_net / (channel_total_txn if channel_total_txn > 0 else 1)
        daypart_sales.append({
            "Channel": channel,
            "Day Part Name": "TOTAL",
            "Start Time": None,
            "End Time": None,
            "NetAmt": round(channel_total_net, 2),
            "Transactions": channel_total_txn,
            "APC": round(total_apc, 2)
        })

        # grand_total_net += channel_total_net
        # grand_total_txn += channel_total_txn

    # Add grand total across all channels
    # grand_apc = grand_total_net / (grand_total_txn if grand_total_txn > 0 else 1)
    # daypart_sales.append({
    #     "Channel": "ALL",
    #     "Day Part Name": "GRAND TOTAL",
    #     "Start Time": None,
    #     "End Time": None,
    #     "NetAmt": round(grand_total_net, 2),
    #     "Transactions": grand_total_txn,
    #     "APC": round(grand_apc, 2)
    # })

    daypart_sales.sort(key=lambda x: (x["Channel"], x["Start Time"] or time(23, 59, 59)))

    return {
        "daypart_sales": daypart_sales,
        "hourly_sales": hourly_sales
    }


# @router.get("/cashier-wise-sales-report")
# async def cashier_wise_sales_report(
#     start_date: str = Query(...),
#     end_date: str = Query(...),
#     cashier_id: str = Query(...),
#     db: AsyncSession = Depends(get_app_db)
# ):
#     try:
#         start_date_obj = datetime.strptime(start_date, "%Y-%m-%d")
#         end_date_obj = datetime.strptime(end_date, "%Y-%m-%d")

#         # --- SALES SUMMARY ---
#         sales_summary_query = select(
#             # TransactionHeader.employee_code.label("employee_code"),
#             func.sum(TransactionHeader.payment).label("Total_Revenue"),
#             (func.sum(TransactionHeader.cgst_amount) + func.sum(TransactionHeader.sgst_amount)).label("Tax_Collected"),
#             func.sum(TransactionHeader.total_net_amount).label("Net_Amt"),
#             func.count(TransactionHeader.transaction_number).label("Transactions"),
#             func.round(
#                 cast(
#                     func.sum(TransactionHeader.total_net_amount) / func.count(TransactionHeader.transaction_number),Numeric(10, 2)
#                 ), 2
#             ).label("APC")
#         ).where(
#             TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
#             TransactionHeader.employee_code == cashier_id,
#             func.upper(TransactionHeader.status) == 'SALES'
#         ).group_by(TransactionHeader.employee_code)

#         sales_summary_result = await db.execute(sales_summary_query)
#         sales_summary = sales_summary_result.first()

#         # Total Sales Value


#         total_sales_value_result = await db.execute(
#             select(func.sum(TransactionHeader.payment)).filter(
#                 TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionHeader.employee_code == cashier_id,
#                 func.upper(TransactionHeader.status) == 'SALES'
#             )
#         )
#         total_sales_value = total_sales_value_result.scalar() or 1  # Prevent division by zero

#         # Total Transaction Count


#         total_txn_result = await db.execute(
#             select(func.count(TransactionHeader.transaction_number)).filter(
#                 TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionHeader.employee_code == cashier_id,
#                 func.upper(TransactionHeader.status) == 'SALES'
#             )
#         )
#         total_txn = total_txn_result.scalar() or 1

#         # --- CHANNEL WISE ---

#         channel_result = await db.execute(
#             select(
#                 # TransactionHeader.employee_code,
#                 TransactionHeader.channel.label("Channel"),
#                 func.sum(TransactionHeader.payment).label("Sales"),
#                 func.count(TransactionHeader.transaction_number).label("Transactions"),
#                 func.round(func.sum(TransactionHeader.payment) / func.count(TransactionHeader.transaction_number), 2).label("APC"),
#                 func.round(func.sum(TransactionHeader.payment) / total_sales_value * 100, 2).label("Sales_Percent"),
#                 func.round(func.count(TransactionHeader.transaction_number) / total_txn * 100, 2).label("Txn_Percent")
#             ).filter(
#                 TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionHeader.employee_code == cashier_id,
#                 func.upper(TransactionHeader.status) == 'SALES'
#             ).group_by(TransactionHeader.employee_code, TransactionHeader.channel)
#         )
#         channel_wise = channel_result.fetchall()

#         # --- ADJUSTMENTS lastes my code final ---

#         # 1️⃣ Void Transaction
#         void_txn_stmt = (
#             select(
#                 literal("4").label("Adjustment_Number"),
#                 literal("Void Transaction").label("Adjustment_Type"),
#                 func.count(TransactionHeader.transaction_number).label("Count_of_Adjustment"),
#                 func.coalesce(func.sum(TransactionHeader.gross_amount), 0).label("Amount")
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date, end_date),
#                 TransactionHeader.employee_code == cashier_id,
#                 TransactionHeader.status == "voided"
#             )
#         )
#         void_txn_result = await db.execute(void_txn_stmt)
#         void_txn = void_txn_result.first()

#         # 2️⃣ Refund
#         refund_stmt = (
#             select(
#                 literal("5").label("Adjustment_Number"),
#                 literal("Refund").label("Adjustment_Type"),
#                 func.count(TransactionHeader.transaction_number).label("Count_of_Adjustment"),
#                 func.coalesce(func.sum(TransactionHeader.gross_amount), 0).label("Amount")
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date, end_date),
#                 TransactionHeader.employee_code == cashier_id,
#                 TransactionHeader.is_refund == "1"
#             )
#         )
#         refund_result = await db.execute(refund_stmt)
#         refund = refund_result.first()

#         # 3️⃣ Error Correct
#         error_correct_stmt = (
#             select(
#                 literal("1").label("Adjustment_Number"),
#                 literal("ErrorCorrect").label("Adjustment_Type"),
#                 func.count(TransactionSalesEntry.unique_number).label("Count_of_Adjustment"),
#                 func.coalesce(func.sum(TransactionSalesEntry.total_amount), 0).label("Amount")
#             )
#             .join(TransactionHeader, TransactionSalesEntry.unique_number == TransactionHeader.transaction_number)
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date, end_date),
#                 TransactionSalesEntry.employee_code == cashier_id,
#                 TransactionSalesEntry.status == "voided",
#                 TransactionHeader.status != "voided",
#                 ~TransactionSalesEntry.unique_number.in_(
#                     select(func.distinct(ManagerActionLog.unique_number)).where(
#                         ManagerActionLog.reason.ilike("Void Line%"),
#                         ManagerActionLog.login_date.between(start_date, end_date)
#                     )
#                 )
#             )
#         )
#         error_correct_result = await db.execute(error_correct_stmt)
#         error_correct = error_correct_result.first()

#         # 4️⃣ Voids
#         void_lines_stmt = (
#             select(
#                 literal("2").label("Adjustment_Number"),
#                 literal("Voids").label("Adjustment_Type"),
#                 func.count(ManagerActionLog.unique_number).label("Count_of_Adjustment"),
#                 func.coalesce(func.sum(TransactionSalesEntry.total_amount), 0).label("Amount")
#             )
#             .join(TransactionHeader, ManagerActionLog.unique_number == TransactionHeader.transaction_number)
#             .outerjoin(
#                 TransactionSalesEntry,
#                 (ManagerActionLog.unique_number == TransactionSalesEntry.unique_number) &
#                 (ManagerActionLog.line_no == TransactionSalesEntry.line_no)
#             )
#             .where(
#                 ManagerActionLog.reason.ilike("Void Line%"),
#                 TransactionHeader.billing_end_date.between(start_date, end_date),
#                 TransactionHeader.employee_code == cashier_id,
#                 TransactionHeader.status != "voided"
#             )
#         )
#         void_lines_result = await db.execute(void_lines_stmt)
#         void_lines = void_lines_result.first()

#         # 🔚 Final response
#         adjustments= [
#             void_txn._asdict() if void_txn else {},
#             refund._asdict() if refund else {},
#             error_correct._asdict() if error_correct else {},
#             void_lines._asdict() if void_lines else {},
#         ]

#         adjustments.sort(key=lambda x: int(x["Adjustment_Number"]))

#         # --- CRM ---
#         crm_query = (
#             select(
#                 literal("CRM").label("CRM"),
#                 func.count(TransactionHeader.transaction_number).label("Count_Of_Txn"),
#                 func.round(func.count(TransactionHeader.transaction_number) / total_txn * 100, 9).label("CRM_PERC")
#             )
#             .filter(
#                 TransactionHeader.mobile_number.isnot(None),
#                 TransactionHeader.mobile_number != '',
#                 TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionHeader.employee_code == cashier_id
#             )
#         )

#         crm_result = await db.execute(crm_query)
#         crm_data = crm_result.fetchone()

#         # --- DISCOUNT ---

#         stmt = (
#         select(
#             literal("Discount").label("Discount"),
#             func.count(TransactionSalesEntry.unique_number).label("Count_Of_Item_Lines_Discounted"),
#             func.coalesce(func.sum(TransactionSalesEntry.item_discount_amount), 0).label("Discount_Amt")
#         )
#         .where(
#             TransactionSalesEntry.item_discount_amount != 0,
#             TransactionSalesEntry.billing_end_date.between(start_date, end_date),
#             TransactionSalesEntry.employee_code == cashier_id
#             )
#         )

#         result = await db.execute(stmt)
#         discount = result.fetchone()


#         # --- MISC: Cash Pull & Scrap Sales ---

#          # 🧾 1. Cash Pull Transactions Summary
#         cash_pull_stmt = (
#             select(
#                 literal("CashPullTransactions").label("Misc_Type"),
#                 func.count().label("Count"),
#                 func.coalesce(func.sum(CashPullLog.cash_pull_amount), 0).label("Amount")
#             )
#             .where(
#                 CashPullLog.business_date.between(start_date, end_date),
#                 CashPullLog.cashier_id == cashier_id
#             )
#         )
#         cash_pull_result = await db.execute(cash_pull_stmt)
#         cash_pull = cash_pull_result.first()

#         # 🛠️ 2. Scrap Sales Summary
#         scrap_sales_stmt = (
#             select(
#                 literal("ScrapSales").label("Misc_Type"),
#                 func.count(TransactionSalesEntry.unique_number).label("Count"),
#                 func.coalesce(func.sum(TransactionSalesEntry.total_amount), 0).label("Amount")
#             )
#             .join(ItemMaster, TransactionSalesEntry.item_code == ItemMaster.item_no)
#             .where(
#                 ItemMaster.pos_menu_category.ilike("%Scrap%"),
#                 TransactionSalesEntry.billing_end_date.between(start_date, end_date),
#                 TransactionSalesEntry.employee_code == cashier_id,
#                 TransactionSalesEntry.status != 'voided'
#             )
#         )
#         scrap_sales_result = await db.execute(scrap_sales_stmt)
#         scrap_sales = scrap_sales_result.first()

#         # ✅ Return dict with _asdict() if result exists
#         cash_scrap_sales = [row._asdict() for row in (cash_pull, scrap_sales) if row]

#         # --- TENDER working fine---
#         tender_display_name = case(
#             (
#                 and_(
#                     TenderMaster.tender_sub_grouping.isnot(None),
#                     TenderMaster.tender_sub_grouping != "0",
#                     TenderMaster.tender_sub_grouping != ""
#                 ),
#                 TenderMaster.tender_sub_grouping
#             ),
#             else_=TenderMaster.tender_name
#         ).label("Tender_Name")

#         tender_query = (
#             select(
#                 TransactionPaymentEntry.tender_code.label("Tender_Code"),
#                 # TransactionPaymentEntry.tender_name.label("Tender_Name")
#                 tender_display_name,
#                 func.sum(TransactionPaymentEntry.payment).label("Payment"),
#             )
#             .select_from(
#                 TransactionPaymentEntry.__table__.outerjoin(
#                     TenderMaster,
#                     and_(
#                         TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
#                         TenderMaster.store_code == TransactionPaymentEntry.store_code,   # ← include store code
#                     )
#                 )
#             )
#             .where(
#                 TransactionPaymentEntry.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionPaymentEntry.employee_code == cashier_id
#             )
#             .group_by(
#                 TransactionPaymentEntry.tender_code,
#                 # Add the raw columns used inside the CASE:
#                 TenderMaster.tender_name,
#                 TenderMaster.tender_sub_grouping,
#             )
#         )
#         tender_result = await db.execute(tender_query)
#         tender_data = tender_result.fetchall()


#          # --- End TENDER working fine---
#         return {
#             "sales_summary": [sales_summary._asdict() if sales_summary else {}],
#             "channel_wise_summary": [row._asdict() for row in channel_wise],
#             "adjustments": adjustments,
#             "crm": [crm_data._asdict() if crm_data else {}],
#             "discount": [discount._asdict() if discount else {}],
#             "misc": cash_scrap_sales,
#             "tender": [t._asdict() for t in tender_data]
#         }

#     except Exception as e:
#         print("Error:", str(e))
#         raise HTTPException(
#             status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
#             detail=f"Error generating cashier wise sales report: {str(e)}"
#         )

@router.get("/cashier-wise-sales-report")
async def cashier_wise_sales_report(
    start_date: str = Query(...),
    end_date: str = Query(...),
    cashier_id: str = Query(...),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d")
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d")
        start_date_only = start_date_obj.date()
        end_date_only = end_date_obj.date()

    # ---------- SALES SUMMARY 
        # ---------- PAYMENT SUMMARY (use TransactionPaymentEntry.payment instead of TransactionHeader.payment) ----------
        payment_summary_stmt = (
            select(
                TransactionHeader.store_code.label("store_code"),
                func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("Total"),
            )
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionPaymentEntry.status) == "SALES",  # optional, keep parity with tender filters
                TransactionHeader.employee_code == cashier_id
            )
            .group_by(TransactionHeader.store_code)
        ).subquery()

        # ---------- SALES SUMMARY (th_summary join cw_summary) ----------
        th_summary_stmt = (
            select(
                TransactionHeader.store_code.label("store_code"),
                (func.sum(TransactionHeader.total_discount_amount) + func.sum(TransactionHeader.total_net_amount)).label("GrossSales"),
                func.sum(TransactionHeader.total_discount_amount).label("Discount"),
                func.sum(TransactionHeader.total_net_amount).label("NetSales"),
                (func.sum(TransactionHeader.cgst_amount) + func.sum(TransactionHeader.sgst_amount)).label("TotalTax"),
                # func.coalesce(payment_summary_stmt.c.Total, 0).label("Total"),
                func.count(func.distinct(TransactionHeader.receipt_no)).label("Transactions"),
                func.round(
                    func.sum(TransactionHeader.total_net_amount) / func.nullif(func.count(func.distinct(TransactionHeader.receipt_no)), 0),
                    2
                ).label("APC"),
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.employee_code == cashier_id
            )
            .group_by(TransactionHeader.store_code)
        ).subquery()

        cw_summary_stmt = (
            select(
                CheckWiseTenderWise.store_code.label("store_code"),

                func.coalesce(func.sum(CheckWiseTenderWise.gift_card_advance), 0).label("GiftCardAdvance"),
                func.coalesce(func.sum(CheckWiseTenderWise.advance), 0).label("AdvanceSales"),
                func.coalesce(func.sum(CheckWiseTenderWise.roudning_off_sales), 0).label("RoundingOffSales"),
                func.coalesce(func.sum(CheckWiseTenderWise.resturant_handling_charges), 0).label("ResturantHandlingCharges"),
                func.coalesce(func.sum(CheckWiseTenderWise.rounding), 0).label("TenderRounding"),
            )
            .where(
                CheckWiseTenderWise.billing_end_date.between(start_date_only, end_date_only),
                CheckWiseTenderWise.employee_code == cashier_id
            )
            .group_by(CheckWiseTenderWise.store_code)
        ).subquery()

        # ---------- FINAL JOIN (replace Total here) ----------
        sales_summary_stmt = select(
            th_summary_stmt.c.store_code.label("StoreCode"),
            (th_summary_stmt.c.GrossSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("GrossSales"),
            th_summary_stmt.c.Discount,
            (th_summary_stmt.c.NetSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("NetSales"),
            func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0).label("ResturantHandlingCharges"),
            th_summary_stmt.c.NetSales.label("TotalNetSales"),
            th_summary_stmt.c.TotalTax,
            func.coalesce(cw_summary_stmt.c.AdvanceSales, 0).label("AdvanceSales"),
            func.coalesce(cw_summary_stmt.c.GiftCardAdvance, 0).label("GiftCardAdvance"),
            func.coalesce(payment_summary_stmt.c.Total, 0).label("Total"),  # ✅ replaced here
            func.coalesce(cw_summary_stmt.c.RoundingOffSales, 0).label("RoundingOffSales"),
            func.coalesce(cw_summary_stmt.c.TenderRounding, 0).label("TenderRounding"),
            th_summary_stmt.c.Transactions,
            th_summary_stmt.c.APC,
        ).outerjoin(cw_summary_stmt, th_summary_stmt.c.store_code == cw_summary_stmt.c.store_code
        ).outerjoin(payment_summary_stmt, th_summary_stmt.c.store_code == payment_summary_stmt.c.store_code)

        res = await db.execute(sales_summary_stmt)
        sales_summary = [dict(r._mapping) for r in res.fetchall()] or []

    # ---------- TOTAL SALES & TXN ----------
        total_sales_value = await db.scalar(
            select(func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.employee_code == cashier_id
            )
        )
        total_sales_value = round(float(total_sales_value or 0), 2)

        total_txn = await db.scalar(
            select(func.count(TransactionHeader.transaction_number)).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"]),
                TransactionHeader.employee_code == cashier_id
            )
        )
        total_txn_count = int(total_txn or 0)
        print("total_txn_count", total_txn_count)

    # ---------- END TOTAL SALES & TXN ----------

    # ---------- CHANNEL WISE ----------
        channel_stmt = (
            select(
                TransactionHeader.channel.label("Channel"),
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetAmt"),
                func.count(TransactionHeader.transaction_number).label("Txn")
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.employee_code == cashier_id
            )
            .group_by(TransactionHeader.channel)
            .order_by(TransactionHeader.channel)
        )
        res = await db.execute(channel_stmt)
        channel_rows = [r._mapping for r in res.fetchall()] or []

        # total_net_amt = sum(float(r["NetAmt"] or 0) for r in channel_rows)
        total_txn = sum(int(r["Txn"] or 0) for r in channel_rows)
        print("total_tx", total_txn)

        channel_wise = []
        total_net_amt = 0.0
        # total_txn = 0.0
        total_apc = 0.0
        total_sales_perc = 0.0
        total_txn_perc = 0.0

        
        for r in channel_rows:
            net_amt = float(r["NetAmt"] or 0)
            txn = int(r["Txn"] or 0)
            apc = round((net_amt / txn), 0) if txn > 0 else 0.0
            sales_perc = round((net_amt / total_sales_value) * 100, 4) if total_sales_value > 0 else 0.0
            txn_perc = round((txn / total_txn) * 100, 4) if total_txn > 0 else 0.0

            channel_wise.append({
                "Channel": r["Channel"],
                "NetAmt": net_amt,
                "Txn": txn,
                "APC": apc,
                "SalesPerc": float(format(sales_perc, ".2f")),
                "TxnPerc": float(format(txn_perc, ".2f"))
            })
            
            # Add to totals
            total_net_amt += net_amt
            # total_txn += txn
            total_apc += apc 
            total_sales_perc += sales_perc 
            total_txn_perc += txn_perc
        
        # Add total row
        channel_wise.append({
            "Channel": "TOTAL",
            "NetAmt": round(total_net_amt, 2),
            "Txn": round(total_txn, 2),
            "APC": round(total_apc, 2),
            "SalesPerc": float(format(total_sales_perc, ".2f")),
            "TxnPerc": float(format(total_txn_perc, ".2f")),
        })
        print("channel_wise", channel_wise)

    # ---------- END CHANNEL WISE ----------

    # ---------- TENDER WISE ----------
        tender_display_name = case(
            (
                and_(
                    TenderMaster.tender_sub_grouping.isnot(None),
                    TenderMaster.tender_sub_grouping != "0",
                    TenderMaster.tender_sub_grouping != ""
                ),
                TenderMaster.tender_sub_grouping
            ),
            else_=TenderMaster.tender_name
        ).label("tender_name")

        tender_stmt = (
            select(
                TransactionPaymentEntry.tender_code,
                # TransactionPaymentEntry.tender_name,
                tender_display_name,  # <-- use computed tender name
                func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("SystemSales")
            )
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
            # .join(TenderMaster, TenderMaster.tender_id == TransactionPaymentEntry.tender_code)  # <-- new join
            .select_from(
                TransactionPaymentEntry.__table__.outerjoin(
                    TenderMaster,
                    and_(
                        TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
                        TenderMaster.store_code == TransactionPaymentEntry.store_code,   # ← include store code
                    )
                )
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionPaymentEntry.status) == "SALES",
                TransactionHeader.employee_code == cashier_id
            )
            .group_by(
                TransactionPaymentEntry.tender_code,
                TenderMaster.tender_name,
                TenderMaster.tender_sub_grouping,

            )  # <-- group by computed name
            .order_by(TransactionPaymentEntry.tender_code)
        )

        res = await db.execute(tender_stmt)
        tender_wise = [dict(r._mapping) for r in res.fetchall()] or []
    
    # ---------- END TENDER WISE ----------

    # ---------- CRM COUNT ----------
        crm_count = await db.scalar(
            select(func.count(TransactionHeader.transaction_number))
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.mobile_number.isnot(None),
                TransactionHeader.mobile_number != "",
                TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"]),
                TransactionHeader.employee_code == cashier_id
            )
        )
        crm_count = int(crm_count or 0)
        crm_perc = round((crm_count / total_txn_count) * 100, 4) if total_txn_count > 0 else 0.0
        crm_data = [{"Count": crm_count, "TotalTxn": total_txn_count, "CRM%": crm_perc}]
    # ---------- END CRM COUNT ----------

    # ---------- ADJUSTMENTS ----------
        adjustments = []

        # VOID Transaction
        res = await db.execute(
            select(
                literal("4").label("AdjustmentNumber"),
                literal("Void Transaction").label("AdjustmentType"),
                func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
                # TransactionHeader.gross_amount to total_net_amount 03-10 because of user feedback
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("Amount")
            ).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.status == "voided",
                TransactionHeader.employee_code == cashier_id
            )
        )
        void_row = res.fetchone()
        adjustments.append(dict(void_row._mapping) if void_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Void Transaction", "CountofAdjustment": 0, "Amount": 0})

        # REFUND
        res = await db.execute(
            select(
                literal("5").label("AdjustmentNumber"),
                literal("Refund").label("AdjustmentType"),
                func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
                func.coalesce(func.sum(func.abs(TransactionHeader.total_net_amount)), 0).label("Amount")
            ).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.is_refund == True,
                TransactionHeader.employee_code == cashier_id
            )
        )
        refund_row = res.fetchone()
        adjustments.append(dict(refund_row._mapping) if refund_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Refund", "CountofAdjustment": 0, "Amount": 0})

        # ERROR CORRECT
        res = await db.execute(
            select( 
                literal("1").label("AdjustmentNumber"),
                literal("Error Correct").label("AdjustmentType"),
                func.count(TransactionSalesEntry.unique_number).label("CountofAdjustment"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(TransactionHeader, TransactionSalesEntry.unique_number == TransactionHeader.transaction_number)
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status == "voided",
                TransactionHeader.status != "voided",
                TransactionHeader.employee_code == cashier_id,
                ~TransactionSalesEntry.unique_number.in_(
                    select(distinct(ManagerActionLog.unique_number)).where(
                        ManagerActionLog.reason.ilike("Void Line%"),
                        ManagerActionLog.login_date.between(start_date_only, end_date_only)
                    )
                )
            )
        )
        error_correct_row = res.fetchone()
        adjustments.append(dict(error_correct_row._mapping) if error_correct_row is not None else {"AdjustmentNumber": "1", "AdjustmentType": "ErrorCorrect", "CountofAdjustment": 0, "Amount": 0})

        # VOIDS (Voids via Manager Action Log)
        res = await db.execute(
            select(
                literal("2").label("AdjustmentNumber"),
                literal("Manager Void Line").label("AdjustmentType"),
                func.count(ManagerActionLog.unique_number).label("CountofAdjustment"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(TransactionHeader, ManagerActionLog.unique_number == TransactionHeader.transaction_number)
            .outerjoin(
                TransactionSalesEntry,
                and_(
                    ManagerActionLog.unique_number == TransactionSalesEntry.unique_number,
                    ManagerActionLog.line_no == TransactionSalesEntry.line_no
                )
            )
            .where(
                ManagerActionLog.reason.ilike("Void Line%"),
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.status != "voided",
                TransactionHeader.employee_code == cashier_id
            )
        )
        void_lines_row = res.fetchone()
        adjustments.append(dict(void_lines_row._mapping) if void_lines_row is not None else {"AdjustmentNumber": "2", "AdjustmentType": "Voids", "CountofAdjustment": 0, "Amount": 0})

        adjustments.sort(key=lambda x: int(x.get("AdjustmentNumber", 0)))

    # ---------- END ADJUSTMENTS ----------

    # ---------- DELIVERY SALES ----------
        delivery_stmt = (
            select(
                literal("DeliverySalesBreakup").label("DailySalesReportType"),
                case(
                    (DispatcherChannelMapping.channel_id == "1", "Web"),
                    (DispatcherChannelMapping.channel_id == "2", "Mobile App"),
                    (DispatcherChannelMapping.channel_id == "3", "ZOMATO"),
                    (DispatcherChannelMapping.channel_id == "4", "SWIGGY"),
                    (DispatcherChannelMapping.channel_id == "5", "CallCenter"),
                    (DispatcherChannelMapping.channel_id == "9", "Kiosk"),
                    (DispatcherChannelMapping.channel_id == "14", "MagicPin"),
                    else_="Web"
                ).label("DeliveryType"),
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetSales"),
                func.count(distinct(TransactionHeader.transaction_number)).label("TxnCount"),
                func.round(
                    func.coalesce(func.sum(TransactionHeader.total_net_amount), 0) / func.nullif(func.count(distinct(TransactionHeader.transaction_number)), 0),
                    2
                ).label("APC")
            )
            .join(OrderServStagHeader, TransactionHeader.receipt_no == OrderServStagHeader.external_order_id)
            .join(DispatcherChannelMapping, DispatcherChannelMapping.channel_id == OrderServStagHeader.channel_id)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.employee_code == cashier_id,
                DispatcherChannelMapping.channel_id != "9"
            )
            .group_by(DispatcherChannelMapping.channel_id)
        )
        res = await db.execute(delivery_stmt)
        delivery_sales = [dict(r._mapping) for r in res.fetchall()] or []

        # Calculate totals
        if delivery_sales:
            total_net_sales = sum(row['NetSales'] for row in delivery_sales)
            total_txn_count = sum(row['TxnCount'] for row in delivery_sales)
            total_apc = round(total_net_sales / total_txn_count, 2) if total_txn_count > 0 else 0

            # Add total row
            delivery_sales.append({
                'DailySalesReportType': 'DeliverySalesBreakup',
                'DeliveryType': 'Total',
                'NetSales': total_net_sales,
                'TxnCount': total_txn_count,
                'APC': total_apc
            })

    # ---------- END DELIVERY SALES ----------

    # ---------- MISC: Scrap sales ----------
        scrap_stmt = (
            select(
                literal("ScrapSales").label("MiscType"),
                # TransactionSalesEntry.item_code.label("ItemCode"),
                # TransactionSalesEntry.item_description.label("ItemDescription"),
                func.count(TransactionSalesEntry.unique_number).label("CountOfTxn"),
                # func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
                func.coalesce(func.sum(TransactionSalesEntry.gross_amount), 0).label("Amount")
            )
            .join(ItemMaster, TransactionSalesEntry.item_code == ItemMaster.item_no)
            .where(
                ItemMaster.pos_menu_category.ilike("%Scrap%"),
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status != "voided",
                TransactionSalesEntry.employee_code == cashier_id
            )
            # .group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.item_description)
        )
        res = await db.execute(scrap_stmt)
        scrap_rows = [dict(r._mapping) for r in res.fetchall()] or []

        emp_meal_stmt = (
            select(
                literal("EmployeeMeal").label("MiscType"),
                # TransactionSalesEntry.deal_no.label("ItemCode"),
                # func.min(DealHeader.deal_description).label("ItemDescription"), 
                # DealHeader.deal_description.label("ItemDescription"),
                func.count(func.distinct(EmployeeMeal.unique_number)).label("CountOfTxn"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(
                EmployeeMeal,
                and_(
                    TransactionSalesEntry.deal_no == EmployeeMeal.deal_no,                 # match deal
                    TransactionSalesEntry.unique_number == EmployeeMeal.unique_number    # match the same txn
                )
            )
            .join(DealHeader, EmployeeMeal.deal_no == DealHeader.deal_no)
            .where(
                # ItemMaster.pos_menu_category.ilike("%Employee Meal%"),
                EmployeeMeal.billing_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status != "voided",
                TransactionSalesEntry.employee_code == cashier_id
            )
            # .group_by(TransactionSalesEntry.deal_no)  # <- group by
        )

        res = await db.execute(emp_meal_stmt)
        emp_meal_rows = [dict(r._mapping) for r in res.fetchall()] or []
        # print("employee meal")

        #Trans Tag
        trans_tag_stmt = (
            select(
                TransactionTagMaster.remark_description.label("MiscType"),
                func.count(func.distinct(TransactionLogs.unique_number)).label("CountOfTxn"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .select_from(TransactionLogs)
            .join(
                TransactionSalesEntry,
                and_(
                    TransactionSalesEntry.bill_no == TransactionLogs.bill_no,
                    TransactionSalesEntry.unique_number == TransactionLogs.unique_number
                )
            )
            .join(
                TransactionTagMaster, 
                and_(
                    TransactionTagMaster.remark_description == TransactionLogs.remarks,
                    TransactionTagMaster.store_code == TransactionLogs.store_code
                )
            )
            .where(
                TransactionLogs.action_date.between(start_date_only, end_date_only),
                TransactionLogs.type == "TransTag",
                TransactionSalesEntry.employee_code == cashier_id
            )
            .group_by(
                # TransactionTagMaster.transaction_tag_id, 
                TransactionTagMaster.remark_description
            )
        )

        res = await db.execute(trans_tag_stmt)
        trans_tag_rows = [dict(r._mapping) for r in res.fetchall()] or []

        # Cash pull
        cashpull_stmt = (
            select(
                literal("CashPullTransactions").label("MiscType"),
                # literal("").label("ItemCode"),
                # literal("").label("ItemDescription"),
                func.count().label("CountOfTxn"),
                func.coalesce(func.sum(CashPullLog.cash_pull_amount), 0).label("Amount")
            ).where(
                CashPullLog.business_date.between(start_date_only, end_date_only),
                CashPullLog.cashier_id == cashier_id
            )
        )
        res = await db.execute(cashpull_stmt)
        cashpull_row = res.fetchone()
        cashpull_row = dict(cashpull_row._mapping) if cashpull_row is not None else {"MiscType": "CashPullTransactions", "ItemCode": "", "ItemDescription": "", "CountOfTxn": 0, "Amount": 0}

        cash_drawer_query = (
            select(func.count())
            .select_from(TransactionLogs)
            .where(
                TransactionLogs.type == "Open Till",
                TransactionLogs.action_date.between(start_date_only, end_date_only),
                TransactionLogs.employee_code == cashier_id
            )
        )

        cash_drawer_result = await db.execute(cash_drawer_query)
        cash_drawer_open_count = cash_drawer_result.scalar() or 0

        cash_drawer_row = {
            "MiscType": "Cash Drawer Open Count",
            "CountOfTxn": cash_drawer_open_count,
            "Amount": 0
        }

        misc = scrap_rows + [cashpull_row] + emp_meal_rows + trans_tag_rows + [cash_drawer_row]
    # ---------- END MISC: Scrap sales ----------

    # ---------- INCENTIVE DRIVER SUMMARY ----------
        # Subquery: total net amount for the date range and SALES status
        total_net_subq = (
            select(func.sum(TransactionSalesEntry.net_amount))
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
                TransactionSalesEntry.employee_code == cashier_id,
            )
            .scalar_subquery()
        )

        # Step 1: Get deal-based items (one row per deal instance)
        deal_items_subq = (
            select(
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.deal_line_no,
                func.max(TransactionSalesEntry.item_quantity).label("quantity"),
                func.max(IncentiveDriverMaster.item_category).label("item_category"),
            )
            .join(
                IncentiveDriverMaster,
                and_(
                    TransactionSalesEntry.deal_no == IncentiveDriverMaster.deal_no,
                    TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
                    IncentiveDriverMaster.deal_no.isnot(None),
                    IncentiveDriverMaster.deal_no != "",
                ),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.deal_no.isnot(None),
                TransactionSalesEntry.deal_no != "",
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
                TransactionSalesEntry.employee_code == cashier_id,
            )
            .group_by(
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.deal_line_no,
            )
            .subquery("deal_items")
        )

        # Step 2: Get non-deal items (items without deal_no or with empty deal_no)
        non_deal_items_subq = (
            select(
                TransactionSalesEntry.item_quantity.label("quantity"),
                IncentiveDriverMaster.item_category.label("item_category"),
            )
            .join(
                IncentiveDriverMaster,
                and_(
                    TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
                    or_(
                        IncentiveDriverMaster.deal_no.is_(None),
                        IncentiveDriverMaster.deal_no == "",
                    ),
                ),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                or_(
                    TransactionSalesEntry.deal_no.is_(None),
                    TransactionSalesEntry.deal_no == "",
                ),
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
                TransactionSalesEntry.employee_code == cashier_id,
            )
            .subquery("non_deal_items")
        )

        # Step 3: Union deal and non-deal items, then aggregate by category
        # First create the union subquery
        combined_items = union_all(
            select(
                deal_items_subq.c.quantity,
                deal_items_subq.c.item_category,
                deal_items_subq.c.unique_number,
            ),
            select(
                non_deal_items_subq.c.quantity,
                non_deal_items_subq.c.item_category,
                literal(None).label("unique_number"),
            ),
        ).subquery("combined_items")

        # Step 4: Aggregate by category with header validation
        incentive_stmt = (
            select(
                literal("Incentive Driver").label("DailySalesReportType"),
                combined_items.c.item_category.label("Category"),
                func.sum(combined_items.c.quantity).label("TotalSoldQty"),
                cast(
                    (func.sum(combined_items.c.quantity) / func.nullif(total_net_subq, 0) * 100000),
                    Numeric(16, 2),
                ).label("PLU"),
            )
            .select_from(combined_items)
            .outerjoin(
                TransactionHeader,
                combined_items.c.unique_number == TransactionHeader.transaction_number,
            )
            .where(
                or_(
                    combined_items.c.unique_number.is_(None),
                    and_(
                        func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
                        func.upper(TransactionHeader.status) == "SALES",
                        TransactionHeader.employee_code == cashier_id,
                    ),
                )
            )
            .group_by(combined_items.c.item_category)
            .having(func.sum(combined_items.c.quantity) > 0)
            .order_by(combined_items.c.item_category)
        )

        res = await db.execute(incentive_stmt)
        incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

        # incentive_stmt = (
        #     select(
        #         literal("Incentive Driver").label("DailySalesReportType"),
        #         IncentiveDriverMaster.item_category.label("Category"),
        #         func.sum(TransactionSalesEntry.item_quantity).label("Count"),  # ✅ sum quantity
        #         plu_expr  # ✅ keep it in select, but not in group_by
        #     )
        #     .select_from(
        #         outerjoin(IncentiveDriverMaster, TransactionSalesEntry, join_on)
        #     )
        #     .join(
        #         TransactionHeader,
        #         TransactionSalesEntry.unique_number == TransactionHeader.transaction_number
        #     )
        #     .where(
        #         func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY"]),
        #         func.upper(TransactionHeader.status) == "SALES",
        #     )
        #     .group_by(
        #         IncentiveDriverMaster.item_category  # ✅ only group by category
        #     )
        #     .order_by(IncentiveDriverMaster.item_category)
        # )

        # res = await db.execute(incentive_stmt)
        # incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

    # ---------- END INCENTIVE DRIVER SUMMARY ----------

    # ---------- Discount SUMMARY (clean + aggregated) ----------
        discount_stmt = (
            select(
                TransactionDiscountRecords.discount_description.label("Discount"),
                func.count(func.distinct(TransactionHeader.transaction_number)).label("Count"),
                func.coalesce(func.sum(TransactionHeader.total_discount_amount), 0).label("Amount"),
            )
            .select_from(TransactionDiscountRecords)
            .join(  
                TransactionHeader,
                TransactionHeader.transaction_number == TransactionDiscountRecords.unique_number,
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",   # robust filter
                TransactionHeader.employee_code == cashier_id,
            )
            .group_by(TransactionDiscountRecords.discount_description)
        )

        res = await db.execute(discount_stmt)
        discount_summary = [dict(r._mapping) for r in res.fetchall()] or []

    # ---------- END Discount SUMMARY (clean + aggregated) ----------

        # Add this to your daily-sales-summary endpoint, right before the final return statement

        # ---------- TILL UTILIZATION SUMMARY ----------
        getcontext().prec = 28

        # 1️⃣ Get total working POS (Tills)
        pos_query = select(func.count(func.distinct(DeviceMaster.device_id))).where(
            DeviceMaster.active == True,
            DeviceMaster.device_type == "Till"
        )
        pos_result = await db.execute(pos_query)
        working_pos = pos_result.scalar() or 0

        # 2️⃣ Define peak hours (12:00 PM - 3:59 PM and 7:00 PM - 9:59 PM)
        t1200, t155959 = time(12, 0, 0), time(15, 59, 59)
        t1900, t215959 = time(19, 0, 0), time(21, 59, 59)

        # 3️⃣ Calculate Peak Hour Sales (Afternoon + Dinner)
        peak_hour_sales_query = select(
            func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)
        ).where(
            TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
            func.upper(TransactionHeader.status) == "SALES",
            TransactionHeader.employee_code == cashier_id,
            or_(
                and_(TransactionHeader.billing_end_time >= t1200,
                    TransactionHeader.billing_end_time <= t155959),
                and_(TransactionHeader.billing_end_time >= t1900,
                    TransactionHeader.billing_end_time <= t215959)
            ),
            TransactionHeader.channel.in_([
                "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
            ])
        )
        peak_hour_sales_result = await db.execute(peak_hour_sales_query)
        peak_hour_sales = float(peak_hour_sales_result.scalar() or 0)

        # 4️⃣ Calculate operational hours (distinct 15-min intervals where transactions occurred)
        # Fetch all transactions during peak hours
        operational_txn_query = select(
            TransactionHeader.billing_end_date,
            TransactionHeader.billing_end_time,
            TransactionHeader.mac_id
        ).where(
            TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
            func.upper(TransactionHeader.status) == "SALES",
            TransactionHeader.employee_code == cashier_id,
            or_(
                and_(TransactionHeader.billing_end_time >= t1200,
                    TransactionHeader.billing_end_time <= t155959),
                and_(TransactionHeader.billing_end_time >= t1900,
                    TransactionHeader.billing_end_time <= t215959)
            ),
            TransactionHeader.channel.in_([
                "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
            ])
        )

        operational_result = await db.execute(operational_txn_query)
        operational_txns = operational_result.fetchall()

        # Count distinct 15-minute intervals
        distinct_intervals = set()
        for txn in operational_txns:
            minute = (txn.billing_end_time.minute // 15) * 15
            interval_start = datetime.combine(
                txn.billing_end_date,
                time(txn.billing_end_time.hour, minute)
            )
            distinct_intervals.add(interval_start)

        # 5️⃣ Calculate Actual Hours (distinct intervals / 4 intervals per hour)
        actual_hours = round(len(distinct_intervals) / 4, 2) if distinct_intervals else 0

        # 6️⃣ Ideal Hours = 6 (fixed: 4 hours afternoon + 3 hours dinner, but treating as 6 for calculation)
        ideal_hours = 6.0

        # 7️⃣ Calculate Till Utilization %
        # Formula: (Ideal Hours / Actual Hours) * 100
        till_utilization_percent = 0.0
        if actual_hours > 0:
            till_utilization_percent = round((ideal_hours / actual_hours) * 100, 2)

        # 8️⃣ Build Till Utilization Summary
        till_utilization_summary = [{
            "Peak Hour Sales": round(peak_hour_sales, 2),
            "No. of working POS": working_pos,
            "Ideal Hours": ideal_hours,
            "Actual Hours": actual_hours,
            "Till Utilization %": till_utilization_percent
        }]

        # ---------- SOS calculation ----------
        # (Run SOS for the requested date range exactly like the SQL does)

        # optional: still fetch business_date if you want to log/inspect it (not used to gate)
        business_date_row = (await db.execute(
            select(StoreSodEod.business_date).order_by(StoreSodEod.business_date.asc()).limit(1)
        )).fetchone()

        # Keep default zeroed report
        sos_report = [
            {"SOS": "2 Minute SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
            {"SOS": "7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
            {"SOS": "Beyond 7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
        ]

        # Always compute SOS for the requested start_date..end_date (same behavior as your SQL)
        diff_expr = literal_column(
            "DATEDIFF_BIG(SECOND, "
            "CAST(SF_PXL_Transaction_Header.[System Date] AS DATETIME) + CAST(SF_PXL_Transaction_Header.[Billing End Time] AS DATETIME), "
            "CAST(SF_PXL_Transaction_Header_Display.[Presenter Bump Time] AS DATETIME))"
        ).label("BillingToPresenterBumpTimeDiff")

        sos_stmt = (
            select(
                TransactionHeader.transaction_number.label("unique_number"),
                TransactionHeader.receipt_no.label("receipt_no"),
                TransactionHeader.billing_end_date.label("billing_end_date"),
                TransactionHeader.billing_end_time.label("billing_end_time"),
                TransactionHeader.system_date.label("th_system_date"),
                TransactionHeaderDisplay.system_date.label("presenter_system_date"),
                TransactionHeaderDisplay.presenter_bump_time.label("presenter_bump_time"),
                TransactionHeader.channel.label("channel"),
                diff_expr
            )
            .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.is_refund == False,
                TransactionHeader.employee_code == cashier_id,
                TransactionHeader.system_date.isnot(None),
                TransactionHeaderDisplay.system_date.isnot(None),
                TransactionHeaderDisplay.presenter_bump_time.isnot(None),
                # TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "KIOSK-DI", "KIOSK-TA", "WEB DINE-IN", "WEB-TAKE"])
                func.upper(func.trim(TransactionHeader.channel)).in_(
                    ["DINE-IN", "TAKEAWAY", "KIOSK-DI", "KIOSK-TA", "WEB DINE-IN", "WEB-TAKE"]
                )
            )
        )

        res = await db.execute(sos_stmt)
        sos_rows = [r._mapping for r in res.fetchall()] or []

        # SQL builds temp table with only BillingtoPresenterBumpTimeDiff > 0,
        # then counts DISTINCT unique_number. We replicate that:
        filtered = {}
        for r in sos_rows:
            diff_val = r.get("BillingToPresenterBumpTimeDiff")
            try:
                dif = int(diff_val)
            except Exception:
                continue
            if dif > 0:
                # keep distinct unique_number only once
                filtered[r["unique_number"]] = dif

        total_sos_txn = len(filtered)
        if total_sos_txn > 0:
            sos_2min = sum(1 for v in filtered.values() if v < 120)
            sos_7min = sum(1 for v in filtered.values() if 120 <= v < 420)
            sos_over7 = sum(1 for v in filtered.values() if v >= 420)

            sos_report = [
                {"SOS": "2 Minute SOS", "Txn Count": float(sos_2min), "SOS Perc": round((sos_2min / total_sos_txn) * 100, 2)},
                {"SOS": "7 Minutes SOS", "Txn Count": float(sos_7min), "SOS Perc": round((sos_7min / total_sos_txn) * 100, 2)},
                {"SOS": "Beyond 7 Minutes SOS", "Txn Count": float(sos_over7), "SOS Perc": round((sos_over7 / total_sos_txn) * 100, 2)},
            ]


        # final payload
        return {
            "sales_summary": sales_summary,
            "channel_wise_details": channel_wise,
            "tender_wise_details": tender_wise,
            "crm": crm_data,
            "adjustments": adjustments,
            "delivery_sales_breakup": delivery_sales,
            "misc_details": misc,
            "sos_summary": sos_report,
            "incentive_drive": incentive_rows,
            "Discounts": discount_summary,
            "till_utilization_summary": till_utilization_summary,
        }

    except Exception as e:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))

@router.get("/get-employee-details/")
async def get_employee_details(
    db: AsyncSession = Depends(get_app_db)
    ):
    select_user =await db.execute(select(UserMaster).where(UserMaster.designation !='Manager'))
    user_result = select_user.scalars().all()
    employee_details={}
    if user_result:
        employee_details={val.user_name: val.user_id for val in user_result}
    return employee_details

@router.get("/get-sos-summary-report/")
async def get_sos_summary(
    start_date: date = Query(..., description="Start date for the report"),
    end_date: date = Query(..., description="End date for the report"),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # ----- Common Time to Serve Calculation -----
        time_to_serve = func.datediff_big(
            text("second"),
            cast(func.cast(TransactionHeader.system_date, DateTime) + func.cast(TransactionHeaderDisplay.order_ready_bump_time, DateTime), DateTime),
            cast(func.cast(TransactionHeader.system_date, DateTime) + func.cast(TransactionHeader.time_when_payment_ended, DateTime), DateTime)
        )

        # ----- DAY PART SUMMARY -----
        hour_str = func.left(cast(TransactionHeader.billing_start_time, String), 2).label("Hourly")
        sos_category_expr = case(
            (time_to_serve <= 120, literal_column("'Within2'")),
            (time_to_serve <= 300, literal_column("'Within5'")),
            (time_to_serve <= 420, literal_column("'Within7'")),
            (time_to_serve <= 600, literal_column("'Within10'")),
            (time_to_serve > 600, literal_column("'Morethan10'")),
        ).label("SOSCategory")

        base_stmt = (
            select(hour_str, sos_category_expr)
            .select_from(TransactionHeader)
            .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
            .where(
                TransactionHeader.billing_start_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == 'SALES'
            )
        )
        base_result = await db.execute(base_stmt)
        raw_data = [dict(row._mapping) for row in base_result]

        # Grouping data hour-wise for day part mapping
        hour_summary = {}
        for row in raw_data:
            hour = row["Hourly"]
            category = row["SOSCategory"]

            if hour not in hour_summary:
                hour_summary[hour] = {
                    "Hourly": hour,
                    "TotalTransactions": 0,
                    "NoOfTxnServedWithin2Mins": 0,
                    "NoOfTxnServedWithin5Mins": 0,
                    "NoOfTxnServedWithin7Mins": 0,
                    "NoOfTxnServedMorethan7Mins": 0,
                    "NoOfTxnServedMorethan10Mins": 0,
                }

            hour_summary[hour]["TotalTransactions"] += 1
            if category == "Within2":
                hour_summary[hour]["NoOfTxnServedWithin2Mins"] += 1
                hour_summary[hour]["NoOfTxnServedWithin5Mins"] += 1
                hour_summary[hour]["NoOfTxnServedWithin7Mins"] += 1
            elif category == "Within5":
                hour_summary[hour]["NoOfTxnServedWithin5Mins"] += 1
                hour_summary[hour]["NoOfTxnServedWithin7Mins"] += 1
            elif category == "Within7":
                hour_summary[hour]["NoOfTxnServedWithin7Mins"] += 1
            elif category == "Within10":
                hour_summary[hour]["NoOfTxnServedMorethan7Mins"] += 1
            elif category == "Morethan10":
                hour_summary[hour]["NoOfTxnServedMorethan7Mins"] += 1
                hour_summary[hour]["NoOfTxnServedMorethan10Mins"] += 1

        # Fetch day part definitions
        day_part_stmt = select(
            DayPartMaster.day_part_name,
            DayPartMaster.start_time,
            DayPartMaster.end_time
        )
        day_part_result = await db.execute(day_part_stmt)
        day_parts = [dict(row._mapping) for row in day_part_result]

        # Aggregating hour data into day parts
        def safe_percent(val, total):
            return round((val / total) * 100, 2) if total else 0.0

        def is_hour_in_day_part(hour, start_hr, end_hr):
            """Handle overnight day parts (e.g., 23:00-09:00)"""
            if start_hr <= end_hr:
                # Normal day part (e.g., 09:00-17:00)
                return start_hr <= hour <= end_hr
            else:
                # Overnight day part (e.g., 23:00-09:00)
                return hour >= start_hr or hour <= end_hr

        day_part_summary = []
        for part in day_parts:
            start_hr = int(str(part["start_time"])[:2])
            end_hr = int(str(part["end_time"])[:2])
            row = {
                "DayPartName": part["day_part_name"],
                "TotalTransactions": 0,
                "NoOfTxnServedWithin2Mins": 0,
                "NoOfTxnServedWithin7Mins": 0,
                "NoOfTxnServedMorethan7Mins": 0
            }

            for h_data in hour_summary.values():
                hr = int(h_data["Hourly"])
                if is_hour_in_day_part(hr, start_hr, end_hr):
                    row["TotalTransactions"] += h_data["TotalTransactions"]
                    row["NoOfTxnServedWithin2Mins"] += h_data["NoOfTxnServedWithin2Mins"]
                    row["NoOfTxnServedWithin7Mins"] += h_data["NoOfTxnServedWithin7Mins"]
                    row["NoOfTxnServedMorethan7Mins"] += h_data["NoOfTxnServedMorethan7Mins"]

            # Add percentages
            total = row["TotalTransactions"]
            row["<2MinutePercentService"] = safe_percent(row["NoOfTxnServedWithin2Mins"], total)
            row["<7MinutePercentService"] = safe_percent(row["NoOfTxnServedWithin7Mins"], total)
            row["OrderDeliveredPercentWithin7Minutes"] = safe_percent(row["NoOfTxnServedWithin7Mins"], total)
            row["OrderDeliveredPercentBeyond7Minutes"] = safe_percent(row["NoOfTxnServedMorethan7Mins"], total)

            day_part_summary.append(row)

        # ----- HOUR-WISE SUMMARY -----
        hour_numeric = func.extract('hour', TransactionHeader.billing_start_time).label("hourly")
        # Use the same logic as day part summary for consistency
        sos_case_expr = case(
            (time_to_serve <= 120, literal_column("'Within2'")),
            (time_to_serve <= 300, literal_column("'Within5'")),
            (time_to_serve <= 420, literal_column("'Within7'")),
            (time_to_serve <= 600, literal_column("'Within10'")),
            (time_to_serve > 600, literal_column("'Morethan10'")),
        ).label("sos_category")

        hour_stmt = (
            select(
                hour_numeric,
                func.count(TransactionHeader.transaction_number).label("total_txns"),
                func.sum(case((sos_case_expr == literal_column("'Within2'"), 1), else_=0)).label("within_2"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within2'"), literal_column("'Within5'")]), 1), else_=0)).label("within_5"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within2'"), literal_column("'Within5'"), literal_column("'Within7'")]), 1), else_=0)).label("within_7"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within10'"), literal_column("'Morethan10'")]), 1), else_=0)).label("morethan_7"),
                func.sum(case((sos_case_expr == literal_column("'Morethan10'"), 1), else_=0)).label("morethan_10"),
            )
            .select_from(TransactionHeader)
            .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
            .where(
                TransactionHeader.billing_start_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == 'SALES'
            )
            .group_by(hour_numeric)
            .order_by(hour_numeric)
        )

        hour_result = await db.execute(hour_stmt)
        hour_data = hour_result.all()

        # Create a dictionary for hours with data
        hour_data_dict = {}
        for row in hour_data:
            hour, total, w2, w5, w7, m7, m10 = row
            hour_data_dict[int(hour)] = {
                "total": int(total),
                "w2": w2,
                "w5": w5,
                "w7": w7,
                "m7": m7,
                "m10": m10
            }

        # Generate all 24 hours (0-23)
        hourwise_summary = []
        for hour in range(24):
            if hour in hour_data_dict:
                data = hour_data_dict[hour]
                total = data["total"]
                w2 = data["w2"]
                w5 = data["w5"]
                w7 = data["w7"]
                m7 = data["m7"]
                m10 = data["m10"]
            else:
                # No data for this hour, set all to 0
                total = 0
                w2 = w5 = w7 = m7 = m10 = 0

            hourwise_summary.append({
                "Hour": f"{hour}:00",
                "TotalTransactions": total,
                "NoOfTxnServedWithin2Mins": w2,
                "NoOfTxnServedWithin7Mins": w7,
                "NoOfTxnServedMorethan7Mins": m7,
                "<2MinutePercentService": safe_percent(w2, total),
                "<7MinutePercentService": safe_percent(w7, total),
                "OrderDeliveredPercentWithin7Minutes": safe_percent(w7, total),
                "OrderDeliveredPercentBeyond7Minutes": safe_percent(m7, total),
            })

        # ----- STORE-WISE SUMMARY -----
        store_stmt = (
            select(
                StoreMaster.store_name,
                StoreMaster.store_code,
                func.count(TransactionHeader.transaction_number).label("total_txns"),
                func.sum(case((sos_case_expr == literal_column("'Within2'"), 1), else_=0)).label("within_2"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within2'"), literal_column("'Within5'")]), 1), else_=0)).label("within_5"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within2'"), literal_column("'Within5'"), literal_column("'Within7'")]), 1), else_=0)).label("within_7"),
                func.sum(case((sos_case_expr.in_([literal_column("'Within10'"), literal_column("'Morethan10'")]), 1), else_=0)).label("morethan_7"),
                func.sum(case((sos_case_expr == literal_column("'Morethan10'"), 1), else_=0)).label("morethan_10"),
            )
            .select_from(TransactionHeader)
            .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
            .join(StoreMaster, TransactionHeader.store_code == StoreMaster.store_code)
            .where(
                TransactionHeader.billing_start_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == 'SALES'
            )
            .group_by(StoreMaster.store_name, StoreMaster.store_code)
            .order_by(StoreMaster.store_name)
        )

        store_result = await db.execute(store_stmt)
        store_data = store_result.all()

        storewise_summary = []
        for idx, row in enumerate(store_data, start=1):
            store_name, sap_code, total, w2, w5, w7, m7, m10 = row
            storewise_summary.append({
                "SrNo": idx,
                "StoreName": store_name,
                "SAPCode": sap_code,
                "TotalTransactions": int(total),
                "NoOfTxnServedWithin2Mins": w2,
                "NoOfTxnServedWithin7Mins": w7,
                "NoOfTxnServedMorethan7Mins": m7,
                "<2MinutePercentService": safe_percent(w2, total),
                "<7MinutePercentService": safe_percent(w7, total),
                "OrderDeliveredPercentWithin7Minutes": safe_percent(w7, total),
                "OrderDeliveredPercentBeyond7Minutes": safe_percent(m7, total),
            })

        # ----- Final JSON Response -----
        return {
            "day_part_summary": day_part_summary,
            "hour_wise_summary": hourwise_summary,
            "store_wise_summary": storewise_summary
        }
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"{str(e)}")


@router.post(
    "/get-all-transactions",
    summary="List/search transactions by filters for THIS device only",
)
async def get_all_transactions(
    filters: TransactionFilter,
    search: Optional[str] = Query(None, description="Search in bill_no or receipt_no"),
    db: AsyncSession = Depends(get_app_db),
    request: Request = None,
):
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    mac_id = request.headers.get("Mac-Id")
    if mac_id is None:
        raise HTTPException(400, detail="Missing Mac-Id header")

    # ── Build non-refundable tender list ──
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

    # ── Payment aggregation sub-query ──
    EXCLUDE = "%change returned%"

    # CHANGED: build tender_display_name from TenderMaster per TL (use tender_name when posting_grouping == "0", else use posting_grouping)
    tender_display_name = case(
        (
            and_(
                TenderMaster.tender_sub_grouping.isnot(None),
                TenderMaster.tender_sub_grouping != "0",
                TenderMaster.tender_sub_grouping != ""
            ),
            TenderMaster.tender_sub_grouping
        ),
        else_=TenderMaster.tender_name
    ) 

    # CHANGED: fall back to TransactionPaymentEntry.tender_name when outer join yields NULL
    tender_display_final = func.coalesce(tender_display_name, TransactionPaymentEntry.tender_name)

    pay_sub = (
        select(
            TransactionPaymentEntry.unique_number.label("txn_id"),
            func.count(distinct(tender_display_final)).label("cnt"),  
            func.min(tender_display_final).label("single_name"),
            func.string_agg(
                tender_display_final,
                literal_column("', '"),
            ).label("all_names"), 
        )
        .select_from(
            TransactionPaymentEntry.__table__.outerjoin(
                TenderMaster,
                and_(
                    TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
                    TenderMaster.store_code == TransactionPaymentEntry.store_code,
                ),
            )
        )
        .where(~func.lower(tender_display_final).ilike(EXCLUDE))  
        .group_by(TransactionPaymentEntry.unique_number)
        .subquery()
    )

    payment_mode_col = case(
        (pay_sub.c.cnt == 1, pay_sub.c.single_name),
        (pay_sub.c.cnt > 1, pay_sub.c.all_names),
    )

    # ── Collect filters ──
    conditions = [TransactionHeader.status != "voided"]

    # Date filter
    if filters.start_date and filters.end_date:
        conditions.append(
            TransactionHeader.billing_start_date.between(filters.start_date, filters.end_date)
        )
    else:
        conditions.append(TransactionHeader.billing_start_date == billing_date)

    # Search filter (query param only)
    if search:
        search_lower = f"{search.lower()}%"
        conditions.append(
            or_(
                func.lower(TransactionHeader.bill_no).ilike(search_lower),
                func.lower(TransactionHeader.receipt_no).ilike(search_lower),
            )
        )

    # Other filters (from body)
    if filters.bill_no:
        conditions.append(TransactionHeader.bill_no.ilike(f"%{filters.bill_no}%"))
    if filters.receipt_no:
        conditions.append(TransactionHeader.receipt_no.ilike(f"%{filters.receipt_no}%"))
    if filters.transaction_no:
        conditions.append(TransactionHeader.transaction_number.ilike(f"%{filters.transaction_no}%"))

    if filters.channel and len(filters.channel) > 0:
        conditions.append(TransactionHeader.channel.in_(filters.channel))

    if filters.payment_mode and len(filters.payment_mode) > 0:
        pm_lower = [pm.lower() for pm in filters.payment_mode]
        if "multi" in pm_lower:
            conditions.append(pay_sub.c.cnt > 1)
        else:
            pm_conditions = [
                func.lower(pay_sub.c.all_names).ilike(f"%{pm}%") for pm in pm_lower
            ]
            conditions.append(or_(*pm_conditions))

    # ── Base statement ──
    base_stmt = (
        select(TransactionHeader, payment_mode_col.label("payment_mode"))
        .join(pay_sub, pay_sub.c.txn_id == TransactionHeader.transaction_number, isouter=True)
        .where(and_(*conditions))
    )

    # ── Gather filter-key values BEFORE pagination ──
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
            norm = normalise_payment_mode(pm)
            if not norm:
                continue
            for name in (n.strip() for n in norm.split(",")):
                if name:
                    pay_modes.add(name)

    # ── Pagination count ──
    total = (
        await db.execute(select(func.count()).select_from(base_stmt.subquery()))
    ).scalar_one()

    # ── Apply pagination ──
    offset = (filters.page - 1) * filters.page_size
    paged_stmt = (
        base_stmt.order_by(
            TransactionHeader.billing_end_date.desc(),
            TransactionHeader.billing_end_time.desc(),
        )
        .offset(offset)
        .limit(filters.page_size)
    )
    rows = await db.execute(paged_stmt)

    logging.basicConfig(level=logging.DEBUG)
    today = datetime.now(pytz.timezone("Asia/Kolkata")).date()

    # Refunded receipts
    refunded_pairs_rows = await db.execute(
        select(
            TransactionHeader.retrieved_from_receipt_number,
            TransactionHeader.billing_end_date,
        ).where(
            TransactionHeader.is_refund == True,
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

        checks: dict[str, bool] = {
            "same_day": hdr.billing_end_date == billing_date,
            "status_sales": hdr.status.lower() == "sales",
            "has_payment": hdr.payment is not None and hdr.payment > 0,
            "not_already_refunded": key not in already_refunded,
            "not_non_refundable_tender": hdr.transaction_number not in non_refundable_numbers,
            "not_refund_receipt": not (
                hdr.retrieved_from_receipt_number is not None and hdr.is_refund
            ),
        }

        is_refundable = all(checks.values())

        dto["refund_reason"] = "" if is_refundable else ", ".join([n for n, ok in checks.items() if not ok])
        dto["is_refundable"] = is_refundable
        results.append(dto)

        logging.debug(
            "Txn %s refundability=%s | failures=%s",
            hdr.transaction_number,
            is_refundable,
            dto["refund_reason"] or "None",
        )

    total_pages = (total + filters.page_size - 1) // filters.page_size

    result = await db.execute(
        select(StoreChannelMaster.channel_code)
        .where(StoreChannelMaster.active_in_store == 1)
    )
    store_channels = result.scalars().all()

    result_tender = await db.execute(
        select(TenderMaster.tender_name).where(
            TenderMaster.active_on_pos == 1,
            TenderMaster.tender_name.notin_(["Emp Meal", "Gift Card Value Design", "Gift Card"])
        )
    )
    result_tender_list = result_tender.scalars().all()

    return {
        "data": results,
        "total": total,
        "page": filters.page,
        "page_size": filters.page_size,
        "total_pages": total_pages,
        "has_next": filters.page < total_pages,
        "filter_keys": [
            {"channel": store_channels},
            {"payment_mode": result_tender_list},
        ],
    }


@router.get(
    "/get-transaction-order-summary",
    summary="Ordered POS objects (items / deals / add-ons) for one transaction",
)
async def get_transaction_order_summary(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
):
    # 1️⃣  fetch raw rows ---------------------------------------------------
    stmt = (
        select(TransactionSalesEntry)
        .where(
            TransactionSalesEntry.unique_number == transaction_no,
            TransactionSalesEntry.status == "sales",
        )
        .order_by(TransactionSalesEntry.line_no, TransactionSalesEntry.time)
    )
    rows = (await db.execute(stmt)).scalars().all()

    if not rows:
        raise HTTPException(404, detail="No sales entries found")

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

    # 🔍  PRE-FETCH descriptions for all deal_nos  ───────────────────────────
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

        # NEW: sum of round_gross_amount from constituent items
        total_round_gross = sum(
            Decimal(str(di.get("round_gross_amount") or 0)) for di in deal_items
        ).quantize(Decimal("0.01"), ROUND_HALF_UP)

        header = {
            "deal_no": deal_no,
            "deal_line_no": deal_line_no,
            "deal_description": deal_desc_map.get(deal_no),
            "round_gross_amount": float(total_round_gross),
            "items": deal_items,  # nested rows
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

    # 4️⃣  initial sort (same as DB but safer if mixed) ---------------------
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

                # find first parent slot
                for j, chk in enumerate(all_objects):
                    if chk.get("line_no") == parent and chk["_type"] in {
                        "item",
                        "deal",
                    }:
                        insert_pos = j + 1
                        # skip siblings already parked there
                        while insert_pos < len(all_objects) and str(
                            all_objects[insert_pos].get("add_on_line_no")
                        ) == str(parent):
                            insert_pos += 1
                        break

                # move if parent lies above current position
                if insert_pos is not None and insert_pos < i:
                    moved = all_objects.pop(i)
                    all_objects.insert(insert_pos, moved)
                    continue  # re-evaluate current index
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

    # 7️⃣  cleanup helper key and return ------------------------------------
    for o in all_objects:
        o.pop("_type", None)

    bill_no = rows[0].bill_no if rows else None
    channel = rows[0].channel if rows else None

    return {
        "summary": jsonable_encoder(all_objects),
        "bill_no": bill_no,
        "channel": channel
    }

async def process_checkwise_tenderwise(unique_number: str, db: AsyncSession, is_employee_meal: bool = False):
    # Step 1: Fetch header info
    header_data = await db.execute(
        select(
            TransactionHeader.receipt_no,
            TransactionHeader.store_code,
            StoreMaster.delivery_charge_item,
            StoreMaster.add_hope_charge_item,
            StoreMaster.packaging_charge_item,
        )
        .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
        .where(TransactionHeader.transaction_number == unique_number)
    )
    header_row = header_data.first()

    if not header_row:
        return []  # no data, simply return empty

    # Delete any prior CheckWiseTenderWise entries for this unique_number to ensure idempotency.
    await db.execute(
        delete(CheckWiseTenderWise).where(CheckWiseTenderWise.unique_number == unique_number)
    )
    await db.flush()

    receipt_no, store_code, delivery_charge, add_hope_charge, packaging_charge = header_row
    charge_items = [i for i in (delivery_charge, add_hope_charge, packaging_charge) if i]

    # Step 2: Restaurant handling charges
    # <-- minimal change: avoid .in_([]) by guarding when charge_items is empty
    if charge_items:
        resturant_handling_charges = (
            await db.scalar(
                select(func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0))
                .where(
                    TransactionSalesEntry.unique_number == unique_number,
                    TransactionSalesEntry.item_code.in_(charge_items),
                    func.upper(TransactionSalesEntry.status) == "SALES"
                )
            )
        ) or Decimal("0")
    else:
        resturant_handling_charges = Decimal("0")

    # DeliveryCharges (SQL used packaging charge item — replicating that logic)
    if packaging_charge:
        delivery_charge_subq = select(
            func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0)
        ).where(
            TransactionSalesEntry.unique_number == unique_number,
            TransactionSalesEntry.item_code == packaging_charge,
            func.upper(TransactionSalesEntry.status) == "SALES"
        ).scalar_subquery()
    else:
        delivery_charge_subq = select(literal(0)).scalar_subquery()


    # Birthday coupon
    birthday_coupon = await db.scalar(
        select(CouponMaster.coupon_no)
        .where(
            CouponMaster.issued_unique_no == unique_number,
            func.upper(CouponMaster.coupon_description) == "ADVANCE COUPON"
        )
        .limit(1)
    )

    # <-- minimal change: correctly fallback to redemption coupon and default to empty string
    if not birthday_coupon:
        birthday_coupon = await db.scalar(
            select(CouponMaster.coupon_no)
            .where(
                CouponMaster.redemption_unique_number == unique_number,
                func.upper(CouponMaster.coupon_description) == "ADVANCE COUPON"
            )
            .limit(1)
        ) or ""

    # Use a SQL literal separator to avoid NVARCHAR(MAX) param issue.
    discount_coupons_subq = select(
        func.coalesce(
            func.left(
                func.string_agg(
                    TransactionDiscountRecords.discount_description,
                    literal_column("N' | '")   # SQL literal separator
                ),
                150
            ),
            ""
        )
    ).where(
        TransactionDiscountRecords.unique_number == unique_number,
        TransactionDiscountRecords.discount_amount != 0
    ).scalar_subquery()

    # GiftCard amount (items whose category is 'Gift Card' and active)
    giftcard_subq = select(
        func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0)
    ).where(
        TransactionSalesEntry.unique_number == unique_number,
        TransactionSalesEntry.item_code.in_(
            select(ItemMaster.item_no).where(
                ItemMaster.item_category_code == "Gift Card",
                ItemMaster.active == 1
            )
        ),
        func.upper(TransactionSalesEntry.status) == "SALES"
    ).scalar_subquery()

    # Step 3: Aggregates
    cgst_subq = select(func.coalesce(func.sum(TransactionSalesEntry.cgst_amount), 0)).where(
        TransactionSalesEntry.unique_number == unique_number,
        func.upper(TransactionSalesEntry.status) == "SALES"
    ).scalar_subquery()

    sgst_subq = select(func.coalesce(func.sum(TransactionSalesEntry.sgst_amount), 0)).where(
        TransactionSalesEntry.unique_number == unique_number,
        func.upper(TransactionSalesEntry.status) == "SALES"
    ).scalar_subquery()

    advance_subq = select(
        func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0)
    ).where(
        TransactionSalesEntry.unique_number == unique_number,
        TransactionSalesEntry.item_code.in_(
            select(ItemMaster.item_no).where(
                ItemMaster.item_category_code == "Advance Voucher",
                ItemMaster.active == 1
            )
        ),
        func.upper(TransactionSalesEntry.status) == "SALES"
    ).scalar_subquery()


    rounding_subq = select(func.coalesce(func.sum(TransactionSalesEntry.rounding), 0)).where(
        TransactionSalesEntry.unique_number == unique_number,
        func.upper(TransactionSalesEntry.status) == "SALES"
    ).scalar_subquery()

    # Step 4: Online order info
    order_latest = (
        select(
            OrderServStagHeader.status_message,
            OrderServStagHeader.order_id,
            OrderServStagHeader.vendor_order_id,
            OrderServStagHeader.order_class,
            OrderServStagHeader.order_date,
        )
        .where(OrderServStagHeader.external_order_id == receipt_no)
        .order_by(OrderServStagHeader.order_date.desc())
        .limit(1)
        .subquery()
    )

    online_status_subq = select(order_latest.c.status_message).scalar_subquery()
    web_order_id_subq = select(order_latest.c.order_id).scalar_subquery()
    aggregator_order_id_subq = select(order_latest.c.vendor_order_id).scalar_subquery()
    order_type_subq = select(
        case(
            (order_latest.c.order_class == "1", "Web"),
            (order_latest.c.order_class == "2", "Mobile App"),
            (order_latest.c.order_class == "3", "ZOMATO"),
            (order_latest.c.order_class == "4", "SWIGGY"),
            (order_latest.c.order_class == "5", "CallCenter"),
            (order_latest.c.order_class == "9", "Kiosk"),
            (order_latest.c.order_class == "14", "MagicPin"),
            else_="Web",
        )
    ).scalar_subquery()

    # CouponType (ADVANCE COUPON)
    coupon_type_subq = select(
        func.coalesce(func.max(CouponMaster.coupon_no), "")
    ).where(
        or_(
            CouponMaster.issued_unique_no == unique_number,
            CouponMaster.redemption_unique_number == unique_number
        ),
        func.upper(CouponMaster.coupon_description) == "ADVANCE COUPON"
    ).scalar_subquery()

    # Step 5: MFR Time
    mfr_time_subq = select(func.max(MfrOrderLogs.timestamp)).where(
        MfrOrderLogs.unique_number == unique_number
    ).scalar_subquery()

    # Refund original receipt (aliased header)
    OrigTH = aliased(TransactionHeader)
    refund_original_payment_subq = select(
        OrigTH.payment
    ).where(
        OrigTH.receipt_no == TransactionHeader.retrieved_from_receipt_number
    ).limit(1).scalar_subquery()

    # Step 6: Payment entries
    # row_number_expr = func.row_number().over(order_by=TransactionPaymentEntry.line_no).label("SerialNumber")
    row_number_expr = func.row_number().over(order_by=(TransactionPaymentEntry.unique_number, TransactionPaymentEntry.line_no)).label("SerialNumber")

    a_subq = (
        select(
            TransactionPaymentEntry.store_code,
            TransactionPaymentEntry.receipt_no,
            TransactionPaymentEntry.unique_number,
            TransactionPaymentEntry.line_no,
            TransactionPaymentEntry.tender_code,
            TransactionPaymentEntry.tender_name,
            TransactionPaymentEntry.payment.label("TenderAmount"),
            func.coalesce(TransactionPaymentEntry.rounding, 0).label("Rounding"),
            row_number_expr,
        )
        .where(
            TransactionPaymentEntry.unique_number == unique_number,
            func.upper(TransactionPaymentEntry.status) == "SALES")
        .subquery()
    )

    # --- Minimal change: coalesce SerialNumber to 1 if NULL (header-only case) ---
    SerialNumber_coalesced = func.coalesce(a_subq.c.SerialNumber, literal(1))

    # Step 7: Main statement
    stmt = (
        select(
            func.coalesce(a_subq.c.store_code, TransactionHeader.store_code).label("store_code"),
            StoreMaster.store_name,
            TransactionHeader.transaction_number.label("unique_number"),
            TransactionHeader.pos_terminal_no,
            func.coalesce(a_subq.c.receipt_no, TransactionHeader.receipt_no).label("receipt_no"),
            TransactionHeader.bill_no,
            TransactionHeader.billing_end_date,
            TransactionHeader.billing_start_time,
            TransactionHeader.billing_end_time,
            TransactionHeader.channel,
            TransactionHeader.employee_code,
            # use SerialNumber_coalesced in each case check (minimal change)
            case(
                ((SerialNumber_coalesced == 1), TransactionHeader.total_net_amount + TransactionHeader.total_discount_amount - resturant_handling_charges),
                else_=0,
            ).label("gross_amount"),
            case(
                ((SerialNumber_coalesced == 1), TransactionHeader.total_net_amount - resturant_handling_charges),
                else_=0,
            ).label("net_amount"),
            case(
                ((SerialNumber_coalesced == 1), TransactionHeader.total_discount_amount),
                else_=0,
            ).label("discount_amount"),
            case(((SerialNumber_coalesced == 1), discount_coupons_subq), else_="").label("discount_coupons"),
            case(
                ((SerialNumber_coalesced == 1), resturant_handling_charges),
                else_=0,
            ).label("resturant_handling_charges"),
            case(((SerialNumber_coalesced == 1), delivery_charge_subq), else_=0).label("delivery_charges"),
            case(
                ((SerialNumber_coalesced == 1), TransactionHeader.total_net_amount),
                else_=0,
            ).label("total_net_amount"),
            case((SerialNumber_coalesced == 1, cgst_subq), else_=0).label("cgst_amount"),
            case((SerialNumber_coalesced == 1, sgst_subq), else_=0).label("sgst_amount"),
            case((SerialNumber_coalesced == 1, cgst_subq + sgst_subq), else_=0).label("total_tax"),
            case((SerialNumber_coalesced == 1, giftcard_subq), else_=0).label("gift_card_advance"),
            case((SerialNumber_coalesced == 1, advance_subq), else_=0).label("advance"),
            case((SerialNumber_coalesced == 1, coupon_type_subq), else_="").label("coupon_type"),
            case((SerialNumber_coalesced == 1, rounding_subq), else_=0).label("roudning_off_sales"),
            func.coalesce(a_subq.c.TenderAmount, 0).label("tender_amount"),
            func.coalesce(a_subq.c.Rounding, 0).label("rounding"),
            func.coalesce(a_subq.c.tender_code, "").label("tender_code"),
            func.coalesce(a_subq.c.tender_name, "").label("tender_name"),
            func.coalesce(PlutusTransactionResponse.approval_code, "").label("auth_code"),
            literal(1 if is_employee_meal else 0).label("employee_meal"),
            func.coalesce(online_status_subq, "").label("online_order_status"),
            func.coalesce(web_order_id_subq, "").label("web_order_id"),
            func.coalesce(aggregator_order_id_subq, "").label("aggregator_order_id"),
            func.coalesce(mfr_time_subq, datetime(1900, 1, 1)).label("mfr_time"),
            TransactionHeader.billing_end_time.label("oreder_disptached_time"),
            TransactionHeader.employee_code.label("check_dispatcher_id"),
            func.coalesce(order_type_subq, "").label("order_type"),
            case((TransactionHeader.is_refund == True, TransactionHeader.retrieved_from_receipt_number), else_="").label("refund_original_receipt_no"),
            case((TransactionHeader.is_refund == True, refund_original_payment_subq), else_=0).label("refund_original_receipt_payment_amt"),
            case((TransactionHeader.status == "voided", TransactionHeader.billing_end_time), else_="").label("void_time"),
            case((TransactionHeader.status == "voided", TransactionHeader.manager_code), else_="").label("void_mod_id"),
            case(
                (TransactionHeader.is_refund == 1, "Refund"),
                else_=func.upper(TransactionHeader.status)
            ).label("status"),
            # include original SerialNumber too (optional) if you want to inspect it:
            a_subq.c.SerialNumber.label("SerialNumber"),
        )
        .select_from(TransactionHeader)
        .outerjoin(a_subq, a_subq.c.unique_number == TransactionHeader.transaction_number)
        .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
        .outerjoin(
            PlutusTransactionResponse,
            and_(a_subq.c.unique_number == PlutusTransactionResponse.tracking_id,
                 a_subq.c.line_no == PlutusTransactionResponse.line_no),
        )
        .where(TransactionHeader.transaction_number == unique_number)
    )

    result = await db.execute(stmt)
    rows = [dict(row._mapping) for row in result] or []

    for row in rows:
        # normalize possible key names (some queries return "line_no" or "Line No_" etc.)

        row.pop("SerialNumber", None)
        db.add(CheckWiseTenderWise(**row))

    #     existing = await db.scalar(
    #         select(CheckWiseTenderWise).where(
    #             CheckWiseTenderWise.unique_number == row.get("unique_number"),
    #             CheckWiseTenderWise.receipt_no == row.get("receipt_no"),
    #             CheckWiseTenderWise.tender_code == row.get("tender_code"),
    #             CheckWiseTenderWise.tender_amount == row.get("tender_amount"),
    #             # add line_no to uniquely identify this payment row
    #             # TransactionPaymentEntry.line_no == line_no,
    #         )
    #     )

    #     if existing:
    #         for field, value in row.items():
    #             if hasattr(existing, field):
    #                 setattr(existing, field, value)
    #     else:
    #         # drop SerialNumber before inserting
    #         row.pop("SerialNumber", None)
    #         db.add(CheckWiseTenderWise(**row))


    await db.commit()
    return rows

@router.post("/get-checkwise-tenderwise/", response_model=List[Dict[str, Any]])
async def get_checkwise_tenderwise_api(
    unique_number: str,
    db: AsyncSession = Depends(get_app_db),
):
    return await process_checkwise_tenderwise(unique_number, db)

# #=========================Dhanvantari/21-08-2025================

@router.get("/get-refund/")
async def get_refund(
    start_date: date = Query(..., description="Refund start date (YYYY-MM-DD)"),
    end_date: date = Query(..., description="Refund end date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db)
) -> Any:
    """
    Fetch refund transactions with:
    - Item details
    - Deal info
    - Reason text
    - Cashier and Manager names
    """
    try:
        from sqlalchemy.orm import aliased

        # Aliases for clarity
        OriginalHeader = aliased(TransactionHeader)
        OriginalSalesEntry = aliased(TransactionSalesEntry)
        Cashier = aliased(UserMaster)
        Manager = aliased(UserMaster)

        # Subquery: Get all refund transactions with sales items
        sub_a = (
            select(
                TransactionHeader.transaction_number.label("unique_number"),
                TransactionHeader.store_code,
                TransactionHeader.channel,
                TransactionHeader.retrieved_from_receipt_number.label("original_receipt_no"),
                TransactionHeader.receipt_no.label("refunded_receipt_no"),
                TransactionHeader.bill_no.label("refunded_bill_no"),
                TransactionHeader.billing_end_date.label("refund_billing_date"),
                TransactionHeader.billing_end_time.label("refund_billing_time"),
                TransactionHeader.employee_code,
                TransactionHeader.manager_code,
                TransactionHeader.mobile_number,
                TransactionSalesEntry.line_no.label("refund_line_no"),  # IMPORTANT: Added line_no
                TransactionSalesEntry.item_code,
                TransactionSalesEntry.item_description,
                TransactionSalesEntry.item_quantity,
                TransactionSalesEntry.total_amount,
                func.coalesce(TransactionSalesEntry.deal_no, "").label("deal_no"),
                func.coalesce(TransactionSalesEntry.deal_line_no, "").label("deal_line_no"),
            )
            .select_from(TransactionHeader)
            .join(
                TransactionSalesEntry,
                TransactionHeader.transaction_number == TransactionSalesEntry.unique_number,
                isouter=False
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date, end_date),
                TransactionHeader.is_refund == "1",
                func.upper(func.coalesce(TransactionSalesEntry.status, "")) != "VOIDED"
            )
        ).subquery("a")

        # Main query: Join refund data with original transaction data
        stmt = (
            select(
                sub_a.c.unique_number,
                sub_a.c.store_code,
                StoreMaster.store_name,
                sub_a.c.channel,
                sub_a.c.original_receipt_no,
                sub_a.c.refunded_receipt_no,
                sub_a.c.refunded_bill_no,
                sub_a.c.refund_billing_date,
                sub_a.c.refund_billing_time,
                sub_a.c.item_code,
                sub_a.c.item_description,
                sub_a.c.item_quantity,
                sub_a.c.total_amount,
                sub_a.c.deal_no,
                sub_a.c.deal_line_no,
                OriginalSalesEntry.bill_no.label("original_bill_no"),
                OriginalSalesEntry.billing_end_date.label("original_bill_date"),
                OriginalHeader.billing_end_time.label("original_receipt_time"),
                OriginalSalesEntry.total_amount.label("original_item_amount"),
                DealHeader.deal_description,
                sub_a.c.employee_code,
                Cashier.user_name.label("cashier_name"),
                sub_a.c.manager_code,
                Manager.user_name.label("manager_name"),
                sub_a.c.mobile_number
            )
            # Join to get original transaction header
            .join(
                OriginalHeader,
                and_(
                    func.trim(OriginalHeader.receipt_no) == func.trim(sub_a.c.original_receipt_no),
                    func.trim(OriginalHeader.store_code) == func.trim(sub_a.c.store_code)
                ),
                isouter=True
            )
            # *** KEY FIX: Join using line_no for one-to-one matching ***
            .join(
                OriginalSalesEntry,
                and_(
                    OriginalHeader.transaction_number == OriginalSalesEntry.unique_number,
                    # Match by line_no to get exact one-to-one correspondence
                    OriginalSalesEntry.line_no == sub_a.c.refund_line_no,
                    func.upper(func.coalesce(OriginalSalesEntry.status, "")) != "VOIDED"
                ),
                isouter=True
            )
            # Join deal header for deal description
            .join(
                DealHeader, 
                sub_a.c.deal_no == DealHeader.deal_no, 
                isouter=True
            )
            # Join cashier and manager user details
            .join(
                Cashier, 
                Cashier.user_id == sub_a.c.employee_code, 
                isouter=True
            )
            .join(
                Manager, 
                Manager.user_id == sub_a.c.manager_code, 
                isouter=True
            )
            # Join store master
            .join(
                StoreMaster, 
                StoreMaster.store_code == sub_a.c.store_code, 
                isouter=True
            )
        )

        # Execute the query
        result = await db.execute(stmt)
        rows = result.fetchall()

        data = []
        for row in rows:
            # Fetch refund reason for each transaction
            reason_stmt = (
                select(TransactionReasonLog.reason_text)
                .where(
                    TransactionReasonLog.type == "Refund",
                    TransactionReasonLog.unique_number == row.unique_number
                )
                .order_by(TransactionReasonLog.reason_text.desc())
                .limit(1)
            )
            reason_res = await db.execute(reason_stmt)
            reason_code = reason_res.scalar() or ""

            data.append({
                "TypeOfAdjustment": "Refund",
                "StoreCode": row.store_code,
                "StoreName": row.store_name,
                "Channel": row.channel,
                "OriginalReceiptNo": row.original_receipt_no,
                "OriginalCheckNo": row.original_bill_no,
                "RefundedReceiptNo": row.refunded_receipt_no,
                "RefundedCheckNo": row.refunded_bill_no,
                "ReasonCode": reason_code,
                "OriginalBillDate": row.original_bill_date,
                "OriginalReceiptTime": row.original_receipt_time,
                "RefundBillingTime": row.refund_billing_time,
                "DealNo": row.deal_no,
                "DealDescription": row.deal_description or "",
                "ItemCode": row.item_code,
                "ItemDescription": row.item_description,
                "RefundedQty": row.item_quantity,
                "RefundedAmount": q2(row.total_amount),
                "OriginalCheckAmount": q2(row.original_item_amount),
                "CashierID": row.employee_code,
                "CashierName": row.cashier_name,
                "ManagerID": row.manager_code,
                "ManagerName": row.manager_name,
                "MobileNumber": (
                    mask_except_last4(decrypt_data(row.mobile_number))
                    if row.mobile_number else None
                )
            })

        headers = list(data[0].keys()) if data else []

        return {
            "length": len(data),
            "header": headers,
            "data": data
        }

    except Exception as e:
        raise HTTPException(
            status_code=500, 
            detail=f"Unexpected error fetching refunds: {str(e)}"
        )



#===============================================================
@router.post("/get-checkwise-tender-summary")
async def get_checkwise_tender_summary(
    filters: TenderSummarySchema,
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # Convert query params to datetime
        start_date_obj = datetime.strptime(filters.start_date, "%Y-%m-%d")
        end_date_obj = datetime.strptime(filters.end_date, "%Y-%m-%d") + timedelta(days=1, microseconds=-1)

        # Split comma-separated params into lists
        channel = [c.strip() for c in filters.channel] if filters.channel else None
        tender_type = [t.strip() for t in filters.tender_type] if filters.tender_type else None
        status = [s.strip().upper() for s in filters.status] if filters.status else None

        # ---- Tender display name rule ----
        tender_display_name = case(
            (
                and_(
                    TenderMaster.tender_sub_grouping.isnot(None),
                    TenderMaster.tender_sub_grouping != "0",
                    TenderMaster.tender_sub_grouping != ""
                ),
                TenderMaster.tender_sub_grouping
            ),
            else_=TenderMaster.tender_name
        ).label("tender_name")

        # ---- Base query with join ----
        stmt = (
            select(
                CheckWiseTenderWise,
                tender_display_name
            )
            .select_from(
                CheckWiseTenderWise.__table__.outerjoin(
                    TenderMaster,
                    and_(
                        TenderMaster.tender_id == CheckWiseTenderWise.tender_code,
                        TenderMaster.store_code == CheckWiseTenderWise.store_code
                    )
                )
            )
            .where(CheckWiseTenderWise.billing_end_date.between(start_date_obj, end_date_obj))
        )

        # Apply filters
        if filters.channel:
            stmt = stmt.where(func.trim(CheckWiseTenderWise.channel).in_(channel))

        if filters.tender_type:
            stmt = stmt.where(
                or_(
                    CheckWiseTenderWise.tender_name.in_(tender_type),
                    CheckWiseTenderWise.tender_code.in_(tender_type)
                )
            )

        if filters.status:
            stmt = stmt.where(CheckWiseTenderWise.status.in_(status))

        # Total count with filters applied
        total_stmt = select(func.count()).select_from(stmt.subquery())
        total = await db.scalar(total_stmt)

        # if total == 0:
        #     raise HTTPException(status_code=404, detail="No tender entries found")

        # Pagination
        offset = (filters.page - 1) * ( filters.page_size or total )
        stmt = stmt.order_by(CheckWiseTenderWise.billing_end_date)

        if filters.page_size:
            stmt = stmt.offset(offset).limit(filters.page_size)
        else:
            stmt = stmt.offset(offset)

        # ---- Execute final query ----
        results = await db.execute(stmt)
        rows = results.all() or [] # each row = (CheckWiseTenderWise, tender_display_name)


        # Execute query
        # rows = (await db.execute(stmt)).scalars().all() or []
        # print(f"Fetched {len(rows)} rows for tender summary.")
        # print("rows:", rows)
        
        # if not rows:
        #     raise HTTPException(status_code=404, detail="No tender entries found")

        # tender_display_name = case(
        #     (
        #         and_(
        #             TenderMaster.tender_sub_grouping.isnot(None),
        #             TenderMaster.tender_sub_grouping == "0",
        #         ),
        #         TenderMaster.tender_name,
        #     ),
        #     else_=TenderMaster.tender_sub_grouping,
        # ).label("tender_name")

        # Change your stmt like this (add join + column)
        # stmt = (
        #     select(
        #         CheckWiseTenderWise,
        #         tender_display_name
        #     )
        #     .select_from(
        #         CheckWiseTenderWise.__table__.outerjoin(
        #             TenderMaster,
        #             and_(
        #                 TenderMaster.tender_id == CheckWiseTenderWise.tender_code,
        #                 TenderMaster.store_code == CheckWiseTenderWise.store_code
        #             )
        #         )
        #     )
        #     .where(CheckWiseTenderWise.billing_end_date.between(start_date_obj, end_date_obj))
        # )

        # Prepare response
        tender_summary = []
        total_tender_amount = sum(float(r[0].tender_amount or 0) for r in rows)

        void_mod_ids = {r[0].void_mod_id for r in rows if r[0].void_mod_id}

        manager_map = {}
        if void_mod_ids:
            user_stmt = select(UserMaster.user_id, UserMaster.user_name).where(UserMaster.user_id.in_(void_mod_ids))
            user_rows = await db.execute(user_stmt)
            manager_map = {uid: uname for uid, uname in user_rows.all()}

        for r, tender_name in rows:

            # manager_name = None
            # if r.void_mod_id:
            #     user_stmt = select(UserMaster.user_name).where(UserMaster.user_id == r.void_mod_id)
            #     user_result = await db.execute(user_stmt)
            #     manager_name = user_result.scalar()

            tender_summary.append({
                "Store Code": r.store_code,
                "Store Name": r.store_name,
                "Unique Number": r.unique_number,
                "POS Terminal No_": r.pos_terminal_no,
                "Receipt No_": r.receipt_no,
                "Bill No_": r.bill_no,
                "Billing End Date": r.billing_end_date,
                "Billing Start Time": str(r.billing_start_time),
                "Billing End Time": str(r.billing_end_time),
                "Channel": r.channel,
                "Employee Code": r.employee_code,
                "GrossAmt": r.gross_amount,
                "NetAmt": r.net_amount,
                "DiscountAmt": r.discount_amount,
                "ResturantHandlingCharges": r.resturant_handling_charges,
                "TotalNetAmt": r.total_net_amount,
                "CGST": r.cgst_amount,
                "SGST": r.sgst_amount,
                "TotalTax": r.total_tax,
                "GiftCardAdvance": r.gift_card_advance,
                "Advances": r.advance,
                "RoundingOffSales": r.roudning_off_sales,
                "TenderAmount": r.tender_amount,
                "Rounding": r.rounding,
                "Tender Name": tender_name,
                "Tender Code": r.tender_code,
                # "Tender Code": tender_display_name,
                "AuthCode": r.auth_code,
                "EmployeeMeal": r.employee_meal,
                "OnlineOrderStatus": r.online_order_status,
                "WebOrderID": r.web_order_id,
                "AggregatorOrderID": r.aggregator_order_id,
                "MFRTime": str(r.mfr_time),
                "OrderDispatchedTime": str(r.oreder_disptached_time),
                "CheckDispatcherID": r.check_dispatcher_id,
                "OrderType": r.order_type,
                "VoidTime": str(r.void_time),
                "VoidMODID": r.void_mod_id,
                "ManagerName": manager_map.get(r.void_mod_id),
                # "ManagerName": manager_name,
                "id": r.id,
                "TransStatus": r.status.upper() if r.status else None,
                "DiscountCoupons": r.discount_coupons,
                "DeliveryCharges": r.delivery_charges,
                "CouponType": r.coupon_type,
                "RefundOriginalReceiptNo": r.refund_original_receipt_no,
                "RefundOriginalReciptPaymentAmt": r.refund_original_receipt_payment_amt,
            })

        # Get filter key values (for dropdowns)
        filter_stmt = select(
            CheckWiseTenderWise.channel,
            CheckWiseTenderWise.tender_name,
            CheckWiseTenderWise.status,
        ).distinct()

        filter_rows = await db.execute(filter_stmt)
        filter_data = filter_rows.all()

        channels = sorted({row[0] for row in filter_data if row[0]})
        tender_types = sorted({row[1] for row in filter_data if row[1]})
        statuses = sorted({row[2].upper() for row in filter_data if row[2]})

        page_size_val = filters.page_size or total
        total_pages = ((total + page_size_val - 1) // page_size_val) if page_size_val > 0 else 0

        return {
            "start_date": filters.start_date,
            "end_date": filters.end_date,
            "channel": channel,
            "tender_type": tender_type,
            "status": status,
            "total": total,
            "page": filters.page,
            "page_size": filters.page_size or total,
            # "total_pages": (total + (page_size or total) - 1) // (page_size or total),
            "total_pages": total_pages,
            "total_tender_amount": total_tender_amount,
            "tenders": jsonable_encoder(tender_summary),
            "filter_keys": {
                "channels": channels,
                "tender_types": tender_types,
                "statuses": statuses,
            },
        }

    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD")


@router.get("/daily-sales-summary")
async def daily_sales_report(
    start_date: str = Query(...),
    end_date: str = Query(...),
    reason: Optional[List[str]] = Query(None),
    sub_region: Optional[List[str]] = Query(None),
    store_codes: Optional[List[str]] = Query(None, alias="store_code"),
    # cashier_id: str | None = Query(None),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d")
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d")
        start_date_only = start_date_obj.date()
        end_date_only = end_date_obj.date()

        reasons_filter = [r for r in (reason or []) if r]
        sub_regions_filter = [sr for sr in (sub_region or []) if sr]
        store_codes_filter = [sc for sc in (store_codes or []) if sc]

        store_codes_subquery = None
        if sub_regions_filter:
            store_codes_subquery = (
                select(StoreAttributes.store_code)
                .where(StoreAttributes.sub_region.in_(sub_regions_filter))
                .distinct()
            )

        reason_subquery = None
        if reasons_filter:
            reason_subquery = (
                select(TransactionReasonLog.unique_number)
                .where(TransactionReasonLog.reason_text.in_(reasons_filter))
                .distinct()
            )

        def apply_store_filters(stmt, store_column):
            conditions = []
            if store_codes_filter:
                conditions.append(store_column.in_(store_codes_filter))
            if store_codes_subquery is not None:
                conditions.append(store_column.in_(store_codes_subquery))
            if conditions:
                stmt = stmt.where(*conditions)
            return stmt

        def apply_reason_filter(stmt, unique_column):
            if reason_subquery is not None:
                stmt = stmt.where(unique_column.in_(reason_subquery))
            return stmt

        # ---------- SALES SUMMARY 
        # ---------- PAYMENT SUMMARY (use TransactionPaymentEntry.payment instead of TransactionHeader.payment) ----------
        payment_summary_stmt = (
            select(
                TransactionHeader.store_code.label("store_code"),
                func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("Total"),
            )
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionPaymentEntry.status) == "SALES"  # optional, keep parity with tender filters
            )
        )
        payment_summary_stmt = apply_store_filters(payment_summary_stmt, TransactionHeader.store_code)
        payment_summary_stmt = apply_reason_filter(payment_summary_stmt, TransactionHeader.transaction_number)
        payment_summary_stmt = payment_summary_stmt.group_by(TransactionHeader.store_code).subquery()

        # ---------- SALES SUMMARY (th_summary join cw_summary) ----------
        th_summary_stmt = (
            select(
                TransactionHeader.store_code.label("store_code"),
                (func.sum(TransactionHeader.total_discount_amount) + func.sum(TransactionHeader.total_net_amount)).label("GrossSales"),
                func.sum(TransactionHeader.total_discount_amount).label("Discount"),
                func.sum(TransactionHeader.total_net_amount).label("NetSales"),
                (func.sum(TransactionHeader.cgst_amount) + func.sum(TransactionHeader.sgst_amount)).label("TotalTax"),
                # func.coalesce(payment_summary_stmt.c.Total, 0).label("Total"),
                func.count(func.distinct(TransactionHeader.receipt_no)).label("Transactions"),
                func.round(
                    func.sum(TransactionHeader.total_net_amount) / func.nullif(func.count(func.distinct(TransactionHeader.receipt_no)), 0),
                    2
                ).label("APC"),
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES"
            )
        )
        th_summary_stmt = apply_store_filters(th_summary_stmt, TransactionHeader.store_code)
        th_summary_stmt = apply_reason_filter(th_summary_stmt, TransactionHeader.transaction_number)
        th_summary_stmt = th_summary_stmt.group_by(TransactionHeader.store_code).subquery()

        cw_summary_stmt = (
            select(
                CheckWiseTenderWise.store_code.label("store_code"),
                func.coalesce(func.sum(CheckWiseTenderWise.gift_card_advance), 0).label("GiftCardAdvance"),
                func.coalesce(func.sum(CheckWiseTenderWise.advance), 0).label("AdvanceSales"),
                func.coalesce(func.sum(CheckWiseTenderWise.roudning_off_sales), 0).label("RoundingOffSales"),
                func.coalesce(func.sum(CheckWiseTenderWise.resturant_handling_charges), 0).label("ResturantHandlingCharges"),
                func.coalesce(func.sum(CheckWiseTenderWise.rounding), 0).label("TenderRounding"),
            )
            .where(CheckWiseTenderWise.billing_end_date.between(start_date_only, end_date_only))
        )
        cw_summary_stmt = apply_store_filters(cw_summary_stmt, CheckWiseTenderWise.store_code)
        cw_summary_stmt = apply_reason_filter(cw_summary_stmt, CheckWiseTenderWise.unique_number)
        cw_summary_stmt = cw_summary_stmt.group_by(CheckWiseTenderWise.store_code).subquery()

        # ---------- FINAL JOIN (replace Total here) ----------
        sales_summary_stmt = select(
            th_summary_stmt.c.store_code.label("StoreCode"),
            (th_summary_stmt.c.GrossSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("GrossSales"),
            th_summary_stmt.c.Discount,
            (th_summary_stmt.c.NetSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("NetSales"),
            func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0).label("ResturantHandlingCharges"),
            th_summary_stmt.c.NetSales.label("TotalNetSales"),
            th_summary_stmt.c.TotalTax,
            func.coalesce(cw_summary_stmt.c.AdvanceSales, 0).label("AdvanceSales"),
            func.coalesce(cw_summary_stmt.c.GiftCardAdvance, 0).label("GiftCardAdvance"),
            func.coalesce(payment_summary_stmt.c.Total, 0).label("Total"),  # ✅ replaced here
            func.coalesce(cw_summary_stmt.c.RoundingOffSales, 0).label("RoundingOffSales"),
            func.coalesce(cw_summary_stmt.c.TenderRounding, 0).label("TenderRounding"),
            th_summary_stmt.c.Transactions,
            th_summary_stmt.c.APC,
        ).outerjoin(cw_summary_stmt, th_summary_stmt.c.store_code == cw_summary_stmt.c.store_code
        ).outerjoin(payment_summary_stmt, th_summary_stmt.c.store_code == payment_summary_stmt.c.store_code)

        res = await db.execute(sales_summary_stmt)
        sales_summary = [dict(r._mapping) for r in res.fetchall()] or []

        # ---------- TOTAL SALES & TXN ----------
        total_sales_query = (
            select(func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES"
            )
        )
        total_sales_query = apply_store_filters(total_sales_query, TransactionHeader.store_code)
        total_sales_query = apply_reason_filter(total_sales_query, TransactionHeader.transaction_number)
        total_sales_value = await db.scalar(total_sales_query)
        total_sales_value = round(float(total_sales_value or 0), 2)

        total_txn_query = (
            select(func.count(TransactionHeader.transaction_number)).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"])
            )
        )
        total_txn_query = apply_store_filters(total_txn_query, TransactionHeader.store_code)
        total_txn_query = apply_reason_filter(total_txn_query, TransactionHeader.transaction_number)
        total_txn = await db.scalar(total_txn_query)
        total_txn_count = int(total_txn or 0)
        print("total_txn_count", total_txn_count)

        # ---------- CHANNEL WISE ----------
        channel_stmt = (
            select(
                TransactionHeader.channel.label("Channel"),
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetAmt"),
                func.count(TransactionHeader.transaction_number).label("Txn")
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES"
            )
        )
        channel_stmt = apply_store_filters(channel_stmt, TransactionHeader.store_code)
        channel_stmt = apply_reason_filter(channel_stmt, TransactionHeader.transaction_number)
        channel_stmt = channel_stmt.group_by(TransactionHeader.channel).order_by(TransactionHeader.channel)
        res = await db.execute(channel_stmt)
        channel_rows = [r._mapping for r in res.fetchall()] or []

        # total_net_amt = sum(float(r["NetAmt"] or 0) for r in channel_rows)
        total_txn = sum(int(r["Txn"] or 0) for r in channel_rows)
        print("total_tx", total_txn)

        channel_wise = []
        total_net_amt = 0.0
        # total_txn = 0.0
        total_apc = 0.0
        total_sales_perc = 0.0
        total_txn_perc = 0.0

        
        for r in channel_rows:
            net_amt = float(r["NetAmt"] or 0)
            txn = int(r["Txn"] or 0)
            apc = round((net_amt / txn), 0) if txn > 0 else 0.0
            sales_perc = round((net_amt / total_sales_value) * 100, 4) if total_sales_value > 0 else 0.0
            txn_perc = round((txn / total_txn) * 100, 4) if total_txn > 0 else 0.0

            channel_wise.append({
                "Channel": r["Channel"],
                "NetAmt": net_amt,
                "Txn": txn,
                "APC": apc,
                "SalesPerc": float(format(sales_perc, ".2f")),
                "TxnPerc": float(format(txn_perc, ".2f"))
            })
            
            # Add to totals
            total_net_amt += net_amt
            # total_txn += txn
            total_apc += apc 
            total_sales_perc += sales_perc 
            total_txn_perc += txn_perc
        
        # Add total row
        channel_wise.append({
            "Channel": "TOTAL",
            "NetAmt": round(total_net_amt, 2),
            "Txn": round(total_txn, 2),
            "APC": round(total_apc, 2),
            "SalesPerc": float(format(total_sales_perc, ".2f")),
            "TxnPerc": float(format(total_txn_perc, ".2f")),
        })
        print("channel_wise", channel_wise)

        # ---------- TENDER WISE ----------
        tender_display_name = case(
            (
                and_(
                    TenderMaster.tender_sub_grouping.isnot(None),
                    TenderMaster.tender_sub_grouping != "0",
                    TenderMaster.tender_sub_grouping != ""
                ),
                TenderMaster.tender_sub_grouping
            ),
            else_=TenderMaster.tender_name
        ).label("tender_name")

        tender_stmt = (
            select(
                TransactionPaymentEntry.tender_code,
                tender_display_name,  # <-- use computed tender name
                func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("SystemSales")
            )
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
            .select_from(
                TransactionPaymentEntry.__table__.outerjoin(
                    TenderMaster,
                    and_(
                        TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
                        TenderMaster.store_code == TransactionPaymentEntry.store_code,   # ← include store code
                    )
                )
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionPaymentEntry.status) == "SALES"
            )
        )
        tender_stmt = apply_store_filters(tender_stmt, TransactionHeader.store_code)
        tender_stmt = apply_reason_filter(tender_stmt, TransactionHeader.transaction_number)
        tender_stmt = tender_stmt.group_by(
            TransactionPaymentEntry.tender_code,
            TenderMaster.tender_name,
            TenderMaster.tender_sub_grouping,
        ).order_by(TransactionPaymentEntry.tender_code)

        res = await db.execute(tender_stmt)
        tender_wise = [dict(r._mapping) for r in res.fetchall()] or []

        # ---------- CRM COUNT ----------
        crm_query = (
            select(func.count(TransactionHeader.transaction_number)).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.mobile_number.isnot(None),
                TransactionHeader.mobile_number != "",
                TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"])
            )
        )
        crm_query = apply_store_filters(crm_query, TransactionHeader.store_code)
        crm_query = apply_reason_filter(crm_query, TransactionHeader.transaction_number)
        crm_count = await db.scalar(crm_query)
        crm_count = int(crm_count or 0)
        crm_perc = round((crm_count / total_txn_count) * 100, 4) if total_txn_count > 0 else 0.0
        crm_data = [{"Count": crm_count, "TotalTxn": total_txn_count, "CRM%": crm_perc}]

        # ---------- ADJUSTMENTS ----------
        adjustments = []

        # VOID Transaction
        void_query = (
            select(
                literal("4").label("AdjustmentNumber"),
                literal("Void Transaction").label("AdjustmentType"),
                func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("Amount")
            ).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.status == "voided"
            )
        )
        void_query = apply_store_filters(void_query, TransactionHeader.store_code)
        void_query = apply_reason_filter(void_query, TransactionHeader.transaction_number)
        res = await db.execute(void_query)
        void_row = res.fetchone()
        adjustments.append(dict(void_row._mapping) if void_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Void Transaction", "CountofAdjustment": 0, "Amount": 0})

        # REFUND
        refund_query = (
            select(
                literal("5").label("AdjustmentNumber"),
                literal("Refund").label("AdjustmentType"),
                func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
                func.coalesce(func.sum(func.abs(TransactionHeader.total_net_amount)), 0).label("Amount")
            ).where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.is_refund == True
            )
        )
        refund_query = apply_store_filters(refund_query, TransactionHeader.store_code)
        refund_query = apply_reason_filter(refund_query, TransactionHeader.transaction_number)
        res = await db.execute(refund_query)
        refund_row = res.fetchone()
        adjustments.append(dict(refund_row._mapping) if refund_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Refund", "CountofAdjustment": 0, "Amount": 0})

        # ERROR CORRECT
        error_correct_query = (
            select( 
                literal("1").label("AdjustmentNumber"),
                literal("Error Correct").label("AdjustmentType"),
                func.count(TransactionSalesEntry.unique_number).label("CountofAdjustment"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(TransactionHeader, TransactionSalesEntry.unique_number == TransactionHeader.transaction_number)
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status == "voided",
                TransactionHeader.status != "voided",
                ~TransactionSalesEntry.unique_number.in_(
                    select(distinct(ManagerActionLog.unique_number)).where(
                        ManagerActionLog.reason.ilike("Void Line%"),
                        ManagerActionLog.login_date.between(start_date_only, end_date_only)
                    )
                )
            )
        )
        error_correct_query = apply_store_filters(error_correct_query, TransactionHeader.store_code)
        error_correct_query = apply_reason_filter(error_correct_query, TransactionSalesEntry.unique_number)
        res = await db.execute(error_correct_query)
        error_correct_row = res.fetchone()
        adjustments.append(dict(error_correct_row._mapping) if error_correct_row is not None else {"AdjustmentNumber": "1", "AdjustmentType": "ErrorCorrect", "CountofAdjustment": 0, "Amount": 0})

        # VOIDS (Voids via Manager Action Log)
        manager_void_query = (
            select(
                literal("2").label("AdjustmentNumber"),
                literal("Manager Void Line").label("AdjustmentType"),
                func.count(ManagerActionLog.unique_number).label("CountofAdjustment"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(TransactionHeader, ManagerActionLog.unique_number == TransactionHeader.transaction_number)
            .outerjoin(
                TransactionSalesEntry,
                and_(
                    ManagerActionLog.unique_number == TransactionSalesEntry.unique_number,
                    ManagerActionLog.line_no == TransactionSalesEntry.line_no
                )
            )
            .where(
                ManagerActionLog.reason.ilike("Void Line%"),
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                TransactionHeader.status != "voided"
            )
        )
        manager_void_query = apply_store_filters(manager_void_query, TransactionHeader.store_code)
        manager_void_query = apply_reason_filter(manager_void_query, TransactionHeader.transaction_number)
        res = await db.execute(manager_void_query)
        void_lines_row = res.fetchone()
        adjustments.append(dict(void_lines_row._mapping) if void_lines_row is not None else {"AdjustmentNumber": "2", "AdjustmentType": "Voids", "CountofAdjustment": 0, "Amount": 0})

        adjustments.sort(key=lambda x: int(x.get("AdjustmentNumber", 0)))

        # ---------- DELIVERY SALES ----------
        delivery_stmt = (
            select(
                literal("DeliverySalesBreakup").label("DailySalesReportType"),
                case(
                    (DispatcherChannelMapping.channel_id == "1", "Web"),
                    (DispatcherChannelMapping.channel_id == "2", "Mobile App"),
                    (DispatcherChannelMapping.channel_id == "3", "ZOMATO"),
                    (DispatcherChannelMapping.channel_id == "4", "SWIGGY"),
                    (DispatcherChannelMapping.channel_id == "5", "CallCenter"),
                    (DispatcherChannelMapping.channel_id == "9", "Kiosk"),
                    (DispatcherChannelMapping.channel_id == "14", "MagicPin"),
                    else_="Web"
                ).label("DeliveryType"),
                func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetSales"),
                func.count(distinct(TransactionHeader.transaction_number)).label("TxnCount"),
                func.round(
                    func.coalesce(func.sum(TransactionHeader.total_net_amount), 0) / func.nullif(func.count(distinct(TransactionHeader.transaction_number)), 0),
                    2
                ).label("APC")
            )
            .join(OrderServStagHeader, TransactionHeader.receipt_no == OrderServStagHeader.external_order_id)
            .join(DispatcherChannelMapping, DispatcherChannelMapping.channel_id == OrderServStagHeader.channel_id)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                DispatcherChannelMapping.channel_id != "9"
            )
        )
        delivery_stmt = apply_store_filters(delivery_stmt, TransactionHeader.store_code)
        delivery_stmt = apply_reason_filter(delivery_stmt, TransactionHeader.transaction_number)
        delivery_stmt = delivery_stmt.group_by(DispatcherChannelMapping.channel_id)
        res = await db.execute(delivery_stmt)
        delivery_sales = [dict(r._mapping) for r in res.fetchall()] or []

        # Calculate totals
        if delivery_sales:
            total_net_sales = sum(row['NetSales'] for row in delivery_sales)
            total_txn_count = sum(row['TxnCount'] for row in delivery_sales)
            total_apc = round(total_net_sales / total_txn_count, 2) if total_txn_count > 0 else 0

            # Add total row
            delivery_sales.append({
                'DailySalesReportType': 'DeliverySalesBreakup',
                'DeliveryType': 'Total',
                'NetSales': total_net_sales,
                'TxnCount': total_txn_count,
                'APC': total_apc
            })
        
        # ---------- END DELIVERY SALES ----------

        # ---------- MISC: Scrap sales ----------
        scrap_stmt = (
            select(
                literal("ScrapSales").label("MiscType"),
                func.count(TransactionSalesEntry.unique_number).label("CountOfTxn"),
                func.coalesce(func.sum(TransactionSalesEntry.gross_amount), 0).label("Amount")
            )
            .join(ItemMaster, TransactionSalesEntry.item_code == ItemMaster.item_no)
            .where(
                ItemMaster.pos_menu_category.ilike("%Scrap%"),
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status != "voided"
            )
        )
        scrap_stmt = apply_store_filters(scrap_stmt, TransactionSalesEntry.store_code)
        scrap_stmt = apply_reason_filter(scrap_stmt, TransactionSalesEntry.unique_number)
        res = await db.execute(scrap_stmt)
        scrap_rows = [dict(r._mapping) for r in res.fetchall()] or []

        emp_meal_stmt = (
            select(
                literal("EmployeeMeal").label("MiscType"),
                # TransactionSalesEntry.deal_no.label("ItemCode"),
                # func.min(DealHeader.deal_description).label("ItemDescription"), 
                # DealHeader.deal_description.label("ItemDescription"),
                func.count(func.distinct(EmployeeMeal.unique_number)).label("CountOfTxn"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .join(
                EmployeeMeal,
                and_(
                    TransactionSalesEntry.deal_no == EmployeeMeal.deal_no,                 # match deal
                    TransactionSalesEntry.unique_number == EmployeeMeal.unique_number    # match the same txn
                )
            )
            .join(DealHeader, EmployeeMeal.deal_no == DealHeader.deal_no)
            .where(
                # ItemMaster.pos_menu_category.ilike("%Employee Meal%"),
                EmployeeMeal.billing_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.status != "voided"
            )
            # .group_by(TransactionSalesEntry.deal_no)  # <- group by
        )

        emp_meal_stmt = apply_store_filters(emp_meal_stmt, TransactionSalesEntry.store_code)
        emp_meal_stmt = apply_reason_filter(emp_meal_stmt, TransactionSalesEntry.unique_number)
        res = await db.execute(emp_meal_stmt)
        emp_meal_rows = [dict(r._mapping) for r in res.fetchall()] or []
        # print("employee meal")

        #Trans Tag
        trans_tag_stmt = (
            select(
                TransactionTagMaster.remark_description.label("MiscType"),
                func.count(func.distinct(TransactionLogs.unique_number)).label("CountOfTxn"),
                func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
            )
            .select_from(TransactionLogs)
            .join(
                TransactionSalesEntry,
                and_(
                    TransactionSalesEntry.bill_no == TransactionLogs.bill_no,
                    TransactionSalesEntry.unique_number == TransactionLogs.unique_number
                )
            )
            .join(
                TransactionTagMaster, 
                and_(
                    TransactionTagMaster.remark_description == TransactionLogs.remarks,
                    TransactionTagMaster.store_code == TransactionLogs.store_code
                )
            )
            .where(
                TransactionLogs.action_date.between(start_date_only, end_date_only),
                TransactionLogs.type == "TransTag"
            )
            .group_by(
                # TransactionTagMaster.transaction_tag_id, 
                TransactionTagMaster.remark_description
            )
        )

        trans_tag_stmt = apply_store_filters(trans_tag_stmt, TransactionLogs.store_code)
        trans_tag_stmt = apply_reason_filter(trans_tag_stmt, TransactionSalesEntry.unique_number)
        res = await db.execute(trans_tag_stmt)
        trans_tag_rows = [dict(r._mapping) for r in res.fetchall()] or []

        # Cash pull
        cashpull_stmt = (
            select(
                literal("CashPullTransactions").label("MiscType"),
                # literal("").label("ItemCode"),
                # literal("").label("ItemDescription"),
                func.count().label("CountOfTxn"),
                func.coalesce(func.sum(CashPullLog.cash_pull_amount), 0).label("Amount")
            ).where(CashPullLog.business_date.between(start_date_only, end_date_only))
        )
        res = await db.execute(cashpull_stmt)
        cashpull_row = res.fetchone()
        cashpull_row = dict(cashpull_row._mapping) if cashpull_row is not None else {"MiscType": "CashPullTransactions", "ItemCode": "", "ItemDescription": "", "CountOfTxn": 0, "Amount": 0}

        cash_drawer_query = (
            select(func.count())
            .select_from(TransactionLogs)
            .where(
                and_(
                    TransactionLogs.type == "Open Till",
                    TransactionLogs.action_date.between(start_date_only, end_date_only)
                )
            )
        )

        cash_drawer_query = apply_store_filters(cash_drawer_query, TransactionLogs.store_code)
        cash_drawer_query = apply_reason_filter(cash_drawer_query, TransactionLogs.unique_number)
        cash_drawer_result = await db.execute(cash_drawer_query)
        cash_drawer_open_count = cash_drawer_result.scalar() or 0

        cash_drawer_row = {
            "MiscType": "Cash Drawer Open Count",
            "CountOfTxn": cash_drawer_open_count,
            "Amount": 0
        }

        misc = scrap_rows + [cashpull_row] + emp_meal_rows + trans_tag_rows + [cash_drawer_row]

        # ---------- INCENTIVE DRIVER SUMMARY ----------

        # Subquery: total net amount for the date range and SALES status
        total_net_stmt = (
            select(func.sum(TransactionSalesEntry.net_amount))
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
            )
        )
        total_net_stmt = apply_store_filters(total_net_stmt, TransactionSalesEntry.store_code)
        total_net_stmt = apply_reason_filter(total_net_stmt, TransactionSalesEntry.unique_number)
        total_net_subq = total_net_stmt.scalar_subquery()

        # Step 1: Get deal-based items (one row per deal instance)
        deal_items_stmt = (
            select(
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.deal_no,
                TransactionSalesEntry.deal_line_no,
                func.max(TransactionSalesEntry.item_quantity).label("quantity"),
                func.max(IncentiveDriverMaster.item_category).label("item_category"),
            )
            .join(
                IncentiveDriverMaster,
                and_(
                    TransactionSalesEntry.deal_no == IncentiveDriverMaster.deal_no,
                    TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
                    IncentiveDriverMaster.deal_no.isnot(None),
                    IncentiveDriverMaster.deal_no != "",
                ),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                TransactionSalesEntry.deal_no.isnot(None),
                TransactionSalesEntry.deal_no != "",
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
            )
        )
        deal_items_stmt = apply_store_filters(deal_items_stmt, TransactionSalesEntry.store_code)
        deal_items_stmt = apply_reason_filter(deal_items_stmt, TransactionSalesEntry.unique_number)
        deal_items_subq = deal_items_stmt.group_by(
            TransactionSalesEntry.unique_number,
            TransactionSalesEntry.deal_no,
            TransactionSalesEntry.deal_line_no,
        ).subquery("deal_items")

        # Step 2: Get non-deal items (items without deal_no or with empty deal_no)
        non_deal_items_stmt = (
            select(
                TransactionSalesEntry.item_quantity.label("quantity"),
                IncentiveDriverMaster.item_category.label("item_category"),
            )
            .join(
                IncentiveDriverMaster,
                and_(
                    TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
                    or_(
                        IncentiveDriverMaster.deal_no.is_(None),
                        IncentiveDriverMaster.deal_no == "",
                    ),
                ),
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
                or_(
                    TransactionSalesEntry.deal_no.is_(None),
                    TransactionSalesEntry.deal_no == "",
                ),
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
            )
        )
        non_deal_items_stmt = apply_store_filters(non_deal_items_stmt, TransactionSalesEntry.store_code)
        non_deal_items_stmt = apply_reason_filter(non_deal_items_stmt, TransactionSalesEntry.unique_number)
        non_deal_items_subq = non_deal_items_stmt.subquery("non_deal_items")

        # Step 3: Union deal and non-deal items, then aggregate by category
        # First create the union subquery
        combined_items = union_all(
            select(
                deal_items_subq.c.quantity,
                deal_items_subq.c.item_category,
                deal_items_subq.c.unique_number,
            ),
            select(
                non_deal_items_subq.c.quantity,
                non_deal_items_subq.c.item_category,
                literal(None).label("unique_number"),
            ),
        ).subquery("combined_items")

        # Step 4: Aggregate by category with header validation
        incentive_stmt = (
            select(
                literal("Incentive Driver").label("DailySalesReportType"),
                combined_items.c.item_category.label("Category"),
                func.sum(combined_items.c.quantity).label("TotalSoldQty"),
                cast(
                    (func.sum(combined_items.c.quantity) / func.nullif(total_net_subq, 0) * 100000),
                    Numeric(16, 2),
                ).label("PLU"),
            )
            .select_from(combined_items)
            .outerjoin(
                TransactionHeader,
                combined_items.c.unique_number == TransactionHeader.transaction_number,
            )
            .where(
                or_(
                    combined_items.c.unique_number.is_(None),
                    and_(
                        func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
                        func.upper(TransactionHeader.status) == "SALES",
                    ),
                )
            )
            .group_by(combined_items.c.item_category)
            .having(func.sum(combined_items.c.quantity) > 0)
            .order_by(combined_items.c.item_category)
        )

        res = await db.execute(incentive_stmt)
        incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

        # incentive_stmt = (
        #     select(
        #         literal("Incentive Driver").label("DailySalesReportType"),
        #         IncentiveDriverMaster.item_category.label("Category"),
        #         func.sum(TransactionSalesEntry.item_quantity).label("Count"),  # ✅ sum quantity
        #         plu_expr  # ✅ keep it in select, but not in group_by
        #     )
        #     .select_from(
        #         outerjoin(IncentiveDriverMaster, TransactionSalesEntry, join_on)
        #     )
        #     .join(
        #         TransactionHeader,
        #         TransactionSalesEntry.unique_number == TransactionHeader.transaction_number
        #     )
        #     .where(
        #         func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY"]),
        #         func.upper(TransactionHeader.status) == "SALES",
        #     )
        #     .group_by(
        #         IncentiveDriverMaster.item_category  # ✅ only group by category
        #     )
        #     .order_by(IncentiveDriverMaster.item_category)
        # )

        # res = await db.execute(incentive_stmt)
        # incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

        # ---------- END INCENTIVE DRIVER SUMMARY ----------

        # ---------- Discount SUMMARY (clean + aggregated) ----------
        discount_stmt = (
            select(
                TransactionDiscountRecords.discount_description.label("Discount"),
                func.count(func.distinct(TransactionHeader.transaction_number)).label("Count"),
                func.coalesce(func.sum(TransactionHeader.total_discount_amount), 0).label("Amount"),
            )
            .select_from(TransactionDiscountRecords)
            .join(
                TransactionHeader,
                TransactionHeader.transaction_number == TransactionDiscountRecords.unique_number,
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",   # robust filter
            )
        )
        discount_stmt = apply_store_filters(discount_stmt, TransactionHeader.store_code)
        discount_stmt = apply_reason_filter(discount_stmt, TransactionHeader.transaction_number)
        discount_stmt = discount_stmt.group_by(TransactionDiscountRecords.discount_description)

        res = await db.execute(discount_stmt)
        discount_summary = [dict(r._mapping) for r in res.fetchall()] or []

        # Add this to your daily-sales-summary endpoint, right before the final return statement

        # ---------- TILL UTILIZATION SUMMARY ----------
        getcontext().prec = 28

        # 1️⃣ Get total working POS (Tills)
        pos_query = select(func.count(func.distinct(DeviceMaster.device_id))).where(
            DeviceMaster.active == True,
            DeviceMaster.device_type == "Till"
        )
        pos_result = await db.execute(pos_query)
        working_pos = pos_result.scalar() or 0

        # 2️⃣ Define peak hours (12:00 PM - 3:59 PM and 7:00 PM - 9:59 PM)
        t1200, t155959 = time(12, 0, 0), time(15, 59, 59)
        t1900, t215959 = time(19, 0, 0), time(21, 59, 59)

        # 3️⃣ Calculate Peak Hour Sales (Afternoon + Dinner)
        peak_hour_sales_query = select(
            func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)
        ).where(
            TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
            func.upper(TransactionHeader.status) == "SALES",
            or_(
                and_(TransactionHeader.billing_end_time >= t1200,
                    TransactionHeader.billing_end_time <= t155959),
                and_(TransactionHeader.billing_end_time >= t1900,
                    TransactionHeader.billing_end_time <= t215959)
            ),
            TransactionHeader.channel.in_([
                "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
            ])
        )
        peak_hour_sales_result = await db.execute(peak_hour_sales_query)
        peak_hour_sales = float(peak_hour_sales_result.scalar() or 0)

        # 4️⃣ Calculate operational hours (distinct 15-min intervals where transactions occurred)
        # Fetch all transactions during peak hours
        operational_txn_query = select(
            TransactionHeader.billing_end_date,
            TransactionHeader.billing_end_time,
            TransactionHeader.mac_id
        ).where(
            TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
            func.upper(TransactionHeader.status) == "SALES",
            or_(
                and_(TransactionHeader.billing_end_time >= t1200,
                    TransactionHeader.billing_end_time <= t155959),
                and_(TransactionHeader.billing_end_time >= t1900,
                    TransactionHeader.billing_end_time <= t215959)
            ),
            TransactionHeader.channel.in_([
                "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
            ])
        )

        operational_result = await db.execute(operational_txn_query)
        operational_txns = operational_result.fetchall()

        # Count distinct 15-minute intervals
        distinct_intervals = set()
        for txn in operational_txns:
            minute = (txn.billing_end_time.minute // 15) * 15
            interval_start = datetime.combine(
                txn.billing_end_date,
                time(txn.billing_end_time.hour, minute)
            )
            distinct_intervals.add(interval_start)

        # 5️⃣ Calculate Actual Hours (distinct intervals / 4 intervals per hour)
        actual_hours = round(len(distinct_intervals) / 4, 2) if distinct_intervals else 0

        # 6️⃣ Ideal Hours = 6 (fixed: 4 hours afternoon + 3 hours dinner, but treating as 6 for calculation)
        ideal_hours = 6.0

        # 7️⃣ Calculate Till Utilization %
        # Formula: (Ideal Hours / Actual Hours) * 100
        till_utilization_percent = 0.0
        if actual_hours > 0:
            till_utilization_percent = round((ideal_hours / actual_hours) * 100, 2)

        # 8️⃣ Build Till Utilization Summary
        till_utilization_summary = [{
            "Peak Hour Sales": round(peak_hour_sales, 2),
            "No. of working POS": working_pos,
            "Ideal Hours": ideal_hours,
            "Actual Hours": actual_hours,
            "Till Utilization %": till_utilization_percent
        }]

        # ---------- SOS calculation ----------
        # (Run SOS for the requested date range exactly like the SQL does)

        # optional: still fetch business_date if you want to log/inspect it (not used to gate)
        business_date_row = (await db.execute(
            select(StoreSodEod.business_date).order_by(StoreSodEod.business_date.asc()).limit(1)
        )).fetchone()

        # Keep default zeroed report
        sos_report = [
            {"SOS": "2 Minute SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
            {"SOS": "7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
            {"SOS": "Beyond 7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
        ]

        # Always compute SOS for the requested start_date..end_date (same behavior as your SQL)
        diff_expr = literal_column(
            "DATEDIFF_BIG(SECOND, "
            "CAST(SF_PXL_Transaction_Header.[System Date] AS DATETIME) + CAST(SF_PXL_Transaction_Header.[Billing End Time] AS DATETIME), "
            "CAST(SF_PXL_Transaction_Header_Display.[Presenter Bump Time] AS DATETIME))"
        ).label("BillingToPresenterBumpTimeDiff")

        sos_stmt = (
            select(
                TransactionHeader.transaction_number.label("unique_number"),
                TransactionHeader.receipt_no.label("receipt_no"),
                TransactionHeader.billing_end_date.label("billing_end_date"),
                TransactionHeader.billing_end_time.label("billing_end_time"),
                TransactionHeader.system_date.label("th_system_date"),
                TransactionHeaderDisplay.system_date.label("presenter_system_date"),
                TransactionHeaderDisplay.presenter_bump_time.label("presenter_bump_time"),
                TransactionHeader.channel.label("channel"),
                diff_expr
            )
            .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
            .where(
                TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
                func.upper(TransactionHeader.status) == "SALES",
                TransactionHeader.is_refund == False,
                TransactionHeader.system_date.isnot(None),
                TransactionHeaderDisplay.system_date.isnot(None),
                TransactionHeaderDisplay.presenter_bump_time.isnot(None),
                # TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "KIOSK-DI", "KIOSK-TA", "WEB DINE-IN", "WEB-TAKE"])
                func.upper(func.trim(TransactionHeader.channel)).in_(
                    ["DINE-IN","TAKEAWAY","KIOSK-DI","KIOSK-TA","WEB DINE-IN","WEB-TAKE"]
                )
            )
        )

        sos_stmt = apply_store_filters(sos_stmt, TransactionHeader.store_code)
        sos_stmt = apply_reason_filter(sos_stmt, TransactionHeader.transaction_number)
        res = await db.execute(sos_stmt)
        sos_rows = [r._mapping for r in res.fetchall()] or []

        # SQL builds temp table with only BillingtoPresenterBumpTimeDiff > 0,
        # then counts DISTINCT unique_number. We replicate that:
        filtered = {}
        for r in sos_rows:
            diff_val = r.get("BillingToPresenterBumpTimeDiff")
            try:
                dif = int(diff_val)
            except Exception:
                continue
            if dif > 0:
                # keep distinct unique_number only once
                filtered[r["unique_number"]] = dif

        total_sos_txn = len(filtered)
        if total_sos_txn > 0:
            sos_2min = sum(1 for v in filtered.values() if v < 120)
            sos_7min = sum(1 for v in filtered.values() if 120 <= v < 420)
            sos_over7 = sum(1 for v in filtered.values() if v >= 420)

            sos_report = [
                {"SOS": "2 Minute SOS", "Txn Count": float(sos_2min), "SOS Perc": round((sos_2min / total_sos_txn) * 100, 2)},
                {"SOS": "7 Minutes SOS", "Txn Count": float(sos_7min), "SOS Perc": round((sos_7min / total_sos_txn) * 100, 2)},
                {"SOS": "Beyond 7 Minutes SOS", "Txn Count": float(sos_over7), "SOS Perc": round((sos_over7 / total_sos_txn) * 100, 2)},
            ]


        # final payload
        return {
            "sales_summary": sales_summary,
            "channel_wise_details": channel_wise,
            "tender_wise_details": tender_wise,
            "crm": crm_data,
            "adjustments": adjustments,
            "delivery_sales_breakup": delivery_sales,
            "misc_details": misc,
            "sos_summary": sos_report,
            "incentive_drive": incentive_rows,
            "Discounts": discount_summary,
            "till_utilization_summary": till_utilization_summary,
        }

    except Exception as e:
        raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))

# @router.get("/employee-item-sales-summary")
# async def employee_item_sales_summary(
#     start_date: str = Query(..., description="Start date in YYYY-MM-DD format"),
#     end_date: str = Query(..., description="End date in YYYY-MM-DD format"),
#     cashier_id: str = Query(..., description="Cashier ID (Employee Code)"),
#     db: AsyncSession = Depends(get_app_db)
# ):
#     try:
#         # Convert string → date
#         start_date_obj = datetime.strptime(start_date, "%Y-%m-%d")
#         end_date_obj = datetime.strptime(end_date, "%Y-%m-%d")

#         # Step 1: Get total qty & total sales
#         total_result = await db.execute(
#             select(
#                 func.coalesce(func.sum(TransactionSalesEntry.item_quantity), 0).label("TotalQty"),
#                 func.coalesce(func.sum(TransactionSalesEntry.total_amount), 0).label("TotalAmt")
#             )
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionSalesEntry.employee_code == cashier_id
#             )
#         )
#         totals = total_result.first()
#         if not totals or (totals.TotalQty == 0 and totals.TotalAmt == 0):
#             raise HTTPException(status_code=200, detail="No data found for given cashier & date range")

#         total_qty = totals.TotalQty
#         total_amt = totals.TotalAmt

#         # Step 2: Item level aggregation
#         subq = (
#             select(
#                 TransactionSalesEntry.store_code,
#                 TransactionSalesEntry.item_code,
#                 TransactionSalesEntry.employee_code,
#                 TransactionSalesEntry.item_description,
#                 func.sum(TransactionSalesEntry.net_amount).label("NetAmt"),
#                 func.sum(TransactionSalesEntry.total_amount).label("TotalAmt"),
#                 func.sum(TransactionSalesEntry.item_quantity).label("Qty"),
#                 cast(
#                     func.round((func.sum(TransactionSalesEntry.total_amount) / (total_amt if total_amt > 0 else 1)) * 100, 2),
#                     Numeric(10, 2)
#                 ).label("SalesPerc"),
#                 cast(
#                     func.round((func.sum(TransactionSalesEntry.item_quantity) / (total_qty if total_qty > 0 else 1)) * 100, 2),
#                     Numeric(10, 2)
#                 ).label("QtyPerc")
#             )
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_obj, end_date_obj),
#                 TransactionSalesEntry.employee_code == cashier_id
#             )
#             .group_by(
#                 TransactionSalesEntry.store_code,
#                 TransactionSalesEntry.item_code,
#                 TransactionSalesEntry.employee_code,
#                 TransactionSalesEntry.item_description,
#             )
#             .subquery()
#         )

#         # Step 3: Join with Master tables
#         stmt = (
#             select(
#                 subq.c.store_code.label("StoreCode"),
#                 StoreMaster.store_name.label("StoreName"),
#                 subq.c.item_code.label("ItemCode"),
#                 ItemMaster.item_division_code,
#                 ItemMaster.item_category_code,
#                 subq.c.employee_code,
#                 UserMaster.user_name,
#                 subq.c.item_description,
#                 subq.c.NetAmt,
#                 subq.c.TotalAmt,
#                 subq.c.Qty,
#                 subq.c.SalesPerc.label("%Sales"),
#                 subq.c.QtyPerc.label("%Qty"),
#             )
#             .outerjoin(UserMaster, subq.c.employee_code == UserMaster.user_id)
#             .outerjoin(StoreMaster, subq.c.store_code == StoreMaster.store_code)
#             .outerjoin(ItemMaster, subq.c.item_code == ItemMaster.item_no)
#         )

#         result = await db.execute(stmt)
#         rows = [dict(row._mapping) for row in result.fetchall()] or []

#         return {
#             "cashier_id": cashier_id,
#             "start_date": start_date,
#             "end_date": end_date,
#             "total_qty": float(total_qty or 0),
#             "total_amt": float(total_amt or 0),
#             "items": rows
#         }

#     except Exception as e:
#         raise HTTPException(status_code=200, detail=str(e))

@router.post("/tender-wise-summary")
async def tender_wise_summary(
    start_date: str = Body(..., embed=True, description="Start date (YYYY-MM-DD)"),
    end_date: str = Body(..., embed=True, description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d").date()

        # cast store_name so SQL Server allows GROUP BY
        store_name_expr = cast(StoreMaster.store_name, String(255))

        # 1) Correlated subquery for TillCloseTime (max Created Time per Cashier + Date + Store)
        till_close_time_sq = (
            select(func.cast(func.max(TillAssignUnassignLog.created_time), Time(0)))
            .where(
                TillAssignUnassignLog.cashier_id == TransactionPaymentEntry.employee_code,
                TillAssignUnassignLog.business_date == TransactionPaymentEntry.billing_end_date,
                TillAssignUnassignLog.store_code == TransactionHeader.store_code,
            )
            .correlate(TransactionPaymentEntry, TransactionHeader)
            .scalar_subquery()
        )

        tender_display_name = case(
            (
                and_(
                    TenderMaster.tender_sub_grouping.isnot(None),
                    TenderMaster.tender_sub_grouping != "0",
                    TenderMaster.tender_sub_grouping != ""
                ),
                TenderMaster.tender_sub_grouping
            ),
            else_=TenderMaster.tender_name
        ).label("TenderName")

        stmp = (
            select(
                TransactionHeader.store_code.label("StoreCode"),
                store_name_expr.label("StoreName"),
                till_close_time_sq.label("TillCloseTime"),
                TransactionPaymentEntry.employee_code.label("CashierID"),
                UserMaster.user_name.label("CashierName"),
                TransactionPaymentEntry.billing_end_date.label("Date"),
                TransactionPaymentEntry.tender_code.label("TenderCode"),
                # TransactionPaymentEntry.tender_name.label("TenderName"),
                tender_display_name,
                func.sum(TransactionPaymentEntry.payment).label("TenderAmount"),
            )
            .join(UserMaster, UserMaster.user_id == TransactionPaymentEntry.employee_code, isouter=True,)
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number,)
            .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code, isouter=True,)
            .select_from(
                TransactionPaymentEntry.__table__.outerjoin(
                    TenderMaster,
                    and_(
                        TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
                        TenderMaster.store_code == TransactionPaymentEntry.store_code,   # ← include store code
                    )
                )
            )
            .where(
                TransactionPaymentEntry.billing_end_date.between(start_date_obj, end_date_obj),
                func.upper(TransactionPaymentEntry.status) == "SALES",
                func.upper(TransactionHeader.status) == "SALES",
            )
            .group_by(
                TransactionPaymentEntry.employee_code,
                UserMaster.user_name,
                TransactionPaymentEntry.billing_end_date,
                TransactionPaymentEntry.tender_code,
                TransactionPaymentEntry.tender_name,
                TransactionHeader.store_code,
                store_name_expr,
                TenderMaster.tender_name,
                TenderMaster.tender_sub_grouping,            
            )
            .order_by(
                TransactionPaymentEntry.billing_end_date,
                TransactionPaymentEntry.employee_code,
                TransactionPaymentEntry.tender_code,
            )
        )

        result = await db.execute(stmp)
        rows = []
        for row in result.fetchall():
            row_dict = dict(row._mapping)
            till_close_time = row_dict.get("TillCloseTime")

            # Remove microseconds if present
            if isinstance(till_close_time, time):
                row_dict["TillCloseTime"] = till_close_time.strftime("%H:%M:%S")
            elif isinstance(till_close_time, str) and "." in till_close_time:
                row_dict["TillCloseTime"] = till_close_time.split(".")[0]

            rows.append(row_dict)

        return rows

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.post("/error-correct-void-summary")
async def error_correct_void_summary(
    start_date: str = Body(..., embed=True, description="Start date (YYYY-MM-DD)"),
    end_date: str = Body(..., embed=True, description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # ✅ Convert input strings to date objects
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d").date()

        # ✅ CASE expression for adjustment type
        adjustment_type = case(
            (TransactionSalesEntry.manager_code == None, "ErrorCorrect"),
            else_="Void"
        ).label("TypeOfAdjustment")

        # ✅ Cashier name subquery
        cashier_name_subq = (
            select(UserMaster.user_name)
            .where(UserMaster.user_id == TransactionSalesEntry.employee_code)
            .scalar_subquery()
        )

        # ✅ Manager name subquery
        manager_name_subq = (
            select(UserMaster.user_name)
            .where(UserMaster.user_id == TransactionSalesEntry.manager_code)
            .scalar_subquery()
        )

        # ✅ Main query
        stmt = (
            select(
                adjustment_type,
                TransactionSalesEntry.store_code.label("StoreCode"),
                StoreMaster.store_name.label("StoreName"),
                TransactionSalesEntry.channel.label("Channel"),
                TransactionSalesEntry.unique_number.label("UniqueNumber"),
                TransactionSalesEntry.receipt_no.label("ReceiptNo"),
                TransactionSalesEntry.bill_no.label("BillNo"),
                TransactionSalesEntry.billing_end_date.label("BillDate"),
                TransactionHeader.billing_start_time.label("TrxOpenTIme"),
                TransactionSalesEntry.time.label("VoidedTime"),
                TransactionHeader.billing_end_time.label("TrxClosedTime"),
                TransactionSalesEntry.item_code.label("ItemCode"),
                TransactionSalesEntry.item_description.label("ItemDescription"),
                TransactionSalesEntry.item_quantity.label("ItemQuantity"),
                TransactionSalesEntry.total_amount.label("TotalAmount"),
                TransactionHeader.total_net_amount.label("TxnNetAmount"),
                TransactionHeader.gross_amount.label("TxnGrossAmount"),
                TransactionSalesEntry.employee_code.label("Cashier"),
                cashier_name_subq.label("CashierName"),
                func.coalesce(TransactionSalesEntry.manager_code, "").label("ManagerCode"),
                case(
                    (TransactionSalesEntry.manager_code != None, manager_name_subq),
                    else_=""
                ).label("ManagerName"),
            )
            .join(
                TransactionHeader,
                TransactionSalesEntry.unique_number == TransactionHeader.transaction_number,
            )
            .join(
                StoreMaster,
                TransactionHeader.store_code == StoreMaster.store_code,
                isouter=True,
            )
            .where(
                and_(
                    TransactionSalesEntry.billing_end_date.between(start_date_obj, end_date_obj),
                    TransactionSalesEntry.status == "voided",
                    TransactionHeader.status == "sales",
                )
            )
            .order_by(TransactionSalesEntry.billing_end_date, TransactionSalesEntry.unique_number)
        )

        # ✅ Execute and fetch
        result = await db.execute(stmt)
        rows = [dict(row._mapping) for row in result.fetchall()] or []

        return rows

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))
    
@router.get("/get-transaction-data")
async def get_transaction_data(
    unique_number: str,
    db: AsyncSession = Depends(get_app_db),
):
    try:
        bill_data_raw = await build_bill_data(unique_number, db)

        result = await db.execute(
            select(
                TransactionHeader.receipt_no,
                TransactionHeader.is_refund,
                TransactionHeader.billing_end_date,
                TransactionHeader.billing_end_time,
                TransactionHeader.bill_no
            ).where(TransactionHeader.transaction_number == unique_number)
        )
        transaction_info = result.first()
        if transaction_info is None:
            raise HTTPException(status_code=404, detail="Transaction not found")

        receipt_no, is_refund, billing_end_date, billing_end_time, bill_no = transaction_info

        bill_data = jsonable_encoder(bill_data_raw)

        formatted_date = billing_end_date.strftime("%d %b %Y")

        bill_data.update({
            "receipt_no": receipt_no,
            "is_refund": is_refund,
            "billing_end_date": formatted_date,
            "billing_end_time": billing_end_time,
            "bill_no": bill_no,
        })

    except ValueError as exc:
        raise HTTPException(status_code=404, detail=str(exc))

    return bill_data

@router.get("/mfr-report")
async def mfr_report(
    start_date: str = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: str = Query(..., description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # Step 0: Convert string to date
        start_date_dt = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_date_dt = datetime.strptime(end_date, "%Y-%m-%d").date()

        # OPTIMIZATION 1: Combined query with all necessary joins and data in ONE query
        combined_stmt = (
            select(
                TransactionHeader.store_code,
                TransactionHeader.receipt_no,
                TransactionHeader.transaction_number.label("unique_number"),
                TransactionHeader.billing_start_time,
                TransactionHeader.billing_end_time,
                TransactionHeader.billing_end_date.label("business_date"),
                TransactionHeader.system_date,
                TransactionHeader.channel,
                (cast(TransactionHeader.system_date, DateTime) +
                 cast(TransactionHeader.billing_start_time, DateTime)).label("billing_start_datetime"),
                func.max(DisplayLogs.event_timestamp).label("mfr_time"),
                StoreMaster.store_name,
                DayPartMaster.day_part_name
            )
            .join(
                TransactionSalesEntry,
                TransactionHeader.transaction_number == TransactionSalesEntry.unique_number
            )
            .outerjoin(
                DisplayLogs,
                and_(
                    DisplayLogs.transaction_number == TransactionHeader.transaction_number,
                    DisplayLogs.source == "KDS_DELIVERY"
                )
            )
            .outerjoin(
                StoreMaster,
                TransactionHeader.store_code == StoreMaster.store_code
            )
            .outerjoin(
                DayPartMaster,
                or_(
                    # Normal day parts (start < end)
                    and_(
                        DayPartMaster.start_time < DayPartMaster.end_time,
                        cast(TransactionHeader.billing_start_time, Time) >= DayPartMaster.start_time,
                        cast(TransactionHeader.billing_start_time, Time) <= DayPartMaster.end_time
                    ),
                    # Wrap-around day parts (like Late Night)
                    and_(
                        DayPartMaster.start_time > DayPartMaster.end_time,
                        or_(
                            cast(TransactionHeader.billing_start_time, Time) >= DayPartMaster.start_time,
                            cast(TransactionHeader.billing_start_time, Time) <= DayPartMaster.end_time
                        )
                    )
                )
            )

            .where(
                and_(
                    TransactionHeader.billing_end_date.between(start_date_dt, end_date_dt),
                    func.upper(TransactionSalesEntry.status) == 'SALES',
                )
            )
            .group_by(
                TransactionHeader.store_code,
                TransactionHeader.receipt_no,
                TransactionHeader.transaction_number,
                TransactionHeader.billing_start_time,
                TransactionHeader.billing_end_time,
                TransactionHeader.billing_end_date,
                TransactionHeader.system_date,
                TransactionHeader.channel,
                StoreMaster.store_name,
                DayPartMaster.day_part_name
            )
        )

        result = await db.execute(combined_stmt)
        rows = result.mappings().all()

        if not rows:
            return {"message": "No transactions found in given date range"}

        # OPTIMIZATION 2: Process data efficiently in-memory
        channel_map = {
            "SWIGGY": "Swiggy",
            "ZOMATO": "Zomato",
            "MPIN-DEL": "M-PIN"
        }

        # Prepare aggregation structures
        hourly_agg = defaultdict(lambda: defaultdict(lambda: {"total_checks": 0, "less_than_3": 0}))
        daypart_agg = defaultdict(lambda: defaultdict(lambda: {"total_checks": 0, "less_than_3": 0}))
        store_agg = defaultdict(lambda: defaultdict(lambda: {"total_checks": 0, "less_than_3": 0}))

        # Single pass through data
        for row in rows:
            system_date = row.get("system_date")
            billing_start_dt = row.get("billing_start_datetime")
            mfr_time = row.get("mfr_time")
            channel = row.get("channel", "").upper()
            store_code = row.get("store_code")
            day_part = row.get("day_part_name") or "Unknown"

            if not system_date or not billing_start_dt or not mfr_time:
                logging.warning(f"Skipping transaction {row.get('unique_number')} - missing required data: system_date={system_date}, billing_start_dt={billing_start_dt}, mfr_time={mfr_time}")
                continue

            try:
                # Calculate MFR status
                mfr_datetime = datetime.combine(system_date, mfr_time.time())
                diff_secs = (mfr_datetime - billing_start_dt).total_seconds()
                is_less_than_3 = diff_secs <= 180

                hour = billing_start_dt.strftime("%H:00")

                # Aggregate all three reports in one loop
                # Hourly
                hourly_agg[hour][channel]["total_checks"] += 1
                if is_less_than_3:
                    hourly_agg[hour][channel]["less_than_3"] += 1

                # Day Part
                daypart_agg[day_part][channel]["total_checks"] += 1
                if is_less_than_3:
                    daypart_agg[day_part][channel]["less_than_3"] += 1

                # Store
                store_agg[store_code][channel]["total_checks"] += 1
                if is_less_than_3:
                    store_agg[store_code][channel]["less_than_3"] += 1

            except Exception as e:
                logging.error(f"Error processing transaction {row.get('unique_number')}: {str(e)}")
                continue

        # OPTIMIZATION 3: Reusable formatting function
        def format_channel_row(base_dict, channel_map, agg_data, label_key, label_value):
            row_data = {label_key: label_value}
            sum_count = 0
            sum_less3 = 0

            for channel_key, channel_name in channel_map.items():
                values = agg_data.get(channel_key, {"total_checks": 0, "less_than_3": 0})
                count = values["total_checks"]
                less3 = values["less_than_3"]
                percent = round((less3 / count) * 100) if count else 0

                row_data[f"{channel_name} Check Count"] = count
                row_data[f"{channel_name} Check Less 3 MIN"] = less3
                row_data[f"{channel_name} MFR 3MIN %"] = f"{percent}%"

                sum_count += count
                sum_less3 += less3

            sum_percent = round((sum_less3 / sum_count) * 100) if sum_count else 0
            row_data["Sum of Check Count"] = sum_count
            row_data["Sum of Check Less 3 MIN"] = sum_less3
            row_data["Sum MFR 3MIN %"] = f"{sum_percent}%"

            return row_data

        # Format hourly response
        hourly_response = []
        all_hours = [f"{h:02d}:00" for h in range(24)]
        for hour in all_hours:
            row_data = format_channel_row(
                {}, channel_map, hourly_agg[hour], "Hourly Wise", hour
            )
            hourly_response.append(row_data)

        # Format day part response
        daypart_response = []
        # Get day parts from aggregated data (already have them from the join)
        day_parts = [dp for dp in daypart_agg.keys() if dp != "Unknown"]
        
        for dp in day_parts:
            row_data = format_channel_row(
                {}, channel_map, daypart_agg[dp], "Day Part Wise", dp
            )
            daypart_response.append(row_data)

        # Add Total row for day part
        total_row = {"Day Part Wise": "Total"}
        total_sum_count = 0
        total_sum_less3 = 0

        for channel_key, channel_name in channel_map.items():
            channel_count = 0
            channel_less3 = 0
            for dp in daypart_agg.values():
                values = dp.get(channel_key, {"total_checks": 0, "less_than_3": 0})
                channel_count += values["total_checks"]
                channel_less3 += values["less_than_3"]

            channel_percent = round((channel_less3 / channel_count) * 100) if channel_count else 0
            total_row[f"{channel_name} Check Count"] = channel_count
            total_row[f"{channel_name} Check Less 3 MIN"] = channel_less3
            total_row[f"{channel_name} MFR 3MIN %"] = f"{channel_percent}%"

            total_sum_count += channel_count
            total_sum_less3 += channel_less3

        total_sum_percent = round((total_sum_less3 / total_sum_count) * 100) if total_sum_count else 0
        total_row["Sum of Check Count"] = total_sum_count
        total_row["Sum of Check Less 3 MIN"] = total_sum_less3
        total_row["Sum MFR 3MIN %"] = f"{total_sum_percent}%"
        daypart_response.append(total_row)

        # Format store response
        # Build store name dict once (optimization)
        store_dict = {r["store_code"]: r["store_name"] for r in rows if r.get("store_name")}
        
        store_response = []
        for store_code in sorted(store_agg.keys()):
            store_name = store_dict.get(store_code, f"Store {store_code}")
            
            row_data = format_channel_row(
                {"Store Name": store_name, "SAP Code": store_code},
                channel_map,
                store_agg[store_code],
                "Store Name",
                store_name
            )
            row_data["SAP Code"] = store_code
            store_response.append(row_data)

        return {
            "day_part_wise": daypart_response,
            "hourly_wise": hourly_response,
            "store_wise": store_response
        }

    except Exception as e:
        return {"error": str(e)}

@router.post("/void-transaction-summary")
async def void_transaction_report_itemwise(
    start_date: str = Body(..., embed=True, description="Start date (YYYY-MM-DD)"),
    end_date: str = Body(..., embed=True, description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Convert input dates
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d").date()

        # ✅ CASE expression for TypeOfAdjustment
        type_of_adjustment = case(
            (TransactionHeader.time_when_payment_started == "00:00:00", "BeforeConfirmation"),
            else_="AfterConfirmation"
        ).label("TypeOfAdjustment")

        # ✅ CASE expression for Cashier & Manager IDs
        cashier_id = case(
            (TransactionSalesEntry.employee_code == None, TransactionHeader.employee_code),
            else_=TransactionSalesEntry.employee_code
        ).label("CashierID")

        manager_id = case(
            (TransactionSalesEntry.manager_code == None, TransactionHeader.manager_code),
            else_=TransactionSalesEntry.manager_code
        ).label("ManagerID")

        # ✅ Subquery for DealDescription
        deal_desc_subq = (
            select(DealHeader.deal_description)
            .where(DealHeader.deal_no == TransactionSalesEntry.deal_no)
            .correlate(TransactionSalesEntry)
            .scalar_subquery()
        )

        # ✅ Aliases for User table joins
        CashierUser = aliased(UserMaster)
        ManagerUser = aliased(UserMaster)

        # ✅ Main query
        stmt = (
            select(
                type_of_adjustment,
                TransactionHeader.store_code.label("Store Code"),
                StoreMaster.store_name.label("Store Name"),
                TransactionHeader.channel.label("Channel"),
                TransactionHeader.transaction_number.label("Unique Number"),
                TransactionHeader.receipt_no.label("Receipt No_"),
                TransactionHeader.bill_no.label("Bill No_"),
                TransactionHeader.billing_end_date.label("TxnDate"),
                TransactionHeader.billing_start_time.label("TxnStartTime"),
                TransactionHeader.billing_end_time.label("TxnVoidTime"),
                func.coalesce(TransactionSalesEntry.net_amount, 0).label("ItemNetAmount"),
                func.coalesce(TransactionSalesEntry.gross_amount, 0).label("ItemGrossAmount"),
                func.coalesce(TransactionSalesEntry.item_code, "").label("ItemCode"),
                func.coalesce(TransactionSalesEntry.item_description, "").label("ItemDescription"),
                func.coalesce(TransactionSalesEntry.deal_no, "").label("DealNo"),
                case(
                    (TransactionSalesEntry.deal_no != None, func.coalesce(deal_desc_subq, "")),
                    else_=""
                ).label("DealDescription"),
                cashier_id,
                manager_id,
                CashierUser.user_name.label("CashierName"),
                ManagerUser.user_name.label("ManagerName"),
                TransactionReasonLog.reason_text.label("Reason Text"),
            )
            .join(
                TransactionSalesEntry,
                TransactionHeader.transaction_number == TransactionSalesEntry.unique_number,
                isouter=True
            )
            .join(
                StoreMaster,
                TransactionHeader.store_code == StoreMaster.store_code,
                isouter=True
            )
            .join(
                TransactionReasonLog,
                TransactionHeader.transaction_number == TransactionReasonLog.unique_number,
                isouter=True
            )
            # ✅ Join with User table for cashier & manager names
            .join(
                CashierUser,
                CashierUser.user_id == cashier_id,
                isouter=True
            )
            .join(
                ManagerUser,
                ManagerUser.user_id == manager_id,
                isouter=True
            )
            .where(
                and_(
                    TransactionHeader.status == "voided",
                    TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj)
                )
            )
            .order_by(TransactionHeader.billing_end_date, TransactionHeader.transaction_number)
        )

        # ✅ Execute query
        result = await db.execute(stmt)
        rows = [dict(row._mapping) for row in result.fetchall()] or []

        return rows

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get("/get-checkwise-item/")
async def get_detailed_sales_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # -------------------------
        # Subquery: deal union (Item Modifier + Item)
        # -------------------------
        deal_mod_subq = (
            select(
                DealLine.deal_no.label("deal_no"),
                DealModifiers.item_no.label("item_no"),
                DealModifiers.modifier_qty.label("deal_qty"),
            )
            .outerjoin(
                DealModifiers,
                (DealModifiers.deal_no == DealLine.deal_no)
                & (DealModifiers.modifier_no == DealLine.hierarchy_id),
            )
            .where(DealLine.item_hierarchy == "Item Modifier")
        )

        deal_item_subq = (
            select(
                DealLine.deal_no.label("deal_no"),
                DealLine.hierarchy_id.label("item_no"),
                DealLine.item_min_qty.label("deal_qty"),
            ).where(DealLine.item_hierarchy == "Item")
        )

        deal_union = union_all(deal_mod_subq, deal_item_subq).subquery()

        # -------------------------
        # Main subquery (transactions + header)
        # -------------------------
        txn_subq = (
            select(
                TransactionSalesEntry.billing_end_date.label("date"),
                TransactionSalesEntry.store_code,
                TransactionSalesEntry.employee_code,
                TransactionSalesEntry.channel,
                TransactionSalesEntry.receipt_no,
                TransactionSalesEntry.unique_number,
                TransactionHeader.bill_no,
                TransactionHeader.billing_start_time,
                TransactionHeader.billing_end_time,
                TransactionSalesEntry.item_code,
                TransactionSalesEntry.item_description,
                TransactionSalesEntry.net_amount,
                TransactionSalesEntry.item_quantity,
                func.coalesce(TransactionSalesEntry.deal_no, "").label("deal_no"),
            )
            .join(
                TransactionHeader,
                TransactionSalesEntry.unique_number == TransactionHeader.transaction_number,
            )
            .where(
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                func.upper(TransactionSalesEntry.status) == "SALES",
                func.upper(TransactionHeader.status) == "SALES",
            )
        ).subquery()

        # -------------------------
        # Final query with LEFT JOINs
        # -------------------------
        stmt = (
            select(
                txn_subq.c.date,
                txn_subq.c.store_code,
                StoreMaster.store_name,
                txn_subq.c.employee_code,
                UserMaster.user_name,
                txn_subq.c.channel,
                txn_subq.c.unique_number,
                txn_subq.c.receipt_no,
                txn_subq.c.bill_no.label("check_no"),
                txn_subq.c.billing_start_time.label("check_open_time"),
                txn_subq.c.billing_end_time.label("check_closed_time"),
                txn_subq.c.item_code,
                txn_subq.c.item_description,
                txn_subq.c.net_amount,
                txn_subq.c.item_quantity,
                txn_subq.c.deal_no,
                func.coalesce(DealHeader.deal_description, "").label("deal_description"),
                func.coalesce(deal_union.c.deal_qty, 0).label("deal_qty"),
            )
            .outerjoin(StoreMaster, StoreMaster.store_code == txn_subq.c.store_code)
            .outerjoin(UserMaster, UserMaster.user_id == txn_subq.c.employee_code)
            .outerjoin(DealHeader, DealHeader.deal_no == txn_subq.c.deal_no)
            .outerjoin(
                deal_union,
                (deal_union.c.deal_no == txn_subq.c.deal_no)
                & (deal_union.c.item_no == txn_subq.c.item_code),
            )
        )

        result = await db.execute(stmt)
        rows = result.fetchall()

        # -------------------------
        # Final response
        # -------------------------
        final_result = [
            {
                "date": r.date,
                "store_code": r.store_code,
                "store_name": r.store_name or "",
                "employee_code": r.employee_code,
                "username": r.user_name or "",
                "channel": r.channel,
                "unique_number": r.unique_number,
                "receipt_no": r.receipt_no,
                "check_no": r.check_no,
                "check_open_time": str(r.check_open_time),
                "check_closed_time": str(r.check_closed_time),
                "item_code": r.item_code,
                "item_description": r.item_description,
                "net_amount": float(r.net_amount or 0),
                "item_quantity": int(r.item_quantity or 0),
                "deal_no": r.deal_no,
                "deal_description": r.deal_description or "",
                "deal_qty": int(r.deal_qty or 0),
            }
            for r in rows
        ]

        return {"count": len(final_result), "data": final_result}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

@router.get("/get-store-statement-details/")
async def get_store_statement_details(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),  # Start date filter
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),      # End date filter
    db: AsyncSession = Depends(get_app_db),                                # Injected async DB session
):
    try:
        # Aliases for better readability
        Header = StoreStatementPostingHeader
        Summary = StoreStatementPostingSummary
        TillLog = TillAssignUnassignLog
        TM = aliased(TenderMaster)

        # ---- display name logic ----
        tender_display_name = case(
            (
                and_(
                    TM.tender_sub_grouping.isnot(None),
                    TM.tender_sub_grouping != "0",
                    TM.tender_sub_grouping != ""
                ),
                TM.tender_sub_grouping
            ),
            else_=TM.tender_name
        ).label("tender_name")

        # -------------------------------
        # Subquery: First till assign time
        # -------------------------------
        # Find the earliest ASSIGN action for the same cashier & business_date
        till_assign_time = (
            select(func.min(TillLog.created_time))
            .where(
                TillLog.cashier_id == Header.cashier_id,
                TillLog.business_date == Header.business_date,
                TillLog.action_type == "ASSIGN",  # specifically when till was assigned
            )
            .correlate(Header)        # Correlate with outer query (Header)
            .scalar_subquery()        # Return as scalar value
        )

        # -------------------------------
        # Subquery: Last till unassign time
        # -------------------------------
        # Find the latest UNASSIGN action for the same cashier & business_date
        till_unassign_time = (
            select(func.max(TillLog.created_time))
            .where(
                TillLog.cashier_id == Header.cashier_id,
                TillLog.business_date == Header.business_date,
                TillLog.action_type == "UNASSIGN",  # corrected to UNASSIGN
            )
            .correlate(Header)        # Correlated with outer query
            .scalar_subquery()        # Return as scalar value
        )

        # -------------------------------
        # Main query: Join Header + Summary
        # -------------------------------
        stmt = (
            select(
                Header.store_code,
                Header.business_date,
                Header.cashier_id,
                Header.mac_id,
                Header.manager_id,
                till_assign_time.label("till_assign_time"),           # Subquery result
                literal("").cast(String).label("till_audit_time"),
                till_unassign_time.label("till_unassign_time"),       # Subquery result
                Header.updated_time.label("posted_statement_time"),   # When statement was updated
                Summary.tender_id,
                # Summary.tender_name,
                tender_display_name,
                Summary.system_amount,
                Summary.declared_amount,
                Summary.cash_pull_amount,
                Summary.recovery_amount,
                Summary.excess_amount,
                Summary.difference_amount,
                Summary.remarks,
            )
            .join(Summary, Header.posting_id == Summary.posting_id)   # Join Header → Summary on posting_id
            .outerjoin(
                TM,
                and_(
                    TM.tender_id == Summary.tender_id,
                    TM.store_code == Header.store_code,
                ),
            )
            .where(
                # Date filter
                Header.business_date.between(start_date, end_date),
                # Only include rows where financial mismatches exist
                or_(
                    Summary.recovery_amount != 0,
                    Summary.excess_amount != 0,
                    Summary.difference_amount != 0,
                ),
            )
            .order_by(   # Sort results consistently
                Header.store_code,
                Header.business_date,
                Header.cashier_id,
                Header.mac_id,
                Summary.tender_id,
            )
        )

        # -------------------------------
        # Execute query
        # -------------------------------
        result = await db.execute(stmt)
        rows = result.fetchall()

        # -------------------------------
        # Define headers (for frontend table)
        # -------------------------------
        headers = [
            "Store Code", "Business Date", "Cashier ID", "Mac ID", "Manager ID",
            "Till Assign Time", "Till Audit Time", "Till Unassign Time",
            "Posted Statement Time", "Tender ID", "Tender Name",
            "System Amount", "Declared Amount", "Cash Pull Amount",
            "Recovery Amount", "Excess Amount", "Difference Amount", "Remarks",
        ]

        data = [
            {
                "Store Code": r.store_code,
                "Business Date": str(r.business_date),
                "Cashier ID": r.cashier_id,
                "Mac ID": r.mac_id,
                "Manager ID": r.manager_id,
                "Till Assign Time": r.till_assign_time.strftime("%H:%M:%S") if r.till_assign_time else None,
                "Till Audit Time": str(r.till_audit_time) or None,
                "Till Unassign Time": r.till_unassign_time.strftime("%H:%M:%S") if r.till_unassign_time else None,
                "Posted Statement Time": r.posted_statement_time.strftime("%H:%M:%S") if r.posted_statement_time else None,
                "Tender ID": r.tender_id,
                "Tender Name": r.tender_name,
                "System Amount": round(float(r.system_amount or 0), 2),
                "Declared Amount": round(float(r.declared_amount or 0), 2),
                "Cash Pull Amount": round(float(r.cash_pull_amount or 0), 2),
                "Recovery Amount": round(float(r.recovery_amount or 0), 2),
                "Excess Amount": round(float(r.excess_amount or 0), 2),
                "Difference Amount": round(float(r.difference_amount or 0), 2),
                "Remarks": r.remarks or None,
            }
            for r in rows
        ]


        # -------------------------------
        # Final API Response
        # -------------------------------
        response = {
                    "header": headers,  # Column headers
                    "data": data,      # Row data
                }

        return response

    except Exception as e:
        # If any error occurs, return 500 with details
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

@router.get(
    "/discount-report/",
    response_model=dict,
)
async def get_discount_report(
    start_date: date = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: date = Query(..., description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db),
):
    # Step 1: Subquery (CASE for Final Discount + Employee Code handling)
    subq = (
        select(
            TransactionHeader.store_code.label("Store Code"),
            TransactionHeader.mac_id.label("Mac ID"),
            TransactionHeader.billing_end_date.label("Billing End Date"),
            TransactionHeader.transaction_number.label("Unique Number"),
            TransactionHeader.receipt_no.label("Receipt No"),
            TransactionHeader.bill_no.label("Check Number"),
            TransactionHeader.channel.label("Channel"),
            TransactionHeader.billing_start_time.label("Billing Start Time"),
            TransactionHeader.billing_end_time.label("Billing End Time"),
            TransactionDiscountRecords.discount_description.label("Discount Description"),
            TransactionDiscountRecords.type_of_discount.label("Type Of Discount"),
            TransactionHeader.time_when_payment_started.label("Discount Time"),

            case(
                (
                    TransactionDiscountRecords.type_of_discount == "percentage",
                    TransactionDiscountRecords.discount_amount_equivalent,
                ),
                (
                    TransactionDiscountRecords.type_of_discount == "amount",
                    TransactionDiscountRecords.discount_amount,
                ),
                else_=None,
            ).label("Final Discount"),

            TransactionHeader.manager_code.label("Manager Code"),
            TransactionHeader.total_net_amount.label("Total Net Amount"),
            TransactionHeader.total_amount.label("Total Amount"),

            case(
                (
                    (TransactionHeader.employee_code == None)
                    | (TransactionHeader.employee_code == ""),
                    TransactionHeader.manager_code,
                ),
                else_=TransactionHeader.employee_code,
            ).label("Employee Code"),
        )
        .join(
            TransactionHeader,
            TransactionHeader.transaction_number == TransactionDiscountRecords.unique_number,
        )
        .where(
            TransactionHeader.billing_end_date.between(start_date, end_date),
            TransactionHeader.status != 'voided',
            (
                (TransactionDiscountRecords.type_of_discount == "amount") &
                (TransactionDiscountRecords.discount_amount != 0)
            )
            | (
                (TransactionDiscountRecords.type_of_discount == "percentage") &
                (TransactionDiscountRecords.discount_amount_equivalent != 0)
            ),
        )
        .subquery()
    )

    # Step 2: Aggregate (SUM Gross + SUM Final Discount + Disc Perc)
    
    agg_subq = (
        select(
            subq.c["Store Code"],
            subq.c["Mac ID"],
            subq.c["Billing End Date"],
            subq.c["Unique Number"],
            subq.c["Receipt No"],
            subq.c["Check Number"],
            subq.c["Channel"],
            subq.c["Billing Start Time"],
            subq.c["Billing End Time"],
            subq.c["Discount Description"],
            subq.c['Discount Time'],
            subq.c["Type Of Discount"],
            subq.c["Manager Code"],
            subq.c["Total Net Amount"],
            subq.c["Total Amount"],
            subq.c["Employee Code"],
            func.sum(CheckWiseTenderWise.gross_amount).label("Gross Amount"),
            func.sum(subq.c["Final Discount"]).label("Final Discount"),
            func.round(
                (
                    func.sum(subq.c["Final Discount"])
                    / func.nullif(func.sum(CheckWiseTenderWise.gross_amount), 0)
                ) * 100,
                2,
            ).label("Disc Perc"),
        )
        .outerjoin(
            CheckWiseTenderWise,
            subq.c["Unique Number"] == CheckWiseTenderWise.unique_number,
        )
        .group_by(
            subq.c["Store Code"],
            subq.c["Mac ID"],
            subq.c["Billing End Date"],
            subq.c["Unique Number"],
            subq.c["Receipt No"],
            subq.c["Check Number"],
            subq.c["Channel"],
            subq.c["Billing Start Time"],
            subq.c["Billing End Time"],
            subq.c["Discount Description"],
            subq.c["Discount Time"],
            subq.c["Type Of Discount"],
            subq.c["Manager Code"],
            subq.c["Total Net Amount"],
            subq.c["Total Amount"],
            subq.c["Employee Code"],
        )
        .subquery()
    )

    # Step 3: Final query (CashierName + ManagerName both from UserMaster)
    cashier_alias = aliased(UserMaster)
    manager_alias = aliased(UserMaster)
    device_alias = aliased(DeviceMaster)

    stmt = (
        select(
            agg_subq.c["Store Code"],
            func.coalesce(device_alias.device_name, "").label("POS Name"),
            agg_subq.c["Billing End Date"],
            agg_subq.c["Unique Number"],
            agg_subq.c["Receipt No"],
            agg_subq.c["Check Number"],
            agg_subq.c["Channel"],
            agg_subq.c["Billing Start Time"],
            agg_subq.c["Billing End Time"],
            agg_subq.c["Discount Description"],
            agg_subq.c["Discount Time"],
            agg_subq.c["Type Of Discount"],
            agg_subq.c["Final Discount"],
            agg_subq.c["Employee Code"].label("Cashier ID"),
            cashier_alias.user_name.label("Cashier Name"),
            agg_subq.c["Manager Code"],
            func.coalesce(manager_alias.user_name, "").label("Manager Name"),
            agg_subq.c["Total Net Amount"],
            agg_subq.c["Total Amount"],
            agg_subq.c["Gross Amount"],
            agg_subq.c["Disc Perc"],
        )
        .outerjoin(cashier_alias, agg_subq.c["Employee Code"] == cashier_alias.user_id)
        .outerjoin(manager_alias, agg_subq.c["Manager Code"] == manager_alias.user_id)
        .outerjoin(device_alias, agg_subq.c["Mac ID"] == device_alias.device_id)
    )

    result = await db.execute(stmt)
    rows = result.mappings().all()

    # Format output (round decimals to 2 places)
    data = []
    for row in rows:
        formatted_row = {}
        for k, v in row.items():
            if isinstance(v, Decimal):
                formatted_row[k] = str(round(v, 2))
            else:
                formatted_row[k] = v
        data.append(formatted_row)

    return {
        "length": len(data),
        "header": list(data[0].keys()) if data else [],
        "data": data,
    }

@router.get("/get-pos-wise-hourly-details/")
async def get_pos_wise_hourly_details(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # -----------------------------
        # Step 1: Define interval buckets (15 minutes)
        # -----------------------------
        interval_minutes = 15

        # SQL expression to round [Billing End Time] to the nearest 15-minute interval.
        # Example:
        #   11:07 → 11:00
        #   11:22 → 11:15
        # Result will always have a dummy date (1900-01-01) because only TIME is used.
        interval_sql = f"""
        CAST(
            DATEADD(
                MINUTE,
                (DATEDIFF(MINUTE, 0, [Billing End Time]) / {interval_minutes}) * {interval_minutes},
                0
            ) AS DATETIME
        )
        """
        interval_start_expr = literal_column(interval_sql).label("interval_start")

        # -----------------------------
        # Step 2: Cashier-level sales (CashierIntervalWiseSalesr28)
        # -----------------------------
        # For each store, cashier, POS, and 15-min bucket → calculate:
        #   - Total Sales (sum of net amount)
        #   - Transaction Count (distinct bills)
        cashier_sales_subq = (
            select(
                TransactionHeader.store_code.label("store_code"),
                TransactionHeader.billing_end_date.label("date"),
                TransactionHeader.employee_code.label("cashier_id"),
                TransactionHeader.mac_id.label("mac_id"),
                interval_start_expr,  # bucketed 15-min interval
                func.sum(TransactionHeader.total_net_amount).label("total_sales"),
                func.count(func.distinct(TransactionHeader.transaction_number)).label("txn"),
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date, end_date),
                func.upper(TransactionHeader.status) == "SALES",  # include only sales
            )
            .group_by(
                TransactionHeader.store_code,
                TransactionHeader.billing_end_date,
                TransactionHeader.employee_code,
                TransactionHeader.mac_id,
                literal_column(interval_sql),  # must repeat same expr in GROUP BY
            )
            .subquery("CashierIntervalWiseSalesr28")
        )

        # -----------------------------
        # Step 3: Store-level sales (StoreWiseSalesr28)
        # -----------------------------
        # For each store and date → sum total sales across all cashiers
        store_sales_subq = (
            select(
                cashier_sales_subq.c.store_code,
                cashier_sales_subq.c.date,
                func.sum(cashier_sales_subq.c.total_sales).label("total_sales"),
            )
            .group_by(
                cashier_sales_subq.c.store_code,
                cashier_sales_subq.c.date,
            )
            .subquery("StoreWiseSalesr28")
        )

        # -----------------------------
        # Step 4: Final query (combine cashier + store data + master tables)
        # -----------------------------
        final_query = (
            select(
                cashier_sales_subq.c.store_code,
                StoreMaster.store_name,
                cashier_sales_subq.c.date,
                cashier_sales_subq.c.cashier_id,
                UserMaster.user_name,
                func.coalesce(
                    DeviceMaster.device_name, cashier_sales_subq.c.mac_id
                ).label("pos_name"),
                cashier_sales_subq.c.interval_start,
                cashier_sales_subq.c.total_sales,
                (
                    # % contribution of cashier vs store total
                    func.round(
                        (cashier_sales_subq.c.total_sales / store_sales_subq.c.total_sales), 4
                    ) * 100
                ).label("pct_sales"),
                cashier_sales_subq.c.txn,
                func.round(
                    # Average Per Customer = Sales ÷ Transactions
                    (cashier_sales_subq.c.total_sales / func.nullif(cashier_sales_subq.c.txn, 0)), 
                    2,
                ).label("apc"),  # nullif → avoid divide by zero
            )
            # Join with store-level totals to calculate % sales
            .join(
                store_sales_subq,
                (cashier_sales_subq.c.store_code == store_sales_subq.c.store_code)
                & (cashier_sales_subq.c.date == store_sales_subq.c.date),
            )
            .outerjoin(
                DeviceMaster,
                cashier_sales_subq.c.mac_id == DeviceMaster.device_id,
            )
            # Optional joins for user and store master details
            .outerjoin(UserMaster, cashier_sales_subq.c.cashier_id == UserMaster.user_id)
            .outerjoin(StoreMaster, cashier_sales_subq.c.store_code == StoreMaster.store_code)
            # Sort results by store/date/cashier/interval
            .order_by(
                cashier_sales_subq.c.store_code,
                cashier_sales_subq.c.date,
                cashier_sales_subq.c.cashier_id,
                func.coalesce(
                    DeviceMaster.device_name, cashier_sales_subq.c.mac_id
                ),
                cashier_sales_subq.c.interval_start,
            )
        )

        # -----------------------------
        # Step 5: Execute SQL query
        # -----------------------------
        result = await db.execute(final_query)
        rows = result.fetchall()

        # -----------------------------
        # Step 6: Format JSON response
        # -----------------------------
        # Convert each row into a dict with clean labels & formatting
        data = [
            {
                "Store Code": r.store_code,
                "Store Name": r.store_name,
                "Date": str(r.date),
                "Cashier ID": r.cashier_id,
                "User Name": r.user_name,
                # "Mac ID": r.mac_id,
                "POS Name": r.pos_name,
                # "Interval Start": r.interval_start.strftime("%Y-%m-%d %H:%M:%S") if r.interval_start else None,
                "Interval Start": r.interval_start.strftime("%H:%M") if r.interval_start else None,
                "Total Sales": round(float(r.total_sales or 0), 2),
                "% Sales": round(float(r.pct_sales or 0), 2),
                "Txn": int(r.txn or 0),
                "APC": round(float(r.apc or 0), 2),
            }
            for r in rows
        ]

        # Return headers + data in table format
        return {"header": list(data[0].keys()) if data else [], "data": data}

    except Exception as e:
        # Catch unexpected errors and return 500 response
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.get("/till-utilization-report/")
async def get_till_utilization_report(
    start_date: str = Query(..., description="Start date in YYYY-MM-DD format"),
    end_date: str = Query(..., description="End date in YYYY-MM-DD format"),
    db: AsyncSession = Depends(get_app_db),
):
    from decimal import Decimal, ROUND_HALF_UP, getcontext
    getcontext().prec = 28
    # 1️⃣ Total POS per store
    pos_query = select(func.count(func.distinct(DeviceMaster.device_id))).where(
        DeviceMaster.active == True,
        DeviceMaster.device_type == "Till"
    )
    pos_result = await db.execute(pos_query)
    pos_count = pos_result.scalar() or 0

    # 2️⃣ Define day part times
    t1200, t155959 = time(12, 0, 0), time(15, 59, 59)
    t1900, t215959 = time(19, 0, 0), time(21, 59, 59)

    # 3️⃣ Fetch transactions with day part
    txn_query = select(
        TransactionHeader.store_code,
        TransactionHeader.receipt_no,
        TransactionHeader.mac_id,
        TransactionHeader.transaction_number,
        TransactionHeader.billing_end_date,
        TransactionHeader.billing_end_time,
        TransactionHeader.total_net_amount,
        StoreMaster.store_name.label("store_name"),
        case(
            (
                and_(TransactionHeader.billing_end_time >= t1200,
                     TransactionHeader.billing_end_time <= t155959),
                "Afternoon"
            ),
            (
                and_(TransactionHeader.billing_end_time >= t1900,
                     TransactionHeader.billing_end_time <= t215959),
                "Dinner"
            ),
            else_=None
        ).label("DayPart")
    ).join(
        StoreMaster,
        StoreMaster.store_code == TransactionHeader.store_code,
        isouter=True
    ).where(
        TransactionHeader.billing_end_date.between(start_date, end_date),
        or_(
            and_(TransactionHeader.billing_end_time >= t1200,
                 TransactionHeader.billing_end_time <= t155959),
            and_(TransactionHeader.billing_end_time >= t1900,
                 TransactionHeader.billing_end_time <= t215959)
        ),
        func.upper(TransactionHeader.status) == "SALES",
        TransactionHeader.channel.in_([
            "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
        ])
    )

    txn_result = await db.execute(txn_query)
    txns = txn_result.all()

    # 4️⃣ Build interval-based records
    records = []
    interval_mac_map = defaultdict(set)  # For Operation% (distinct 15-min intervals)
    exact_time_mac_map = defaultdict(set)  # For Operational Tills (match SQL: per exact time)
    for h in txns:
        minute = (h.billing_end_time.minute // 15) * 15
        interval_start = datetime.combine(h.billing_end_date,
                                         time(h.billing_end_time.hour, minute))
        records.append({
            "store_code": h.store_code,
            "billing_end_date": h.billing_end_date,
            "interval_start": interval_start,
            "total_net_amount": Decimal(str(h.total_net_amount or 0)),
            "transaction_number": h.transaction_number,
            "mac_id": h.mac_id,
            "store_name": h.store_name,
            "day_part": h.DayPart
        })
        interval_mac_map[(h.store_code, h.billing_end_date, interval_start)].add(h.mac_id)
        # exact timestamp (to second) to mimic GROUP BY [Billing End Time]
        exact_dt = datetime.combine(h.billing_end_date, h.billing_end_time)
        exact_time_mac_map[(h.store_code, h.billing_end_date, exact_dt)].add(h.mac_id)

    # 5️⃣ Aggregate per store/day
    store_day_records = defaultdict(lambda: {
        "store_name": None,
        "intervals": set(),
        "txns": set(),
        "afternoon_amount": Decimal("0"),
        "afternoon_txns": set(),
        "dinner_amount": Decimal("0"),
        "dinner_txns": set(),
    })

    for r in records:
        key = (r["store_code"], r["billing_end_date"])
        d = store_day_records[key]
        d["store_name"] = r["store_name"]
        d["intervals"].add(r["interval_start"])
        d["txns"].add(r["transaction_number"])
        if r["day_part"] == "Afternoon":
            d["afternoon_amount"] += r["total_net_amount"]
            d["afternoon_txns"].add(r["transaction_number"])
        elif r["day_part"] == "Dinner":
            d["dinner_amount"] += r["total_net_amount"]
            d["dinner_txns"].add(r["transaction_number"])

    # 6️⃣ Final output
    output = []
    def all_15_min_intervals():
        intervals = []
        dt = datetime.combine(datetime.today(), time(0, 0))
        for i in range(96):  # 96 intervals of 15 mins in 24 hours
            intervals.append(dt + timedelta(minutes=15 * i))
        return intervals

    full_intervals = all_15_min_intervals()
    for (store_code, date), d in store_day_records.items():
        # Sum of distinct POS per exact time (match SQL behavior)
        operational_tills_sum = 0
        for (s, d_date, exact_dt), macs in exact_time_mac_map.items():
            if s == store_code and d_date == date:
                operational_tills_sum += len(macs)
        print("pos_count",pos_count)
        # SQL-compatible rounding rules
        # Operation%: round(count(distinct intervals)/24, 4) then * 100
        operation_fraction = (Decimal(len(d["intervals"])) / Decimal(24)).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP) if pos_count else Decimal("0")
        operation_percent = float(operation_fraction * Decimal(100))

        # Avg Trans Per Till Per Hour: round(txns / (6*pos), 2)
        avg_txn_per_till_per_hr = (
            (Decimal(len(d["txns"])) / (Decimal(6) * Decimal(pos_count))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if pos_count else Decimal("0")
        )

        # Afternoon/Dinner 3 Hour Sales: round(sum, 4)
        afternoon_sum_4 = d["afternoon_amount"].quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
        dinner_sum_4 = d["dinner_amount"].quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)

        # Afternoon/Dinner Hour Avg Trans Per Till: (rounded sum)/pos_count, no extra rounding
        afternoon_per_till = (afternoon_sum_4 / Decimal(pos_count) if pos_count else Decimal("0"))
        dinner_per_till = (dinner_sum_4 / Decimal(pos_count) if pos_count else Decimal("0"))

        # Avg Trans Per Till: round(txns/pos, 2)
        avg_txn_per_till = (
            (Decimal(len(d["txns"])) / Decimal(pos_count)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if pos_count else Decimal("0")
        )

        # Operational Tills: round(sum(distinct pos per exact time)/(pos*24), 2)
        operational_tills_ratio = (
            (Decimal(operational_tills_sum) / (Decimal(pos_count) * Decimal(24))).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if pos_count else Decimal("0")
        )
        # Calculate Operation Actual Hours 
        operation_actual_hours_value = (operation_percent * 6) / 100
        output.append({
            "Store Code": store_code,
            "Restaurant Name": d["store_name"] or "",
            "Billing End Date": str(date),
            "Operation%": float(operation_percent),
            "Avg Trans Per Till Per Hour": float(avg_txn_per_till_per_hr),
            "Afternoon Hour Avg Trans Per Till": round(float(afternoon_per_till),2),
            "Afternoon 3 Hour Sales": float(afternoon_sum_4),
            "Afternoon 3 Hour Transactions": len(d["afternoon_txns"]),
            "Dinner Hour Avg Trans Per Till": round(float(dinner_per_till),2),
            "Dinner 3 Hour Sales": float(dinner_sum_4),
            "Dinner 3 Hour Transactions": len(d["dinner_txns"]),
            "Avg Trans Per Till": float(avg_txn_per_till),
            "Actual Tills": pos_count,
            "Operational Tills": float(operational_tills_ratio),
            "Operation Ideal Hours": "6",
            "Operation Actual Hours": round(operation_actual_hours_value,2)
        })

    # Prepare headers + data like your reference
    headers = list(output[0].keys()) if output else []
    return {"header": headers, "data": output}


@router.get("/missing-sequence-number/")
async def get_missing_sequance_number(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD format"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD format"),
    db: AsyncSession = Depends(get_app_db),
):
    # Step 1: Fetch all transactions
    base_query = await db.execute(
        select(
            TransactionHeader.store_code,
            TransactionHeader.billing_end_date,
            TransactionHeader.system_date,
            TransactionHeader.mac_id,
            TransactionHeader.pos_terminal_no,
            TransactionHeader.receipt_no
        ).where(
            TransactionHeader.billing_end_date.between(start_date, end_date)
        )
    )
    rows = base_query.fetchall()

    data_rows = []

    for row in rows:
        store_code = row.store_code
        billing_end_date = row.billing_end_date
        system_date = row.system_date
        mac_id = row.mac_id
        pos_terminal_no = row.pos_terminal_no
        base_receipt = row.receipt_no

        # Split receipt
        alfa = base_receipt[:6]
        numeric = int(base_receipt[-10:])

        # Build next & previous
        next_receipt = f"{alfa}{str(numeric+1).zfill(10)}"
        if (numeric - 1) == 0:
            previous_receipt = f"{alfa}{str(numeric).zfill(10)}"
        else:
            previous_receipt = f"{alfa}{str(numeric-1).zfill(10)}"

        # Check if previous receipt exists
        prev_check = await db.execute(
            select(func.count()).where(TransactionHeader.receipt_no == previous_receipt)
        )
        prev_exists = prev_check.scalar()

        if prev_exists == 0:
            data_rows.append({
                "Creation Date": str(system_date),
                "Transaction Date": str(billing_end_date),
                "Receipt No": base_receipt,
                "Store Code": store_code,
                "Mac Id": mac_id,
                "POS Terminal No_": pos_terminal_no,
                "Remarks": "Previous Receipt is missing from Sequence"
            })

    # Dynamically get header from first data row
    headers = list(data_rows[0].keys()) if data_rows else []

    return {
        "length": len(data_rows),
        "header": headers,
        "data": data_rows
    }


@router.get("/day-part-menu-mix-report/")
async def day_part_menu_mix_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        t000000 = time(0, 0, 0)
        t060000 = time(6, 0, 0)
        t060001 = time(6, 0, 1)
        t120000 = time(12, 0, 0)
        t120001 = time(12, 0, 1)
        t160000 = time(16, 0, 0)
        t160001 = time(16, 0, 1)
        t190000 = time(19, 0, 0)
        t190001 = time(19, 0, 1)
        t230000 = time(23, 0, 0)
        t230001 = time(23, 0, 1)
        t235959 = time(23, 59, 59)

        daypart_expr = case(
            (and_(TransactionHeader.billing_end_time >= t060001,
                  TransactionHeader.billing_end_time <= t120000), "Breakfast"),
            (and_(TransactionHeader.billing_end_time >= t120001,
                  TransactionHeader.billing_end_time <= t160000), "Lunch"),
            (and_(TransactionHeader.billing_end_time >= t160001,
                  TransactionHeader.billing_end_time <= t190000), "Snacks"),
            (and_(TransactionHeader.billing_end_time >= t190001,
                  TransactionHeader.billing_end_time <= t230000), "Dinner"),
            (or_(
                and_(TransactionHeader.billing_end_time >= t230001,
                     TransactionHeader.billing_end_time <= t235959),
                and_(TransactionHeader.billing_end_time >= t000000,
                     TransactionHeader.billing_end_time <= t060000),
            ), "Late Night"),
            else_=literal(""),
        ).label("DayPart")

        item_type_expr = case(
            (
                and_(
                    TransactionSalesEntry.deal_no != None,
                    TransactionSalesEntry.deal_no != ""
                ),
                "Deal"
            ),
            else_="Item"
        ).label("ItemType")

        effective_item_code = case(
            (
                and_(
                    TransactionSalesEntry.deal_no != None,
                    TransactionSalesEntry.deal_no != ""
                ),
                TransactionSalesEntry.deal_no
            ),
            else_=TransactionSalesEntry.item_code
        ).label("EffectiveItemCode")

        # ---------- base_subq: NOTE the added TransactionSalesEntry.item_code in group_by ----------
        base_subq = (
            select(
                TransactionSalesEntry.store_code.label("Store Code"),
                effective_item_code.label("Item Code"),
                TransactionSalesEntry.item_description.label("Item Description"),
                item_type_expr,
                TransactionSalesEntry.deal_no.label("Deal No_"),
                TransactionSalesEntry.unique_number.label("Unique Number"),
                TransactionSalesEntry.receipt_no.label("Receipt No_"),
                func.sum(TransactionSalesEntry.item_quantity).label("QtySold"),
                func.sum(TransactionSalesEntry.net_amount).label("NetAmt"),
                daypart_expr,
            )
            .join(
                TransactionHeader,
                TransactionSalesEntry.unique_number == TransactionHeader.transaction_number,
            )
            .where(TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                   func.upper(TransactionSalesEntry.status) == 'SALES', # Filter added by Akash
                   func.upper(TransactionHeader.status) == 'SALES'  # Filter added by Akash
                    ) 
            .group_by(
                TransactionSalesEntry.store_code,
                effective_item_code,                          # grouped by the CASE label
                TransactionSalesEntry.item_description,
                TransactionSalesEntry.deal_no,
                item_type_expr,
                TransactionSalesEntry.unique_number,
                TransactionSalesEntry.receipt_no,
                TransactionHeader.billing_end_time,
                TransactionSalesEntry.item_code,              # <-- ADDED: raw item_code
            )
            .subquery("ItemSoldBaseData")
        )

        daypart_totals = (
            select(
                base_subq.c["Store Code"],
                base_subq.c.DayPart,
                func.sum(base_subq.c.QtySold).label("DayPartQtySold"),
                func.sum(base_subq.c.NetAmt).label("DayPartNetAmt"),
            )
            .group_by(base_subq.c["Store Code"], base_subq.c.DayPart)
            .subquery("DayPartTotals")
        )

        item_summary = (
            select(
                base_subq.c["Store Code"],
                base_subq.c["Item Code"],
                base_subq.c["Item Description"],
                base_subq.c["ItemType"],
                base_subq.c["Deal No_"],
                base_subq.c.DayPart,
                func.sum(base_subq.c.QtySold).label("QtySold"),
                func.sum(base_subq.c.NetAmt).label("NetAmt"),
                func.round(
                    (func.sum(base_subq.c.QtySold) / func.nullif(daypart_totals.c.DayPartQtySold, 0)) * 100, 2
                ).label("QtyPerc"),
                func.round(
                    (func.sum(base_subq.c.NetAmt) / func.nullif(daypart_totals.c.DayPartNetAmt, 0)) * 100, 2
                ).label("NetSalesPerc"),
            )
            .outerjoin(
                daypart_totals,
                and_(
                    base_subq.c["Store Code"] == daypart_totals.c["Store Code"],
                    base_subq.c.DayPart == daypart_totals.c.DayPart,
                ),
            )
            .group_by(
                base_subq.c["Store Code"],
                base_subq.c["Item Code"],
                base_subq.c["Item Description"],
                base_subq.c["ItemType"],
                base_subq.c["Deal No_"],
                base_subq.c.DayPart,
                daypart_totals.c.DayPartQtySold,
                daypart_totals.c.DayPartNetAmt,
            )
            .subquery("ItemSummary")
        )

        def sum_case(daypart: str, column):
            return func.sum(case((item_summary.c.DayPart == daypart, column), else_=0))

        final_stmt = select(
            item_summary.c["Store Code"],
            item_summary.c["Item Code"],
            item_summary.c["Item Description"],
            item_summary.c["ItemType"],
            item_summary.c["Deal No_"],

            sum_case("Breakfast", item_summary.c.QtySold).label("Breakfast Qty"),
            sum_case("Breakfast", item_summary.c.NetAmt).label("Breakfast Net"),
            sum_case("Breakfast", item_summary.c.QtyPerc).label("Breakfast QtyPct"),
            sum_case("Breakfast", item_summary.c.NetSalesPerc).label("Breakfast NetPct"),

            sum_case("Lunch", item_summary.c.QtySold).label("Lunch Qty"),
            sum_case("Lunch", item_summary.c.NetAmt).label("Lunch Net"),
            sum_case("Lunch", item_summary.c.QtyPerc).label("Lunch QtyPct"),
            sum_case("Lunch", item_summary.c.NetSalesPerc).label("Lunch NetPct"),

            sum_case("Snacks", item_summary.c.QtySold).label("Snacks Qty"),
            sum_case("Snacks", item_summary.c.NetAmt).label("Snacks Net"),
            sum_case("Snacks", item_summary.c.QtyPerc).label("Snacks QtyPct"),
            sum_case("Snacks", item_summary.c.NetSalesPerc).label("Snacks NetPct"),

            sum_case("Dinner", item_summary.c.QtySold).label("Dinner Qty"),
            sum_case("Dinner", item_summary.c.NetAmt).label("Dinner Net"),
            sum_case("Dinner", item_summary.c.QtyPerc).label("Dinner QtyPct"),
            sum_case("Dinner", item_summary.c.NetSalesPerc).label("Dinner NetPct"),

            sum_case("Late Night", item_summary.c.QtySold).label("LateNight Qty"),
            sum_case("Late Night", item_summary.c.NetAmt).label("LateNight Net"),
            sum_case("Late Night", item_summary.c.QtyPerc).label("LateNight QtyPct"),
            sum_case("Late Night", item_summary.c.NetSalesPerc).label("LateNight NetPct"),
        ).group_by(
            item_summary.c["Store Code"],
            item_summary.c["Item Code"],
            item_summary.c["Item Description"],
            item_summary.c["ItemType"],
            item_summary.c["Deal No_"],
        )

        res = await db.execute(final_stmt)
        rows = res.fetchall()

        data = []
        for r in rows:
            m = r._mapping
            data.append({
                "Store Code": m["Store Code"],
                "Item Code": m["Item Code"],
                "Item Description": m["Item Description"],
                "Item Type": m["ItemType"],
                # "Deal No_": m["Deal No_"],
                "Breakfast Qty": int(m["Breakfast Qty"] or 0),
                "Breakfast Net": float(m["Breakfast Net"] or 0),
                "Breakfast QtyPct": float(m["Breakfast QtyPct"] or 0),
                "Breakfast NetPct": float(m["Breakfast NetPct"] or 0),
                "Lunch Qty": int(m["Lunch Qty"] or 0),
                "Lunch Net": float(m["Lunch Net"] or 0),
                "Lunch QtyPct": float(m["Lunch QtyPct"] or 0),
                "Lunch NetPct": float(m["Lunch NetPct"] or 0),
                "Snacks Qty": int(m["Snacks Qty"] or 0),
                "Snacks Net": float(m["Snacks Net"] or 0),
                "Snacks QtyPct": float(m["Snacks QtyPct"] or 0),
                "Snacks NetPct": float(m["Snacks NetPct"] or 0),
                "Dinner Qty": int(m["Dinner Qty"] or 0),
                "Dinner Net": float(m["Dinner Net"] or 0),
                "Dinner QtyPct": float(m["Dinner QtyPct"] or 0),
                "Dinner NetPct": float(m["Dinner NetPct"] or 0),
                "LateNight Qty": int(m["LateNight Qty"] or 0),
                "LateNight Net": float(m["LateNight Net"] or 0),
                "LateNight QtyPct": float(m["LateNight QtyPct"] or 0),
                "LateNight NetPct": float(m["LateNight NetPct"] or 0),
            })

        headers = list(data[0].keys()) if data else []
        return {"length": len(data), "header": headers, "data": data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

@router.get("/get-crm-report")
async def crm_report(
    start_date: str = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: str = Query(..., description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # parse dates
        start_date_obj = datetime.strptime(start_date, "%Y-%m-%d").date()
        end_date_obj = datetime.strptime(end_date, "%Y-%m-%d").date()

        # ---- query A: total transactions per store/employee/channel ----
        a_stmt = (
            select(
                TransactionHeader.store_code.label("StoreCode"),
                TransactionHeader.employee_code.label("EmployeeCode"),
                TransactionHeader.channel.label("Channel"),
                func.count(TransactionHeader.transaction_number).label("TotalTxn"),
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionHeader.channel) == "DINE-IN",
            )
            .group_by(
                TransactionHeader.store_code,
                TransactionHeader.employee_code,
                TransactionHeader.channel,
            )
        )

        # ---- query B: CRM transactions (mobile present) ----
        b_stmt = (
            select(
                TransactionHeader.store_code.label("StoreCode"),
                TransactionHeader.employee_code.label("EmployeeCode"),
                TransactionHeader.channel.label("Channel"),
                func.count(TransactionHeader.transaction_number).label("CRMTxn"),
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date_obj, end_date_obj),
                func.upper(TransactionHeader.status) == "SALES",
                func.upper(TransactionHeader.channel) == "DINE-IN",
                or_(
                    TransactionHeader.mobile_number.isnot(None),
                    TransactionHeader.mobile_number != "",
                ),
            )
            .group_by(
                TransactionHeader.store_code,
                TransactionHeader.employee_code,
                TransactionHeader.channel,
            )
        )

        # execute both queries
        a_res = await db.execute(a_stmt)
        a_rows = [dict(r._mapping) for r in a_res.fetchall()] or []

        b_res = await db.execute(b_stmt)
        b_rows = [dict(r._mapping) for r in b_res.fetchall()] or []

        # build dictionaries keyed by (store, employee, channel)
        totals = {}
        for r in a_rows:
            key = (r["StoreCode"], r["EmployeeCode"], r["Channel"])
            totals[key] = int(r["TotalTxn"])

        crms = {}
        for r in b_rows:
            key = (r["StoreCode"], r["EmployeeCode"], r["Channel"])
            crms[key] = int(r["CRMTxn"])

        # fetch store names for any stores we found (simple lookup)
        store_codes = list({k[0] for k in totals.keys()})
        store_map = {}
        if store_codes:
            s_stmt = select(StoreMaster.store_code, StoreMaster.store_name).where(
                StoreMaster.store_code.in_(store_codes)
            )
            s_res = await db.execute(s_stmt)
            for r in s_res.fetchall():
                code, name = r
                store_map[code] = name

        # build final rows list (DateRange same as SQL: "start..end")
        date_range_str = f"{start_date}..{end_date}"
        user_rows = await db.execute(select(UserMaster.user_id, UserMaster.user_name))
        user_map = {row.user_id: row.user_name for row in user_rows.all()}
        result_rows = []
        for key, total in totals.items():
            store_code, emp_code, channel = key
            crm = crms.get(key, 0)
            hit_ratio = round((crm / total) * 100, 2) if total > 0 else 0.0

            row = {
                "Store Code": store_code,
                "Store Name": store_map.get(store_code, None),
                "Employee Code": emp_code,
                "Employee Name": user_map.get(emp_code, None),
                "Channel": channel,
                # "Date Range": date_range_str,
                "CRM Txn": crm,
                "Total Txn": total,
                "Hit Ratio": hit_ratio,
            }
            result_rows.append(row)

        # optional ordering like your SQL (by store, then employee)
        result_rows.sort(key=lambda x: (x["Store Code"] or "", x["Employee Code"] or ""))

        return {
            "Count": len(result_rows),
            "header": list(result_rows[0].keys()) if result_rows else [],
            "data": result_rows,
        }

    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid date format. Use YYYY-MM-DD.")
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.get("/daily-banking-report/")
async def get_daily_banking_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Daily Banking Report:
    Shows cash sales, petty cash, variance, and banking details per store/day.
    """
    try:
        # Aliases
        Store = StoreMaster
        DESV = DayEndSaleVariance 

        # Build query
        stmt = (
            select(
                Store.store_code.label("store_number"),
                Store.store_name.label("store_name"),
                DESV.business_date.label("business_date"),
                func.datename(text("WEEKDAY"), DESV.business_date).label("business_day"),
                DESV.cash_to_be_deposited.label("cash_to_be_deposited"),
                DESV.banking_made_for_day.label("banking_made_for_day"),
                DESV.petty_cash_pull.label("petty_cash_pull"),
                DESV.petty_cash_document_id.label("petty_cash_pull_id"),
                DESV.difference_in_banking.label("difference_in_banking"),
                DESV.day_end_remark.label("day_end_remark"),
                # DESV.banking_made_for_day.label("banking_mod"),
            )
            .join(Store, Store.store_code == DESV.store_code, isouter=True)
            .where(DESV.business_date.between(start_date, end_date),
                   DESV.status == 'completed',)
            .order_by(Store.store_code, DESV.business_date)
        )

        result = await db.execute(stmt)
        rows = result.fetchall()    

        # Define headers for frontend
        headers = [
            "Store Number", "Store Name", "Business Date", "Business Day",
            "Cash To Be Deposited", "Banking Made For Day", "Petty Cash Pull", "Petty Cash Document ID",
            "Difference In Banking", "Banking Remarks"
        ]

        # Map rows to dict
        data = [
            {
                "Store Number": r.store_number,
                "Store Name": r.store_name,
                "Business Date": str(r.business_date),
                "Business Day": r.business_day,
                "Cash To Be Deposited": round(float(r.cash_to_be_deposited or 0), 2),
                "Banking Made For Day": round(float(r.banking_made_for_day or 0), 2),
                "Petty Cash Pull": round(float(r.petty_cash_pull or 0), 2),
                "Petty Cash Document ID": r.petty_cash_pull_id,
                "Difference In Banking": round(float(r.difference_in_banking or 0), 2),
                "Banking Remarks": r.day_end_remark,
                # "Banking Made For Day": round(float(r.banking_mod or 0), 2),
            }
            for r in rows
        ]

        return {"header": headers, "data": data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generating Daily Banking Report: {str(e)}")

@router.get("/giftcard-redemption-report")
async def get_giftcard_redemption_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD format"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD format"),
    db: AsyncSession = Depends(get_app_db)
):
    # inside your endpoint, before building stmt:
    tender_display_name = case(
        (
            and_(
                TenderMaster.tender_sub_grouping.isnot(None),
                TenderMaster.tender_sub_grouping != "0",
                TenderMaster.tender_sub_grouping != ""
            ),
            TenderMaster.tender_sub_grouping
        ),
        else_=TenderMaster.tender_name
    ).label("Tender_Name")

    # ORM Query with date filtering
    stmt = (
        select(
            literal("KFC").label("Brand"),  # static value
            StoreMaster.store_code,
            StoreMaster.store_name,
            TransactionHeader.pos_terminal_no,
            TransactionHeader.receipt_no,
            TransactionPaymentEntry.payment,
            TransactionHeader.billing_end_date,
            TransactionHeader.billing_end_time,
            TransactionPaymentEntry.gift_card_no, 
            TransactionPaymentEntry.tender_code,
            # TransactionPaymentEntry.tender_name
            tender_display_name,  
        )
        .join(TransactionHeader, TransactionPaymentEntry.unique_number == TransactionHeader.transaction_number)
        .join(StoreMaster, TransactionHeader.store_code == StoreMaster.store_code)
        .join(
            TenderMaster,
            and_(
                TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
                TenderMaster.store_code == TransactionPaymentEntry.store_code,  # ← include store code
            ),
            isouter=True  # outer join
        )
        .where(
            TransactionHeader.status == "Sales",
            TransactionPaymentEntry.status == "Sales",
            TransactionPaymentEntry.gift_card_no.isnot(None),
            cast(TransactionHeader.billing_end_date, Date).between(start_date, end_date)
        )
        .order_by(TransactionHeader.billing_end_date, TransactionHeader.billing_end_time)
    )

    result = await db.execute(stmt)
    rows = result.all()

    # Convert to list of dicts
    data = [
        {
            "Brand": row[0],
            "Store No": row[1],
            "Name": row[2],
            "POS Terminal No": row[3],
            "Receipt No": row[4],
            "Amount": row[5] if row[5] is not None else 0,
            "Date": row[6],
            "Time": row[7],
            "GC Redeem Card No": row[8],
            "Tender Code": row[9] if row[9] is not None else "",
            "Tender Name": row[10] if row[10] is not None else "",
        }
        for row in rows
    ]

    headers = list(data[0].keys()) if data else []
    count = len(data)
    return {
        "count": count,
        "headers": headers,
        "data": data
        }

#===============================================================
@router.post("/get-tender-wise-statement-summary")
async def get_tender_wise_statement_summary(
    filters: TenderPostingFilterSchema,
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # Convert query params to datetime
        start_date_obj = datetime.strptime(filters.start_date, "%Y-%m-%d")
        end_date_obj = datetime.strptime(filters.end_date, "%Y-%m-%d")

        Header = StoreStatementPostingHeader
        Summary = StoreStatementPostingSummary
        Store = StoreMaster  

        # build the display name expression (keep as is)
        tender_display_name = case(
            (
                and_(
                    TenderMaster.tender_sub_grouping.isnot(None),
                    TenderMaster.tender_sub_grouping != "0",
                    TenderMaster.tender_sub_grouping != ""
                ),
                TenderMaster.tender_sub_grouping
            ),
            else_=TenderMaster.tender_name
        ).label("tender_name") 

        # Base query
        stmt = (
            select(
                Header.store_code,
                Store.store_name,   
                Header.business_date,
                # Summary.tender_name,
                tender_display_name,
                func.sum(Summary.system_amount).label("system_amount"),
                func.sum(Summary.declared_amount).label("declared_amount"),
                func.sum(Summary.cash_pull_amount).label("cash_pull_amount"),
                func.sum(Summary.recovery_amount).label("recovery_amount"),
                func.sum(Summary.excess_amount).label("excess_amount"),
                func.sum(Summary.difference_amount).label("difference_amount"),
                func.sum(Summary.tender_jumbling).label("tender_jumbling_total"),
                func.sum(Summary.cash_pull_amount).label("cash_pull_total"),
                func.string_agg(cast(Summary.remarks, String(4000)), literal_column("' | '")).label("remarks"),
            )
            .join(Summary, Header.posting_id == Summary.posting_id)
            .join(Store, Header.store_code == Store.store_code)
            # NEW: join TenderMaster by store + tender name
            .outerjoin(
                TenderMaster,
                and_(
                    TenderMaster.store_code == Header.store_code,
                    cast(Summary.tender_id, Integer) == TenderMaster.tender_id,
                ),
            ) 
            .where(
                Header.business_date.between(start_date_obj, end_date_obj),
                Summary.tender_name != "Float Amount"
            )
            .group_by(
                Header.store_code,
                Store.store_name,  
                Header.business_date,
                TenderMaster.tender_name,
                TenderMaster.tender_sub_grouping,
            )
        )

        # Apply filters
        if filters.store_codes:
            stmt = stmt.where(Header.store_code.in_(filters.store_codes))
        if filters.tender_names:
            stmt = stmt.where(tender_display_name.in_(filters.tender_names))

        # 5) ordering
        # stmt = stmt.order_by(Header.store_code, Header.business_date, tender_display_name)

        # Count query
        total_stmt = select(func.count()).select_from(stmt.order_by(None).subquery())
        total = await db.scalar(total_stmt)

        # Pagination
        offset = (filters.page - 1) * (filters.page_size or total)
        stmt = stmt.order_by(Header.store_code, Header.business_date, tender_display_name)
        if filters.page_size:
            stmt = stmt.offset(offset).limit(filters.page_size)
        else:
            stmt = stmt.offset(offset)

        # Execute query
        rows = (await db.execute(stmt)).all() or []

        # Filter out rows where all numeric fields are 0 and remarks is null
        def is_zero_row(r):
            numeric_fields = [
                r.system_amount, r.declared_amount, r.cash_pull_amount,
                r.recovery_amount, r.excess_amount, r.difference_amount,
                r.tender_jumbling_total, r.cash_pull_total
            ]
            return all((x in [None, 0] for x in numeric_fields)) and (r.remarks in [None, ""])

        filtered_rows = [r for r in rows if not is_zero_row(r)]

        # Prepare response
        summary_data = []
        total_system_amount = sum(float(r.system_amount or 0) for r in filtered_rows)
        total_declared_amount = sum(float(r.declared_amount or 0) for r in filtered_rows)

        for r in filtered_rows:
            summary_data.append({
                "Store Code": r.store_code,
                "Store Name": r.store_name, 
                "Business Date": str(r.business_date),
                "Tender Name": r.tender_name,
                "System Amount": round(float(r.system_amount or 0), 2),
                "Declared Amount": round(float(r.declared_amount or 0), 2),
                "Cash Pull Amount": round(float(r.cash_pull_amount or 0), 2),
                "Recovery Amount": round(float(r.recovery_amount or 0), 2),
                "Excess Amount": round(float(r.excess_amount or 0), 2),
                "Difference Amount": round(float(r.difference_amount or 0), 2),
                "Tender Jumbling Total": round(float(r.tender_jumbling_total or 0), 2),
                "Cash Pull Total": round(float(r.cash_pull_total or 0), 2),
                "Remarks": r.remarks or None
            })

        # Header keys
        header_keys = [
            "Store Code", "Store Name", "Business Date", "Tender Name", "System Amount", "Declared Amount",
            "Cash Pull Amount", "Recovery Amount", "Excess Amount", "Difference Amount",
            "Tender Jumbling Total", "Cash Pull Total", "Remarks"
        ]

        # Get filter key values (for dropdowns)
        # filter_stmt = select(
        #     Header.store_code,
        #     Summary.tender_name,
        # ).distinct()
        filter_stmt = (
            select(
                Header.store_code,
                tender_display_name,  # <- was Summary.tender_name
            )
            .join(Summary, Header.posting_id == Summary.posting_id)
            .outerjoin(
                TenderMaster,
                and_(
                    TenderMaster.store_code == Header.store_code,
                    # TenderMaster.tender_id == Summary.tender_id,
                    cast(Summary.tender_id, Integer) == TenderMaster.tender_id,  
                ),
            )
            .distinct()
        )

        filter_rows = await db.execute(filter_stmt)
        filter_data = filter_rows.all()
        store_codes = sorted({row[0] for row in filter_data if row[0]})
        tender_names = sorted({row[1] for row in filter_data if row[1]})

        page_size_val = filters.page_size or total
        total_pages = ((total + page_size_val - 1) // page_size_val) if page_size_val > 0 else 0

        return {
            "start_date": filters.start_date,
            "end_date": filters.end_date,
            "store_codes": filters.store_codes,
            "tender_names": filters.tender_names,
            "total": len(filtered_rows),
            "page": filters.page,
            "page_size": filters.page_size or len(filtered_rows),
            "total_pages": total_pages,
            "total_system_amount": total_system_amount,
            "total_declared_amount": total_declared_amount,
            "headers": header_keys,
            "data": summary_data,
            "filter_keys": {
                "store_codes": store_codes,
                "tender_names": tender_names,
            },
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

    

@router.get("/check-reprint-report/")
async def get_check_reprint_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Check Reprint Report with names from UserMaster.
    Filters only by Billing End Date.
    """
    try:
        # Aliases for UserMaster
        UM1 = aliased(UserMaster)  # Original Check Cashier
        UM2 = aliased(UserMaster)  # Reprint Cashier
        UM3 = aliased(UserMaster)  # Reprint Authorized Manager

        # Step 1: Subquery - DISTINCT tender names
        distinct_tenders_subq = (
            select(
                TransactionPaymentEntry.unique_number.label("unique_number"),
                TransactionPaymentEntry.tender_name.label("tender_name"),
            ).where(TransactionPaymentEntry.status == "sales") 
            .distinct()
            .subquery()
        )

        # Step 2: STRING_AGG with explicit separator cast
        payment_concat_subq = (
            select(
                distinct_tenders_subq.c.unique_number.label("unique_number"),
                func.string_agg(
                    distinct_tenders_subq.c.tender_name,
                    cast(literal_column("' | '"), String(10))
                ).label("Tender Detail"),
            )
            .group_by(distinct_tenders_subq.c.unique_number)
            .subquery()
        )

        stmt = (
            select(
                TransactionHeader.billing_end_date.label("Check Date"),
                TransactionHeader.store_code.label("Store Code"),
                StoreMaster.store_name.label("Store Name"),
                TransactionHeader.receipt_no.label("Receipt No."),
                TransactionHeader.employee_code.label("Cashier ID"),
                TransactionHeader.manager_code.label("Manager ID"),
                TransactionHeader.bill_no.label("Check No"),
                TransactionHeader.payment.label("Check Amount"),
                TransactionHeader.billing_start_time.label("Check Open Time"),
                TransactionHeader.billing_end_time.label("Check Closed Time"),
                ReprintLogs.reprint_date.label("Reprint Date"),
                ReprintLogs.reprint_time.label("Reprint Time"),
                UM1.user_name.label("Original Check Cashier"),
                UM2.user_name.label("Reprint Cashier"),
                UM3.user_name.label("Reprint Authorized Manager"),
                payment_concat_subq.c["Tender Detail"],
            )
            .join(ReprintLogs, TransactionHeader.transaction_number == ReprintLogs.unique_no)
            .join(StoreMaster, TransactionHeader.store_code == StoreMaster.store_code)
            .outerjoin(UM1, TransactionHeader.employee_code == UM1.user_id)
            .outerjoin(UM2, ReprintLogs.cashier_id == UM2.user_id)
            .outerjoin(UM3, ReprintLogs.manager_id == UM3.user_id)
            .outerjoin(payment_concat_subq, payment_concat_subq.c.unique_number == TransactionHeader.transaction_number)
            .where(TransactionHeader.billing_end_date.between(start_date, end_date))
            .order_by(
                TransactionHeader.billing_end_date,
                TransactionHeader.store_code,
                TransactionHeader.bill_no,
                ReprintLogs.reprint_date,
                ReprintLogs.reprint_time,
            )
        )

        result = await db.execute(stmt)
        rows = result.fetchall()

        if not rows:
            return {"header": [], "data": []}

        # Dynamic headers
        headers = list(rows[0]._mapping.keys())

        # Convert rows to dict
        data = [dict(r._mapping) for r in rows]

        return {"header": headers, "data": data}

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error generating Check Reprint Report: {str(e)}",
        )

@router.get("/get-sales-gain-loss-report/")
async def get_sales_gain_loss_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Sales Gain/Loss Report:
    Shows day-wise gain/loss analysis based on sales variance.
    """
    try:
        # Aliases
        Store = StoreMaster
        DESV = DayEndSaleVariance

        # Build query
        stmt = (
            select(
                DESV.business_date.label("business_date"),
                Store.store_code.label("store_code"),
                Store.store_name.label("store_name"),
                func.sum(cast(DESV.last_six_week_sales, DECIMAL(18, 2))).label("six_weeks_avg_sales"),
                func.sum(cast(DESV.todays_sales, DECIMAL(18, 2))).label("day_sales"),
                func.sum(cast(DESV.sales_difference, DECIMAL(18, 2))).label("sales_difference"),
                func.avg(cast(DESV.sales_variance_percent, DECIMAL(18, 2))).label("variance_percent"),
                func.max(DESV.reason_sales).label("reason_for_gain_loss"),
                func.sum(cast(DESV.sales_gain_loss_amount, DECIMAL(18, 2))).label("gain_loss_amount"),
                func.min(DESV.start_time).label("start_time"),
                func.max(DESV.end_time).label("end_time"),
            )
            .join(Store, Store.store_code == DESV.store_code, isouter=True)
            .where(DESV.business_date.between(start_date, end_date))
            .group_by(DESV.business_date, Store.store_code, Store.store_name)
            .order_by(DESV.business_date, Store.store_code)
        )

        result = await db.execute(stmt)
        rows = result.fetchall()

        # Define headers for frontend
        headers = [
            "Business Date", "Store Code", "Store Name",
            "6 Weeks Avg Sales", "Day Sales", "Sales Difference",
            "Variance %", "Reason for Gain/Loss", "Gain/Loss Amount",
            "Start Time", "End Time", "Total Time"
        ]

        # Map rows to dict
        data = []
        for r in rows:
            total_time = None
            if r.start_time and r.end_time:
                start_dt = datetime.combine(date.today(), r.start_time)
                end_dt = datetime.combine(date.today(), r.end_time)
                if end_dt < start_dt:  
                    end_dt += timedelta(days=1)
                total_seconds = (end_dt - start_dt).total_seconds()
                hours = int(total_seconds // 3600)
                minutes = int((total_seconds % 3600) // 60)
                seconds = int(total_seconds % 60)
                total_time = f"{hours:02}:{minutes:02}:{seconds:02}"

            data.append({
                "Business Date": str(r.business_date),
                "Store Code": r.store_code,
                "Store Name": r.store_name,
                "6 Weeks Avg Sales": round(float(r.six_weeks_avg_sales or 0), 2),
                "Day Sales": round(float(r.day_sales or 0), 2),
                "Sales Difference": round(float(r.sales_difference or 0), 2),
                "Variance %": round(float(r.variance_percent or 0), 2),
                "Reason for Gain/Loss": r.reason_for_gain_loss,
                "Gain/Loss Amount": round(float(r.gain_loss_amount or 0), 2),
                "Start Time": str(r.start_time) if r.start_time else None,
                "End Time": str(r.end_time) if r.end_time else None,
                "Total Time": total_time,
            })

        return {"header": headers, "data": data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generating Sales Gain/Loss Report: {str(e)}")


@router.get("/get-cash-pull-report/")
async def get_cash_pull_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Cash Pull Report:
    Shows cash pull details store-wise with cashier, manager, and device info.
    Also returns totals of cash pull amounts grouped by Business Date.
    """
    try:
        Logs = CashPullLog
        Store = StoreMaster
        Cashier = aliased(UserMaster, name="cashier")   
        Manager = aliased(UserMaster, name="manager")   
        Device = DeviceMaster
        Till = TillStatus

        # ---- Main Detail Query ----
        stmt = (
            select(
                Store.store_code.label("store_code"),
                Store.store_name.label("store_name"),
                Logs.business_date.label("business_date"),
                Logs.cash_pull_time.label("cash_pull_time"),
                Cashier.user_name.label("cashier_name"),
                Device.device_id.label("pos_till_no"),
                Device.device_name.label("pos_till_name"),
                Manager.user_name.label("manager_name"),
                Logs.cash_pull_amount.label("cash_pull_amount"),
                Till.till_amount.label("till_total"),
            )
            .join(Device, Device.device_id == Logs.mac_id, isouter=True)
            .join(Store, Store.store_code == Device.store_code, isouter=True)  
            .join(Cashier, Cashier.user_id == Logs.cashier_id, isouter=True)
            .join(Manager, Manager.user_id == Logs.manager_id, isouter=True)
            .join(Till, Till.till_device_id == Logs.mac_id, isouter=True)       
            .where(Logs.business_date.between(start_date, end_date))
            .order_by(Logs.business_date, Store.store_code, Logs.cash_pull_time)
        )

        result = await db.execute(stmt)
        rows = result.fetchall()

        headers = [
            "Store Code", "Store Name", "Business Date", "Cash Pull Time",
            "Cashier Name", "POS Till No", "POS Till Name",
            "Manager Name", "Cash Pull Amount", "Till Total"
        ]

        data = [
            {
                "Store Code": r.store_code,
                "Store Name": r.store_name,
                "Business Date": str(r.business_date),
                "Cash Pull Time": str(r.cash_pull_time),
                "Cashier Name": r.cashier_name,
                "POS Till No": r.pos_till_no,
                "POS Till Name": r.pos_till_name,
                "Manager Name": r.manager_name,
                "Cash Pull Amount": round(float(r.cash_pull_amount or 0), 2),
                "Till Total": round(float(r.till_total or 0), 2),
            }
            for r in rows
        ]

        # ---- Aggregation Query (Totals per Business Date) ----
        total_stmt = (
            select(
                Logs.business_date.label("business_date"),
                func.round(func.sum(Logs.cash_pull_amount), 2).label("total_cash_pull")
            )
            .join(Device, Device.device_id == Logs.mac_id, isouter=True)
            .join(Store, Store.store_code == Device.store_code, isouter=True)
            .where(Logs.business_date.between(start_date, end_date))
            .group_by(Logs.business_date)
            .order_by(Logs.business_date)
        )

        total_result = await db.execute(total_stmt)
        totals = [
            {"Business Date": str(r.business_date), "Total Cash Pull": float(r.total_cash_pull or 0)}
            for r in total_result.fetchall()
        ]

        return {
            "header": headers,
            "data": data,
            "totals": totals   
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generating Cash Pull Report: {str(e)}")
    

@router.get("/bkfast-mdnight-chwise-sl-report/")
async def get_bkfast_mdnight_chwise_sl_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Helper: quantize numbers to 2 decimal places
        def quantize_value(val):
            if isinstance(val, (float, Decimal, int)):
                return "{:.2f}".format(Decimal(val).quantize(Decimal('0.01'), rounding=ROUND_HALF_UP))
            return val

        # ---------------------------
        # Expressions
        # ---------------------------
        daypart_expr = case(
            (and_(TransactionHeader.billing_end_time >= time(6, 0, 0),
                  TransactionHeader.billing_end_time <= time(11, 59, 59)), "Breakfast"),
            (and_(TransactionHeader.billing_end_time >= time(0, 0, 0),
                  TransactionHeader.billing_end_time <= time(5, 59, 59)), "Midnight"),
            else_="Other"
        ).label("DayPart")

        hour_slot_expr = func.concat(
            func.right(
                func.concat('0', cast(func.datepart(text('hour'), TransactionHeader.billing_end_time), String(2))),
                2
            ),
            ':00'
        ).label("HourSlot")

        base_query = (
            select(
                TransactionHeader.transaction_number.label("transaction_id"),
                TransactionHeader.billing_end_date,
                TransactionHeader.billing_end_time,
                TransactionHeader.channel,
                TransactionHeader.total_net_amount.label("NetSales"),
                daypart_expr,
                hour_slot_expr
            )
            .where(
                TransactionHeader.billing_end_date.between(start_date, end_date),
                TransactionHeader.is_refund == False,
                func.upper(TransactionHeader.status) == 'SALES'  # Filter added by Akash
            )
            .subquery()
        )

        channels = ['DINE-IN', 'DRIVE-THRU', 'TAKEAWAY', 'WEB-DELIVERY', 'ZOMATO', 'SWIGGY', 'ODC']

        # ---------------------------
        # DayPart Summary
        # ---------------------------
        daypart_select = [
            base_query.c.DayPart.label("Day Part Wise"),
            func.sum(base_query.c.NetSales).label("Net Sales"),
            func.count(func.distinct(base_query.c.transaction_id)).label("Total Tranx"),
            (func.sum(base_query.c.NetSales) /
             func.nullif(func.count(func.distinct(base_query.c.transaction_id)), 0)).label("Total APC")
        ]

        for ch in channels:
            daypart_select.append(
                func.sum(case((base_query.c.channel == ch, base_query.c.NetSales), else_=0)).label(f"{ch} Sales")
            )
            daypart_select.append(
                func.count(func.distinct(case((base_query.c.channel == ch, base_query.c.transaction_id), else_=None))).label(f"{ch} Tranx")
            )
            daypart_select.append(
                (func.sum(case((base_query.c.channel == ch, base_query.c.NetSales), else_=0)) /
                 func.nullif(func.count(func.distinct(case((base_query.c.channel == ch, base_query.c.transaction_id), else_=None))), 0)
                ).label(f"{ch} APC")
            )

        # Aggregator (Swiggy + Zomato)
        daypart_select.append(
            func.sum(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.NetSales), else_=0)).label("Aggregator Sales")
        )
        daypart_select.append(
            func.count(func.distinct(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.transaction_id), else_=None))).label("Aggregator Tranx")
        )
        daypart_select.append(
            (func.sum(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.NetSales), else_=0)) /
             func.nullif(func.count(func.distinct(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.transaction_id), else_=None))), 0)
            ).label("Aggregator APC")
        )

        daypart_stmt = (
            select(*daypart_select)
            .where(base_query.c.DayPart.in_(["Breakfast", "Midnight"]))
            .group_by(base_query.c.DayPart)
            .order_by(base_query.c.DayPart)
        )

        res_daypart = await db.execute(daypart_stmt)
        daypart_rows = [dict(r._mapping) for r in res_daypart.fetchall()]

        # Quantize all numeric fields
        for row in daypart_rows:
            for k, v in row.items():
                row[k] = quantize_value(v)
        
        if daypart_rows:
            total_row = {"Day Part Wise": "Total"}
            numeric_keys = [k for k in daypart_rows[0].keys() if k != "Day Part Wise"]

            # 1️⃣ Step 1: Compute sum for Sales and Tranx columns
            sum_data = {}
            for key in numeric_keys:
                sum_val = Decimal("0.00")
                for r in daypart_rows:
                    val = r.get(key)
                    try:
                        if val not in [None, "null", ""]:
                            sum_val += Decimal(str(val))
                    except:
                        pass
                sum_data[key] = sum_val

            # 2️⃣ Step 2: Calculate APC columns properly
            for key in numeric_keys:
                if "APC" in key:
                    sales_key = key.replace(" APC", " Sales")
                    tranx_key = key.replace(" APC", " Tranx")

                    total_sales = sum_data.get(sales_key, Decimal("0.00"))
                    total_tranx = sum_data.get(tranx_key, Decimal("0.00"))

                    if total_tranx > 0:
                        total_row[key] = "{:.2f}".format(total_sales / total_tranx)
                    else:
                        total_row[key] = None
                else:
                    total_row[key] = "{:.2f}".format(sum_data[key])

            # 3️⃣ Append total row at the end
            daypart_rows.append(total_row)

        length_daypart_rows = len(daypart_rows)
        daypart_headers = list(daypart_rows[0].keys()) if daypart_rows else []
        length_daypart_headers = len(daypart_headers)

        # ---------------------------
        # Hourly Summary
        # ---------------------------
        hourly_select = [
            base_query.c.HourSlot.label("Hourly wise"),
            func.sum(base_query.c.NetSales).label("Net Sales"),
            func.count(func.distinct(base_query.c.transaction_id)).label("Total Tranx"),
            (func.sum(base_query.c.NetSales) /
             func.nullif(func.count(func.distinct(base_query.c.transaction_id)), 0)).label("Total APC")
        ]

        for ch in channels:
            hourly_select.append(
                func.sum(case((base_query.c.channel == ch, base_query.c.NetSales), else_=0)).label(f"{ch} Sales")
            )
            hourly_select.append(
                func.count(func.distinct(case((base_query.c.channel == ch, base_query.c.transaction_id), else_=None))).label(f"{ch} Tranx")
            )
            hourly_select.append(
                (func.sum(case((base_query.c.channel == ch, base_query.c.NetSales), else_=0)) /
                 func.nullif(func.count(func.distinct(case((base_query.c.channel == ch, base_query.c.transaction_id), else_=None))), 0)
                ).label(f"{ch} APC")
            )

        # Aggregator
        hourly_select.append(
            func.sum(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.NetSales), else_=0)).label("Aggregator Sales")
        )
        hourly_select.append(
            func.count(func.distinct(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.transaction_id), else_=None))).label("Aggregator Tranx")
        )
        hourly_select.append(
            (func.sum(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.NetSales), else_=0)) /
             func.nullif(func.count(func.distinct(case((base_query.c.channel.in_(["SWIGGY", "ZOMATO"]), base_query.c.transaction_id), else_=None))), 0)
            ).label("Aggregator APC")
        )

        hourly_stmt = (
            select(*hourly_select)
            .where(base_query.c.DayPart.in_(["Breakfast", "Midnight"]))
            .group_by(base_query.c.HourSlot)
            .order_by(base_query.c.HourSlot)
        )

        res_hourly = await db.execute(hourly_stmt)
        hourly_rows = [dict(r._mapping) for r in res_hourly.fetchall()]

        # Quantize all numeric fields
        for row in hourly_rows:
            for k, v in row.items():
                row[k] = quantize_value(v)

        hourly_headers = list(hourly_rows[0].keys()) if hourly_rows else []

        # ---------------------------
        # Return response
        # ---------------------------
        return {
            "DayPartSummary": {
                "length": length_daypart_rows,
                "headers": daypart_headers,
                "data": daypart_rows
            },
            "HourlySummary": {
                "length": length_daypart_headers,
                "headers": hourly_headers,
                "data": hourly_rows
            }
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

@router.get("/deal-items-report")
async def deal_items_report(db: AsyncSession = Depends(get_app_db)):

    # Build query: join DealHeader -> DealLine -> ItemMaster (only for Item)
    query = (
        select(
            DealHeader.deal_no.label("parent_item_id"),
            DealHeader.deal_description.label("parent_item_name"),
            DealLine.hierarchy_id.label("child_item_code"),
            DealLine.item_hierarchy.label("item_hierarchy"),
            ItemMaster.item_description.label("item_description"),
            DealLine.hierarchy_description.label("hierarchy_description")
        )
        .join(DealLine, DealHeader.deal_no == DealLine.deal_no)
        .outerjoin(
            ItemMaster,
            (DealLine.hierarchy_id == ItemMaster.item_no) & (DealLine.item_hierarchy == "Item")
        )
        .order_by(DealHeader.deal_no, DealLine.line_no)
    )

    result = await db.execute(query)
    rows = result.all()

    # Build the report with only 5 columns
    report = [
        {
            "Parent Item ID": row.parent_item_id,
            "Parent Item Name": row.parent_item_name,
            "Child Item Code": row.child_item_code,
            "Description": row.item_description if row.item_hierarchy == "Item" and row.item_description else row.hierarchy_description,
            "Item Hierarchy": row.item_hierarchy
        }
        for row in rows
    ]

    # Dynamic headers
    headers = list(report[0].keys()) if report else []

    return {"headers": headers, "data": report}

# ---------------------------Till Assign and Closure Report----------------------------
@router.get("/get-till-audit-report/")
async def get_till_assign_closure_report(
    start_date: datetime = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: datetime = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db)
):
    """
    Till Audit Report using SQLAlchemy ORM
    """
    try:
        # Aliases
        Cashier = aliased(UserMaster, name="cashier")
        TillLog = TillAssignUnassignLog

        # CTE for Till Audit info
        till_audit_cte = (
            select(
                TransactionLogs.employee_code.label("cashier_id"),
                TransactionLogs.action_date.label("action_date"),
                TransactionLogs.action_time.label("till_audit_time"),
                UserMaster.user_name.label("manager_name_till_audit")
            )
            .join(UserMaster, UserMaster.user_id == TransactionLogs.manager_code, isouter=True)
            .where(TransactionLogs.type == "Till Audit")
        ).cte("till_audit_cte")

        # Main query
        stmt = (
            select(
                StoreMaster.store_name.label("store_name"),
                TillLog.business_date.label("date"),
                Cashier.user_name.label("cashier_name"),
                DeviceMaster.device_name.label("terminal_name"),
                func.max(case((TillLog.action_type == "ASSIGN", TillLog.manager_code), else_=None)).label("manager_name_till"),
                till_audit_cte.c.manager_name_till_audit.label("manager_name_till_audit"),
                func.max(case((TillLog.action_type == "UNASSIGN", TillLog.manager_code), else_=None)).label("manager_name_close_till"),
                func.max(case((TillLog.action_type == "ASSIGN", TillLog.created_time), else_=None)).label("assign_till_time"),
                till_audit_cte.c.till_audit_time.label("till_audit_time"),
                func.max(case((TillLog.action_type == "UNASSIGN", TillLog.created_time), else_=None)).label("close_till_time"),
                StoreStatementPostingHeader.creation_time.label("posted_statement_time")
            )
            .join(StoreMaster, StoreMaster.store_code == TillLog.store_code, isouter=True)
            .join(Cashier, Cashier.user_id == TillLog.cashier_id, isouter=True)
            .join(DeviceMaster, DeviceMaster.device_id == TillLog.mac_id, isouter=True)
            .join(StoreStatementPostingHeader, StoreStatementPostingHeader.posting_id == TillLog.posting_id, isouter=True)
            .join(till_audit_cte,
                  (till_audit_cte.c.cashier_id == TillLog.cashier_id) &
                  (till_audit_cte.c.action_date == TillLog.business_date),
                  isouter=True
            )
            .where(TillLog.business_date.between(start_date, end_date))
            .group_by(
                StoreMaster.store_name,
                TillLog.business_date,
                Cashier.user_name,
                DeviceMaster.device_name,
                StoreStatementPostingHeader.creation_time,
                till_audit_cte.c.manager_name_till_audit,
                till_audit_cte.c.till_audit_time
            )
            .order_by(StoreMaster.store_name, TillLog.business_date, Cashier.user_name, till_audit_cte.c.till_audit_time)
        )

        result = await db.execute(stmt)
        rows = result.fetchall()

        headers = [
            "Store Name", "Date", "Cashier Name", "Terminal Name",
            "Manager Name Till", "Manager Name Till Audit", "Manager Name Close Till",
            "Assign Till Time", "Till Audit Time", "Close Till Time", "Posted Statement Time",
            "Till operating Hours", "Time Difference",
            "Cash Sales Till Audit", "Card Sales Till Audit", "Amex Sales Till Audit", "Sodexo Sales Till Audit"
        ]

        data = []
        for r in rows:
            assign_time = r.assign_till_time
            close_time = r.close_till_time
            posted_time = r.posted_statement_time
            business_date = r.date

            # Till operating hours
            till_operating_hours = None
            if assign_time and close_time:
                delta = datetime.combine(business_date, close_time) - datetime.combine(business_date, assign_time)
                till_operating_hours = str(delta)

            # Time difference
            time_difference = None
            if close_time and posted_time:
                posted_dt = datetime.combine(business_date, posted_time)
                close_dt = datetime.combine(business_date, close_time)
                if posted_dt < close_dt:
                    posted_dt += timedelta(days=1)
                delta2 = posted_dt - close_dt
                time_difference = str(delta2)

            data.append({
                "Store Name": r.store_name,
                "Date": str(business_date),
                "Cashier Name": r.cashier_name,
                "Terminal Name": r.terminal_name,
                "Manager Name Till": r.manager_name_till,
                "Manager Name Till Audit": r.manager_name_till_audit,
                "Manager Name Close Till": r.manager_name_close_till,
                "Assign Till Time": assign_time.strftime("%H:%M:%S") if assign_time else "",
                "Till Audit Time": r.till_audit_time.strftime("%H:%M:%S") if r.till_audit_time else "",
                "Close Till Time": close_time.strftime("%H:%M:%S") if close_time else "",
                "Posted Statement Time": posted_time.strftime("%H:%M:%S") if posted_time else "",
                "Till operating Hours": till_operating_hours.split('.')[0] if till_operating_hours else "",
                "Time Difference": time_difference.split('.')[0] if time_difference else "",
                "Cash Sales Till Audit": "",
                "Card Sales Till Audit": "",
                "Amex Sales Till Audit": "",
                "Sodexo Sales Till Audit": ""
            })

        return {"header": headers, "data": data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error generating Till Audit Report: {str(e)}")
    
@router.get("/cashier-drawer-opened/", status_code=status.HTTP_200_OK)
async def get_cashier_drawer_opened(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Returns rows from SF_PXL_Transaction_Logs filtered by Action Date (inclusive).
    """
    try:
        EmployeeUser = aliased(UserMaster)
        ManagerUser = aliased(UserMaster)

        # Build the query (ordered for stable output)
        stmt = (
            select(
                TransactionLogs.store_code,
                StoreMaster.store_name,  
                # TransactionLogs.pos_terminal_no,
                # TransactionLogs.receipt_no,
                TransactionLogs.action_date,
                TransactionLogs.action_time,
                TransactionLogs.employee_code,
                EmployeeUser.user_name,
                TransactionLogs.manager_code,
                ManagerUser.user_name,
                TransactionLogs.type,
                TransactionLogs.remarks,
                # TransactionLogs.pos_mac_id,
            )
            .join(StoreMaster, StoreMaster.store_code == TransactionLogs.store_code)
            .outerjoin(EmployeeUser, EmployeeUser.user_id == TransactionLogs.employee_code)
            .outerjoin(ManagerUser, ManagerUser.user_id == TransactionLogs.manager_code)
            .where(TransactionLogs.action_date.between(start_date, end_date),
                #    TransactionLogs.remarks == "Till Open") 
                   TransactionLogs.type == "Open Till") # Show only POS logs where the cashier opened the till

            .order_by(
                TransactionLogs.action_date,
                TransactionLogs.action_time,
                TransactionLogs.store_code,
                TransactionLogs.pos_terminal_no,
            )
        )

        count_stmt = select(func.count()).select_from(stmt.subquery())
        total_count = (await db.execute(count_stmt)).scalar() or 0

        result = await db.execute(stmt)
        rows = result.fetchall()

        # Headers for the frontend table
        headers = [
            "Action Date",
            "Store Code",
            "Store Name",
            # "POS Terminal No",
            # "Receipt No",
            "Manager Name",
            "Manager Code",
            "Employee Name",
            "Employee Code",
            "Action Time",
            # "Type",
            # "Remarks",
            # "POS Mac ID",
        ]

        # Map rows to dicts; convert dates/times to strings safely
        data = []
        for r in rows:
            data.append({
                "Action Date": str(r.action_date) if r.action_date else None,
                "Store Code": r.store_code,
                "Store Name": r.store_name, 
                # "POS Terminal No": r.pos_terminal_no,
                # "Receipt No": r.receipt_no,
                "Manager Name": r.user_name,
                "Manager Code": r.manager_code,
                "Employee Name": r.user_name,
                "Employee Code": r.employee_code,
                "Action Time": r.action_time.strftime("%H:%M:%S") if r.action_time else None,
                # "Type": r.type,
                # "Remarks": r.remarks,
                # "POS Mac ID": r.pos_mac_id,
            })

        return {"count": total_count, "header": headers, "data": data}

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching transaction logs: {str(e)}"
        )
# --------------------------Alternate Sales Channel Report--------------------------
@router.get("/get-channel-sales-summary/")
async def get_alternate_channel_sales_summary(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    db: AsyncSession = Depends(get_app_db)
):
    """
    Alternate Sales Channel Summary (Type = 'TransTag')
    Equivalent to SQL CTE logic with TillOpenLogs, HeaderSales, StoreTotals.
    """
    try:
        TL = TransactionLogs       
        TH = TransactionHeader     
        SM = StoreMaster           

        # TillOpenLogs CTE (Transaction Logs filtered by date and Type = 'TransTag')
        till_open_logs_cte = (
            select(
                TL.store_code.label("store_code"),
                TL.receipt_no.label("receipt_no"),
                TL.action_date.label("action_date"),
                TL.action_time.label("action_time"),
                TL.employee_code.label("employee_code"),
                TL.manager_code.label("manager_code"),
                TL.type.label("type"),
                TL.remarks.label("remarks"),
            )
            .where(
                TL.action_date.between(start_date, end_date),
                TL.type == "TransTag",
            )
            .cte("till_open_logs_cte")
        )

        # HeaderSales CTE (Filtered transaction headers matching receipts)
        header_sales_cte = (
            select(
                TH.store_code.label("store_code"),
                TH.receipt_no.label("receipt_no"),
                func.max(TH.bill_no).label("bill_no"),
                func.max(TH.mobile_number).label("contact_detail"),
                func.sum(TH.gross_amount).label("gross_sale"),
                func.sum(TH.total_net_amount).label("sales"),
                func.count(func.distinct(TH.bill_no)).label("tranx"),
                func.sum(TH.total_discount_amount).label("discount"),
            )
            .where(
                TH.receipt_no.in_(select(till_open_logs_cte.c.receipt_no)),
                func.upper(TH.status) == "SALES",
            )
            .group_by(TH.store_code, TH.receipt_no)
            .cte("header_sales_cte")
        )

        # StoreTotals CTE (Store-level total sales)
        store_totals_cte = (
            select(
                header_sales_cte.c.store_code.label("store_code"),
                func.sum(header_sales_cte.c.sales).label("store_sales"),
            )
            .group_by(header_sales_cte.c.store_code)
            .cte("store_totals_cte")
        )

        #  Final SELECT
        stmt = (
            select(
                till_open_logs_cte.c.receipt_no.label("receipt_no"),
                (till_open_logs_cte.c.store_code + literal_column("' '") + SM.store_name).label("location"),
                header_sales_cte.c.bill_no.label("check_no"),
                literal("").label("customer_name"),
                header_sales_cte.c.contact_detail.label("contact_detail"),
                func.datename(text("WEEKDAY"), till_open_logs_cte.c.action_date).label("day"),
                till_open_logs_cte.c.action_date.label("date"),
                till_open_logs_cte.c.remarks.label("sales_type"),
                func.coalesce(header_sales_cte.c.gross_sale, 0).label("gross_sale"),
                func.coalesce(header_sales_cte.c.sales, 0).label("sales"),
                func.coalesce(header_sales_cte.c.tranx, 0).label("tranx"),
                func.round(
                    func.coalesce(
                        case(
                            (header_sales_cte.c.tranx != 0, header_sales_cte.c.sales / header_sales_cte.c.tranx),
                            else_=0,
                        ),
                        0,
                    ),
                    2,
                ).label("apc"),
                func.coalesce(header_sales_cte.c.discount, 0).label("discount"),
                func.round(
                    func.coalesce(
                        (header_sales_cte.c.sales / func.nullif(store_totals_cte.c.store_sales, 0)) * 100,
                        0,
                    ),
                    2,
                ).label("percent_sales"),
            )
            .join(
                header_sales_cte,
                and_(
                    header_sales_cte.c.store_code == till_open_logs_cte.c.store_code,
                    header_sales_cte.c.receipt_no == till_open_logs_cte.c.receipt_no,
                ),
                isouter=True,
            )
            .join(store_totals_cte, store_totals_cte.c.store_code == till_open_logs_cte.c.store_code, isouter=True)
            .join(SM, SM.store_code == till_open_logs_cte.c.store_code, isouter=True)
            .order_by(
                till_open_logs_cte.c.store_code,
                till_open_logs_cte.c.action_date,
                till_open_logs_cte.c.action_time,
            )
        )

        # Execute
        result = await db.execute(stmt)
        rows = result.fetchall()

        # =====================
        # Final JSON Response
        # =====================
        headers = [
            "Location", "Check No.", "Customer Name", "Contact Detail", "Day", "Date",
            "Sales Type", "Gross Sale", "Sales", "Tranx", "APC", "Discount", "% Sales"
        ]

        data = []
        for r in rows:
            data.append({
                "Location": r.location or "",
                "Check No.": r.check_no or "",
                "Customer Name": r.customer_name or "",
                "Contact Detail": mask_except_last4(decrypt_data(r.contact_detail)) if r.contact_detail else None,
                "Day": r.day or "",
                "Date": str(r.date),
                "Sales Type": r.sales_type or "",
                "Gross Sale": float(r.gross_sale or 0),
                "Sales": float(r.sales or 0),
                "Tranx": int(r.tranx or 0),
                "APC": float(r.apc or 0),
                "Discount": float(r.discount or 0),
                "% Sales": float(r.percent_sales or 0),
            })

        return {"header": headers, "data": data}

    except Exception as e:
        import traceback
        raise HTTPException(
            status_code=500,
            detail=f"Error generating TransTag Summary: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}",
        )


@router.post("/transaction-header/", response_model=PaginatedResponse)
async def get_transaction_header(
    filters: TransactionHeaderFilter,
    db: AsyncSession = Depends(get_app_db),
):
    # ----------------------
    # Base query with optional filters
    # ----------------------
    query = select(TransactionHeader).join(
        StoreAttributes, StoreAttributes.store_code == TransactionHeader.store_code
    )
    count_query = (
        select(func.count())
        .select_from(TransactionHeader)
        .join(
            StoreAttributes, StoreAttributes.store_code == TransactionHeader.store_code
        )
    )

    conditions = []

    # Date filters
    if filters.start_date:
        conditions.append(TransactionHeader.billing_start_date >= filters.start_date)
    if filters.end_date:
        conditions.append(TransactionHeader.billing_end_date <= filters.end_date)

    # Store / Region / Sub-region filters
    if filters.stores:
        conditions.append(TransactionHeader.store_code.in_(filters.stores))
    if filters.region:
        conditions.append(StoreAttributes.region.in_(filters.region))
    if filters.sub_region:
        conditions.append(StoreAttributes.sub_region.in_(filters.sub_region))

    # Employee filter
    if filters.employees:
        conditions.append(TransactionHeader.employee_code.in_(filters.employees))

    # Search filter for transaction_number or bill_no
    if filters.search:
        search_pattern = f"%{filters.search}%"
        conditions.append(
            or_(
                TransactionHeader.transaction_number.ilike(search_pattern),
                TransactionHeader.bill_no.ilike(search_pattern),
                TransactionHeader.receipt_no.ilike(search_pattern),
            )
        )
    
    # Apply all conditions to queries
    if conditions:
        query = query.where(*conditions)
        count_query = count_query.where(*conditions)

    # ----------------------
    # Total count
    # ----------------------
    total_result = await db.execute(count_query)
    total_count = total_result.scalar()
    # print("Total Count", total_count)

    # Pagination
    offset = (filters.page - 1) * (filters.page_size or total_count)
    query = query.order_by(TransactionHeader.transaction_number)
    
    if filters.page_size:
        query = query.offset(offset).limit(filters.page_size)
    else:
        query = query.offset(offset)

    result = await db.execute(query)
    transactions = result.scalars().all()

    # ----------------------
    # Convert to Pydantic and update mobile_number to True/False
    # ----------------------
    transactions_pydantic = [
        {
            **TransactionHeaderResponse.from_orm(t).dict(),
            "mobile_number": str(bool(t.mobile_number)),
        }
        for t in transactions
    ]

    headers = list(transactions_pydantic[0].keys()) if transactions_pydantic else []

    return PaginatedResponse(
        total=total_count,
        headers= headers,
        page=filters.page,
        page_size=filters.page_size or total_count,
        data=transactions_pydantic,
    )


def serialize_value(value):
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (date, time, datetime)):
        return str(value)
    return value


@router.get(
    "/transaction-data/{table_key}/{value}",
    response_model=dict,
)
async def get_transaction_data(
    table_key: str,
    value: str,
    db: AsyncSession = Depends(get_app_db),
):
    """
    Fetch table data dynamically.
    Top-level summary fields always come from SF_PXL_Transaction_Header.
    """
    table_info = TABLE_ALIAS_MAP.get(table_key)
    if not table_info:
        raise HTTPException(status_code=400, detail=f"Invalid table key: {table_key}")

    model, filter_column = table_info
    column_attr = getattr(model, filter_column)
    result = await db.execute(select(model).where(column_attr == value))
    records = result.scalars().all()

    # Serialize full table records
    response_data = [
        {
            attr.key: serialize_value(getattr(rec, attr.key))
            for attr in rec.__mapper__.attrs
        }
        for rec in records
    ]

    # Headers: only keys from the first record if exists
    headers = list(response_data[0].keys()) if response_data else []

    # Determine filter used
    filter_used = filter_column

    # --- Fetch header record for top-level summary fields ---
    header_result = await db.execute(
        select(TransactionHeader).where(TransactionHeader.transaction_number == value)
    )
    header = header_result.scalars().first()

    summary_fields = {}
    if header:
        summary_fields = {
            "store_code": header.store_code,
            "receipt_no": header.receipt_no,
            "transaction_number": header.transaction_number,
            "billing_end_date": header.billing_end_date,
            "billing_end_time": header.billing_end_time,
            "channel": header.channel,
            "pos_terminal_no": header.pos_terminal_no,
            "employee_code": header.employee_code,
            "status": header.status,
            "cheque_no": getattr(header, "bill_no", None),
        }

    return {
        "status": "success",
        "table": table_key,
        "filter_by": filter_used,
        "count": len(response_data),
        **summary_fields,
        "data": response_data,
        "headers": headers,
    }

@router.get("/transaction-count/{unique_number}", response_model=dict)
async def get_transaction_count(
    unique_number: str = Path(..., description="Unique Number of Transaction"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        result = await db.execute(
            select(TablewiseTransactionCount).where(
                TablewiseTransactionCount.unique_number == unique_number
            )
        )
        record = result.scalars().first()

        response = {}
        if record:
            for real_col, alias in TABLE_COLUMN_ALIAS.items():
                if hasattr(record, real_col):
                    response[alias] = getattr(record, real_col)
        else:
            # If no record found, return 0 for all mapped columns
            for alias in TABLE_COLUMN_ALIAS.values():
                response[alias] = 0

        return {"status": "success", "data": response}

    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))

@router.get(
    "/detailed-receipt/{transaction_number}", response_model=DetailedReceiptResponse
)
async def get_detailed_receipt(
    transaction_number: str, db: AsyncSession = Depends(get_app_db)
):

    # ----------------------
    # Fetch Transaction Header
    # ----------------------
    header_query = await db.execute(
        select(TransactionHeader).where(
            TransactionHeader.transaction_number == transaction_number
        )
    )
    header = header_query.scalar_one_or_none()
    if not header:
        raise HTTPException(status_code=404, detail="Transaction not found")

    # ----------------------
    # Fetch Sales Entries
    # ----------------------
    sales_query = await db.execute(
        select(TransactionSalesEntry).where(
            TransactionSalesEntry.unique_number == transaction_number,
        )
    )
    sales_entries = sales_query.scalars().all()

    items = []
    total_quantity = 0
    total_discount = Decimal(0)
    total_net_amount = Decimal(0)
    total_gst = Decimal(0)
    total_gross = Decimal(0)

    for s in sales_entries:
        if s.status == "sales":
            item = ItemEntry(
                item_no=s.item_code,
                item_description=s.item_description,
                deal_name=s.deal_no,
                price=round2(s.item_unit_price),
                quantity=s.item_quantity,
                discount=round2(s.item_discount_amount),
                net_amount=round2(s.net_amount),
                cgst=round2(s.cgst_amount),
                sgst=round2(s.sgst_amount),
                gross_amount=round2(s.gross_amount),
            )
            items.append(item)
            total_quantity += s.item_quantity
            total_discount += s.item_discount_amount
            total_net_amount += s.net_amount
            total_gst += s.cgst_amount + s.sgst_amount
            total_gross += s.gross_amount

    # Round totals
    total_discount = round2(total_discount)
    total_net_amount = round2(total_net_amount)
    total_gst = round2(total_gst)
    total_gross = round2(total_gross)

    # ----------------------
    # Fetch Payments
    # ----------------------
    payment_query = await db.execute(
        select(TransactionPaymentEntry).where(
            TransactionPaymentEntry.unique_number == transaction_number
        )
    )
    payment_entries = payment_query.scalars().all()

    payments = []
    total_payment = Decimal(0)
    for p in payment_entries:
        pay = PaymentEntry(
            tender_type=p.tender_code,
            description=p.tender_name,
            amount=round2(p.payment),
        )
        payments.append(pay)
        total_payment += p.payment

    total_payment = round2(total_payment)

    # ----------------------
    # Identify Voided Lines (negative quantities)
    # ----------------------
    voided_lines = []
    for s in sales_entries:
        if s.status == "voided":
            voided_lines.append(
                VoidedLineEntry(
                    adjustment_type="Error Correct",
                    void_time=s.time,    #.strftime("%I:%M %p"),
                    deal_name=s.deal_no,
                    description=s.item_description,
                    quantity=s.item_quantity,
                    price=round2(s.item_unit_price),
                    discount=round2(s.item_discount_amount),
                    amount=round2(s.net_amount),
                )
            )

    billing_dt = datetime.combine(header.billing_end_date, header.billing_end_time)

    # ----------------------
    # Construct Response
    # ----------------------
    response = DetailedReceiptResponse(
        store=header.store_code,
        receipt_no=header.receipt_no,
        transaction_no=header.transaction_number,
        date=billing_dt.strftime("%#d/%#m/%Y"),
        time=billing_dt.strftime("%I:%M %p"),
        pos_terminal_no=header.pos_terminal_no,
        staff_id=header.employee_code,
        transaction_type="Sales" if not header.is_refund else "Refund",
        channel=header.channel,
        items=items,
        total_quantity=total_quantity,
        total_discount=total_discount,
        total_net_amount=total_net_amount,
        total_gst=total_gst,
        total_gross=total_gross,
        payments=payments,
        total_payment=total_payment,
        voided_lines=voided_lines,
    )

    return response

# ============================================================================
# BACKGROUND JOB FUNCTIONS
# ============================================================================

async def process_new_transactions(db: AsyncSession):
    """
    Background job that processes new transaction_numbers and updates TablewiseTransactionCount.
    Runs every 5 minutes to check for new transactions.
    """
    try:
        print(f"[{datetime.utcnow()}] Starting transaction processing job...")
        
        # Calculate cutoff time (15 minutes ago)
        cutoff_time = datetime.utcnow() - timedelta(minutes=15)
        cutoff_date = cutoff_time.date()
        cutoff_time_only = cutoff_time.time()
        
        # Find new transaction_numbers based on billing start date/time
        new_transactions_query = (
            select(TransactionHeader.transaction_number, TransactionHeader.store_code)
            .where(
                (TransactionHeader.system_date > cutoff_date) |
                (
                    (TransactionHeader.system_date == cutoff_date) &
                    (TransactionHeader.billing_start_time >= cutoff_time_only)
                )
            )
            .distinct()
        )
        
        result = await db.execute(new_transactions_query)
        new_transactions = result.all()
        
        if not new_transactions:
            print(f"No new transactions found since {cutoff_time}")
            return
        
        print(f"Found {len(new_transactions)} new transaction(s) to process")
        
        # Process each new transaction
        for transaction_number, store_code in new_transactions:
            try:
                await process_single_transaction(db, transaction_number, store_code)
                # print(f"Successfully processed transaction: {transaction_number}")
            except Exception as e:
                print(f"Error processing transaction {transaction_number}: {e}")
                continue
        
        await db.commit()
        print(f"[{datetime.utcnow()}] Transaction processing job completed")
        
    except Exception as e:
        await db.rollback()
        print(f"Error in background job: {e}")
        raise


async def process_single_transaction(db: AsyncSession, unique_number: str, store_code: str):
    """
    Process a single transaction: count rows across all tables and upsert into TablewiseTransactionCount.
    """
    # Delete existing entry for idempotency (upsert pattern)
    # await db.execute(
    #     delete(TablewiseTransactionCount).where(
    #         TablewiseTransactionCount.unique_number == unique_number
    #     )
    # )
    # await db.flush()

    # Early exit if already processed
    check_query = select(TablewiseTransactionCount.unique_number).where(
        TablewiseTransactionCount.unique_number == unique_number
    )
    result = await db.execute(check_query)
    if result.scalar_one_or_none():
        # print(f"Skipping {unique_number} - already processed")
        return  # Skip
    
    # Dictionary to store counts for each table
    table_counts = {}
    
    # Iterate through each table and count occurrences
    for table_name, (model, filter_column) in TABLE_ALIAS_MAP.items():
        if model is None or filter_column is None:
            table_counts[table_name] = 0
            continue
        
        try:
            column_attr = getattr(model, filter_column)
            count_query = select(func.count()).select_from(model).where(
                column_attr == unique_number
            )
            result = await db.execute(count_query)
            count = result.scalar()
            table_counts[table_name] = int(count or 0)
        except Exception as e:
            print(f"Error counting in {table_name}: {e}")
            table_counts[table_name] = 0
    
    # Prepare insert data mapping to actual DB column names
    insert_data = {
        "Store_Code": store_code,
        "Unique_Number": unique_number,
        "SF_PXL_Transaction_Header": table_counts.get("transaction_header", 0),
        "SF_PXL_Transaction_Header_Display": table_counts.get("transaction_header_display", 0),
        "SF_PXL_Transaction_Sales_Entry": table_counts.get("sales_entry", 0) or table_counts.get("transaction_sales_entry", 0),
        "SF_PXL_Transaction_Sales_Display": table_counts.get("sales_display", 0) or table_counts.get("transaction_sales_display", 0),
        "SF_PXL_Transaction_Payment_Entry": table_counts.get("payment_entry", 0) or table_counts.get("transaction_payment_entry", 0),
        "SF_PXL_Transaction_Logs": table_counts.get("transaction_logs", 0),
        "SF_PXL_Manager_Actions_Log": table_counts.get("manager_actions_log", 0),
        "SF_PXL_Coupon_Master": table_counts.get("coupon_master", 0),
        "SF_PXL_Master_Discount_Header": table_counts.get("master_discount_header", 0),
        "SF_PXL_Master_Discount_Line": table_counts.get("master_discount_line", 0),
        "SF_PXL_Transaction_Discount_Records": table_counts.get("transaction_discount_records", 0) or table_counts.get("transaction_discount_entry", 0),
        "SF_PXL_Plutus_Transaction_Response": table_counts.get("plutus_transaction_response", 0),
        "SF_PXL_Logs_Value_Design_Card_Action": table_counts.get("logs_value_card_action", 0) or table_counts.get("value_design_card_action_log", 0),
        "SF_PXL_Logs_Value_Design_Card_Enquiry": table_counts.get("logs_value_card_enquiry", 0) or table_counts.get("value_design_card_enquiry_log", 0),
        "SF_PXL_Order_Serv_Bill_No_Sequence": table_counts.get("order_serv_bill_no_sequence", 0),
        "SF_PXL_Order_Serv_Tender_Mapping": table_counts.get("order_serv_tender_mapping", 0),
        "SF_PXL_Transaction_Order_Serv_Header": table_counts.get("order_serv_header", 0),
        "SF_PXL_Transaction_Order_Serv_Line": table_counts.get("order_serv_line", 0),
        "SF_PXL_Transaction_Reason_Log": table_counts.get("reason_log", 0),
        "SF_PXL_Lambda_logs": table_counts.get("lambda_logs", 0),
        "SF_PXL_Lambda_Ebill": table_counts.get("lambda_ebill", 0),
        "created_at": datetime.utcnow()
    }
    
    # Insert into TablewiseTransactionCount
    insert_stmt = insert(TablewiseTransactionCount).values(**insert_data)
    await db.execute(insert_stmt)


async def run_background_job():
    """
    Wrapper to run the background job with a database session.
    Uses the async context manager from database config.
    """
    async with get_app_db_context() as db:
        try:
            await process_new_transactions(db)
        except Exception as e:
            print(f"Background job failed: {e}")
            await db.rollback()

# ============================================================================
# API ENDPOINTS
# ============================================================================

@router.post("/tablewise-transaction-count/{unique_number}", response_model=dict)
async def insert_tablewise_transaction_count(
    unique_number: str,
    db: AsyncSession = Depends(get_app_db),
):
    """
    Calculate count of unique_number in each table and insert into SF_PXL_Tablewise_Transaction_Count.
    Manual endpoint for on-demand processing.
    """
    try:
        # Delete any prior entries for this unique_number to ensure idempotency
        await db.execute(
            delete(TablewiseTransactionCount).where(
                TablewiseTransactionCount.unique_number == unique_number
            )
        )
        await db.flush()
        
        # Fetch store_code dynamically from TransactionHeader
        store_code_query = select(TransactionHeader.store_code).where(
            TransactionHeader.transaction_number == unique_number
        ).limit(1)
        store_code_result = await db.execute(store_code_query)
        store_code = store_code_result.scalar()
        
        if not store_code:
            raise HTTPException(
                status_code=404, 
                detail=f"No store_code found for unique_number: {unique_number}"
            )
        
        # Dictionary to store counts for each table
        table_counts = {}

        # Iterate through each table and count occurrences
        for table_name, (model, filter_column) in TABLE_ALIAS_MAP.items():
            if model is None or filter_column is None:
                table_counts[table_name] = 0
                continue

            try:
                column_attr = getattr(model, filter_column)
                count_query = select(func.count()).select_from(model).where(
                    column_attr == unique_number
                )
                result = await db.execute(count_query)
                count = result.scalar()
                table_counts[table_name] = int(count or 0)
            except Exception as e:
                print(f"Error counting in {table_name}: {e}")
                table_counts[table_name] = 0

        # Map your lowercase keys to actual DB column names
        insert_data = {
            "Store_Code": store_code,
            "Unique_Number": unique_number,
            "SF_PXL_Transaction_Header": table_counts.get("transaction_header", 0),
            "SF_PXL_Transaction_Header_Display": table_counts.get("transaction_header_display", 0),
            "SF_PXL_Transaction_Sales_Entry": table_counts.get("sales_entry", 0) or table_counts.get("transaction_sales_entry", 0),
            "SF_PXL_Transaction_Sales_Display": table_counts.get("sales_display", 0) or table_counts.get("transaction_sales_display", 0),
            "SF_PXL_Transaction_Payment_Entry": table_counts.get("payment_entry", 0) or table_counts.get("transaction_payment_entry", 0),
            "SF_PXL_Transaction_Logs": table_counts.get("transaction_logs", 0),
            "SF_PXL_Manager_Actions_Log": table_counts.get("manager_actions_log", 0),
            "SF_PXL_Coupon_Master": table_counts.get("coupon_master", 0),
            "SF_PXL_Master_Discount_Header": table_counts.get("master_discount_header", 0),
            "SF_PXL_Master_Discount_Line": table_counts.get("master_discount_line", 0),
            "SF_PXL_Transaction_Discount_Records": table_counts.get("transaction_discount_records", 0) or table_counts.get("transaction_discount_entry", 0),
            "SF_PXL_Plutus_Transaction_Response": table_counts.get("plutus_transaction_response", 0),
            "SF_PXL_Logs_Value_Design_Card_Action": table_counts.get("logs_value_card_action", 0) or table_counts.get("value_design_card_action_log", 0),
            "SF_PXL_Logs_Value_Design_Card_Enquiry": table_counts.get("logs_value_card_enquiry", 0) or table_counts.get("value_design_card_enquiry_log", 0),
            "SF_PXL_Order_Serv_Bill_No_Sequence": table_counts.get("order_serv_bill_no_sequence", 0),
            "SF_PXL_Order_Serv_Tender_Mapping": table_counts.get("order_serv_tender_mapping", 0),
            "SF_PXL_Transaction_Order_Serv_Header": table_counts.get("order_serv_header", 0),
            "SF_PXL_Transaction_Order_Serv_Line": table_counts.get("order_serv_line", 0),
            "SF_PXL_Transaction_Reason_Log": table_counts.get("reason_log", 0),
            "SF_PXL_Lambda_logs": table_counts.get("lambda_logs", 0),
            "SF_PXL_Lambda_Ebill": table_counts.get("lambda_ebill", 0),
            "created_at": datetime.utcnow()
        }

        # Debug: confirm what will be inserted
        print("Insert Data:", insert_data)

        # Insert into SF_PXL_Tablewise_Transaction_Count table
        insert_stmt = insert(TablewiseTransactionCount).values(**insert_data)
        await db.execute(insert_stmt)
        await db.commit()

        return {
            "status": "success",
            "message": "Tablewise transaction count inserted successfully",
            "store_code": store_code,
            "unique_number": unique_number,
            "counts": table_counts,
            "total_records": sum(table_counts.values()),
        }

    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, 
            detail=f"Error inserting tablewise transaction count: {str(e)}"
        )

@router.post("/trigger-background-job", response_model=dict)
async def trigger_background_job(db: AsyncSession = Depends(get_app_db)):
    """
    Manually trigger the background job for testing purposes.
    """
    try:
        await process_new_transactions(db)
        return {
            "status": "success",
            "message": "Background job executed successfully"
        }
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error executing background job: {str(e)}"
        )

@router.get("/gst-summary-report/")
async def get_gst_summary_report(
    start_date: date = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: date = Query(..., description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Till-wise missing receipt number report (split Missing and Voided)
    """
    query = await db.execute(
        select(
            TransactionHeader.store_code,
            TransactionHeader.billing_end_date,
            TransactionHeader.pos_terminal_no,
            TransactionHeader.receipt_no,
            TransactionHeader.status,  # include status
            TransactionHeader.transaction_number
        )
        .where(TransactionHeader.billing_end_date.between(start_date, end_date))
        .order_by(
            TransactionHeader.store_code,
            TransactionHeader.billing_end_date,
            TransactionHeader.pos_terminal_no,
            TransactionHeader.receipt_no
        )
    )
    rows = query.fetchall()

    if not rows:
        raise HTTPException(status_code=404, detail ='No transactions found in given date range.')

    select_store_details = await get_store_master(db)
    report_data = []

    grouped_by_till = {}
    for row in rows:
        till_code = row.receipt_no[4:6]  # 2-letter terminal
        key = (row.store_code, row.billing_end_date, till_code)
        grouped_by_till.setdefault(key, []).append(row)

    for (store_code, billing_date, till_code), receipts in grouped_by_till.items():
        sorted_receipts = sorted(receipts, key=lambda r: int(r.receipt_no[-10:]))
        from_receipt = sorted_receipts[0].receipt_no
        to_receipt = sorted_receipts[-1].receipt_no
        total_receipts = len(sorted_receipts)

        missing_receipts = []
        voided_count = sum(1 for r in sorted_receipts if r.status == 'voided')

        for i in range(len(sorted_receipts) - 1):
            current_num = int(sorted_receipts[i].receipt_no[-10:])
            next_num = int(sorted_receipts[i + 1].receipt_no[-10:])
            diff = next_num - current_num
            if diff > 1:
                for missing in range(current_num + 1, next_num):
                    missing_receipts.append(f"{sorted_receipts[i].receipt_no[:4]}{till_code}{str(missing).zfill(10)}")

        missing_count = len(missing_receipts)
        net_issued = total_receipts - missing_count  # **keep original logic**

        report_data.append({
            "Store Code": store_code,
            "Store Name": select_store_details.store_name,
            "Date": str(billing_date),
            "Terminal No": till_code,
            # "Transaction Type": "Sales",
            "From Receipt": from_receipt,
            "To Receipt": to_receipt,
            "Total Receipts": total_receipts,
            "Missing Receipts": missing_count,
            "Voided Receipts": voided_count,
            "Net Issued": net_issued,
            # "Missing Receipt Numbers": missing_receipts,
        })

    headers = list(report_data[0].keys()) if report_data else []

    return {
        "length": len(report_data),
        "header": headers,
        "data": report_data
    }

# -------------------------- Till Audit Report --------------------------
@router.get("/get-till-audit/")
async def get_till_audit_report(
    start_date: date = Query(..., description="Start date (YYYY-MM-DD)"),
    end_date: date = Query(..., description="End date (YYYY-MM-DD)"),
    db: AsyncSession = Depends(get_app_db),
):
    """
    Till Audit Report:
    Fetches all submitted till audits with store, cashier, manager, and POS (device) details.
    """
    try:
        ta = TillAuditHeader
        tdet = TillAuditTenderDetails
        sm = StoreMaster
        ch = aliased(UserMaster, name="ch")
        mgr = aliased(UserMaster, name="mgr")
        dv = DeviceMaster

        # --- ORM Query ---
        stmt = (
            select(
                ta.audit_id,
                sm.store_code,
                sm.store_name,
                ta.business_date,
                ta.cashier_id,
                ch.user_name.label("cashier_name"),
                ta.manager_id,
                mgr.user_name.label("manager_name"),
                dv.device_name.label("pos_name"),
                ta.till_assigned_time,
                ta.created_time.label("till_audit_time"),
                tdet.tender_type.label("tender_name"),
                tdet.declared_amount,
                tdet.system_sale,
                tdet.difference,
            )
            .join(tdet, ta.audit_id == tdet.audit_id)
            .join(sm, ta.store_code == sm.store_code)
            .outerjoin(ch, ta.cashier_id == ch.user_id)
            .outerjoin(mgr, ta.manager_id == mgr.user_id)
            .outerjoin(dv, ta.mac_id == dv.device_id)
            .where(
                ta.business_date.between(start_date, end_date),
                ta.status == "Submitted",
            )
            .order_by(
                ta.audit_id,
                sm.store_code,
                ta.business_date,
                ta.mac_id,
                tdet.tender_type,
            )
        )

        # --- Execute Query ---
        result = await db.execute(stmt)
        rows = result.mappings().all()

        if not rows:
            return {"header": [], "data": [], "message": "No records found"}

        # --- Headers as requested ---
        headers = [
            "Audit ID", "Store Code", "Store Name", "Date", "Cashier ID", "Cashier Name",
            "Manager ID", "Manager Name", "POS Name", "Till Assigned Time",
            "Till Audit Time", "Tender Name", "Declared amt", "System sales", "Difference"
        ]

        # --- Data Transformation ---
        data = [
            {
                "Audit ID": row["audit_id"],
                "Store Code": row["store_code"],
                "Store Name": row["store_name"],
                "Date": row["business_date"].strftime("%d/%m/%Y") if row["business_date"] else "",
                "Cashier ID": row["cashier_id"],
                "Cashier Name": row["cashier_name"] or "",
                "Manager ID": row["manager_id"],
                "Manager Name": row["manager_name"] or "",
                "POS Name": row["pos_name"] or "",
                "Till Assigned Time": (
                    row["till_assigned_time"].strftime("%H:%M:%S")
                    if row["till_assigned_time"] else ""
                ),
                "Till Audit Time": (
                    row["till_audit_time"].strftime("%H:%M:%S")
                    if row["till_audit_time"] else ""
                ),
                "Tender Name": row["tender_name"] or "",
                "Declared amt": float(row["declared_amount"] or 0),
                "System sales": float(row["system_sale"] or 0),
                "Difference": float(row["difference"] or 0),
            }
            for row in rows
        ]

        return {"header": headers, "data": data}

    except Exception as e:
        import traceback
        raise HTTPException(
            status_code=500,
            detail=f"Error generating Till Audit Report: {type(e).__name__}: {str(e)}\n{traceback.format_exc()}",
        )


@router.get("/get-employee-item-sales-report/")
async def get_employee_item_sales_report(
    start_date: date = Query(..., description="Start date in YYYY-MM-DD"),
    end_date: date = Query(..., description="End date in YYYY-MM-DD"),
    employee_code: str = Query(..., description="Employee code (string)"),
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Exclusion items
        # exclusion_stmt = select(ItemMaster.item_no).where(
        #     (ItemMaster.item_category_code == "SCRAP")
        #     | (ItemMaster.item_description.in_(["Advance Voucher", "Gift Card"]))
        # )
        # exclusion_res = await db.execute(exclusion_stmt)
        # exclusion_items = [row[0] for row in exclusion_res.fetchall()]

        exclusion_stmt_report = select(ExclusionItemsReports.item_code).where(
            ExclusionItemsReports.is_active == True
        )
        exclusion_res_report = await db.execute(exclusion_stmt_report)
        exclusion_items = [row[0] for row in exclusion_res_report.fetchall()]
        print("exclusion_items", exclusion_items)

        # Total Sales (for % calculation)
        total_sales_stmt = select(
            func.coalesce(func.sum(TransactionSalesEntry.item_quantity), 0).label(
                "total_qty_sold"
            ),
            func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label(
                "total_net_amt"
            ),
        ).where(
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.employee_code == employee_code,
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
            ~TransactionSalesEntry.item_code.in_(exclusion_items),
        )
        total_sales_res = await db.execute(total_sales_stmt)
        totals = total_sales_res.first()
        total_qty_sold, total_net_amt = totals.total_qty_sold, totals.total_net_amt

        # AlaCarte Items
        alacarte_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("ala_carte_qty"),
        ).where(
            (TransactionSalesEntry.deal_no == None)
            | (TransactionSalesEntry.deal_no == ""),
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.employee_code == employee_code,
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.channel)

        alacarte_res = await db.execute(alacarte_stmt)
        alacarte_map = {
            (row.item_code, row.channel): row.ala_carte_qty
            for row in alacarte_res.fetchall()
        }

        # Deal Items
        deal_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("qty_sold_in_deal"),
        ).where(
            (TransactionSalesEntry.deal_no != None)
            & (TransactionSalesEntry.deal_no != ""),
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.employee_code == employee_code,
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.channel)

        deal_res = await db.execute(deal_stmt)
        deal_map = {
            (row.item_code, row.channel): row.qty_sold_in_deal
            for row in deal_res.fetchall()
        }

        # --- 1️⃣ Deal-level aggregation ---
        deal_stmt = (
            select(
                TransactionSalesEntry.deal_no.label("item_code"),
                DealHeader.deal_description.label("item_description"),
                TransactionSalesEntry.channel,
                func.sum(TransactionSalesEntry.item_quantity).label("total_qty_sold"),
                func.sum(TransactionSalesEntry.net_amount).label("net_amt"),
                (
                    func.sum(TransactionSalesEntry.sgst_amount) + func.sum(TransactionSalesEntry.cgst_amount)
                ).label("total_tax"),
                func.sum(
                    case(
                        (
                            (TransactionSalesEntry.item_manual_discount_amount > 0)
                            & (TransactionSalesEntry.item_discount_amount > 0),
                            TransactionSalesEntry.item_manual_discount_amount,
                        ),
                        (TransactionSalesEntry.item_manual_discount_amount > 0, TransactionSalesEntry.item_manual_discount_amount),
                        (TransactionSalesEntry.item_discount_amount > 0, TransactionSalesEntry.item_discount_amount),
                        else_=0,
                    )
                ).label("disc_amt"),
            func.sum(TransactionSalesEntry.gross_amount).label("gross_amt"),
            )
            .join(DealHeader, DealHeader.deal_no == TransactionSalesEntry.deal_no)
            .where(
                func.upper(TransactionSalesEntry.status) == "SALES",
                TransactionSalesEntry.employee_code == employee_code,
                TransactionSalesEntry.billing_end_date.between(start_date, end_date),
                ((TransactionSalesEntry.deal_no.is_not(None)) & (TransactionSalesEntry.deal_no != "")),
                ~TransactionSalesEntry.item_code.in_(exclusion_items),
            )
            .group_by(TransactionSalesEntry.deal_no, DealHeader.deal_description, TransactionSalesEntry.channel)
        )

        deal_res = await db.execute(deal_stmt)
        deal_rows = deal_res.fetchall()

        # --- 2️⃣ Ala Carte aggregation ---
        alacarte_stmt = select(
            TransactionSalesEntry.item_code,
            TransactionSalesEntry.item_description,
            TransactionSalesEntry.channel,
            func.sum(TransactionSalesEntry.item_quantity).label("total_qty_sold"),
            func.sum(TransactionSalesEntry.net_amount).label("net_amt"),
            (
                func.sum(TransactionSalesEntry.sgst_amount) + func.sum(TransactionSalesEntry.cgst_amount)
            ).label("total_tax"),
            func.sum(
                case(
                    (
                        (TransactionSalesEntry.item_manual_discount_amount > 0)
                        & (TransactionSalesEntry.item_discount_amount > 0),
                        TransactionSalesEntry.item_manual_discount_amount,
                    ),
                    (TransactionSalesEntry.item_manual_discount_amount > 0, TransactionSalesEntry.item_manual_discount_amount),
                    (TransactionSalesEntry.item_discount_amount > 0, TransactionSalesEntry.item_discount_amount),
                    else_=0,
                )
            ).label("disc_amt"),
            func.sum(TransactionSalesEntry.gross_amount).label("gross_amt"),
        ).where(
            func.upper(TransactionSalesEntry.status) == "SALES",
            TransactionSalesEntry.employee_code == employee_code,
            TransactionSalesEntry.billing_end_date.between(start_date, end_date),
            ((TransactionSalesEntry.deal_no.is_(None)) | (TransactionSalesEntry.deal_no == "")),
            ~TransactionSalesEntry.item_code.in_(exclusion_items),
        ).group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.item_description, TransactionSalesEntry.channel)

        alacarte_res = await db.execute(alacarte_stmt)
        alacarte_rows = alacarte_res.fetchall()

        # --- Combine both with item_type marker ---
        deal_item_codes = {(r.item_code, r.channel) for r in deal_rows}
        rows = deal_rows + alacarte_rows


        # Build Final Response
        final_result = []
        for r in rows:
            key = (r.item_code, r.channel)
            ala_carte_qty = alacarte_map.get(key, 0)
            qty_sold_in_deal = deal_map.get(key, 0)
            
            # Determine item type
            item_type = "Deal" if key in deal_item_codes else "Item"

            # fetch item master meta
            item_meta_stmt = select(ItemMaster).where(ItemMaster.item_no == r.item_code)
            meta_res = await db.execute(item_meta_stmt)
            meta = meta_res.scalar_one_or_none()

            percent_qty = (
                round((r.total_qty_sold / total_qty_sold) * 100, 2)
                if total_qty_sold
                else 0
            )
            percent_net = (
                round((r.net_amt / total_net_amt) * 100, 2) if total_net_amt else 0
            )

            final_result.append(
                {
                    "item_code": r.item_code,
                    "item_description": r.item_description,
                    "item_type": item_type,
                    "item_division_code": meta.item_division_code if meta else None,
                    "item_category_code": meta.item_category_code if meta else None,
                    "item_product_group": meta.item_product_group if meta else None,
                    "pos_menu_category": meta.pos_menu_category if meta else None,
                    "pos_menu_sub_category": meta.pos_menu_sub_category if meta else None,
                    "channel": r.channel,
                    "qty_sold_in_deal": qty_sold_in_deal,
                    "ala_carte_qty": ala_carte_qty,
                    "total_qty_sold": r.total_qty_sold,
                    "total_sales": float(r.net_amt),
                    "total_tax": float(r.total_tax),
                    "disc_amt": float(r.disc_amt),
                    "gross_amt": float(r.gross_amt),
                    "%_of_total_qty_sold": f"{percent_qty} %",
                    "%_of_total_net_sales": f"{percent_net} %",
                }
            )
        final_total_sales = sum(row["total_sales"] for row in final_result)

        # print("final_total_sales", final_total_sales)

        for row in final_result:
            if final_total_sales and row["total_qty_sold"]:
                plu_value = (row["total_qty_sold"] / final_total_sales) * 100000
                row["PLU"] = Decimal(plu_value).quantize(Decimal("0.00"), rounding=ROUND_HALF_UP)
            else:
                row["PLU"] = Decimal("0.00")

        for row in final_result:
            for k, v in row.items():
                if isinstance(v, (float, Decimal)):
                    row[k] = float(Decimal(v).quantize(Decimal("0.00")))

        # Build dynamic headers with proper spacing and naming
        if final_result:
            headers = [
                key.replace("_", " ")
                   .replace("% ", "%")
                   .strip()
                   .title()
                   .replace("Plu", "PLU")  # keep PLU uppercase
                for key in final_result[0].keys()
            ]
        else:
            headers = []

        # Transform data to match header keys exactly
        transformed_data = []
        for row in final_result:
            transformed_row = {}
            for key, header in zip(row.keys(), headers):
                transformed_row[header] = row[key]
            transformed_data.append(transformed_row)

        return {"count": len(final_result), "headers":headers, "data": transformed_data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")

# @router.post("/daily-sales-summary")
# async def daily_sales_report(
#     payload: CommonFiltersSchema, db: AsyncSession = Depends(get_app_db)
# ):
#     try:
#         start_date_obj = datetime.strptime(payload.start_date, "%Y-%m-%d")  # ✅ Fixed
#         end_date_obj = datetime.strptime(payload.end_date, "%Y-%m-%d")      # ✅ Fixed
#         start_date_only = start_date_obj.date()
#         end_date_only = end_date_obj.date()


#         # ---------- PAYMENT SUMMARY ----------
#         payment_summary_stmt = (
#             select(
#                 TransactionHeader.store_code.label("store_code"),
#                 func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("Total"),
#             )
#             .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
#             .join(
#                 StoreAttributes,
#                 StoreAttributes.store_code == TransactionHeader.store_code,
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",
#                 func.upper(TransactionPaymentEntry.status) == "SALES"
#             )
#         )
        
#         # Apply filters BEFORE subquery
#         if payload.region:
#             payment_summary_stmt = payment_summary_stmt.where(StoreAttributes.region.in_(payload.region))
#         if payload.sub_region:
#             payment_summary_stmt = payment_summary_stmt.where(StoreAttributes.sub_region.in_(payload.sub_region))
#         if payload.store_code:
#             payment_summary_stmt = payment_summary_stmt.where(StoreAttributes.store_code.in_(payload.store_code))
        
#         payment_summary_stmt = payment_summary_stmt.group_by(TransactionHeader.store_code).subquery()


#         # ---------- TRANSACTION HEADER SUMMARY ----------
#         th_summary_stmt = (
#             select(
#                 TransactionHeader.store_code.label("store_code"),
#                 (func.sum(TransactionHeader.total_discount_amount) + func.sum(TransactionHeader.total_net_amount)).label("GrossSales"),
#                 func.sum(TransactionHeader.total_discount_amount).label("Discount"),
#                 func.sum(TransactionHeader.total_net_amount).label("NetSales"),
#                 (func.sum(TransactionHeader.cgst_amount) + func.sum(TransactionHeader.sgst_amount)).label("TotalTax"),
#                 func.count(func.distinct(TransactionHeader.receipt_no)).label("Transactions"),
#                 func.round(
#                     func.sum(TransactionHeader.total_net_amount) / func.nullif(func.count(func.distinct(TransactionHeader.receipt_no)), 0),
#                     2
#                 ).label("APC"),
#             )
#             .join(
#                 StoreAttributes,
#                 StoreAttributes.store_code == TransactionHeader.store_code,
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES"
#             )
#         )
        
#         # Apply filters BEFORE subquery
#         if payload.region:
#             th_summary_stmt = th_summary_stmt.where(StoreAttributes.region.in_(payload.region))
#         if payload.sub_region:
#             th_summary_stmt = th_summary_stmt.where(StoreAttributes.sub_region.in_(payload.sub_region))
#         if payload.store_code:
#             th_summary_stmt = th_summary_stmt.where(StoreAttributes.store_code.in_(payload.store_code))
        
#         th_summary_stmt = th_summary_stmt.group_by(TransactionHeader.store_code).subquery()


#         # ---------- CHECK WISE SUMMARY ----------
#         cw_summary_stmt = (
#             select(
#                 CheckWiseTenderWise.store_code.label("store_code"),
#                 func.coalesce(func.sum(CheckWiseTenderWise.gift_card_advance), 0).label("GiftCardAdvance"),
#                 func.coalesce(func.sum(CheckWiseTenderWise.advance), 0).label("AdvanceSales"),
#                 func.coalesce(func.sum(CheckWiseTenderWise.roudning_off_sales), 0).label("RoundingOffSales"),
#                 func.coalesce(func.sum(CheckWiseTenderWise.resturant_handling_charges), 0).label("ResturantHandlingCharges"),
#                 func.coalesce(func.sum(CheckWiseTenderWise.rounding), 0).label("TenderRounding"),
#             )
#             .join(
#                 StoreAttributes,
#                 StoreAttributes.store_code == CheckWiseTenderWise.store_code,  # ✅ Fixed
#             )
#             .where(CheckWiseTenderWise.billing_end_date.between(start_date_only, end_date_only))
#         )
        
#         # Apply filters BEFORE subquery
#         if payload.region:
#             cw_summary_stmt = cw_summary_stmt.where(StoreAttributes.region.in_(payload.region))
#         if payload.sub_region:
#             cw_summary_stmt = cw_summary_stmt.where(StoreAttributes.sub_region.in_(payload.sub_region))
#         if payload.store_code:
#             cw_summary_stmt = cw_summary_stmt.where(StoreAttributes.store_code.in_(payload.store_code))
        
#         cw_summary_stmt = cw_summary_stmt.group_by(CheckWiseTenderWise.store_code).subquery()


#         # ---------- FINAL JOIN ----------
#         sales_summary_stmt = select(
#             th_summary_stmt.c.store_code.label("StoreCode"),
#             (th_summary_stmt.c.GrossSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("GrossSales"),
#             th_summary_stmt.c.Discount,
#             (th_summary_stmt.c.NetSales - func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0)).label("NetSales"),
#             func.coalesce(cw_summary_stmt.c.ResturantHandlingCharges, 0).label("ResturantHandlingCharges"),
#             th_summary_stmt.c.NetSales.label("TotalNetSales"),
#             th_summary_stmt.c.TotalTax,
#             func.coalesce(cw_summary_stmt.c.AdvanceSales, 0).label("AdvanceSales"),
#             func.coalesce(cw_summary_stmt.c.GiftCardAdvance, 0).label("GiftCardAdvance"),
#             func.coalesce(payment_summary_stmt.c.Total, 0).label("Total"),
#             func.coalesce(cw_summary_stmt.c.RoundingOffSales, 0).label("RoundingOffSales"),
#             func.coalesce(cw_summary_stmt.c.TenderRounding, 0).label("TenderRounding"),
#             th_summary_stmt.c.Transactions,
#             th_summary_stmt.c.APC,
#         ).outerjoin(
#             cw_summary_stmt, th_summary_stmt.c.store_code == cw_summary_stmt.c.store_code
#         ).outerjoin(
#             payment_summary_stmt, th_summary_stmt.c.store_code == payment_summary_stmt.c.store_code
#         )


#         res = await db.execute(sales_summary_stmt)
#         sales_summary = [dict(r._mapping) for r in res.fetchall()] or []


#         # ---------- TOTAL SALES VALUE ----------
#         total_sales_stmt = select(
#             func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)
#         ).join(
#             StoreAttributes,
#             StoreAttributes.store_code == TransactionHeader.store_code
#         ).where(
#             TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#             func.upper(TransactionHeader.status) == "SALES"
#         )
        
#         # Apply filters
#         if payload.region:
#             total_sales_stmt = total_sales_stmt.where(StoreAttributes.region.in_(payload.region))
#         if payload.sub_region:
#             total_sales_stmt = total_sales_stmt.where(StoreAttributes.sub_region.in_(payload.sub_region))
#         if payload.store_code:
#             total_sales_stmt = total_sales_stmt.where(StoreAttributes.store_code.in_(payload.store_code))
        
#         total_sales_value = await db.scalar(total_sales_stmt)
#         total_sales_value = round(float(total_sales_value or 0), 2)


#         # ---------- TOTAL TRANSACTIONS ----------
#         total_txn_stmt = select(
#             func.count(TransactionHeader.transaction_number)
#         ).join(
#             StoreAttributes,
#             StoreAttributes.store_code == TransactionHeader.store_code
#         ).where(
#             TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#             func.upper(TransactionHeader.status) == "SALES",
#             TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"])
#         )
        
#         # Apply filters
#         if payload.region:
#             total_txn_stmt = total_txn_stmt.where(StoreAttributes.region.in_(payload.region))
#         if payload.sub_region:
#             total_txn_stmt = total_txn_stmt.where(StoreAttributes.sub_region.in_(payload.sub_region))
#         if payload.store_code:
#             total_txn_stmt = total_txn_stmt.where(StoreAttributes.store_code.in_(payload.store_code))
        
#         total_txn = await db.scalar(total_txn_stmt)
#         total_txn_count = int(total_txn or 0)


#         # ---------- CHANNEL WISE ----------
#         channel_stmt = (
#             select(
#                 TransactionHeader.channel.label("Channel"),
#                 func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetAmt"),
#                 func.count(TransactionHeader.transaction_number).label("Txn")
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES"
#             )
#             .group_by(TransactionHeader.channel)
#             .order_by(TransactionHeader.channel)
#         )
#         res = await db.execute(channel_stmt)
#         channel_rows = [r._mapping for r in res.fetchall()] or []

#         # total_net_amt = sum(float(r["NetAmt"] or 0) for r in channel_rows)
#         total_txn = sum(int(r["Txn"] or 0) for r in channel_rows)
#         print("total_tx", total_txn)

#         channel_wise = []
#         total_net_amt = 0.0
#         # total_txn = 0.0
#         total_apc = 0.0
#         total_sales_perc = 0.0
#         total_txn_perc = 0.0

        
#         for r in channel_rows:
#             net_amt = float(r["NetAmt"] or 0)
#             txn = int(r["Txn"] or 0)
#             apc = round((net_amt / txn), 0) if txn > 0 else 0.0
#             sales_perc = round((net_amt / total_sales_value) * 100, 4) if total_sales_value > 0 else 0.0
#             txn_perc = round((txn / total_txn) * 100, 4) if total_txn > 0 else 0.0

#             channel_wise.append({
#                 "Channel": r["Channel"],
#                 "NetAmt": net_amt,
#                 "Txn": txn,
#                 "APC": apc,
#                 "SalesPerc": float(format(sales_perc, ".2f")),
#                 "TxnPerc": float(format(txn_perc, ".2f"))
#             })
            
#             # Add to totals
#             total_net_amt += net_amt
#             # total_txn += txn
#             total_apc += apc 
#             total_sales_perc += sales_perc 
#             total_txn_perc += txn_perc
        
#         # Add total row
#         channel_wise.append({
#             "Channel": "TOTAL",
#             "NetAmt": round(total_net_amt, 2),
#             "Txn": round(total_txn, 2),
#             "APC": round(total_apc, 2),
#             "SalesPerc": float(format(total_sales_perc, ".2f")),
#             "TxnPerc": float(format(total_txn_perc, ".2f")),
#         })
#         print("channel_wise", channel_wise)

#         # ---------- TENDER WISE ----------
#         tender_display_name = case(
#             (
#                 and_(
#                     TenderMaster.tender_sub_grouping.isnot(None),
#                     TenderMaster.tender_sub_grouping != "0",
#                     TenderMaster.tender_sub_grouping != ""
#                 ),
#                 TenderMaster.tender_sub_grouping
#             ),
#             else_=TenderMaster.tender_name
#         ).label("tender_name")

#         tender_stmt = (
#             select(
#                 TransactionPaymentEntry.tender_code,
#                 # TransactionPaymentEntry.tender_name,
#                 tender_display_name,  # <-- use computed tender name
#                 func.coalesce(func.sum(TransactionPaymentEntry.payment), 0).label("SystemSales")
#             )
#             .join(TransactionHeader, TransactionHeader.transaction_number == TransactionPaymentEntry.unique_number)
#             # .join(TenderMaster, TenderMaster.tender_id == TransactionPaymentEntry.tender_code)  # <-- new join
#             .select_from(
#                 TransactionPaymentEntry.__table__.outerjoin(
#                     TenderMaster,
#                     and_(
#                         TenderMaster.tender_id == TransactionPaymentEntry.tender_code,
#                         TenderMaster.store_code == TransactionPaymentEntry.store_code,   # ← include store code
#                     )
#                 )
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",
#                 func.upper(TransactionPaymentEntry.status) == "SALES"
#             )
#             .group_by(
#                 TransactionPaymentEntry.tender_code,
#                 TenderMaster.tender_name,
#                 TenderMaster.tender_sub_grouping,

#             )  # <-- group by computed name
#             .order_by(TransactionPaymentEntry.tender_code)
#         )

#         res = await db.execute(tender_stmt)
#         tender_wise = [dict(r._mapping) for r in res.fetchall()] or []

#         # ---------- CRM COUNT ----------
#         crm_count = await db.scalar(
#             select(func.count(TransactionHeader.transaction_number)).where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",
#                 TransactionHeader.mobile_number.isnot(None),
#                 TransactionHeader.mobile_number != "",
#                 TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU"])
#             )
#         )
#         crm_count = int(crm_count or 0)
#         crm_perc = round((crm_count / total_txn_count) * 100, 4) if total_txn_count > 0 else 0.0
#         crm_data = [{"Count": crm_count, "TotalTxn": total_txn_count, "CRM%": crm_perc}]

#         # ---------- ADJUSTMENTS ----------
#         adjustments = []

#         # VOID Transaction
#         res = await db.execute(
#             select(
#                 literal("4").label("AdjustmentNumber"),
#                 literal("Void Transaction").label("AdjustmentType"),
#                 func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
#                 # TransactionHeader.gross_amount to total_net_amount 03-10 because of user feedback
#                 func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("Amount")
#             ).where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionHeader.status == "voided"
#             )
#         )
#         void_row = res.fetchone()
#         adjustments.append(dict(void_row._mapping) if void_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Void Transaction", "CountofAdjustment": 0, "Amount": 0})

#         # REFUND
#         res = await db.execute(
#             select(
#                 literal("5").label("AdjustmentNumber"),
#                 literal("Refund").label("AdjustmentType"),
#                 func.count(TransactionHeader.transaction_number).label("CountofAdjustment"),
#                 func.coalesce(func.sum(func.abs(TransactionHeader.total_net_amount)), 0).label("Amount")
#             ).where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionHeader.is_refund == True
#             )
#         )
#         refund_row = res.fetchone()
#         adjustments.append(dict(refund_row._mapping) if refund_row is not None else {"AdjustmentNumber": "4", "AdjustmentType": "Refund", "CountofAdjustment": 0, "Amount": 0})

#         # ERROR CORRECT
#         res = await db.execute(
#             select( 
#                 literal("1").label("AdjustmentNumber"),
#                 literal("Error Correct").label("AdjustmentType"),
#                 func.count(TransactionSalesEntry.unique_number).label("CountofAdjustment"),
#                 func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
#             )
#             .join(TransactionHeader, TransactionSalesEntry.unique_number == TransactionHeader.transaction_number)
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionSalesEntry.status == "voided",
#                 TransactionHeader.status != "voided",
#                 ~TransactionSalesEntry.unique_number.in_(
#                     select(distinct(ManagerActionLog.unique_number)).where(
#                         ManagerActionLog.reason.ilike("Void Line%"),
#                         ManagerActionLog.login_date.between(start_date_only, end_date_only)
#                     )
#                 )
#             )
#         )
#         error_correct_row = res.fetchone()
#         adjustments.append(dict(error_correct_row._mapping) if error_correct_row is not None else {"AdjustmentNumber": "1", "AdjustmentType": "ErrorCorrect", "CountofAdjustment": 0, "Amount": 0})

#         # VOIDS (Voids via Manager Action Log)
#         res = await db.execute(
#             select(
#                 literal("2").label("AdjustmentNumber"),
#                 literal("Manager Void Line").label("AdjustmentType"),
#                 func.count(ManagerActionLog.unique_number).label("CountofAdjustment"),
#                 func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
#             )
#             .join(TransactionHeader, ManagerActionLog.unique_number == TransactionHeader.transaction_number)
#             .outerjoin(
#                 TransactionSalesEntry,
#                 and_(
#                     ManagerActionLog.unique_number == TransactionSalesEntry.unique_number,
#                     ManagerActionLog.line_no == TransactionSalesEntry.line_no
#                 )
#             )
#             .where(
#                 ManagerActionLog.reason.ilike("Void Line%"),
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionHeader.status != "voided"
#             )
#         )
#         void_lines_row = res.fetchone()
#         adjustments.append(dict(void_lines_row._mapping) if void_lines_row is not None else {"AdjustmentNumber": "2", "AdjustmentType": "Voids", "CountofAdjustment": 0, "Amount": 0})

#         adjustments.sort(key=lambda x: int(x.get("AdjustmentNumber", 0)))

#         # ---------- DELIVERY SALES ----------
#         delivery_stmt = (
#             select(
#                 literal("DeliverySalesBreakup").label("DailySalesReportType"),
#                 case(
#                     (DispatcherChannelMapping.channel_id == "1", "Web"),
#                     (DispatcherChannelMapping.channel_id == "2", "Mobile App"),
#                     (DispatcherChannelMapping.channel_id == "3", "ZOMATO"),
#                     (DispatcherChannelMapping.channel_id == "4", "SWIGGY"),
#                     (DispatcherChannelMapping.channel_id == "5", "CallCenter"),
#                     (DispatcherChannelMapping.channel_id == "9", "Kiosk"),
#                     (DispatcherChannelMapping.channel_id == "14", "MagicPin"),
#                     else_="Web"
#                 ).label("DeliveryType"),
#                 func.coalesce(func.sum(TransactionHeader.total_net_amount), 0).label("NetSales"),
#                 func.count(distinct(TransactionHeader.transaction_number)).label("TxnCount"),
#                 func.round(
#                     func.coalesce(func.sum(TransactionHeader.total_net_amount), 0) / func.nullif(func.count(distinct(TransactionHeader.transaction_number)), 0),
#                     2
#                 ).label("APC")
#             )
#             .join(OrderServStagHeader, TransactionHeader.receipt_no == OrderServStagHeader.external_order_id)
#             .join(DispatcherChannelMapping, DispatcherChannelMapping.channel_id == OrderServStagHeader.channel_id)
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",
#                 DispatcherChannelMapping.channel_id != "9"
#             )
#             .group_by(DispatcherChannelMapping.channel_id)
#         )
#         res = await db.execute(delivery_stmt)
#         delivery_sales = [dict(r._mapping) for r in res.fetchall()] or []

#         # Calculate totals
#         if delivery_sales:
#             total_net_sales = sum(row['NetSales'] for row in delivery_sales)
#             total_txn_count = sum(row['TxnCount'] for row in delivery_sales)
#             total_apc = round(total_net_sales / total_txn_count, 2) if total_txn_count > 0 else 0

#             # Add total row
#             delivery_sales.append({
#                 'DailySalesReportType': 'DeliverySalesBreakup',
#                 'DeliveryType': 'Total',
#                 'NetSales': total_net_sales,
#                 'TxnCount': total_txn_count,
#                 'APC': total_apc
#             })
        
#         # ---------- END DELIVERY SALES ----------

#         # ---------- MISC: Scrap sales ----------
#         scrap_stmt = (
#             select(
#                 literal("ScrapSales").label("MiscType"),
#                 # TransactionSalesEntry.item_code.label("ItemCode"),
#                 # TransactionSalesEntry.item_description.label("ItemDescription"),
#                 func.count(TransactionSalesEntry.unique_number).label("CountOfTxn"),
#                 # func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
#                 func.coalesce(func.sum(TransactionSalesEntry.gross_amount), 0).label("Amount")
#             )
#             .join(ItemMaster, TransactionSalesEntry.item_code == ItemMaster.item_no)
#             .where(
#                 ItemMaster.pos_menu_category.ilike("%Scrap%"),
#                 TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionSalesEntry.status != "voided"
#             )
#             # .group_by(TransactionSalesEntry.item_code, TransactionSalesEntry.item_description)
#         )
#         res = await db.execute(scrap_stmt)
#         scrap_rows = [dict(r._mapping) for r in res.fetchall()] or []

#         emp_meal_stmt = (
#             select(
#                 literal("EmployeeMeal").label("MiscType"),
#                 # TransactionSalesEntry.deal_no.label("ItemCode"),
#                 # func.min(DealHeader.deal_description).label("ItemDescription"), 
#                 # DealHeader.deal_description.label("ItemDescription"),
#                 func.count(func.distinct(EmployeeMeal.unique_number)).label("CountOfTxn"),
#                 func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
#             )
#             .join(
#                 EmployeeMeal,
#                 and_(
#                     TransactionSalesEntry.deal_no == EmployeeMeal.deal_no,                 # match deal
#                     TransactionSalesEntry.unique_number == EmployeeMeal.unique_number    # match the same txn
#                 )
#             )
#             .join(DealHeader, EmployeeMeal.deal_no == DealHeader.deal_no)
#             .where(
#                 # ItemMaster.pos_menu_category.ilike("%Employee Meal%"),
#                 EmployeeMeal.billing_date.between(start_date_only, end_date_only),
#                 TransactionSalesEntry.status != "voided"
#             )
#             # .group_by(TransactionSalesEntry.deal_no)  # <- group by
#         )

#         res = await db.execute(emp_meal_stmt)
#         emp_meal_rows = [dict(r._mapping) for r in res.fetchall()] or []
#         # print("employee meal")

#         #Trans Tag
#         trans_tag_stmt = (
#             select(
#                 TransactionTagMaster.remark_description.label("MiscType"),
#                 func.count(func.distinct(TransactionLogs.unique_number)).label("CountOfTxn"),
#                 func.coalesce(func.sum(TransactionSalesEntry.net_amount), 0).label("Amount")
#             )
#             .select_from(TransactionLogs)
#             .join(
#                 TransactionSalesEntry,
#                 and_(
#                     TransactionSalesEntry.bill_no == TransactionLogs.bill_no,
#                     TransactionSalesEntry.unique_number == TransactionLogs.unique_number
#                 )
#             )
#             .join(
#                 TransactionTagMaster, 
#                 and_(
#                     TransactionTagMaster.remark_description == TransactionLogs.remarks,
#                     TransactionTagMaster.store_code == TransactionLogs.store_code
#                 )
#             )
#             .where(
#                 TransactionLogs.action_date.between(start_date_only, end_date_only),
#                 TransactionLogs.type == "TransTag"
#             )
#             .group_by(
#                 # TransactionTagMaster.transaction_tag_id, 
#                 TransactionTagMaster.remark_description
#             )
#         )

#         res = await db.execute(trans_tag_stmt)
#         trans_tag_rows = [dict(r._mapping) for r in res.fetchall()] or []

#         # Cash pull
#         cashpull_stmt = (
#             select(
#                 literal("CashPullTransactions").label("MiscType"),
#                 # literal("").label("ItemCode"),
#                 # literal("").label("ItemDescription"),
#                 func.count().label("CountOfTxn"),
#                 func.coalesce(func.sum(CashPullLog.cash_pull_amount), 0).label("Amount")
#             ).where(CashPullLog.business_date.between(start_date_only, end_date_only))
#         )
#         res = await db.execute(cashpull_stmt)
#         cashpull_row = res.fetchone()
#         cashpull_row = dict(cashpull_row._mapping) if cashpull_row is not None else {"MiscType": "CashPullTransactions", "ItemCode": "", "ItemDescription": "", "CountOfTxn": 0, "Amount": 0}

#         cash_drawer_query = (
#             select(func.count())
#             .select_from(TransactionLogs)
#             .where(
#                 and_(
#                     TransactionLogs.type == "Open Till",
#                     TransactionLogs.action_date.between(start_date_only, end_date_only)
#                 )
#             )
#         )

#         cash_drawer_result = await db.execute(cash_drawer_query)
#         cash_drawer_open_count = cash_drawer_result.scalar() or 0

#         cash_drawer_row = {
#             "MiscType": "Cash Drawer Open Count",
#             "CountOfTxn": cash_drawer_open_count,
#             "Amount": 0
#         }

#         misc = scrap_rows + [cashpull_row] + emp_meal_rows + trans_tag_rows + [cash_drawer_row]

#         # ---------- INCENTIVE DRIVER SUMMARY ----------

#         # Subquery: total net amount for the date range and SALES status
#         total_net_subq = (
#             select(func.sum(TransactionSalesEntry.net_amount))
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionSalesEntry.status) == "SALES",
#                 func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
#             )
#             .scalar_subquery()
#         )

#         # Step 1: Get deal-based items (one row per deal instance)
#         deal_items_subq = (
#             select(
#                 TransactionSalesEntry.unique_number,
#                 TransactionSalesEntry.deal_no,
#                 TransactionSalesEntry.deal_line_no,
#                 func.max(TransactionSalesEntry.item_quantity).label("quantity"),
#                 func.max(IncentiveDriverMaster.item_category).label("item_category"),
#             )
#             .join(
#                 IncentiveDriverMaster,
#                 and_(
#                     TransactionSalesEntry.deal_no == IncentiveDriverMaster.deal_no,
#                     TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
#                     IncentiveDriverMaster.deal_no.isnot(None),
#                     IncentiveDriverMaster.deal_no != "",
#                 ),
#             )
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
#                 TransactionSalesEntry.deal_no.isnot(None),
#                 TransactionSalesEntry.deal_no != "",
#                 func.upper(TransactionSalesEntry.status) == "SALES",
#                 func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
#             )
#             .group_by(
#                 TransactionSalesEntry.unique_number,
#                 TransactionSalesEntry.deal_no,
#                 TransactionSalesEntry.deal_line_no,
#             )
#             .subquery("deal_items")
#         )

#         # Step 2: Get non-deal items (items without deal_no or with empty deal_no)
#         non_deal_items_subq = (
#             select(
#                 TransactionSalesEntry.item_quantity.label("quantity"),
#                 IncentiveDriverMaster.item_category.label("item_category"),
#             )
#             .join(
#                 IncentiveDriverMaster,
#                 and_(
#                     TransactionSalesEntry.item_code == IncentiveDriverMaster.item_code,
#                     or_(
#                         IncentiveDriverMaster.deal_no.is_(None),
#                         IncentiveDriverMaster.deal_no == "",
#                     ),
#                 ),
#             )
#             .where(
#                 TransactionSalesEntry.billing_end_date.between(start_date_only, end_date_only),
#                 or_(
#                     TransactionSalesEntry.deal_no.is_(None),
#                     TransactionSalesEntry.deal_no == "",
#                 ),
#                 func.upper(TransactionSalesEntry.status) == "SALES",
#                 func.upper(TransactionSalesEntry.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
#             )
#             .subquery("non_deal_items")
#         )

#         # Step 3: Union deal and non-deal items, then aggregate by category
#         # First create the union subquery
#         combined_items = union_all(
#             select(
#                 deal_items_subq.c.quantity,
#                 deal_items_subq.c.item_category,
#                 deal_items_subq.c.unique_number,
#             ),
#             select(
#                 non_deal_items_subq.c.quantity,
#                 non_deal_items_subq.c.item_category,
#                 literal(None).label("unique_number"),
#             ),
#         ).subquery("combined_items")

#         # Step 4: Aggregate by category with header validation
#         incentive_stmt = (
#             select(
#                 literal("Incentive Driver").label("DailySalesReportType"),
#                 combined_items.c.item_category.label("Category"),
#                 func.sum(combined_items.c.quantity).label("TotalSoldQty"),
#                 cast(
#                     (func.sum(combined_items.c.quantity) / func.nullif(total_net_subq, 0) * 100000),
#                     Numeric(16, 2),
#                 ).label("PLU"),
#             )
#             .select_from(combined_items)
#             .outerjoin(
#                 TransactionHeader,
#                 combined_items.c.unique_number == TransactionHeader.transaction_number,
#             )
#             .where(
#                 or_(
#                     combined_items.c.unique_number.is_(None),
#                     and_(
#                         func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY", "DRIVE-THRU", "KIOSK-DI", "KIOSK-TA"]),
#                         func.upper(TransactionHeader.status) == "SALES",
#                     ),
#                 )
#             )
#             .group_by(combined_items.c.item_category)
#             .having(func.sum(combined_items.c.quantity) > 0)
#             .order_by(combined_items.c.item_category)
#         )

#         res = await db.execute(incentive_stmt)
#         incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

#         # incentive_stmt = (
#         #     select(
#         #         literal("Incentive Driver").label("DailySalesReportType"),
#         #         IncentiveDriverMaster.item_category.label("Category"),
#         #         func.sum(TransactionSalesEntry.item_quantity).label("Count"),  # ✅ sum quantity
#         #         plu_expr  # ✅ keep it in select, but not in group_by
#         #     )
#         #     .select_from(
#         #         outerjoin(IncentiveDriverMaster, TransactionSalesEntry, join_on)
#         #     )
#         #     .join(
#         #         TransactionHeader,
#         #         TransactionSalesEntry.unique_number == TransactionHeader.transaction_number
#         #     )
#         #     .where(
#         #         func.upper(TransactionHeader.channel).in_(["DINE-IN", "TAKEAWAY"]),
#         #         func.upper(TransactionHeader.status) == "SALES",
#         #     )
#         #     .group_by(
#         #         IncentiveDriverMaster.item_category  # ✅ only group by category
#         #     )
#         #     .order_by(IncentiveDriverMaster.item_category)
#         # )

#         # res = await db.execute(incentive_stmt)
#         # incentive_rows = [dict(r._mapping) for r in res.fetchall()] or []

#         # ---------- END INCENTIVE DRIVER SUMMARY ----------

#         # ---------- Discount SUMMARY (clean + aggregated) ----------
#         discount_stmt = (
#             select(
#                 TransactionDiscountRecords.discount_description.label("Discount"),
#                 func.count(func.distinct(TransactionHeader.transaction_number)).label("Count"),
#                 func.coalesce(func.sum(TransactionHeader.total_discount_amount), 0).label("Amount"),
#             )
#             .select_from(TransactionDiscountRecords)
#             .join(  
#                 TransactionHeader,
#                 TransactionHeader.transaction_number == TransactionDiscountRecords.unique_number,
#             )
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",   # robust filter
#             )
#             .group_by(TransactionDiscountRecords.discount_description)
#         )

#         res = await db.execute(discount_stmt)
#         discount_summary = [dict(r._mapping) for r in res.fetchall()] or []

#         # Add this to your daily-sales-summary endpoint, right before the final return statement

#         # ---------- TILL UTILIZATION SUMMARY ----------
#         getcontext().prec = 28

#         # 1️⃣ Get total working POS (Tills)
#         pos_query = select(func.count(func.distinct(DeviceMaster.device_id))).where(
#             DeviceMaster.active == True,
#             DeviceMaster.device_type == "Till"
#         )
#         pos_result = await db.execute(pos_query)
#         working_pos = pos_result.scalar() or 0

#         # 2️⃣ Define peak hours (12:00 PM - 3:59 PM and 7:00 PM - 9:59 PM)
#         t1200, t155959 = time(12, 0, 0), time(15, 59, 59)
#         t1900, t215959 = time(19, 0, 0), time(21, 59, 59)

#         # 3️⃣ Calculate Peak Hour Sales (Afternoon + Dinner)
#         peak_hour_sales_query = select(
#             func.coalesce(func.sum(TransactionHeader.total_net_amount), 0)
#         ).where(
#             TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#             func.upper(TransactionHeader.status) == "SALES",
#             or_(
#                 and_(TransactionHeader.billing_end_time >= t1200,
#                     TransactionHeader.billing_end_time <= t155959),
#                 and_(TransactionHeader.billing_end_time >= t1900,
#                     TransactionHeader.billing_end_time <= t215959)
#             ),
#             TransactionHeader.channel.in_([
#                 "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
#             ])
#         )
#         peak_hour_sales_result = await db.execute(peak_hour_sales_query)
#         peak_hour_sales = float(peak_hour_sales_result.scalar() or 0)

#         # 4️⃣ Calculate operational hours (distinct 15-min intervals where transactions occurred)
#         # Fetch all transactions during peak hours
#         operational_txn_query = select(
#             TransactionHeader.billing_end_date,
#             TransactionHeader.billing_end_time,
#             TransactionHeader.mac_id
#         ).where(
#             TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#             func.upper(TransactionHeader.status) == "SALES",
#             or_(
#                 and_(TransactionHeader.billing_end_time >= t1200,
#                     TransactionHeader.billing_end_time <= t155959),
#                 and_(TransactionHeader.billing_end_time >= t1900,
#                     TransactionHeader.billing_end_time <= t215959)
#             ),
#             TransactionHeader.channel.in_([
#                 "DINE-IN", "TAKEAWAY", "WEB-TAKE", "WEB DINE-IN", "KIOSK-DI", "KIOSK-TA"
#             ])
#         )

#         operational_result = await db.execute(operational_txn_query)
#         operational_txns = operational_result.fetchall()

#         # Count distinct 15-minute intervals
#         distinct_intervals = set()
#         for txn in operational_txns:
#             minute = (txn.billing_end_time.minute // 15) * 15
#             interval_start = datetime.combine(
#                 txn.billing_end_date,
#                 time(txn.billing_end_time.hour, minute)
#             )
#             distinct_intervals.add(interval_start)

#         # 5️⃣ Calculate Actual Hours (distinct intervals / 4 intervals per hour)
#         actual_hours = round(len(distinct_intervals) / 4, 2) if distinct_intervals else 0

#         # 6️⃣ Ideal Hours = 6 (fixed: 4 hours afternoon + 3 hours dinner, but treating as 6 for calculation)
#         ideal_hours = 6.0

#         # 7️⃣ Calculate Till Utilization %
#         # Formula: (Ideal Hours / Actual Hours) * 100
#         till_utilization_percent = 0.0
#         if actual_hours > 0:
#             till_utilization_percent = round((ideal_hours / actual_hours) * 100, 2)

#         # 8️⃣ Build Till Utilization Summary
#         till_utilization_summary = [{
#             "Peak Hour Sales": round(peak_hour_sales, 2),
#             "No. of working POS": working_pos,
#             "Ideal Hours": ideal_hours,
#             "Actual Hours": actual_hours,
#             "Till Utilization %": till_utilization_percent
#         }]

#         # ---------- SOS calculation ----------
#         # (Run SOS for the requested date range exactly like the SQL does)

#         # optional: still fetch business_date if you want to log/inspect it (not used to gate)
#         business_date_row = (await db.execute(
#             select(StoreSodEod.business_date).order_by(StoreSodEod.business_date.asc()).limit(1)
#         )).fetchone()

#         # Keep default zeroed report
#         sos_report = [
#             {"SOS": "2 Minute SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
#             {"SOS": "7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
#             {"SOS": "Beyond 7 Minutes SOS", "Txn Count": 0.0, "SOS Perc": 0.0},
#         ]

#         # Always compute SOS for the requested start_date..end_date (same behavior as your SQL)
#         diff_expr = literal_column(
#             "DATEDIFF_BIG(SECOND, "
#             "CAST(SF_PXL_Transaction_Header.[System Date] AS DATETIME) + CAST(SF_PXL_Transaction_Header.[Billing End Time] AS DATETIME), "
#             "CAST(SF_PXL_Transaction_Header_Display.[Presenter Bump Time] AS DATETIME))"
#         ).label("BillingToPresenterBumpTimeDiff")

#         sos_stmt = (
#             select(
#                 TransactionHeader.transaction_number.label("unique_number"),
#                 TransactionHeader.receipt_no.label("receipt_no"),
#                 TransactionHeader.billing_end_date.label("billing_end_date"),
#                 TransactionHeader.billing_end_time.label("billing_end_time"),
#                 TransactionHeader.system_date.label("th_system_date"),
#                 TransactionHeaderDisplay.system_date.label("presenter_system_date"),
#                 TransactionHeaderDisplay.presenter_bump_time.label("presenter_bump_time"),
#                 TransactionHeader.channel.label("channel"),
#                 diff_expr
#             )
#             .join(TransactionHeaderDisplay, TransactionHeader.transaction_number == TransactionHeaderDisplay.unique_number)
#             .where(
#                 TransactionHeader.billing_end_date.between(start_date_only, end_date_only),
#                 func.upper(TransactionHeader.status) == "SALES",
#                 TransactionHeader.is_refund == False,
#                 TransactionHeader.system_date.isnot(None),
#                 TransactionHeaderDisplay.system_date.isnot(None),
#                 TransactionHeaderDisplay.presenter_bump_time.isnot(None),
#                 # TransactionHeader.channel.in_(["DINE-IN", "TAKEAWAY", "KIOSK-DI", "KIOSK-TA", "WEB DINE-IN", "WEB-TAKE"])
#                 func.upper(func.trim(TransactionHeader.channel)).in_(
#                     ["DINE-IN","TAKEAWAY","KIOSK-DI","KIOSK-TA","WEB DINE-IN","WEB-TAKE"]
#                 )
#             )
#         )

#         res = await db.execute(sos_stmt)
#         sos_rows = [r._mapping for r in res.fetchall()] or []

#         # SQL builds temp table with only BillingtoPresenterBumpTimeDiff > 0,
#         # then counts DISTINCT unique_number. We replicate that:
#         filtered = {}
#         for r in sos_rows:
#             diff_val = r.get("BillingToPresenterBumpTimeDiff")
#             try:
#                 dif = int(diff_val)
#             except Exception:
#                 continue
#             if dif > 0:
#                 # keep distinct unique_number only once
#                 filtered[r["unique_number"]] = dif

#         total_sos_txn = len(filtered)
#         if total_sos_txn > 0:
#             sos_2min = sum(1 for v in filtered.values() if v < 120)
#             sos_7min = sum(1 for v in filtered.values() if 120 <= v < 420)
#             sos_over7 = sum(1 for v in filtered.values() if v >= 420)

#             sos_report = [
#                 {"SOS": "2 Minute SOS", "Txn Count": float(sos_2min), "SOS Perc": round((sos_2min / total_sos_txn) * 100, 2)},
#                 {"SOS": "7 Minutes SOS", "Txn Count": float(sos_7min), "SOS Perc": round((sos_7min / total_sos_txn) * 100, 2)},
#                 {"SOS": "Beyond 7 Minutes SOS", "Txn Count": float(sos_over7), "SOS Perc": round((sos_over7 / total_sos_txn) * 100, 2)},
#             ]


#         # final payload
#         return {
#             "sales_summary": sales_summary,
#             "channel_wise_details": channel_wise,
#             "tender_wise_details": tender_wise,
#             "crm": crm_data,
#             "adjustments": adjustments,
#             "delivery_sales_breakup": delivery_sales,
#             "misc_details": misc,
#             "sos_summary": sos_report,
#             "incentive_drive": incentive_rows,
#             "Discounts": discount_summary,
#             "till_utilization_summary": till_utilization_summary,
#         }

#     except Exception as e:
#         raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=str(e))
