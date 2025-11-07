from fastapi import (
    APIRouter,
    Depends,
    FastAPI,
    HTTPException,
    Query,
    UploadFile,
    File,
    Request,
    Header,
)

from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import false, insert, literal, select, func, exists, delete, and_, or_, not_
from config.database import get_app_db
from dispatcher.models import DispatcherClosedOrder, DispatcherOrder, OrderServStagHeader
from pos_central.pos_central_routers import get_dispatcher_order

from .models import *
from .schema import *
from .services import create_transaction_header
from .helper import *
from datetime import datetime
from decimal import ROUND_HALF_UP, Decimal
from access_management.models import *


from fastapi import status
from dateutil.relativedelta import relativedelta
from pos_central.reports import process_checkwise_tenderwise
import logging


app = FastAPI(title="Cancellation APIs for POS v1.2")
router = APIRouter()

logger = logging.getLogger("user_cancellation_order")
logger.setLevel(logging.INFO)

# Optional: Configure handler if not already configured globally
if not logger.handlers:
    handler = logging.StreamHandler()
    formatter = logging.Formatter(
        '%(asctime)s - %(levelname)s - %(message)s'
    )
    handler.setFormatter(formatter)
    logger.addHandler(handler)


UAT_URL_STORE = "https://uat-kfc-in-aggregator-api.cognizantorderservnxtgen.com/v1/store/cancel-order"
UAT_HEADERS_STORE = {
    # "Content-Type": "application/json",
    "x-api-key": "8ebuEAwLH5AvvZqK6wZA49MuHgAZsza8QNx0OgP4"
}

PROD_URL_STORE = "https://aggregator-api.kfc.co.in/v1/store/cancel-order"
PROD_HEADERS_STORE = {
    # "Content-Type": "application/json",
    "x-api-key": "DpBHYC9prra84mY9oDxi28iozXjn3D8S89JqvJLo"
}


@app.post("/store/cancel-order")
async def store_cancel_order(request: StoreCancelRequest, environment: str = "UAT"):  # pyright: ignore[reportUndefinedVariable]
    """
    Receive cancellation request from POS and forward to OrderServ API.
    environment: UAT or PROD (default is UAT)
    """
    url = UAT_URL_STORE
    headers = UAT_HEADERS_STORE

    # Validate pos_cancel_datetime format
    try:
        datetime.strptime(request.pos_cancel_datetime, "%Y-%m-%d %H:%M:%S")
    except ValueError:
        raise HTTPException(status_code=400, detail="Invalid datetime format. Use yyyy-mm-dd HH:MM:SS")

    payload = request.model_dump()

    try:
        async with httpx.AsyncClient(timeout=10) as client:
            response = await client.post(url, json=payload, headers=headers)
            response_data = response.json()
    except httpx.RequestError as e:
        raise HTTPException(status_code=500, detail=f"Error connecting to OrderServ: {str(e)}")
    except ValueError:
        raise HTTPException(status_code=500, detail="Invalid response from OrderServ API")

    return response_data


@router.post("/{store}/api/beta/companies(f3a35d08-424d-4347-beb1-11d658a9b38b)/WebOrderCancellation")
async def customer_cancelletion_order_serv(
    store: str,
    data: UserCancelRequest,
    db: AsyncSession = Depends(get_app_db),
    request: Request = None,
):
    """
    API triggered by OrderServ to void a transaction initiated from OrderServ.
    - Voids all items and payments for the given unique_no.
    - Transfers data to permanent tables.
    - Skips header creation logic (header already exists).
    """
    logger.info("🚀 API call: /user-cancel-order initiated with data: %s", data.model_dump())
    stmt = select(DispatcherOrder).where(
        DispatcherOrder.order_serv_order_id == data.orderserv_order_id
    )
    result = await db.execute(stmt)
    dispatcher_order = result.scalar_one_or_none()

    if not dispatcher_order:
        logger.warning("Dispatcher order not found for OrderServ ID: %s", data.orderserv_order_id)
        raise HTTPException(status_code=404, detail="Dispatcher order not found")

    logger.info("Dispatcher order found for OrderServ ID: %s", data.orderserv_order_id)

    # 2️⃣ Try fetching external_order_id from staging
    external_order_id = None
    try:
        stmt = select(OrderServStagHeader.external_order_id).where(
            OrderServStagHeader.order_id == dispatcher_order.order_serv_order_id
        )
        result = await db.execute(stmt)
        external_order_id = result.scalar_one_or_none()
        logger.info("Found external_order_id: %s", external_order_id)
    except Exception as e:
        logger.warning("Could not fetch external_order_id: %s", str(e))
        external_order_id = None

    # 3️⃣ Fetch temporary transaction header
    print("external_order_id", external_order_id)
    logger.info("Fetching transaction header for external_order_id: %s", external_order_id)
    entries = await get_transaction_header(db, dispatcher_order.unique_number)
    if not entries:
        logger.error("Transaction header not found for external_order_id: %s", external_order_id)
        raise HTTPException(status_code=404, detail="Transaction header not found")
    logger.info("Transaction header found for unique_number: %s", entries.transaction_number)
    try:
        # 1️⃣ Validate Dispatcher Order
        

        # 4️⃣ Fetch sales entries
        get_sales_entries = (
            select(TransactionSalesEntryPosBilling)
            .where(TransactionSalesEntryPosBilling.unique_number == entries.transaction_number)
        )
        sales_results = (await db.execute(get_sales_entries)).scalars().all()
        logger.info("Fetched %d sales entries", len(sales_results))

        # 5️⃣ Fetch payment entries
        get_payment_entries = (
            select(TransactionPaymentEntryPosBilling)
            .where(TransactionPaymentEntryPosBilling.unique_number == entries.transaction_number)
        )
        payment_results = (await db.execute(get_payment_entries)).scalars().all()
        logger.info("Fetched %d payment entries", len(payment_results))

        # 6️⃣ Mark entries as voided
        for i in sales_results:
            i.status = "voided"
            db.add(i)
        logger.info("Marked %d sales entries as voided", len(sales_results))

        await db.commit()

        # 7️⃣ Update header to voided
        header_query = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == dispatcher_order.unique_number
        )
        header_result = await db.execute(header_query)
        header = header_result.scalars().first()

        if not header:
            logger.error("Transaction header not found in temp table for %s", external_order_id)
            raise HTTPException(status_code=404, detail="Transaction header not found in temp table")

        header.status = "voided"
        await db.commit()
        logger.info("Updated header status to 'voided' for transaction_number: %s", header.transaction_number)

        # 8️⃣ Transfer to permanent tables
        current_datetime = datetime.now(pytz.timezone("Asia/Kolkata"))
        current_date = current_datetime.date()
        current_time = current_datetime.strftime("%H:%M:%S")
        billing_date = await get_billing_date(db)

        new_header = TransactionHeader(
            transaction_number=header.transaction_number,
            bill_no=header.bill_no,
            store_code=header.store_code,
            pos_terminal_no=header.pos_terminal_no,
            pos_terminal_no_created_on=header.pos_terminal_no_created_on,
            mac_id=header.mac_id if header.mac_id else None,
            receipt_no=header.receipt_no,
            billing_start_date=billing_date.get("billing_date"),
            billing_end_date=billing_date.get("billing_date") or current_date,
            billing_start_time=header.billing_start_time,
            billing_end_time=header.billing_end_time or current_time,
            employee_code=header.employee_code if header.employee_code else "",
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
            manager_code=header.manager_code if header.manager_code else "",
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

        logger.info("Transferred header to permanent table")

        # 9️⃣ Transfer sales entries
        for entry in sales_results:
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
                employee_code=entry.employee_code if entry.employee_code else "",
                item_code=entry.item_code,
                item_description=entry.item_description,
                item_unit_price=entry.item_unit_price,
                item_quantity=entry.item_quantity,
                item_discount_percent=entry.item_discount_percent or 0,
                item_discount_amount=entry.item_discount_amount or 0,
                manager_code=header.manager_code if header.manager_code else "",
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
        logger.info("Transferred %d sales entries", len(sales_results))

        # 🔟 Transfer payment entries
        if payment_results:
            for pm in payment_results:
                new_payment= TransactionPaymentEntry(
                    unique_number=pm.unique_number,
                    line_no=pm.line_no,
                    receipt_no=pm.receipt_no,
                    bill_no=pm.bill_no,
                    store_code=pm.store_code,
                    billing_end_date=pm.billing_end_date,
                    time=pm.time, 
                    employee_code=pm.employee_code if pm.employee_code else "",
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
        logger.info("Transferred %d payment entries", len(payment_results))

        # 11️⃣ Move to DispatcherClosedOrder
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
        logger.info("Moved order to DispatcherClosedOrder table")

        # 12️⃣ Update header display
        await db.execute(
            update(TransactionHeaderDisplay)
            .where(
                TransactionHeaderDisplay.unique_number == entries.transaction_number,
                TransactionHeaderDisplay.is_voided == false()
            )
            .values(is_voided=True)
        )
        await db.commit()
        logger.info("Updated TransactionHeaderDisplay to voided")

        # 13️⃣ Clean up temp tables
        await db.execute(delete(TransactionSalesEntryPosBilling).where(TransactionSalesEntryPosBilling.unique_number == entries.transaction_number))
        await db.execute(delete(TransactionPaymentEntryPosBilling).where(TransactionPaymentEntryPosBilling.unique_number == entries.transaction_number))
        await db.execute(delete(TransactionHeaderPosBilling).where(TransactionHeaderPosBilling.transaction_number == entries.transaction_number))
        await db.commit()
        logger.info("Cleaned up temp tables for transaction_number: %s", entries.transaction_number)

        # Final response
        # return {
        #     "status": "success",
        #     "message": "OrderServ transaction voided successfully and moved to permanent tables.",
        #     "external_order_id": external_order_id,
        #     "voided_at": {"date": str(current_date), "time": current_time},
        # }
        log_entry = OrderServeCancellationLogs(
            unique_number=entries.transaction_number if entries else None,
            order_serve_order_id=data.orderserv_order_id,
            bill_no=getattr(entries, "bill_no", None),
            store_code=data.store,
            # url=url,
            payload = json.dumps(data.model_dump()),
            store_cancellation=False,
            customer_cancellation=True,
            reason_for_cancellation=data.reason_for_cancellation
        )

        db.add(log_entry)
        await db.commit()
        logger.info("Successfully voided order for transaction: %s", entries.transaction_number)
        return {
            "code": 200, 
            "status": "success", 
            "message": f"Cancellation request notification updated successfully for orderserv_order_id {data.orderserv_order_id} ",
            "errors": [{}] 
            } 

    except HTTPException as e:
        await db.rollback()
        log_entry = OrderServeCancellationLogs(
            unique_number=entries.transaction_number if entries else None,
            order_serve_order_id=data.orderserv_order_id,
            bill_no=getattr(entries, "bill_no", None),
            store_code=data.store,
            # url=url,
            payload=json.dumps(data.model_dump()),
            store_cancellation=False,
            customer_cancellation=True,
            reason_for_cancellation=data.reason_for_cancellation,
            error_message=str(e)
        )

        db.add(log_entry)
        await db.commit()
        logger.error("HTTPException during cancellation: %s", e.detail)
        raise e

    except Exception as e:
        await db.rollback()

        log_entry = OrderServeCancellationLogs(
            unique_number=entries.transaction_number if entries else None,
            order_serve_order_id=data.orderserv_order_id,
            bill_no=getattr(entries, "bill_no", None),
            store_code=data.store,
            # url=url,
            payload=json.dumps(data),
            store_cancellation=False,
            customer_cancellation=True,
            reason_for_cancellation=data.reason_for_cancellation,
            error_message=str(e)
        )

        db.add(log_entry)
        await db.commit()
        logger.exception("Unexpected error during order cancellation: %s", str(e))
        raise HTTPException(status_code=500, detail=f"Failed to void OrderServ order: {str(e)}")
