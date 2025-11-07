from fastapi import APIRouter, FastAPI, Depends, HTTPException, Request, status
from fastapi.encoders import jsonable_encoder
import httpx
from dispatcher.models import DispatcherOrder, OrderServStagHeader
from dispatcher.services.business_logic import get_store_master
from dispatcher.services.hardware_integration import print_delivery_kot_reprint
from pos_central.helper import reprit_log_func
from pos_central.schema import PrintTemplateResponse
from sqlalchemy import Date, func, select, update
from sqlalchemy.exc import InvalidRequestError

from config.database import get_app_db
from pos_central.template_helpers import (
    build_bill_data,
    build_close_till_ctx,
    build_receipt_blocks_pos_billing_web_delivery,
    build_receipt_blocks_pos_billing_web_delivery_transaction,
    build_till_float_ctx,
    find_retrieved_source_details,
    generate_close_till_blocks,
    get_close_till_blocks,
    kot_receipt_block_handler,
    receipt_block_handler,
    receipt_block_handler_pos_billing,
    refund_receipt_block_handler,
)
from access_management.local_authentication import (
    check_permissions,
    fetch_till_assign_status,
    get_current_user,
    get_manager_user,
)
from access_management.models import UserMaster
from pos_central.models import TillStatus, TransactionHeader
from master_management.models import StoreChannelMaster, StoreMaster
from template_engine import render_template

from sqlalchemy.ext.asyncio import AsyncSession
from datetime import datetime
import pytz


router = APIRouter(prefix="/templates", tags=["templates"])


# Minimal JSON-only endpoint
# --------------------------------------------


@router.get("/get-till-float-json")
async def till_float_payload(
    status: str,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: dict = Depends(get_manager_user),
):
    """
    1. Back-end fetches DB rows using `session_id`
    2. Builds the context dict (no data from the caller)
    3. Renders template → returns the block list
    """
    # Set timezone (example: IST)
    tz = pytz.timezone("Asia/Kolkata")

    # Get current datetime in that timezone
    now = datetime.now(tz)
    date_str = now.strftime("%d %b %Y")
    time_str = now.strftime("%H:%M:%S")
    employee_code = current_user["user_id"]
    manager_code = manager_user["user_id"]
    device_id = current_user["mac_id"]
    # Fetch manager_name
    # ── 1. one-shot fetch of manager_name, store_code & store_name ────────────────
    stmt = (
        select(
            UserMaster.user_name.label("user_name"),
            func.trim(UserMaster.location).label("store_code"),
            StoreMaster.store_name.label("store_name"),
        )
        .join(
            StoreMaster,  # LEFT JOIN StoreMaster ON …
            func.trim(StoreMaster.store_code) == func.trim(UserMaster.location),
            isouter=True,  # keep row even if store is missing
        )
        .where(UserMaster.user_id == employee_code)
    )

    row = (await db.execute(stmt)).one_or_none()
    manager_name, store_code, store_name = row if row else ("", None, "")

    # till_assign_status = await fetch_till_assign_status(employee_code, db)
    till_stmt = select(TillStatus).where(
        TillStatus.active_user_id == employee_code,
        TillStatus.till_device_id == device_id,
    )
    till_result = await db.execute(till_stmt)
    assignment = till_result.scalar_one_or_none()

    print(store_code)

    obj = {}
    obj["user_id"] = employee_code
    obj["mac_id"] = current_user["mac_id"]
    obj["short_code"] = current_user["short_code"]
    obj["manager_id"] = manager_code
    obj["manager_name"] = manager_name
    obj["store_code"] = store_code  # ← new
    obj["store_name"] = store_name or ""
    obj["date_str"] = date_str
    obj["time_str"] = time_str

    if status.upper() == "OPEN":
        obj["title"] = store_name
        obj["status"] = "OPEN"
        obj["till_amount"] = assignment.till_amount
    elif status.upper() == "CLOSED":
        obj["title"] = store_name
        obj["status"] = "CLOSED"
        obj["till_amount"] = assignment.till_amount
    else:
        raise HTTPException(400, f"status can be either open or closed")
    # print(manager_user)
    try:
        ctx = await build_till_float_ctx(obj, db)
        blocks = render_template("uws_till_float_assign.json.j2", ctx)
        # blocks = await kot_receipt_block_handler(
        #     transaction_no="6417AH150725192126387",
        #     db=db,
        # )
    except ValueError as exc:
        # bad session_id or template error
        raise HTTPException(404, str(exc)) from exc
    except Exception as exc:
        raise HTTPException(500, f"Template rendering failed: {exc}") from exc

    return blocks


# @router.get(
#     "/print-template/{transaction_no}",
#     summary="Return JSON invoice / receipt template and bump print count",
#     # response_model=list[list[dict]],
#     response_model=PrintTemplateResponse,
#     dependencies=[Depends(check_permissions)])
# async def get_print_template(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     async with db.begin():  # ← single atomic transaction
#         # 1️⃣  Grab header + store and lock the header row
#         stmt = (
#             select(
#                 TransactionHeader,
#                 StoreMaster.max_print_count,
#                 StoreMaster,
#             )
#             .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
#             .where(TransactionHeader.transaction_number == transaction_no)
#             .with_for_update(of=TransactionHeader)  # UPDLOCK on SQL Server
#             .limit(1)
#         )
#         row = (await db.execute(stmt)).first()
#         if not row:
#             raise HTTPException(404, f"Transaction {transaction_no} not found")

#         header, max_allowed, store = row
#         current = header.print_count or 0
#         next_cnt = current + 1

#         if max_allowed is not None and next_cnt > max_allowed:
#             raise HTTPException(403, f"Max print count ({max_allowed}) exceeded.")

#         # 2️⃣  Build the template *inside* the same tx.
#         #     Any error will trigger rollback when we leave the `with` block.
#         try:
#             blocks = await receipt_block_handler(
#                 version="DUPLICATE",
#                 transaction_no=transaction_no,
#                 db=db,
#             )
#         except ValueError as exc:
#             raise HTTPException(404, str(exc)) from exc
#         except Exception as exc:
#             raise HTTPException(500, f"Template rendering failed: {exc}") from exc

#         # 3️⃣  All good → bump the counter; committing is automatic on exit.
#         header.print_count = next_cnt  # SQLAlchemy will emit the UPDATE
#         # (No explicit db.commit(); `async with db.begin()` commits if no error)

#     # 4️⃣  Return the successfully-rendered template
#     return {"to_print": blocks}

@router.get(
    "/print-template/{transaction_no}",
    summary="Return JSON invoice / receipt template and bump print count",
    response_model=PrintTemplateResponse,
    dependencies=[Depends(check_permissions)],
)
async def get_print_template(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
    request: Request=None,
    current_user: dict = Depends(get_current_user),
    # manager_user: dict = Depends(get_manager_user),
):
    print(f"[get_print_template] Called with transaction_no={transaction_no}")

    excluded_channels = ['KIOSK-DI', 'KIOSK-TA', 'WEB DINE-IN', 'WEB-TAKE']

    # Get store details
    store_master: StoreMaster = await get_store_master(db)
    MAX_REPRINT_COUNT = int(store_master.max_print_count)
    print(f"[get_print_template] MAX_REPRINT_COUNT={MAX_REPRINT_COUNT}")

    stmt = (
        select(
            TransactionHeader,
            StoreMaster.max_print_count,
            StoreMaster,
        )
        .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
        .where(TransactionHeader.transaction_number == transaction_no)
        .with_for_update(of=TransactionHeader)
        .limit(1)
    )
    row = (await db.execute(stmt)).first()

    if not row:
        print(f"[get_print_template] Transaction {transaction_no} not found in DB")
        raise HTTPException(status_code=404, detail=f"Transaction {transaction_no} not found")

    header, max_allowed, store = row

    # Fetch dispatcher order
    dispatcher_order_stmt = (
        select(OrderServStagHeader)
        .where(
            OrderServStagHeader.external_order_id == header.receipt_no,
            func.cast(OrderServStagHeader.order_date, Date) == header.billing_start_date,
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
                    transaction_no,
                    db,
                )
                header.print_count = current_count + 1
                await db.commit()

                manager_token = request.headers.get("X-Manager-Token", None)
                manager_id = None
                if manager_token:
                    current_manager = await get_manager_user(manager_token)
                    manager_id = current_manager["user_id"]
                else:
                    manager_id = None

                await reprit_log_func(
                    db=db,
                    unique_number=transaction_no,
                    cashier_id=current_user.get("user_id"),
                    manager_id=manager_id,
                    mac_id = request.headers.get("Mac-Id")
                )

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

    # If dispatcher order not found → fallback to TransactionHeader flow
    async def _render_and_bump(transaction_no: str, db: AsyncSession) -> list[dict]:
        print(f"[_render_and_bump] Rendering template for transaction_no={transaction_no}")
        print(f"[_render_and_bump] Query result row={row}")

        title = "REFUND" if bool(header.is_refund) else "TAX INVOICE"
        # bill_end_date = header.billing_end_date
        # bill_end_time = header.billing_end_time
        # old_bill_no = header.bill_no
        print(f"[_render_and_bump] Invoice title={title}")

        current = header.print_count or 0
        next_cnt = current + 1
        print(
            f"[_render_and_bump] current print_count={current}, "
            f"next_cnt={next_cnt}, max_allowed={max_allowed}"
        )

        if max_allowed is not None and next_cnt > max_allowed:
            print("[_render_and_bump] Max print count exceeded")
            raise HTTPException(403, f"Max print count ({max_allowed}) exceeded.")

        try:
            if title != "REFUND":
                blocks = await receipt_block_handler(
                    title=title,
                    version="DUPLICATE",
                    transaction_no=transaction_no,
                    db=db,
                )
                print(f"[_render_and_bump] receipt_block_handler generated {len(blocks)} blocks")
            else:
                old_bill_details = await find_retrieved_source_details(db, transaction_no)
                if old_bill_details is None:
                    raise HTTPException(500, f"Old bill details not found.")
                old_txn, bill_end_date, bill_end_time, bill_no = old_bill_details
                blocks = await refund_receipt_block_handler(transaction_no, "DUPLICATE", old_txn, bill_no, bill_end_date, bill_end_time, db)
                print(f"[_render_and_bump] receipt_block_handler generated {len(blocks)} blocks")
        except ValueError as exc:
            print(f"[_render_and_bump] ValueError: {exc}")
            raise HTTPException(404, str(exc)) from exc
        except Exception as exc:
            print(f"[_render_and_bump] Unexpected error: {exc}")
            raise HTTPException(500, f"Template rendering failed: {exc}") from exc

        header.print_count = next_cnt
        print(f"[_render_and_bump] Updated print_count to {header.print_count}")
        return blocks

    print("[get_print_template] Dispatcher order not found, using fallback TransactionHeader flow")
    try:
        async with db.begin():
            blocks = await _render_and_bump(transaction_no, db)
    except InvalidRequestError:
        print("[get_print_template] InvalidRequestError, retrying without transaction")
        blocks = await _render_and_bump(transaction_no, db)
        await db.commit()
    
    manager_token = request.headers.get("X-Manager-Token", None)
    manager_id = None
    if manager_token:
        current_manager = await get_manager_user(manager_token)
        manager_id = current_manager.get("user_id")
    else:
        manager_id = None

    await reprit_log_func(
        db=db,
        unique_number=transaction_no,
        cashier_id=current_user.get("user_id"),
        manager_id=manager_id,
        mac_id=request.headers.get("Mac-Id")
    )

    await db.commit()

    return {"to_print": blocks}

    # If dispatcher order is found → normal logic
    # print("[get_print_template] Dispatcher order found, continuing normal flow")

    # select_printer = await db.execute(
    #     select(StoreChannelMaster).where(
    #         StoreChannelMaster.channel_code == dispatcher_order_obj.channel
    #     )
    # )
    # printer_obj = select_printer.scalar_one_or_none()
    # print(f"[get_print_template] printer_obj found? {bool(printer_obj)}")

    # if not printer_obj:
    #     raise HTTPException(status_code=404, detail="Printer configuration not found.")

    # printer_target_name = printer_obj.target_network_printer
    # payment_done = "PAID" if dispatcher_order_obj.paid else "UNPAID"
    # print(f"[get_print_template] printer_target_name={printer_target_name}, payment_done={payment_done}")

    # # Check reprint limit
    # print(f"[get_print_template] Current reprint_count={dispatcher_order_obj.reprint_count}")
    # if dispatcher_order_obj.reprint_count >= MAX_REPRINT_COUNT:
    #     print("[get_print_template] Reprint limit exceeded")
    #     raise HTTPException(status_code=400, detail="KOT reprint limit reached.")

    # # Increment reprint count
    # dispatcher_order_obj.reprint_count += 1
    # db.add(dispatcher_order_obj)
    # await db.commit()
    # print(f"[get_print_template] Incremented reprint_count to {dispatcher_order_obj.reprint_count}")

    # Handle excluded channels
    # if dispatcher_order_obj.channel in excluded_channels:
    #     print(f"[get_print_template] Channel {dispatcher_order_obj.channel} in excluded_channels, printing KOT")
    #     kot_blocks = await print_delivery_kot_reprint(
    #         dispatcher_order_obj.aggregator_order_id,
    #         dispatcher_order_obj.order_serv_order_id,
    #         printer_target_name,
    #         transaction_no,
    #         payment_done,
    #         'kot',
    #         db,
    #     )
    #     return {
    #         "to_print": [kot_blocks],
    #         "message": "KOT Reprinted",
    #         "status": "success"
    #     }

    # Handle WEB-DELIVERY separately
    

    # Default (land order, other channels)
    # else:
    #     print(f"[get_print_template] Default flow for channel={dispatcher_order_obj.channel}")
    #     delivery_blocks = await print_delivery_kot_reprint(
    #         dispatcher_order_obj.aggregator_order_id,
    #         dispatcher_order_obj.order_serv_order_id,
    #         printer_target_name,
    #         transaction_no,
    #         payment_done,
    #         'delivery',
    #         db,
    #     )
    #     return {
    #         "to_print": [delivery_blocks],
    #         "message": "KOT Reprinted",
    #         "status": "success"
    #     }


@router.get(
    "/print-refund-receipt/{transaction_no}",
    summary="Return JSON invoice / receipt template and bump print count",
    # response_model=list[list[dict]],
    response_model=PrintTemplateResponse,
)
async def get_refund_receipt(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
):
    async with db.begin():  # ← single atomic transaction
        # 1️⃣  Grab header + store and lock the header row
        stmt = (
            select(
                TransactionHeader,
                StoreMaster.max_print_count,
                StoreMaster,
            )
            .join(StoreMaster, StoreMaster.store_code == TransactionHeader.store_code)
            .where(TransactionHeader.transaction_number == transaction_no)
            .with_for_update(of=TransactionHeader)  # UPDLOCK on SQL Server
            .limit(1)
        )
        row = (await db.execute(stmt)).first()
        if not row:
            raise HTTPException(404, f"Transaction {transaction_no} not found")

        header, max_allowed, store = row
        current = header.print_count or 0
        next_cnt = current + 1

        if max_allowed is not None and next_cnt > max_allowed:
            raise HTTPException(403, f"Max print count ({max_allowed}) exceeded.")

        # 2️⃣  Build the template *inside* the same tx.
        #     Any error will trigger rollback when we leave the `with` block.
        try:
            print("attempting to print refund receipt")
            blocks = await refund_receipt_block_handler(
                transaction_no=transaction_no,
                db=db,
            )
        except ValueError as exc:
            raise HTTPException(404, str(exc)) from exc
        except Exception as exc:
            raise HTTPException(500, f"Template rendering failed: {exc}") from exc

        # 3️⃣  All good → bump the counter; committing is automatic on exit.
        header.print_count = next_cnt  # SQLAlchemy will emit the UPDATE
        # (No explicit db.commit(); `async with db.begin()` commits if no error)

    # 4️⃣  Return the successfully-rendered template
    return {"to_print": blocks}


# @router.get(
#     "/get-ebill/{transaction_no}", response_model=dict, summary="Bill data for UI"
# )
# async def get_bill_data(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     Return a single JSON object (`billData`) ready for the front-end.
#     """
#     try:
#         data = await build_bill_data(transaction_no, db)
#     except ValueError as exc:  # raised by helper fns when txn/store not found
#         raise HTTPException(status_code=404, detail=str(exc)) from exc

#     return data


# ── FastAPI endpoint (unchanged externally) ──────────────────
@router.get(
    "/get-ebill/{transaction_no}",
    response_model=dict,
    summary="Proxy bill data through external e‑bill service",
)
async def get_bill_data(
    transaction_no: str,
    db: AsyncSession = Depends(get_app_db),
):
    # Simply delegate to the helper
    return await proxy_ebill_request(transaction_no, db)

    # try:
    #     blocks = await receipt_block_handler_pos_billing(
    #         # version="DUPLICATE",
    #         vendor_order_id="1234",
    #         order_serv_id="5678",
    #         transaction_no=transaction_no,
    #         db=db,
    #     )
    # except ValueError as exc:
    #     raise HTTPException(404, str(exc)) from exc
    # except Exception as exc:
    #     raise HTTPException(500, f"Template rendering failed: {exc}") from exc

    # # 3) bump counter
    
    # return {"to_print": blocks}


# EXTERNAL_EBILL_URL: str = "http://192.168.10.81:9999/save-order"
# # Tight timeout so UI never hangs for long
# HTTP_TIMEOUT = httpx.Timeout(10.0)  # seconds


# # ── Endpoint ────────────────────────────────────────────────────────
# @router.get(
#     "/get-ebill/{transaction_no}",
#     response_model=dict,
#     summary="Proxy bill data through external e‑bill service",
# )
# async def get_bill_data(
#     transaction_no: str,
#     db: AsyncSession = Depends(get_app_db),
# ):
#     """
#     • Build the usual `billData` JSON for *transaction_no*
#     • POST it to the external e‑bill service (`save-order`)
#     • Return the external service’s response unchanged
#     """
#     # 1️⃣  Build local payload
#     try:
#         bill_data_raw = await build_bill_data(transaction_no, db)
#     except ValueError as exc:  # transaction or store not found
#         raise HTTPException(status_code=404, detail=str(exc)) from exc

#     # 2️⃣  Make it JSON-safe (dates → ISO strings, Decimals → floats, etc.)
#     print(bill_data_raw)
#     bill_data = jsonable_encoder(bill_data_raw)
#     print(bill_data)
#     # 2️⃣  Call external service
#     async with httpx.AsyncClient(timeout=HTTP_TIMEOUT) as client:
#         try:
#             ext_resp = await client.post(EXTERNAL_EBILL_URL, json=bill_data)
#         except httpx.RequestError as exc:  # network/DNS issues
#             raise HTTPException(
#                 status_code=status.HTTP_502_BAD_GATEWAY,
#                 detail=f"Could not reach e‑bill service: {exc}",
#             ) from exc

#     # 3️⃣  Propagate *service‑side* errors (4xx/5xx) to the UI
#     if ext_resp.status_code >= 400:
#         raise HTTPException(
#             status_code=ext_resp.status_code,
#             detail=f"e‑bill service error: {ext_resp.text}",
#         )

#     # 4️⃣  Success → relay JSON body to caller
#     #     FastAPI validates against `response_model=dict`
#     return ext_resp.json()


# ── Constants ────────────────────────────────────────────────
# EXTERNAL_EBILL_URL = "http://192.168.10.81:9999/save-order"
# EXTERNAL_EBILL_URL = "http://172.16.20.189:9001/save-order"
EXTERNAL_EBILL_URL = "http://kfcebill.sapphirefoods.in:9001/save-order"
HTTP_TIMEOUT = httpx.Timeout(10.0)  # seconds


# ── Re‑usable helper  ────────────────────────────────────────
async def proxy_ebill_request(
    transaction_no: str,
    db: AsyncSession,
    *,
    http_timeout: httpx.Timeout = HTTP_TIMEOUT,
    ebill_url: str = EXTERNAL_EBILL_URL,
) -> dict:
    """
    Build `billData` for *transaction_no*, POST it to the external
    e‑bill service, and return the service’s JSON response.

    Raises `HTTPException` with identical status codes/messages as
    the original endpoint on any error.
    """
    # 1️⃣  Build local payload
    try:
        bill_data_raw = await build_bill_data(transaction_no, db)
    except ValueError as exc:  # transaction or store not found
        raise HTTPException(status_code=404, detail=str(exc)) from exc

    # 2️⃣  Make it JSON‑safe (dates → ISO strings, Decimals → floats, …)
    bill_data = jsonable_encoder(bill_data_raw)

    # 2️⃣  Call external service
    async with httpx.AsyncClient(timeout=http_timeout) as client:
        try:
            ext_resp = await client.post(ebill_url, json=bill_data)
        except httpx.RequestError as exc:  # network/DNS issues
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail=f"Could not reach e‑bill service: {exc}",
            ) from exc

    # 3️⃣  Forward service‑side errors unchanged
    if ext_resp.status_code >= 400:
        raise HTTPException(
            status_code=ext_resp.status_code,
            detail=f"e‑bill service error: {ext_resp.text}",
        )

    # 4️⃣  Success → relay JSON body
    return ext_resp.json()


@router.get("/get-close-till-json", summary="Return JSON blocks for ‟CLOSE TILL” receipt")
async def close_till_payload(
    db: AsyncSession         = Depends(get_app_db),
    current_user: dict       = Depends(get_current_user),
):
   return await get_close_till_blocks(db=db, current_user=current_user)