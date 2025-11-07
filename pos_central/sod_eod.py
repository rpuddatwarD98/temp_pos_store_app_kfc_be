from fastapi import APIRouter, Depends, Query
from sqlalchemy import select, distinct, asc, func, exists, or_
from datetime import date, datetime, time
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, desc
from config.database import get_app_db
from config.enum import GLOBAL_VARIABLES
from pos_central.helper import (
    NON_DISPATCHER_CHANNELS,
    DRIVE_THRU_CHANNELS,
    DISPATCHER_CHANNELS,
)
from pos_central.models import (
    StoreSodEod,
    TillStatus,
    StoreStatementPostingHeader,
    DenominationMaster,
    StoreStatementPostingCash,
    StoreStatementPostingBank,
    BankMaster,
    StoreStatementPostingSummary,
    TransactionPaymentEntryPosBilling,
    TransactionPaymentEntry,
    TillAssignUnassignLog,
    BillNoSequence,
    StoreStmtPostingCheckwise,
    TransactionHeader,
    TransactionHeaderPosBilling,
    TransactionHeaderDisplay,
    DayEndSaleVariance,
    SalesReason,
    SAPEODResponse,
    SAPAPICredentials,
    SAPEODData,
    SAPExclusionItems,
    TransactionSalesEntry
)
from typing import Dict, Final, List, Optional
from dispatcher.models import DispatcherOrder
from access_management.local_authentication import (
    get_current_user,
    check_permissions,
    get_manager_user,
)
from pydantic import BaseModel, Field
from typing import Optional, List
from pos_central.schema import (
    # StoreSodEodRequest,
    StatementHeaderIn,
    StatementPostingCashIn,
    StatementPostingBankIn,
    StatementPostingSummary,
    CahierAuthRequest,
    UpdateRemarkRequest,
    StoreStatementPostingHeaderUpdate,
    StoreSodEodCreateUpdateRequest,
    HeaderRecordRequest,
    DayEndStoreRequest,
    DayEndSaleVarianceBase,
)
from access_management.models import UserMaster, DeviceMaster
from sqlalchemy import func, cast, Date, and_
from fastapi import HTTPException, status
from master_management.models import StoreMaster
import random
from typing import List
from fastapi import Body
from datetime import datetime
from access_management.local_authentication import validate_permissions, verify_password, reset_tills_and_sessions
from collections import defaultdict
from master_management.models import TenderMaster
from pos_central.models import CashPullLog
from decimal import Decimal, ROUND_HALF_UP
from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy import select, func, desc, text, update
from sqlalchemy.sql import column
from sqlalchemy.sql.expression import literal_column
from sqlalchemy.sql import over
from sqlalchemy.ext.asyncio import AsyncSession
from collections import defaultdict
from datetime import datetime, timedelta
import pytz
from dispatcher.models import OrderServBillNoSequence
import requests
from requests.auth import HTTPBasicAuth
from sqlalchemy.orm import aliased
from pos_central.sap_eod_scheduler import stop_daily_scheduler
import logging
from logging.handlers import TimedRotatingFileHandler

router = APIRouter()

# Temporary EOD debug logger (file: eod_debug.log)
logger = logging.getLogger("eod")
logger.setLevel(logging.INFO)
if not logger.handlers:
    # Rotate every 8 days, keep no backups (effectively clears the file each cycle)
    _fh = TimedRotatingFileHandler(
        "eod_debug.log",
        when="D",
        interval=8,
        backupCount=0,
        encoding="utf-8",
    )
    _fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s [%(name)s] %(message)s"))
    logger.addHandler(_fh)


@router.get("/manager/sod/status")
async def get_sod_status(
    store_code: str = Query(..., description="Store code to check SOD status"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        result = await db.execute(
            select(StoreSodEod)
            .where(StoreSodEod.store_code == store_code)
            .order_by(StoreSodEod.sod_date.desc())
            .limit(1)
        )
        record = result.scalar_one_or_none()

        is_sod_done = bool(record and record.sod_date and not record.eod_date)

        return {
            "sod_id": "" if not is_sod_done else record.sod_id,
            "store_code": store_code,
            "previous_sod_date": record.sod_date if record else None,
            "previous_eod_date": record.eod_date if record else None,
            "is_sod_done": is_sod_done,
            "current_business_date": date.today(),
        }

    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching SOD status: {str(e)}"
        )


@router.post("/manager/store-sod-eod")
async def process_sod(
    data: StoreSodEodCreateUpdateRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    today = date.today()

    try:
        # ───────────────────────────────────────
        # 1. Check if SOD is already done for today
        # ───────────────────────────────────────
        result = await db.execute(
            select(StoreSodEod).where(
                StoreSodEod.store_code == data.store_code,
                StoreSodEod.sod_date == today,
            )
        )
        existing_record = result.scalar_one_or_none()

        if existing_record:
            return {"status": "failed", "detail": "SOD already done for today."}
        
    
        # ───────────────────────────────────────
        # 3. Update StoreMaster business_date
        # ───────────────────────────────────────
        store_result = await db.execute(
            select(StoreMaster).where(StoreMaster.store_code == data.store_code)
        )
        store = store_result.scalar_one_or_none()

        if not store:
            await db.rollback()
            raise HTTPException(
                status_code=404,
                detail=f"StoreMaster not found for store_code: {data.store_code}",
            )
        
        # Check if business_date already exists (not None)
        if store.business_date is not None:
            raise HTTPException(
                status_code=400,
                detail=f"EOD cannot be performed because business_date is already set: {store.business_date}",
            )
        store.business_date = today
        db.add(store)
        # STEP 2: Validate tills & transactions before EOD
        try:
            await validate_tills_and_transactions_before_eod(
                db=db,
                store_code=store.store_code,
                business_date=today
            )
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Step 2 failed: {e}")

        # STEP 3: EOD KDS Update
        try:
            await eod_kds_update(
                db=db,
                current_user=current_user
            )
        except Exception as e:
            raise HTTPException(status_code=400, detail=f"Step 3 failed: {e}")

        # ───────────────────────────────────────
        # 0. Check if previous record has EOD completed
        # ───────────────────────────────────────
        prev_record_result = await db.execute(
            select(StoreSodEod)
            .where(StoreSodEod.store_code == data.store_code)
            .order_by(StoreSodEod.sod_date.desc())
            .limit(1)
        )
        last_record = prev_record_result.scalar_one_or_none()

        if last_record and last_record.eod_time is None:
            raise HTTPException(
                status_code=404,
                detail="Cannot proceed with SOD. EOD is not completed for the previous date.",
            )

       
        # ───────────────────────────────────────
        # 2. Create new SOD record
        # ───────────────────────────────────────
        now = datetime.now()
        sod_entry = StoreSodEod(
            store_code=data.store_code,
            sod_date=today,
            sod_time=now.time(),
            sod_by=current_user.get("user_id"),
            business_date=today,
        )
        db.add(sod_entry)

        # Commit SOD and StoreMaster changes
        await db.commit()
        await db.refresh(sod_entry)

        # ───────────────────────────────────────
        # 4. Configure Bill Number Sequence (Sales)
        # ───────────────────────────────────────
        bill_seq_result = await db.execute(
            select(BillNoSequence).where(BillNoSequence.store_code == data.store_code)
        )
        bill_seq = bill_seq_result.scalar_one_or_none()

        if not bill_seq or bill_seq.bill_no_length is None:
            raise HTTPException(
                status_code=404,
                detail="Bill number sequence config not found for this store.",
            )

        # Initialize bill number
        bill_seq.bill_no = f"{1:0{bill_seq.bill_no_length}}"
        db.add(bill_seq)

        # ───────────────────────────────────────
        # 5. Configure Bill Number Sequence (Order Service)
        # ───────────────────────────────────────
        order_bill_seq_result = await db.execute(
            select(OrderServBillNoSequence).where(
                OrderServBillNoSequence.store_code == data.store_code
            )
        )
        order_bill_seq = order_bill_seq_result.scalar_one_or_none()

        if not order_bill_seq or order_bill_seq.bill_no_length is None:
            raise HTTPException(
                status_code=404,
                detail="Order bill number sequence config not found for this store.",
            )

        # Initialize order bill number
        order_bill_seq.bill_no = f"{1:0{order_bill_seq.bill_no_length}}"
        db.add(order_bill_seq)

        # ───────────────────────────────────────
        # 6. Final commit for bill sequences
        # ───────────────────────────────────────
        await db.commit()
        await db.refresh(bill_seq)
        await db.refresh(order_bill_seq)

        # ───────────────────────────────────────
        # 7. Return response
        # ───────────────────────────────────────
        return {
            "status": "success",
            "action": "created",
            "data": sod_entry,
            "initial_bill_no": bill_seq.bill_no,
        }

    except HTTPException:
        raise  # Pass through HTTP-specific errors
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"StoreSodEod error: {str(e)}")


@router.get("/manager/sod-eod/list")
async def sod_eod_list(
    store_code: str = Query(..., description="Store code"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Fetch Start-of-Day (SOD) and End-of-Day (EOD) records for a given store.

    """
    try:
        # Aliases for joining UserMaster twice
        SodUser = aliased(UserMaster)
        EodUser = aliased(UserMaster)

        stmt = (
            select(
                StoreSodEod.sod_id,
                StoreSodEod.store_code,
                StoreSodEod.sod_date,
                StoreSodEod.sod_time,
                StoreSodEod.eod_date,
                StoreSodEod.eod_time,
                StoreSodEod.business_date,
                StoreSodEod.sod_by,
                SodUser.user_name.label("sod_by_name"),
                StoreSodEod.eod_by,
                EodUser.user_name.label("eod_by_name"),
                StoreSodEod.sales_varience_id
            )
            .join(SodUser, StoreSodEod.sod_by == SodUser.user_id, isouter=True)
            .join(EodUser, StoreSodEod.eod_by == EodUser.user_id, isouter=True)
            .where(StoreSodEod.store_code == store_code)
            .order_by(desc(StoreSodEod.sod_id))
        )

        result = await db.execute(stmt)
        records = result.mappings().all()  # returns list of dict-like rows

        if not records:
            raise HTTPException(
                status_code=404,
                detail=f"No SOD/EOD records found for store {store_code}",
            )

        return records  

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Failed to fetch SOD/EOD list: {str(e)}"
        )

@router.get("/manager/get-eod")
async def get_eod(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Returns EOD eligibility/status for all tills/statements 
    grouped by (mac_id, cashier_id, posting_id) 
    for the current business date and store.
    Picks the latest till action_type for each group.
    """
    try:
        # Get business date and store_code
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        row = store_result.first()
        if not row:
            raise HTTPException(
                status_code=400, detail="Business date not found in StoreMaster."
            )

        business_date, store_code = row

        # Fetch all till assign/unassign logs for the business date
        till_logs = await db.execute(
            select(TillAssignUnassignLog)
            .where(TillAssignUnassignLog.business_date == business_date)
            .order_by(
                TillAssignUnassignLog.posting_id.desc(),
                TillAssignUnassignLog.created_date.desc(),
                TillAssignUnassignLog.created_time.desc(),
            )
        )

        # Group by (mac_id, cashier_id, posting_id) -> keep latest action_type
        grouped_logs = {}
        cashier_ids = set()
        mac_ids = set()

        for log in till_logs.scalars():
            key = (log.mac_id, log.cashier_id, log.posting_id)

            # Keep the latest log entry for each key
            if key not in grouped_logs or (
                log.created_date, log.created_time
            ) > (grouped_logs[key].created_date, grouped_logs[key].created_time):
                grouped_logs[key] = log
                cashier_ids.add(log.cashier_id)
                mac_ids.add(log.mac_id)

        # Step 1: Fetch cashier names from UserMaster
        user_map = {}
        if cashier_ids:
            user_result = await db.execute(
                select(UserMaster.user_id, UserMaster.user_name).where(
                    UserMaster.user_id.in_(cashier_ids)
                )
            )
            user_map = {
                str(row.user_id): row.user_name for row in user_result.fetchall()
            }

        # Step 2: Fetch device names from DeviceMaster
        device_map = {}
        if mac_ids:
            device_result = await db.execute(
                select(DeviceMaster.device_id, DeviceMaster.device_name).where(
                    DeviceMaster.device_id.in_(mac_ids)
                )
            )
            device_map = {
                str(row.device_id): row.device_name for row in device_result.fetchall()
            }

        # Step 3: Build response
        result_array = []
        for (mac_id, cashier_id, posting_id), till in grouped_logs.items():
            print(mac_id, cashier_id, posting_id, till.action_type)

            # Closure status based on latest action_type
            till_closure = till.action_type == "UNASSIGN"

            # Fetch statement posting by the same combo
            stmt_result = await db.execute(
                select(StoreStatementPostingHeader).where(
                    StoreStatementPostingHeader.business_date == business_date,
                    StoreStatementPostingHeader.store_code == store_code,
                    StoreStatementPostingHeader.mac_id == mac_id,
                    StoreStatementPostingHeader.cashier_id == cashier_id,
                    StoreStatementPostingHeader.posting_id == posting_id,
                )
            )
            stmt = stmt_result.scalars().first()

            if stmt:
                statement_posting = stmt.status == "completed"
                statement_posting_time = (
                    stmt.updated_time.strftime("%I:%M %p")
                    if stmt.updated_time
                    else None
                )
            else:
                statement_posting = False
                statement_posting_time = None

            result_array.append(
                {
                    "posting_id": posting_id,
                    "till_no": mac_id,
                    "till_name": device_map.get(str(mac_id), ""),
                    "cashier_name_id": cashier_id,
                    "cashier_name": user_map.get(str(cashier_id), ""),
                    "till_closure": till_closure,
                    "statement_posting": statement_posting,
                    "statement_posting_time": statement_posting_time,
                }
            )

        return {"data": {"result": result_array, "business_date": str(business_date)}}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.get("/manager/process-eod")
async def process_eod(
    sod_id: int = Query(..., description="SOD ID for the EOD process", gt=0),
    sales_varience_id: int = Query(..., description="Dsv ID for the EOD process", gt=0),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Process End of Day (EOD) operations.

    Steps:
    1. Fetch store details (business_date, store_code) from StoreMaster.
    2. Validate there is an active business date.
    3. Check for open transactions and incomplete dispatcher orders.
    4. Fetch SOD/EOD record for the given sod_id.
    5. Get latest receipt number and transaction count for the day.
    6. Update EOD details in StoreSodEod.
    7. Commit changes and return success response.
    """
    try:
        # 1. Fetch active store details
        store_data = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        store_data = store_data.first()
        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400, detail="No active business date found in StoreMaster."
            )

        business_date, store_code = store_data

        #2. Ensure all transactions and orders are closed before EOD
        await validate_tills_and_transactions_before_eod(
            db=db,
            store_code=store_code,
            business_date=business_date
        )

        # 3. Fetch SOD/EOD record
        sod_eod = await db.scalar(
            select(StoreSodEod).where(StoreSodEod.sod_id == sod_id)
        )
        if not sod_eod:
            raise HTTPException(
                status_code=404, detail=f"No SOD/EOD record found for sod_id: {sod_id}"
            )

        
        # 4. Get the latest transaction header for the given business date & store
        latest_header = await db.scalar(
            select(TransactionHeader)
            .where(
                and_(
                    TransactionHeader.billing_end_date == business_date,
                    TransactionHeader.store_code == store_code,
                    TransactionHeader.status != "voided",  # exclude voided transactions
                )
            )
            .order_by(
                desc(TransactionHeader.system_date),       # latest system date first
                desc(TransactionHeader.billing_end_time),  # then by billing end time
            )
            .limit(1)
        )

        latest_receipt_no = None  # default if no transaction exists

        if latest_header:
            # 5. Check if this transaction has at least one valid (non-excluded) sales item
            valid_item_count = await db.scalar(
                select(func.count())
                .select_from(TransactionSalesEntry)
                .where(
                    and_(
                        TransactionSalesEntry.unique_number == latest_header.transaction_number,
                        TransactionSalesEntry.status == "sales",  # only sales entries
                        ~TransactionSalesEntry.item_code.in_(
                            select(SAPExclusionItems.item_code)
                        ),
                        ~TransactionSalesEntry.item_description.in_(
                            select(SAPExclusionItems.item_description)
                        )
                    )
                )
            )

            has_valid_item = valid_item_count > 0

            if has_valid_item:
                # Transaction contains at least one valid sales item → use this receipt
                latest_receipt_no = latest_header.receipt_no
            else:
                # Transaction has only excluded items → get the previous valid receipt
                previous_header = await db.scalar(
                    select(TransactionHeader)
                    .where(
                        and_(
                            TransactionHeader.billing_end_date == business_date,
                            TransactionHeader.store_code == store_code,
                            TransactionHeader.status == "sales",
                            TransactionHeader.receipt_no < latest_header.receipt_no,
                        )
                    )
                    .order_by(
                        desc(TransactionHeader.system_date),
                        desc(TransactionHeader.billing_end_time),
                    )
                    .limit(1)
                )
                latest_receipt_no = previous_header.receipt_no if previous_header else None


        # # 5. Get total transaction count for the day
        # txn_count = await db.scalar(
        #     select(func.count())
        #     .select_from(TransactionHeader)
        #     .where(
        #         TransactionHeader.billing_end_date == business_date,
        #         TransactionHeader.store_code == store_code,
        #         TransactionHeader.status != "voided",
        #     )
        # )

        # alias for cleaner subquery references
        se = TransactionSalesEntry
        ex = SAPExclusionItems
        # subquery: at least one NON-excluded sales item must exist
        valid_sales_exists = exists(
            select(1)
            .where(
                se.unique_number == TransactionHeader.transaction_number,
                se.status != "voided",
                ~exists(
                    select(1)
                    .where(
                        or_(
                            ex.item_code == se.item_code,
                            ex.item_description == se.item_description,
                        )
                    )
                )
            )
        )

        # main query
        txn_count = await db.scalar(
            select(func.count(func.distinct(TransactionHeader.transaction_number)))
            .where(
                TransactionHeader.billing_end_date == business_date,
                TransactionHeader.store_code == store_code,
                TransactionHeader.status != "voided",
                valid_sales_exists  # ensure at least one valid item exists
            )
        )

        records = {
            "STORE_NO": f"{store_code}/{txn_count}",
            "ZDATE": business_date,
            "CHK_NO": latest_receipt_no,
        }
        now = datetime.now()


        # 7. Return success response
        return {
            "status": "success",
            "message": "EOD processed successfully",
            "data": {
                "business_date": str(business_date),
                "sod_id": sod_id,
                "eod_time": now.strftime("%I:%M %p"),
                "RECORDS": records,
            },
        }

    except HTTPException:
        raise
    except Exception as e:
        # If logging is configured, log the error for debugging
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@router.get("/manager/till/list")
async def get_latest_unassigned_tills(db: AsyncSession = Depends(get_app_db)):
    try:
        # Raw SQL query using CTE and row_number
        query = text(
            """
            WITH latestRecords AS (
                SELECT *, 
                       ROW_NUMBER() OVER (
                           PARTITION BY [Cashier ID], [MAC ID] 
                           ORDER BY [Created Date] DESC, [Created Time] DESC
                       ) AS r
                FROM [dbo].[SF_PXL_Till_Assign_Unassign_Log]
                WHERE [Business Date] = (
                    SELECT TOP 1 [Business Date] FROM SF_PXL_Master_Store
                )
            )
            SELECT 
                [Cashier ID] AS cashier_id,
                [MAC ID] AS mac_id
            FROM latestRecords
            WHERE [Action Type] = 'UNASSIGN' AND r = 1 and [Posting ID] IS NULL
        """
        )

        result = await db.execute(query)
        records = result.mappings().all()

        # Step 2: Group by cashier and collect mac_ids
        grouped = defaultdict(set)
        cashier_ids = set()
        all_mac_ids = set()

        for row in records:
            cashier_id = row["cashier_id"]
            mac_id = row["mac_id"]
            if cashier_id and mac_id:
                grouped[cashier_id].add(mac_id)
                cashier_ids.add(cashier_id)
                all_mac_ids.add(mac_id)

        if not grouped:
            return []

        # Step 3: Fetch cashier names from UserMaster
        user_query = select(UserMaster.user_id, UserMaster.user_name).where(
            UserMaster.user_id.in_(cashier_ids)
        )
        user_result = await db.execute(user_query)
        user_map = {str(row.user_id): row.user_name for row in user_result.fetchall()}

        # Step 4: Fetch device names from DeviceMaster
        device_query = select(DeviceMaster.device_id, DeviceMaster.device_name).where(
            DeviceMaster.device_id.in_(all_mac_ids)
        )
        device_result = await db.execute(device_query)
        device_map = {
            str(row.device_id): row.device_name for row in device_result.fetchall()
        }

        # Step 5: Format response
        response = []
        for cashier_id, mac_ids in grouped.items():
            response.append(
                {
                    "cashier_id": cashier_id,
                    "cashier_name": user_map.get(str(cashier_id), ""),
                    "tills": [
                        {"mac_id": mac_id, "mac_name": device_map.get(str(mac_id), "")}
                        for mac_id in mac_ids
                    ],
                }
            )

        return response

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching data: {str(e)}")


@router.get("/manager/denomination/list")
async def get_denomination_list(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        # Step 1: Query active denominations ordered by value (ascending)
        result = await db.execute(
            select(DenominationMaster)
            .where(DenominationMaster.status == True)
            .order_by(DenominationMaster.denomination_value.asc())
        )

        denominations = result.scalars().all()

        # Step 2: Format the result as a list of dictionaries
        return [
            {
                "denomination_id": d.denomination_id,
                "denomination_value": d.denomination_value,
            }
            for d in denominations
        ]

    except Exception as e:
        # Step 3: Handle unexpected errors gracefully
        raise HTTPException(
            status_code=500, detail=f"Failed to fetch denomination list: {str(e)}"
        )


@router.post("/manager/statement/cash/add")
async def add_statement_cash(
    data: StatementPostingCashIn,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        # If count_of_denomination is None, set amount to None
        if data.count_of_denomination is None:
            amount = None
        else:
            try:
                amount = float(data.denomination) * int(data.count_of_denomination)
            except (ValueError, TypeError):
                raise HTTPException(
                    status_code=422, detail="Invalid denomination or count value."
                )
            amount = Decimal(str(amount)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )

        # Upsert: update if exists, else create
        result = await db.execute(
            select(StoreStatementPostingCash).where(
                StoreStatementPostingCash.posting_id == data.posting_id,
                StoreStatementPostingCash.denomination == data.denomination,
            )
        )
        cash_entry = result.scalar_one_or_none()
        if cash_entry:
            cash_entry.count_of_denomination = data.count_of_denomination
            cash_entry.amount = amount
            db.add(cash_entry)
        else:
            cash_entry = StoreStatementPostingCash(
                posting_id=data.posting_id,
                denomination=data.denomination,
                count_of_denomination=data.count_of_denomination,
                amount=amount,
            )
            db.add(cash_entry)

        await db.commit()
        await db.refresh(cash_entry)

        cash_data = {
            "posting_id": cash_entry.posting_id,
            "denomination": cash_entry.denomination,
            "count_of_denomination": cash_entry.count_of_denomination,
            "amount": (
                float(cash_entry.amount) if cash_entry.amount is not None else None
            ),
        }

        return {"status": "success", "data": cash_data}

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {str(e)}")


@router.post("/manager/statement/bank/add")
async def create_or_update_statement_bank(
    data: StatementPostingBankIn = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Create or update a StoreStatementPostingBank record.
    If the record exists, it will be updated; otherwise, a new one is created.
    batch_number and amount are optional.
    """
    try:
        # Step 1: Check if the record already exists
        result = await db.execute(
            select(StoreStatementPostingBank).where(
                StoreStatementPostingBank.posting_id == data.posting_id,
                StoreStatementPostingBank.tid == data.tid,
                StoreStatementPostingBank.bank_name == data.bank_name,
                StoreStatementPostingBank.tender_posting_grouping
                == data.tender_posting_grouping,
            )
        )
        existing_entry = result.scalar_one_or_none()

        if existing_entry:
            # Step 2: Update logic
            for field, value in data.model_dump(exclude_unset=True).items():
                if value is not None:
                    current_attr = getattr(existing_entry, field, None)
                    if isinstance(current_attr, (float, Decimal)):
                        value = Decimal(str(value)).quantize(
                            Decimal("0.01"), rounding=ROUND_HALF_UP
                        )
                setattr(existing_entry, field, value)

            db.add(existing_entry)
            await db.commit()
            await db.refresh(existing_entry)
            return {
                "status": "success",
                "action": "updated",
                "data": existing_entry,
            }

        else:
            # Step 3: Create logic
            new_entry = StoreStatementPostingBank(
                posting_id=data.posting_id,
                tid=data.tid,
                bank_name=data.bank_name,
                tender_posting_grouping=data.tender_posting_grouping,
                batch_number=data.batch_number,
                amount=(
                    Decimal(str(data.amount)).quantize(
                        Decimal("0.01"), rounding=ROUND_HALF_UP
                    )
                    if data.amount is not None
                    else None
                ),
            )
            db.add(new_entry)
            await db.commit()
            await db.refresh(new_entry)
            return {
                "status": "success",
                "action": "created",
                "data": new_entry,
            }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {str(e)}")


class DeleteBankRecordRequest(BaseModel):
    posting_id: str
    tid: str
    bank_name: str


@router.delete("/manager/statement/bank/")
async def delete_statement_bank(
    data: DeleteBankRecordRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Delete a StoreStatementPostingBank record by posting_id, tid, and bank_name (from request body).
    """
    try:
        result = await db.execute(
            select(StoreStatementPostingBank).where(
                StoreStatementPostingBank.posting_id == data.posting_id,
                StoreStatementPostingBank.tid == data.tid,
                StoreStatementPostingBank.bank_name == data.bank_name,
            )
        )
        bank_record = result.scalar_one_or_none()
        if not bank_record:
            raise HTTPException(status_code=404, detail="Bank record not found.")
        await db.delete(bank_record)
        await db.commit()
        return {"status": "success", "message": "Bank record deleted successfully."}
    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Error deleting bank record: {str(e)}"
        )


@router.get("/manager/bank/tid/list")
async def get_active_tid_list(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        # Fetch only required columns
        result = await db.execute(
            select(
                BankMaster.bank_name,
                BankMaster.tid,
                BankMaster.tender_posting_grouping,
                BankMaster.new_column,
            ).where(BankMaster.active == True)
        )
        rows = result.all()

        seen = set()
        bank_tid_options = []

        for bank_name, tid, tender_grouping, new_column in rows:
            key = (bank_name, tid, tender_grouping)
            if key not in seen:
                seen.add(key)
                bank_tid_options.append(
                    {
                        "bankName": bank_name,
                        "tidNo": tid,
                        "tenderGrouping": tender_grouping,
                        "newColumn": new_column,
                    }
                )

        return {"bankTidOptions": bank_tid_options}

    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching TID list: {str(e)}"
        )


@router.post("/manager/stmt-posting-update/")
async def update_statement_posting_summary(
    data: UpdateRemarkRequest,
    db: AsyncSession = Depends(get_app_db),
):
    """
    Update only the remarks field of StoreStatementPostingSummary for a given posting_id and tender_id.
    """
    try:
        # Fetch the summary row by posting_id and tender_id
        result = await db.execute(
            select(StoreStatementPostingSummary).where(
                StoreStatementPostingSummary.posting_id == data.posting_id,
                StoreStatementPostingSummary.tender_id == data.tender_id,
            )
        )
        summary_obj = result.scalar_one_or_none()
        if not summary_obj:
            raise HTTPException(
                status_code=404,
                detail="Posting summary not found for given posting_id and tender_id.",
            )

        # Update the remarks field
        summary_obj.remarks = data.remarks
        summary_obj.tender_jumbling = data.tender_jumbling
        db.add(summary_obj)
        try:
            await db.commit()
        except Exception as commit_err:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Database commit error: {commit_err}"
            )

        return {"status": "success", "message": "Remarks updated successfully."}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error updating remarks: {str(e)}")


@router.post("/manager/validate-cashier-auth/")
async def validate_cashier_auth(
    data: CahierAuthRequest,
    db: AsyncSession = Depends(get_app_db),
):
    """
    Validates Cashier authentication credentials.
    Accepts username and password (or PIN), checks against UserMaster table.
    Returns success if credentials are valid, else error.
    """
    try:

        # Step 1: Authenticate user
        query = await db.execute(
            select(UserMaster).where(UserMaster.user_id == data.username)
        )
        user_obj = query.scalar_one_or_none()

        if not user_obj or not verify_password(data.password, user_obj.password):
            raise HTTPException(
                status_code=403,
                detail="Invalid Username or Password",
            )
        
        # Step 2: Update StoreStatementPostingHeader -> cashier_validated = 1
        await db.execute(
            update(StoreStatementPostingHeader)
            .values(cashier_validated=True)
            .where(StoreStatementPostingHeader.posting_id == data.posting_id)
        )
        await db.commit()

        return {"status": "success", "message": "Cashier authenticated successfully."}
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error validating Cashier: {str(e)}"
        )


@router.get("/manager/cash-bank-records/")
async def get_cash_bank_records(
    posting_id: str = Query(..., description="Posting ID to fetch records for"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Fetches both bank and cash statement posting records for a given posting_id.
    Cash records with count_of_denomination as None are excluded from the response.
    """
    try:
        # Fetch cash records
        cash_result = await db.execute(
            select(StoreStatementPostingCash).where(
                StoreStatementPostingCash.posting_id == posting_id
            )
        )
        cash_records = cash_result.scalars().all()
        cash_list = [
            {
                "posting_id": c.posting_id,
                "denomination": c.denomination,
                "count_of_denomination": c.count_of_denomination,
                "amount": c.amount,
            }
            for c in cash_records
            if c.count_of_denomination is not None
        ]

        # Fetch bank records
        bank_result = await db.execute(
            select(StoreStatementPostingBank).where(
                StoreStatementPostingBank.posting_id == posting_id
            )
        )
        bank_records = bank_result.scalars().all()
        bank_list = [
            {
                "posting_id": b.posting_id,
                "tid": b.tid,
                "bank_name": b.bank_name,
                "tender_posting_grouping": b.tender_posting_grouping,
                "batch_number": b.batch_number,
                "amount": b.amount,
            }
            for b in bank_records
        ]

        return {"cash": cash_list, "bank": bank_list}
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching statement posting records: {str(e)}",
        )


@router.post("/manager/stmt-posting-headers/")
async def create_stmt_posting_header(
    data: StatementHeaderIn = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Create a new StoreStatementPostingHeader record.
    """
    try:

        store_result = await db.execute(
            select(StoreMaster).where(StoreMaster.store_code == data.store_code)
        )
        store = store_result.scalar_one_or_none()

        now = datetime.now()
        date_str = now.strftime("%Y%m%d")
        time_str = now.strftime("%H%M%S")
        new_posting_id = f"{data.store_code}{date_str}{time_str}"

        # Fetch device name from DeviceMaster using till_no
        device_result = await db.execute(
            select(DeviceMaster.device_name).where(
                DeviceMaster.device_id == data.till_no
            )
        )
        device_name = device_result.scalar_one_or_none()

        # Prepare the new header object with all required fields
        new_header = StoreStatementPostingHeader(
            posting_id=new_posting_id,
            store_code=data.store_code,
            mac_id=data.till_no,
            system_name=device_name,
            cashier_id=data.cashier_id,
            manager_id=data.manager_id,
            cash_total_amount=data.cash_total_amount,
            float_amount=data.float_amount,
            cash_pull_amount=data.cash_pull_amount,
            system_sales_total_amount=data.system_sales_total_amount,
            declared_total_amount=data.declared_total_amount,
            cash_pull_total_amount=data.cash_pull_total_amount,
            tender_jumbling_total_amount=data.tender_jumbling_total_amount,
            recovery_jumbling_total_amount=data.recovery_jumbling_total_amount,
            excess_total_amount=data.excess_total_amount,
            difference_total_amount=data.difference_total_amount,
            creation_date=datetime.now().date(),
            creation_time=datetime.now().time(),
            created_by=current_user.get("user_id"),
            status=data.status,
            business_date=store.business_date,
        )
        # Add and commit the new record to the database
        db.add(new_header)
        await db.commit()
        await db.refresh(new_header)
        return {"status": "success", "data": new_header}
    except Exception as e:
        # Rollback the transaction on error and raise HTTPException
        await db.rollback()
        # Optionally, log the error here using your logging framework
        raise HTTPException(
            status_code=500,
            detail=f"Error creating StoreStatementPostingHeader: {str(e)}",
        )


@router.get("/manager/stmt-posting-headers/")
async def get_all_stmt_posting_headers(
    page: int = Query(1, ge=1),
    page_size: int = Query(10, ge=1, le=100),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Retrieve paginated, grouped, and formatted StoreStatementPostingHeader records as per UI requirements.
    Group by business_date and sort by creation_date + creation_time in descending order.
    """
    try:
        # Optional: fetch store_code if needed for filtering
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        row = store_result.first()
        if not row:
            raise HTTPException(
                status_code=400, detail="Business date not found in StoreMaster."
            )

        # Fetch all completed headers, ordered by creation_date + time
        result = await db.execute(
            select(StoreStatementPostingHeader)
            .where(StoreStatementPostingHeader.status == "completed")
            .order_by(
                StoreStatementPostingHeader.creation_date.desc(),
                StoreStatementPostingHeader.creation_time.desc(),
            )
        )
        headers = result.scalars().all()

        # Step 2: Collect unique cashier_ids
        cashier_ids = {h.cashier_id for h in headers if h.cashier_id}

        # Step 3: Fetch cashier names in bulk
        user_map = {}
        if cashier_ids:
            user_result = await db.execute(
                select(UserMaster.user_id, UserMaster.user_name).where(
                    UserMaster.user_id.in_(cashier_ids)
                )
            )
            user_map = {
                str(row.user_id): row.user_name for row in user_result.fetchall()
            }

        # Group by business_date
        grouped = defaultdict(list)
        for h in headers:
            grouped[h.business_date].append(h)

        # Paginate over dates
        all_dates = sorted(grouped.keys(), reverse=True)
        total_dates = len(all_dates)
        start = (page - 1) * page_size
        end = start + page_size
        paged_dates = all_dates[start:end]

        data = []
        for dt in paged_dates:
            entries = []
            total_system_sales = 0
            total_declared = 0
            total_cash_pull = 0

            for h in grouped[dt]:
                time_str = h.updated_time.strftime("%I:%M %p") if h.updated_time else ""
                cashier_str = f"{getattr(h, 'cashier_id', '')}"
                cashier_name = user_map.get(str(h.cashier_id), "")
                system_sales = h.system_sales_total_amount or 0
                declared = h.declared_total_amount or 0
                cash_pull = h.cash_pull_total_amount or 0
                difference = h.difference_total_amount or 0

                entries.append(
                    {
                        "posting_id": h.posting_id,
                        "store_code": h.store_code,
                        "time": time_str,
                        "tillNo": h.mac_id,
                        "system_name": h.system_name,
                        "cashier_name": cashier_name,
                        "cashier": cashier_str,
                        "systemSales": f"\u20b9 {int(system_sales):,}",
                        "declaredAmount": f"\u20b9 {int(declared):,}",
                        "cashPull": f"\u20b9 {int(cash_pull):,}",
                        "difference": f"\u20b9 {int(difference):,}",
                    }
                )

                total_system_sales += system_sales
                total_declared += declared
                total_cash_pull += cash_pull

            group_difference = total_system_sales - total_declared
            data.append(
                {
                    "date": dt,
                    "totalStatements": f"{len(entries):02}",
                    "systemSales": f"\u20b9 {int(total_system_sales):,}",
                    "declaredAmount": f"\u20b9 {int(total_declared):,}",
                    "cashPull": f"\u20b9 {int(total_cash_pull):,}",
                    "difference": f"\u20b9 {int(group_difference):,}",
                    "entries": entries,
                }
            )

        return {
            "status": "success",
            "data": data,
            "total_dates": total_dates,
            "page": page,
            "page_size": page_size,
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching headers: {str(e)}")


@router.get("/manager/stmt-posting-header/filter")
async def filter_stmt_posting_header(
    mac_id: str = Query(..., description="MAC ID to filter"),
    cashier_id: str = Query(..., description="Cashier ID to filter"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Filter StoreStatementPostingHeader by mac_id and cashier_id, returning their status.
    """
    try:
        result = await db.execute(
            select(StoreStatementPostingHeader)
            .where(StoreStatementPostingHeader.mac_id == mac_id)
            .where(StoreStatementPostingHeader.cashier_id == cashier_id)
            .order_by(
                desc(StoreStatementPostingHeader.creation_date),
                desc(StoreStatementPostingHeader.creation_time),
            )
        )

        header = result.scalars().first()

        if not header:
            return {
                "status": "success",
                "data": [],
                "message": "No matching record found.",
            }

        return {
            "status": "success",
            "data": {"posting_id": header.posting_id, "status": header.status, "cashier_validated": header.cashier_validated},
        }

    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching latest header: {str(e)}"
        )


@router.post("/manager/stmt-posting-header/update")
async def update_stmt_posting_header(
    data: StoreStatementPostingHeaderUpdate,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        # ───────────────────────────────
        # 1. Fetch header by posting_id
        # ───────────────────────────────
        result = await db.execute(
            select(StoreStatementPostingHeader).where(
                StoreStatementPostingHeader.posting_id == data.posting_id
            )
        )
        header = result.scalar_one_or_none()
        if not header:
            raise HTTPException(status_code=404, detail="Header not found.")
        
        
        # Get business date and store_code
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        row = store_result.first()
        if not row:
            raise HTTPException(
                status_code=400, detail="Business date not found in StoreMaster."
            )

        business_date, store_code = row
        
        row_number = func.row_number().over(
            partition_by=(TillAssignUnassignLog.mac_id, TillAssignUnassignLog.cashier_id),
            order_by=desc(TillAssignUnassignLog.id),
        ).label("rn")

        stmt = (
            select(TillAssignUnassignLog)
            .add_columns(row_number)
            .where(
                TillAssignUnassignLog.business_date == business_date,
                TillAssignUnassignLog.cashier_id == header.cashier_id,
            )
            .subquery()
        )

        # Filter only rn = 1 (latest log per till/cashier)
        LatestTillLog = aliased(TillAssignUnassignLog, stmt)

        latest_till_logs = (
            await db.execute(select(LatestTillLog).where(stmt.c.rn == 1))
        ).scalars().all()

        # 3️⃣ Validate till closure
        for till_log in latest_till_logs:
            till_closed = till_log.action_type == "UNASSIGN"

            if not till_closed:
                raise HTTPException(
                    status_code=403,
                    detail="Till not closed for cashier."
                )
        # ───────────────────────────────
        # 2. Decimal rounding helper
        # ───────────────────────────────
        def safe_decimal(val):
            if val is None:
                return None
            return Decimal(str(round(val, 2))).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )

        # ───────────────────────────────
        # 3. Update header fields
        # ───────────────────────────────
        header.status = data.status
        header.cash_total_amount = safe_decimal(data.cash_total_amount)
        header.cash_pull_amount = safe_decimal(data.cash_pull_amount)
        header.system_sales_total_amount = safe_decimal(data.system_sales_total_amount)
        header.declared_total_amount = safe_decimal(data.declared_total_amount)
        header.cash_pull_total_amount = safe_decimal(data.cash_pull_total_amount)
        header.tender_jumbling_total_amount = safe_decimal(
            data.tender_jumbling_total_amount
        )
        header.recovery_jumbling_total_amount = safe_decimal(
            data.recovery_jumbling_total_amount
        )
        header.excess_total_amount = safe_decimal(data.excess_total_amount)
        header.difference_total_amount = safe_decimal(data.difference_total_amount)

        # ───────────────────────────────
        # 4. Fetch float amount from latest UNASSIGN action
        # ───────────────────────────────
        try:
            till_result = await db.execute(
                select(TillAssignUnassignLog)
                .where(TillAssignUnassignLog.mac_id == header.mac_id)
                .where(TillAssignUnassignLog.cashier_id == header.cashier_id)
                .where(TillAssignUnassignLog.action_type == "UNASSIGN")
                .order_by(
                    desc(TillAssignUnassignLog.created_date),
                    desc(TillAssignUnassignLog.created_time),
                )
            )
            till_float = till_result.scalars().first()
            header.float_amount = float(till_float.till_amount) if till_float else 0
        except Exception:
            header.float_amount = 0  # fallback if float fetch fails

        # ───────────────────────────────
        # 5. Update metadata
        # ───────────────────────────────
        header.updated_date = datetime.now()
        header.updated_time = datetime.now().time()
        header.updated_by = current_user.get("user_id")

        db.add(header)

        # ───────────────────────────────
        # 6. Commit header update
        # ───────────────────────────────
        await db.commit()
        await db.refresh(header)

        # ───────────────────────────────
        # 7. If status is 'completed', insert checkwise entries
        # ───────────────────────────────
        if data.status and data.status.lower() == "completed":
            # # Fetch related transactions
            # txn_result = await db.execute(
            #     select(TransactionHeader).where(
            #         TransactionHeader.billing_end_date == header.business_date,
            #         TransactionHeader.mac_id == header.mac_id,
            #         TransactionHeader.employee_code == header.cashier_id,
            #     )
            # )
            # txn_headers = txn_result.scalars().all()

            # # Fetch already posted unique numbers from last 10 days
            # ten_days_ago = header.business_date - timedelta(days=10)
            # posted_result = await db.execute(
            #     select(StoreStmtPostingCheckwise.receipt_no).where(
            #         StoreStmtPostingCheckwise.store_code == header.store_code,
            #         StoreStmtPostingCheckwise.mac_id == header.mac_id,
            #         StoreStmtPostingCheckwise.cashier_id == header.cashier_id,
            #         StoreStmtPostingCheckwise.business_date.between(
            #             ten_days_ago, header.business_date
            #         ),
            #     )
            # )
            # posted_unqs = set(posted_result.scalars().all())

            # # Insert only new unique numbers
            # for txn in txn_headers:
            #     if txn.receipt_no and txn.receipt_no not in posted_unqs:
            #         db.add(
            #             StoreStmtPostingCheckwise(
            #                 receipt_no=txn.receipt_no,
            #                 store_code=header.store_code,
            #                 cashier_id=header.cashier_id,
            #                 business_date=header.business_date,
            #                 system_date=datetime.now().date(),
            #                 system_time=datetime.now().time(),
            #                 posting_id=header.posting_id,
            #                 mac_id=header.mac_id,
            #             )
            #         )

            # await db.commit()

            # Fetch latest cash pull log
            latest_cash_pull_result = await db.execute(
                select(CashPullLog)
                .where(
                    CashPullLog.cashier_id == header.cashier_id,
                    CashPullLog.mac_id == header.mac_id,
                    CashPullLog.business_date == header.business_date,
                )
                .order_by(
                    desc(CashPullLog.cash_pull_time)
                )  # Or use .order_by(desc(CashPullLog.id)) if time isn't precise
                .limit(1)
            )
            latest_cash_pull = latest_cash_pull_result.scalar_one_or_none()

            # Update only if found
            if latest_cash_pull:
                latest_cash_pull.posting_id = header.posting_id
                db.add(latest_cash_pull)
                await db.commit()

            
            # Update all NULL posting_id for the cashier + mac + business_date
            await db.execute(
                update(TillAssignUnassignLog)
                .where(
                    TillAssignUnassignLog.cashier_id == header.cashier_id,
                    TillAssignUnassignLog.mac_id == header.mac_id,
                    TillAssignUnassignLog.business_date == header.business_date,
                    TillAssignUnassignLog.posting_id.is_(None),  
                )
                .values(posting_id=header.posting_id)
            )
            await db.commit()

        # ───────────────────────────────
        # 8. Return success response
        # ───────────────────────────────
        return {"status": "success", "data": header}

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@router.get("/manager/stmt-posting-header/{posting_id}")
async def get_stmt_posting_header_by_id(
    posting_id: str,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Retrieve a StoreStatementPostingHeader by posting_id.
    """
    try:
        result = await db.execute(
            select(StoreStatementPostingHeader).where(
                StoreStatementPostingHeader.posting_id == posting_id
            )
        )
        header = result.scalar_one_or_none()
        if not header:
            raise HTTPException(
                status_code=404, detail="StoreStatementPostingHeader not found."
            )

        # Step 1: Extract user IDs
        user_ids = set()
        if header.cashier_id:
            user_ids.add(str(header.cashier_id))
        if header.manager_id:
            user_ids.add(str(header.manager_id))

        # Step 2: Fetch usernames from UserMaster
        user_map = {}
        if user_ids:
            user_query = select(UserMaster.user_id, UserMaster.user_name).where(
                UserMaster.user_id.in_(user_ids)
            )
            user_result = await db.execute(user_query)
            user_map = {
                str(row.user_id): row.user_name for row in user_result.fetchall()
            }

        # Step 3: Convert SQLAlchemy model to dict and add names
        header_data = header.__dict__.copy()
        header_data["cashier_name"] = user_map.get(str(header.cashier_id), "")
        header_data["manager_name"] = user_map.get(str(header.manager_id), "")

        return {"status": "success", "data": header_data}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error fetching header: {str(e)}")


@router.get("/manager/get-store")
async def get_store(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Retrieve store data.
    """
    try:
        result = await db.execute(select(StoreMaster))
        stores = result.scalars().all()
        return {"status": "success", "data": stores}
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error: {str(e)}")


@router.post("/manager/header/check-available")
async def check_header_records(
    data: HeaderRecordRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Check if there are header records for the given MAC ID and Cashier ID,
    excluding records already posted in StoreStmtPostingCheckwise.
    """

    unposted_receipts = await get_unposted_receipt_nos(
        db, data.till_no, data.cashier_id, data.business_date
    )

    # if not unposted_receipts:
    #     return {
    #         "status": False,
    #         "message": "No payment entries for this statement posting.",
    #         "data": [],
    #     }

    return {
        "status": True,
        "message": "Header records found.",
        "data": unposted_receipts,
    }


async def get_unposted_receipt_nos(db, mac_id, cashier_id, business_date):
    checkwise_subquery = (
        select(StoreStmtPostingCheckwise.receipt_no)
        .where(StoreStmtPostingCheckwise.cashier_id == cashier_id)
        .where(StoreStmtPostingCheckwise.business_date == business_date)
        .where(StoreStmtPostingCheckwise.mac_id == mac_id)
    )
    result = await db.execute(checkwise_subquery)
    excluded_receipt_no = [row[0] for row in result.fetchall()]
    query = select(TransactionHeader).where(
        TransactionHeader.mac_id == mac_id,
        TransactionHeader.employee_code == cashier_id,
        TransactionHeader.billing_end_date == business_date,
    )
    if excluded_receipt_no:
        query = query.where(TransactionHeader.receipt_no.notin_(excluded_receipt_no))

    result = await db.execute(query)
    records = result.scalars().all()
    return [r.receipt_no for r in records]


@router.get("/manager/statement-posting-summary/view")
async def get_statement_posting_summary(
    posting_id: str = Query(..., description="Posting ID to filter the summary"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:

        result = await db.execute(
            select(StoreStatementPostingSummary).where(
                StoreStatementPostingSummary.posting_id == posting_id
            )
        )
        records = result.scalars().all()

        if not records:
            raise HTTPException(
                status_code=404, detail="No summary found for this posting ID."
            )

        summary = [
            {
                "tender_id": r.tender_id,
                "tender_name": r.tender_name,
                "tender_grouping":r.tender_grouping,
                "tender_posting_grouping":r.tender_posting_grouping,
                "system_amount": float(r.system_amount or 0),
                "declared_amount": float(r.declared_amount or 0),
                "cash_pull_amount": float(r.cash_pull_amount or 0),
                "tender_jumbling": r.tender_jumbling,
                "recovery_amount": float(r.recovery_amount or 0),
                "excess_amount": float(r.excess_amount or 0),
                "difference_amount": float(r.difference_amount or 0),
                "remarks": r.remarks,
            }
            for r in records
        ]

        return {"status": "success", "data": summary}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@router.post("/manager/day-end-store")
async def day_end_store(data: DayEndStoreRequest,
                        db: AsyncSession = Depends(get_app_db),
):
    try:
        result = await db.execute(select(SAPAPICredentials))
        sap_details = result.scalar_one_or_none()

        if not sap_details:
            raise Exception("No SAP API credentials found.") 
        

        # Convert payload to dict and send to external API
        response = requests.post(
            sap_details.api_link,
            json=data.model_dump(),
            headers={"Content-Type": "application/json"},
            auth=HTTPBasicAuth(sap_details.sap_username, sap_details.sap_password),
        )
        # Get business date and store_code
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        row = store_result.first()
        if not row:
            raise HTTPException(
                status_code=400, detail="Business date not found in StoreMaster."
            )

        business_date, store_code = row
        sap_response_entry = SAPEODResponse(
            store_code=store_code,
            business_date=data.RECORDS.ZDATE,
            status=str(response.status_code),
            external_response=(
                response.json()
                if "application/json" in response.headers.get("Content-Type", "")
                else response.text
            ),
            created_date=datetime.now().date(),
            created_time=datetime.now().time(),
        )

        # Save entry to DB
        db.add(sap_response_entry)
        await db.commit()
        await db.refresh(sap_response_entry)
       # If API returned 200, send back 200
        if response.status_code == int(sap_details.success_status_code):
            latest_id_sq = (
                select(SAPEODData.id)
                .order_by(SAPEODData.id.desc())
                .limit(1)
                .scalar_subquery()
            )
            now = datetime.now()
            result = await db.execute(
                update(SAPEODData)
                .where(SAPEODData.id == latest_id_sq)
                .values(
                    status=True,
                    updated_date=now.date(),
                    updated_time=now.time(),
                )
            )
            if result.rowcount == 0:
                await db.rollback()
                raise HTTPException(status_code=404, detail="SAPEODData not found")
            await db.commit()

            return {
                "status_code": 1 if response.status_code == int(sap_details.success_status_code) else 0,
                "external_response": (
                    response.json()
                    if "application/json" in response.headers.get("Content-Type", "")
                    else response.text
                ),
            }
        else:
            # Else, return same status code as API
            raise HTTPException(
                status_code=response.status_code,
                detail=(
                    response.json()
                    if "application/json" in response.headers.get("Content-Type", "")
                    else response.text
                ),
            )

    except requests.exceptions.RequestException as e:
        raise HTTPException(status_code=502, detail=f"External API request failed: {e}")
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Internal server error: {e}")


@router.get("/manager/sap-eod/latest")
async def update_sap_flags_daily(
    db: AsyncSession = Depends(get_app_db),
):
    try:
        # Get last completed EOD (from StoreSodEod)
        store_data = await db.scalar(
            select(StoreSodEod)
            .where(StoreSodEod.eod_date.is_not(None))
            .order_by(StoreSodEod.sod_id.desc())
            .limit(1)
        )
        if not store_data.business_date:
            raise HTTPException(status_code=404, detail="No completed EOD found in StoreSodEod")

     
        row = await db.scalar(
            select(SAPEODData).where(SAPEODData.zdate == store_data.business_date).limit(1)
        )

        if not row:
            print(f"No SAP EOD data found for business_date {store_data.business_date}")
            return

        # Stop if status=True
        if row.status:
            print("EOD already completed. Stopping scheduler.")
            stop_daily_scheduler()
            return
        # Stop if more than 24h after EOD date
        if store_data.eod_date:
            
            # Convert date to datetime at midnight
            eod_datetime = datetime.combine(store_data.eod_date, store_data.eod_time)

            # Add 24 hours
            expiry_time = eod_datetime + timedelta(hours=24)

            if datetime.now() > expiry_time:
                print("24 hours passed since EOD date.  Stopping scheduler.")
                stop_daily_scheduler()
                return

        # Construct payload in required format
        payload = {
            "RECORDS": {
                "STORE_NO": f"{row.store_code}/{row.txn_count}" if row.store_code and row.txn_count else row.store_code,
                "ZDATE": str(row.zdate) if row.zdate is not None else None,
                "CHK_NO": row.check_no,
            }
        }

        # If status = False, trigger Day-End API
        if not row.status:
            # Convert dict to Pydantic request model
            request_data = DayEndStoreRequest(**payload)

            # Call day_end_store directly
            return await day_end_store(request_data, db)

        # Else return the latest data
        return {
            "status": bool(row.status) if row.status is not None else None,
            "RECORDS": payload["RECORDS"],
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")


async def update_sap_flags_monthly(db: AsyncSession, record: SAPEODData):
    try:
        # Get last completed EOD
        store_data = await db.scalar(
            select(StoreSodEod)
            .where(StoreSodEod.eod_date.is_not(None))
            .order_by(StoreSodEod.sod_id.desc())
            .limit(1)
        )

        if not store_data or not store_data.business_date:
            raise HTTPException(status_code=404, detail="No completed EOD found in StoreSodEod")

        # Fetch the SAP EOD row for the given record
        row = await db.scalar(
            select(SAPEODData).where(SAPEODData.id == record.id).limit(1)
        )

        if not row:
            # print(f"No SAP EOD data found for record ID {record.id}")
            return

        # Construct payload
        payload = {
            "RECORDS": {
                "STORE_NO": f"{row.store_code}/{row.txn_count}" if row.store_code and row.txn_count else row.store_code,
                "ZDATE": str(row.zdate) if row.zdate is not None else None,
                "CHK_NO": row.check_no,
            }
        }
        # print(f"Payload: {payload}")

        # Convert dict → Pydantic request
        request_data = DayEndStoreRequest(**payload)
        # print(f"Request Data: {request_data}")

        # Call API
        response = await day_end_store(request_data, db)

        # If API call was successful, update SAPEODData
        if response.get("status_code") == 1:
            row.status = True

        await db.commit()
        # print(f"Record {row.id} marked as processed.")

        return {"status": "success", "record_id": row.id}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")

    

@router.get("/manager/eod-kds-update")
async def eod_kds_update(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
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
    try:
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
        await db.flush()
        # await db.commit()
        totals["total_rows"] = sum(v for k, v in totals.items())
        return totals
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error while updating KDS bump times: {str(e)}",
        )


async def create_checkwise_entries(
    db: AsyncSession,
    posting_id: str,
    mac_id: str,
    cashier_id: str,
    business_date: str,
    unposted_receipts: List[str],
) -> None:
    """
    Creates checkwise entries in StoreStmtPostingCheckwise table for all unposted receipts.
    This function processes each receipt and creates a detailed entry for statement posting.
    """
    try:
        # Get transaction headers for all unposted receipts
        transaction_headers = (
            await db.execute(
                select(TransactionHeader)
                .where(TransactionHeader.receipt_no.in_(unposted_receipts))
                .where(TransactionHeader.mac_id == mac_id)
                .where(TransactionHeader.employee_code == cashier_id)
                .where(TransactionHeader.billing_end_date == business_date)
            )
        ).scalars().all()

        if not transaction_headers:
            return

        # Create checkwise entries for each transaction
        for header in transaction_headers:
            # Check if entry already exists
            existing_entry = await db.execute(
                select(StoreStmtPostingCheckwise)
                .where(StoreStmtPostingCheckwise.receipt_no == header.receipt_no)
                .where(StoreStmtPostingCheckwise.posting_id == posting_id)
            )
            
            if existing_entry.scalar_one_or_none():
                continue  # Skip if already exists

            # Create new checkwise entry
            checkwise_entry = StoreStmtPostingCheckwise(
                receipt_no=header.receipt_no,
                store_code=header.store_code,
                mac_id=header.mac_id,
                cashier_id=header.employee_code,
                business_date=header.billing_end_date,
                system_date=header.billing_end_date,
                posting_id=posting_id,
                system_time=header.billing_end_time,
            )
            
            db.add(checkwise_entry)

        # Commit the checkwise entries
        await db.commit()
        
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, 
            detail=f"Failed to create checkwise entries: {str(e)}"
        )


@router.post("/manager/statement-posting-summary/")
async def statement_posting_summary(
    data: StatementPostingSummary = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Returns the sum of payment amounts grouped by tender, including system sales, declared amount, and cash pull amount.
    Handles errors gracefully and includes debug prints for tracing execution.
    """
    try:
        # print("\n--- Statement Posting Summary API Called ---")
        # print(f"Input Data: {data}")

        # Step 1: Get store info
        store_result = await db.execute(
            select(
                StoreMaster.business_date,
                StoreMaster.store_code,
                StoreMaster.till_assign_amount,
            )
        )
        store_data = store_result.first()

        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400, detail="No active business date found."
            )

        business_date, store_code, till_assign_amount = store_data
        # print(f"Business Date: {business_date}, Store Code: {store_code}, Till Assign Amount: {till_assign_amount}")

        posting_id, cashier_id, mac_id = data.posting_id, data.cashier_id, data.till_no
        #-----------------------------------------------
        # 🔹 Step 2: Check if posting_id already exists
        existing_summary = (
            await db.execute(
                select(StoreStatementPostingSummary).where(
                    StoreStatementPostingSummary.posting_id == posting_id
                )
            )
        ).scalars().all()

        if existing_summary:
            # ✅ If exists, return as it is (skip insert/update)
            summary = []
            for row in existing_summary:
                summary.append(
                    {
                        "tender_id": row.tender_id,
                        "tender_name": row.tender_name,
                        "tender_posting_grouping": row.tender_posting_grouping,
                        "tender_grouping": row.tender_grouping,
                        "system_amount": float(row.system_amount or 0),
                        "declared_amount": float(row.declared_amount or 0),
                        "cash_pull_amount": float(row.cash_pull_amount or 0),
                        "tender_jumbling": row.tender_jumbling,
                        "recovery_amount": float(row.recovery_amount or 0),
                        "excess_amount": float(row.excess_amount or 0),
                        "difference_amount": float(row.difference_amount or 0),
                        "remarks": row.remarks,
                    }
                )
            return {"status": "updated", "data": summary}
        #-----------------------------------------------

        # Step 2: Get unposted receipts
        unposted_unique_numbers = await get_unposted_receipt_nos(
            db, mac_id, cashier_id, business_date
        )
        # print(f"Unposted Receipts: {unposted_unique_numbers}")

        # Step 3: Get active tenders
        tenders = (
            (
                await db.execute(
                    select(TenderMaster)
                    .where(TenderMaster.store_code == store_code)
                    .where(TenderMaster.status == True)
                    # .where(TenderMaster.active_on_pos == True)
                    .order_by(asc(TenderMaster.tender_id))
                )
            )
            .scalars()
            .all()
        )

        if not tenders:
            raise HTTPException(status_code=404, detail="No active tenders found.")
        # print(f"Active Tenders: {[t.tender_name for t in tenders]}")

        # Step 4: Get unique tender posting groupings
        unique_groupings_list = [
            row[0]
            for row in (
                await db.execute(
                    select(distinct(BankMaster.tender_posting_grouping)).where(
                        BankMaster.tender_posting_grouping.isnot(None)
                    )
                )
            ).fetchall()
        ]
        # print(f"Unique Tender Posting Groupings: {unique_groupings_list}")

        summary = []

        # Step 5: Add "Float Amount" entry in DB
        try:
            existing_float = await db.execute(
                select(StoreStatementPostingSummary)
                .where(StoreStatementPostingSummary.posting_id == posting_id)
                .where(StoreStatementPostingSummary.tender_name == "Float Amount")
            )
            float_obj = existing_float.scalar_one_or_none()

            if float_obj:
                # print("Updating existing Float Amount entry")
                float_obj.system_amount = till_assign_amount
            else:
                # print("Inserting new Float Amount entry")
                db.add(
                    StoreStatementPostingSummary(
                        posting_id=posting_id,
                        tender_name="Float Amount",
                        system_amount=till_assign_amount,
                    )
                )

            summary.append(
                {
                    "tender_id": None,
                    "tender_name": "Float Amount",
                    "system_amount": till_assign_amount,
                    "declared_amount": None,
                    "cash_pull_amount": None,
                    "recovery_amount": None,
                    "excess_amount": None,
                    "difference_amount": None,
                    "remarks": None,
                }
            )
        except Exception as e:
            await db.rollback()
            raise HTTPException(
                status_code=500, detail=f"Float amount upsert failed: {e}"
            )

        processed_groups = set()

        # Step 6: Process each tender
        for tender in tenders:
            tender_id, tender_name, tender_grouping, tender_posting_grouping = (
                tender.tender_id,
                tender.tender_name,
                tender.tender_grouping,
                tender.tender_posting_grouping,
            )
            # print(f"\nProcessing Tender: {tender_name} (ID: {tender_id})")

            # Grouping logic
            if tender_posting_grouping in unique_groupings_list:
                if tender_posting_grouping in processed_groups:
                    continue
                processed_groups.add(tender_posting_grouping)
                group_tender_ids = [
                    t.tender_id
                    for t in tenders
                    if t.tender_posting_grouping == tender_posting_grouping
                ]
            else:
                group_tender_ids = [tender_id]
            # print(f"Tender Group IDs: {group_tender_ids}")

            # Step A: System amount
            system_amount = (
                await db.execute(
                    select(func.sum(TransactionPaymentEntry.payment))
                    .where(TransactionPaymentEntry.tender_code.in_(group_tender_ids))
                    .where(TransactionPaymentEntry.store_code == store_code)
                    .where(TransactionPaymentEntry.status != "voided")
                    .where(TransactionPaymentEntry.employee_code == cashier_id)
                    .where(
                        TransactionPaymentEntry.receipt_no.in_(unposted_unique_numbers)
                    )
                )
            ).scalar() or 0
            # print(f"System Amount: {system_amount}")

            # Step B: Declared amount
            if tender_name.lower() == "cash":
                declared_amount = (
                    await db.execute(
                        select(func.sum(StoreStatementPostingCash.amount)).where(
                            StoreStatementPostingCash.posting_id == posting_id
                        )
                    )
                ).scalar() or 0
            else:
                declared_amount = (
                    await db.execute(
                        select(func.sum(StoreStatementPostingBank.amount))
                        .where(
                            StoreStatementPostingBank.tender_posting_grouping
                            == tender_posting_grouping
                        )
                        .where(StoreStatementPostingBank.posting_id == posting_id)
                    )
                ).scalar() or system_amount
            # print(f"Declared Amount: {declared_amount}")

            # Step C: Cash pull
            cash_pull_amount = 0
            if tender_name.lower() == "cash":
                cash_pull_amount = (
                    await db.execute(
                        select(func.sum(CashPullLog.cash_pull_amount))
                        .where(CashPullLog.business_date == business_date)
                        .where(CashPullLog.cashier_id == cashier_id)
                        .where(CashPullLog.mac_id == mac_id)
                        .where(CashPullLog.posting_id.is_(None))
                    )
                ).scalar() or 0
            # print(f"Cash Pull Amount: {cash_pull_amount}")

            # Step D: Difference calculations
            system_amount = Decimal(str(system_amount)).quantize(Decimal("0.01"))
            declared_amount = Decimal(str(declared_amount)).quantize(Decimal("0.01"))
            cash_pull_amount = Decimal(str(cash_pull_amount)).quantize(Decimal("0.01"))

            if tender_name.lower() == "cash":
                diff_amount = (system_amount - cash_pull_amount) - declared_amount
            else:
                diff_amount = system_amount - declared_amount

            if diff_amount < 0:
                recovery_amount, excess_amount = 0, diff_amount
            else:
                recovery_amount, excess_amount = diff_amount, 0

            difference_amount = recovery_amount or excess_amount
            # print(f"Recovery: {recovery_amount}, Excess: {excess_amount}, Difference: {difference_amount}")

            # Step E: Upsert summary record
            existing = await db.execute(
                select(StoreStatementPostingSummary)
                .where(StoreStatementPostingSummary.posting_id == posting_id)
                .where(StoreStatementPostingSummary.tender_id == tender_id)
            )
            existing_obj = existing.scalar_one_or_none()

            if existing_obj:
                # print("Updating existing summary record")
                existing_obj.system_amount = system_amount
                existing_obj.declared_amount = declared_amount
                existing_obj.cash_pull_amount = cash_pull_amount
                existing_obj.recovery_amount = recovery_amount
                existing_obj.excess_amount = excess_amount
                existing_obj.difference_amount = difference_amount
                remarks_value = existing_obj.remarks
                tender_jumbling = existing_obj.tender_jumbling

            else:
                # print("Inserting new summary record")
                db.add(
                    StoreStatementPostingSummary(
                        posting_id=posting_id,
                        tender_id=tender_id,
                        tender_name=tender_name,
                        tender_grouping=tender_grouping,
                        tender_posting_grouping=tender_posting_grouping,
                        system_amount=system_amount,
                        declared_amount=declared_amount,
                        cash_pull_amount=cash_pull_amount,
                        recovery_amount=recovery_amount,
                        excess_amount=excess_amount,
                        difference_amount=difference_amount,
                    )
                )
                remarks_value = None
                tender_jumbling = None

            summary.append(
                {
                    "tender_id": tender_id,
                    "tender_name": tender_name,
                    "tender_posting_grouping": tender_posting_grouping,
                    "tender_grouping": tender_grouping,
                    "system_amount": float(system_amount),
                    "declared_amount": float(declared_amount),
                    "cash_pull_amount": float(cash_pull_amount),
                    "tender_jumbling": tender_jumbling,
                    "recovery_amount": float(recovery_amount),
                    "excess_amount": float(excess_amount),
                    "difference_amount": float(difference_amount),
                    "remarks": remarks_value,
                }
            )

        # Step 7: Commit
        await db.commit()
         # Step 7: Ensure all unposted receipts are captured in StoreStmtPostingCheckwise
        try:
            # Fetch already posted unique numbers from last 10 days
            ten_days_ago = business_date - timedelta(days=10)
            posted_result = await db.execute(
                select(StoreStmtPostingCheckwise.receipt_no).where(
                    StoreStmtPostingCheckwise.store_code == store_code,
                    StoreStmtPostingCheckwise.mac_id == mac_id,
                    StoreStmtPostingCheckwise.cashier_id == cashier_id,
                    StoreStmtPostingCheckwise.business_date.between(
                        ten_days_ago, business_date
                    ),
                )
            )
            posted_unqs = set(posted_result.scalars().all())
            
            # Get all transactions for this cashier/mac/business_date
            txn_result = await db.execute(
                select(TransactionHeader).where(
                    # TransactionHeader.billing_end_date == business_date,
                    TransactionHeader.mac_id == mac_id,
                    TransactionHeader.employee_code == cashier_id,
                )
            )
            txn_headers = txn_result.scalars().all()
            
            # Insert only new unique numbers that aren't already in StoreStmtPostingCheckwise
            new_receipts_added = 0
            for txn in txn_headers:
                if txn.receipt_no and txn.receipt_no not in posted_unqs:
                    db.add(
                        StoreStmtPostingCheckwise(
                            receipt_no=txn.receipt_no,
                            store_code=store_code,
                            cashier_id=cashier_id,
                            business_date=business_date,
                            system_date=datetime.now().date(),
                            system_time=datetime.now().time(),
                            posting_id=posting_id,
                            mac_id=mac_id,
                        )
                    )
                    new_receipts_added += 1
            
            if new_receipts_added > 0:
                await db.commit()
                # print(f"Added {new_receipts_added} new receipts to StoreStmtPostingCheckwise")
        except Exception as e:
            # print(f"Warning: Failed to update StoreStmtPostingCheckwise: {e}")
            # Don't fail the entire operation for this
            pass

        # Step 8: Final commit
        # print("\n--- Summary Data Prepared Successfully ---")
        return {"status": "created",  "data": summary}

    except HTTPException:
        raise
    except Exception as e:
        # print(f"Unexpected Error: {e}")
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")


def q2(value):
    """Quantize numeric values to 2 decimal places."""
    if value is None:
        return None
    try:
        return Decimal(str(value)).quantize(Decimal("0.00"), rounding=ROUND_HALF_UP)
    except:
        return value

async def upsert_day_end_sale_variance(
    data: DayEndSaleVarianceBase,
    db: AsyncSession,
    current_user: dict,
) -> DayEndSaleVariance:
    """
    Internal helper: calculates values & inserts/updates record.
    Does not commit or rollback. Caller controls the transaction.
    """

    record_obj = None
    if data.id:
        # Try to fetch existing record
        record_obj = (
            await db.execute(
                select(DayEndSaleVariance).where(DayEndSaleVariance.id == data.id)
            )
        ).scalar_one_or_none()

    payload = {}
    
    if record_obj:
        # ---------------- Update ----------------
        payload = {k: v for k, v in data.dict(exclude_unset=True).items() if v is not None}
        action = "updated"
    else:
        # ---------------- Create ----------------
        # Calculate system values from DB
        system_amount = q2(
            (await db.execute(
                select(func.sum(TransactionPaymentEntry.payment))
                .where(
                    TransactionPaymentEntry.tender_code == 1,
                    TransactionPaymentEntry.store_code == data.store_code,
                    TransactionPaymentEntry.status != "voided",
                    TransactionPaymentEntry.billing_end_date == data.business_date,
                )
            )).scalar() or 0
        )
        # current business date
        current_date = data.business_date
        store_code = data.store_code

        # find last 6 same weekdays (exclude current one)
        previous_weekdays = [
            current_date - timedelta(weeks=i)
            for i in range(1, 7)
        ]

        # total sales for last 6 same weekdays
        result = await db.execute(
            select(func.sum(TransactionHeader.total_net_amount))
            .where(
                TransactionHeader.store_code == store_code,
                TransactionHeader.status != "voided",
                func.cast(TransactionHeader.billing_end_date, Date).in_(previous_weekdays),
            )
        )

        last_six_week_sales = q2(result.scalar() or 0)

        # calculate weekly average
        average_sales = q2(last_six_week_sales / 6) if last_six_week_sales != 0 else 0

        todays_sales = q2(
            (await db.execute(
                select(func.sum(TransactionPaymentEntry.payment))
                .where(
                    TransactionPaymentEntry.store_code == data.store_code,
                    TransactionPaymentEntry.status != "voided",
                    TransactionPaymentEntry.billing_end_date == data.business_date,
                )
            )).scalar() or 0
        )

        sales_difference = q2(todays_sales - average_sales)

        cash_cc_mismatch = q2(
            (await db.execute(
                select(func.sum(TransactionPaymentEntry.rounding))
                .where(
                    TransactionPaymentEntry.store_code == data.store_code,
                    TransactionPaymentEntry.status != "voided",
                    TransactionPaymentEntry.billing_end_date == data.business_date,
                )
            )).scalar() or 0
        )

        sales_variance_percent = 0
        if average_sales != 0:
            sales_variance_percent = q2(100 * ((average_sales - todays_sales) / average_sales))


        payload = {
            **data.dict(exclude={"id"}),  # Take all fields from frontend
            "dsr_cash_sales": system_amount,
            "cash_cc_mismatch": cash_cc_mismatch,
            "sales_difference": sales_difference,
            "sales_variance_percent": sales_variance_percent,
            "last_six_week_sales": last_six_week_sales,
            "average_sales": average_sales,
            "todays_sales": todays_sales,
            "status": "Incomplete",
            "created_date": date.today(),
            "created_time": datetime.now().time(),
            "created_by": current_user.get("user_id"),
        }
        action = "created"

    # ---------------------- Insert or update ----------------------
    if record_obj:
        for field, value in payload.items():
            setattr(record_obj, field, value)
    else:
        record_obj = DayEndSaleVariance(**payload)
        db.add(record_obj)

    await db.flush()
    await db.refresh(record_obj)

    return record_obj



@router.post("/manager/day-end-sale-variance/")
async def create_or_update_day_end_sale_variance(
    data: DayEndSaleVarianceBase = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Create or update Day-End Sale Variance.
    """
    try:
        record_obj = await upsert_day_end_sale_variance(data, db, current_user)
        await db.commit()  # commit only here

        return {
            "status": "success",
            "message": f"Day-End Sale Variance record {'updated' if data.id else 'created'} successfully",
            "data": {k: v for k, v in record_obj.__dict__.items() if k != "_sa_instance_state"},
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


async def validate_tills_and_transactions_before_eod(
    db: AsyncSession, store_code: str, business_date
) -> None:
    """
    Validate that:
    1. All tills are closed (last action = UNASSIGN).
    2. Statements for all tills are marked as 'completed'.
    3. No open POS transactions remain.
    4. No pending dispatcher orders exist.

    Raises:
        HTTPException(400) if any validation fails.
    """

    # 1️⃣ Fetch all Till Assign/Unassign logs for the given business date
    till_logs = (
        (
            await db.execute(
                select(TillAssignUnassignLog)
                .where(TillAssignUnassignLog.business_date == business_date)
                .order_by(TillAssignUnassignLog.id.desc())
            )
        )
        .scalars()
        .all()
    )

    # Group logs by (mac_id, cashier_id) → keep latest log only
    latest_till_logs = {}
    for log in till_logs:
        key = (log.mac_id, log.cashier_id)
        if key not in latest_till_logs:  # First occurrence = latest due to ordering
            latest_till_logs[key] = log

    # 2️⃣ Check each till for closure and completed statements
    for (mac_id, cashier_id), till_log in latest_till_logs.items():
        till_closed = till_log.action_type == "UNASSIGN"

        if till_closed:
            # 🚨 Check posting_id in TillAssignUnassignLog
            if till_log.posting_id is None:
                raise HTTPException(
                    status_code=400,
                    detail=f"Statement posting not done for cashier {cashier_id}"
                )

        # Fetch corresponding store statement posting
        stmt = (
            (
                await db.execute(
                    select(StoreStatementPostingHeader).where(
                        StoreStatementPostingHeader.business_date == business_date,
                        StoreStatementPostingHeader.store_code == store_code,
                        StoreStatementPostingHeader.mac_id == mac_id,
                        StoreStatementPostingHeader.cashier_id == cashier_id,
                    )
                )
            )
            .scalars()
            .first()
        )

        statement_completed = stmt and stmt.status == "completed"

        # 🚨 If till not closed → block EOD
        if not till_closed:
            raise HTTPException(
                status_code=404,
                detail=f"Till not closed for cashier {cashier_id}"
            )

        # 🚨 If statement not completed → block EOD
        if not statement_completed:
            raise HTTPException(
                status_code=400,
                detail=f"Statement not completed for till_no: {mac_id}, cashier_id: {cashier_id}",
            )

    # 3️⃣ Check for open POS transactions
    open_txn_count = (
        await db.execute(
            select(func.count())
            .select_from(TransactionHeaderPosBilling)
            .where(
                TransactionHeaderPosBilling.billing_end_date == business_date,
                TransactionHeaderPosBilling.store_code == store_code,
                TransactionHeaderPosBilling.status != "voided",
            )
        )
    ).scalar_one()

    if open_txn_count > 0:
        raise HTTPException(
            status_code=400,
            detail="Blocked: Close all open POS transactions before proceeding.",
        )

    # 4️⃣ Check for unprocessed dispatcher orders
    pending_dispatcher_orders = (
        await db.execute(select(func.count()).select_from(DispatcherOrder))
    ).scalar_one()

    if pending_dispatcher_orders > 0:
        raise HTTPException(
            status_code=400,
            detail="Blocked: Complete all dispatcher orders before proceeding.",
        )


# =======================================================================


@router.post("/manager/statement/sales-summary")
async def get_sales_summary(
    data: StatementPostingSummary = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Returns system vs declared amounts grouped by tender_posting_grouping.
    Divides output into cash_summary and bank_summary.
    """
    try:
        posting_id = data.posting_id
        store_code = data.store_code
        cashier_id = data.cashier_id
        mac_id = data.till_no

        # 1. Get business date and till assign amount
        store_result = await db.execute(
            select(
                StoreMaster.business_date,
                StoreMaster.store_code,
                StoreMaster.till_assign_amount,
            )
        )
        store_data = store_result.first()
        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400, detail="No active business date found."
            )
        business_date, store_code, till_assign_amount = store_data

        # 2. Get unique bank tender groupings
        result = await db.execute(
            select(distinct(BankMaster.tender_posting_grouping)).where(
                BankMaster.tender_posting_grouping.isnot(None)
            )
        )
        unique_groupings_list = [row[0] for row in result.fetchall()]

        # 3. Fetch active tenders and classify by grouping
        tender_result = await db.execute(
            select(TenderMaster)
            .where(TenderMaster.store_code == store_code)
            .where(TenderMaster.status == 1)
            .where(TenderMaster.active_on_pos == 1)
        )
        tenders = tender_result.scalars().all()
        if not tenders:
            raise HTTPException(status_code=404, detail="No active tenders found.")

        tender_info = {}
        cash_tender_id = None
        for tender in tenders:
            grouping = tender.tender_posting_grouping or tender.tender_name
            is_cash = tender.tender_name.lower() == "cash"
            tender_info[tender.tender_id] = {"grouping": grouping, "is_cash": is_cash}
            if is_cash:
                cash_tender_id = tender.tender_id

        if not cash_tender_id:
            raise HTTPException(status_code=404, detail="Cash tender not configured.")

        # --- Cash Summary ---
        # a. System amount from StoreStatementPostingSummary
        summary_result = await db.execute(
            select(StoreStatementPostingSummary)
            .where(StoreStatementPostingSummary.posting_id == posting_id)
            .where(StoreStatementPostingSummary.tender_id == cash_tender_id)
        )
        summary_row = summary_result.scalar_one_or_none()
        if not summary_row:
            raise HTTPException(status_code=404, detail="Cash summary not found.")

        # b. Declared cash from StoreStatementPostingCash
        declared_cash_result = await db.execute(
            select(func.sum(StoreStatementPostingCash.amount)).where(
                StoreStatementPostingCash.posting_id == posting_id
            )
        )
        declared_cash_amount = declared_cash_result.scalar() or Decimal("0.00")

        # c. Cash pull
        cash_pull_result = await db.execute(
            select(func.sum(CashPullLog.cash_pull_amount))
            .where(CashPullLog.business_date == business_date)
            .where(CashPullLog.cashier_id == cashier_id)
            .where(CashPullLog.mac_id == mac_id)
            .where(CashPullLog.posting_id.is_(None))
        )
        cash_pull_amount = cash_pull_result.scalar() or Decimal("0.00")

        cash_summary = [
            {
                "tender_group": "Cash",
                "system": summary_row.system_amount or Decimal("0.00"),
                "declared": declared_cash_amount,
                "float": till_assign_amount or Decimal("0.00"),
                "cash_pull": cash_pull_amount,
                "difference": (summary_row.system_amount or Decimal("0.00"))
                - declared_cash_amount,
            }
        ]

        # --- Bank Summary ---
        group_data = defaultdict(
            lambda: {"system": Decimal("0.00"), "declared": Decimal("0.00")}
        )

        # a. Fetch system amounts from StoreStatementPostingSummary for all tenders (except cash)
        stmt = (
            select(
                StoreStatementPostingSummary.tender_posting_grouping,
                func.sum(StoreStatementPostingSummary.system_amount),
            )
            .where(StoreStatementPostingSummary.posting_id == posting_id)
            .where(StoreStatementPostingSummary.tender_id != cash_tender_id)
            .group_by(StoreStatementPostingSummary.tender_posting_grouping)
        )
        system_result = await db.execute(stmt)
        for grouping, amount in system_result.fetchall():
            group_data[grouping]["system"] += amount or Decimal("0.00")

        # b. Declared from StoreStatementPostingBank
        declared_stmt = (
            select(
                StoreStatementPostingBank.tender_posting_grouping,
                func.sum(StoreStatementPostingBank.amount),
            )
            .where(StoreStatementPostingBank.posting_id == posting_id)
            .group_by(StoreStatementPostingBank.tender_posting_grouping)
        )
        declared_result = await db.execute(declared_stmt)
        for grouping, amount in declared_result.all():
            group_data[grouping]["declared"] += amount or Decimal("0.00")

        # c. Build bank summary from groupings
        bank_summary = []
        for grouping, values in group_data.items():
            if grouping in unique_groupings_list:
                bank_summary.append(
                    {
                        "tender_group": grouping,
                        "system": values["system"],
                        "declared": values["declared"],
                        "difference": values["system"] - values["declared"],
                    }
                )

        return {
            "status": "success",
            "data": {
                "posting_id": posting_id,
                "cash_summary": cash_summary,
                "bank_summary": bank_summary,
            },
        }

    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error fetching sales summary: {str(e)}"
        )


@router.get("/manager/sales-reasons", summary="Get Sales Reasons for Dropdown")
async def get_sales_reasons(
    store_code: str = Query(..., description="Store code to filter sales reasons"),
    db: AsyncSession = Depends(get_app_db),
) -> List[Dict[str, str]]:
    """
    Fetch a list of active sales reasons for a given store.

    - **store_code**: Store identifier to filter results.
    - Returns: List of `{reasonId, reasonName}` objects for dropdown usage.
    """
    try:
        # Prepare query: fetch only active reasons for the given store
        query = (
            select(SalesReason.reason_id, SalesReason.reason_name)
            .where(SalesReason.store_code == store_code)
            .where(SalesReason.is_active == True)
        )

        # Execute query and get results as dictionaries
        results = (await db.execute(query)).mappings().all()

        # Transform into dropdown-friendly format
        return [
            {"reasonId": str(row["reason_id"]), "reasonName": row["reason_name"]}
            for row in results
        ]

    except Exception as e:
        # Raise a 500 error for unexpected issues
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error while fetching sales reasons: {str(e)}",
        )


@router.post("/manager/complete-eod")
async def complete_eod(
    sale_variance_data: DayEndSaleVarianceBase,
    sod_id: int = Query(..., gt=0),
    # posting_id: int = Query(..., gt=0),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Complete the End of Day process in multiple steps:
    1. Update Day-End Sale Variance.
    2. Process EOD. 
    3. Update KDS for EOD.
    4. Update Day-End Sale Variance status to 'completed'.
    5. Send data to external SAP API (DayEndStore).
    """
    results = {}

    # ─────────────────────────────────────────────────────────────
    # TEMP LOGGING: track progress and failures into eod_debug.log
    # ─────────────────────────────────────────────────────────────
    try:
        logger.info("[EOD] Start complete_eod sod_id=%s sale_variance_id=%s user_id=%s",
                    sod_id, getattr(sale_variance_data, "id", None), current_user.get("user_id"))
    except Exception:
        # logging should never break the flow
        pass

    try:
        async with db.begin():
            # STEP 1: Update Day-End Sale Variance
            try:
                logger.info("[EOD] Step 1: Upserting Day-End Sale Variance started")
                record_obj = await upsert_day_end_sale_variance(sale_variance_data, db, current_user)
                results["day_end_sale_variance"] = {
                    "data": {k: v for k, v in record_obj.__dict__.items() if k != "_sa_instance_state"}
                }
            except Exception as e:
                try:
                    logger.exception("[EOD] Step 1 failed: %s", e)
                except Exception:
                    pass
                raise HTTPException(status_code=400, detail=f"Step 1 failed: {e}")

            # STEP 2: Process EOD
            try:
                logger.info("[EOD] Step 2: Process EOD started sod_id=%s", sod_id)
                sales_varience_id = results["day_end_sale_variance"]['data']['id']
                results["process_eod"] = await process_eod(
                    sod_id=sod_id,
                    sales_varience_id=sales_varience_id,
                    db=db,
                    current_user=current_user
                )
            except Exception as e:
                try:
                    logger.exception("[EOD] Step 2 failed: %s", e)
                except Exception:
                    pass
                raise HTTPException(status_code=400, detail=f"Step 2 failed: {e}")

            # STEP 3: EOD KDS Update
            try:
                logger.info("[EOD] Step 3: EOD KDS Update started")
                results["eod_kds_update"] = await eod_kds_update(
                    db=db,
                    current_user=current_user
                )
            except Exception as e:
                try:
                    logger.exception("[EOD] Step 3 failed: %s", e)
                except Exception:
                    pass
                raise HTTPException(status_code=400, detail=f"Step 3 failed: {e}")
            
            # STEP 4: Update Day-End Sale Variance status
            try:
                logger.info("[EOD] Step 4: Update Day-End Sale Variance status started")
                desv_stmt = (
                    await db.execute(
                        select(DayEndSaleVariance)
                        .where(DayEndSaleVariance.id == sale_variance_data.id)
                    )
                ).scalar_one_or_none()

                if not desv_stmt:
                    raise ValueError(f"DayEndSaleVariance with ID {sale_variance_data.id} not found")

                desv_stmt.status = "completed"
            except Exception as e:
                try:
                    logger.exception("[EOD] Step 4 failed: %s", e)
                except Exception:
                    pass
                raise HTTPException(status_code=400, detail=f"Step 4 failed: {e}")
            
            # STEP 5 (Internal): Create SAP EOD record
            try:
                logger.info("[EOD] Step 5: Insert SAP EOD data started")
                process_data = results.get("process_eod", {})
                data_block = process_data.get("data", {}) if isinstance(process_data, dict) else {}
                record_block = data_block.get("RECORDS", {}) if isinstance(data_block, dict) else {}  
                store_no = record_block.get("STORE_NO")
                zdate_val = record_block.get("ZDATE")
                chk_no_val = record_block.get("CHK_NO")

                store_code_val = None
                txn_count_val = None
                if isinstance(store_no, str) and "/" in store_no:
                    parts = store_no.split("/", 1)
                    store_code_val = parts[0]
                    txn_count_val = parts[1]

                now_dt = datetime.now()

                sap_row = SAPEODData(
                    store_code=store_code_val,
                    txn_count=str(txn_count_val) if txn_count_val is not None else None,
                    zdate=str(zdate_val) if zdate_val is not None else None,
                    check_no=str(chk_no_val) if chk_no_val is not None else None,
                    status=False,
                    created_date=now_dt.date(),
                    created_time=now_dt.time(),
                    updated_date=now_dt.date(),
                    updated_time=now_dt.time(),
                )
                db.add(sap_row)
                logger.info("[EOD] Step 5b: Insert SAP EOD data completed")
            except Exception as e:
                # Do not block EOD completion if logging to SAP table fails
                try:
                    logger.exception("[EOD] Step 5b failed (non-blocking): %s", e)
                except Exception:
                    pass
            
            # STEP 6: Reset Tills and Sessions.
            try:
                logger.info("[EOD] Step 6: Reset tills and sessions started")
                make_inactive_result = await reset_tills_and_sessions(db, debug=True, exclude_user_id=current_user.get("user_id"))
                # await db.commit()
                logger.info("[EOD] Step 6: Reset tills and sessions completed result=%s", make_inactive_result)
            except Exception as e:
                try:
                    logger.exception("[EOD] Step 6 failed: %s", e)
                except Exception:
                    pass
                raise HTTPException(status_code=400, detail=f"Step 6 Reset Tills Sessions failed: {e}")

            # 6. Update EOD details
            sod_eod = await db.scalar(
                select(StoreSodEod).where(StoreSodEod.sod_id == sod_id)
            )

            now = datetime.now()
            sod_eod.eod_date = now.date()
            sod_eod.eod_time = now.time()
            sod_eod.eod_by = current_user.get("user_id")
            sod_eod.sales_varience_id = str(sales_varience_id)

            db.add(sod_eod)
   

        logger.info("[EOD] Step 4a: Updating Eod Date and Time.")
        await db.execute(
            update(StoreMaster)
            .values(business_date=None)
        )
        await db.commit()
        logger.info("[EOD] Step 4b: Cleared business_date for all stores")
        # SUCCESS: Return all step results
        try:
            logger.info("[EOD] Complete EOD finished successfully sod_id=%s", sod_id)
        except Exception:
            pass
        return {"status": "success", "results": results}

    except HTTPException:
        try:
            logger.exception("[EOD] Complete EOD aborted with HTTPException")
        except Exception:
            await db.rollback()
        # Re-raise HTTP errors with their original status codes
        raise
    except Exception as e:
        # Catch any other unhandled errors
        try:
            logger.exception("[EOD] Complete EOD unexpected error: %s", e)
        except Exception:
            pass
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")
    

@router.get("/manager/day-end-sale-variance/", response_model=DayEndSaleVarianceBase)
async def get_day_end_sale_variance(
    id: int = Query(..., description="Day-End Sale Variance ID"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Fetch Day-End Sale Variance record for a given ID.
    """
    try:
        result = await db.execute(
            select(DayEndSaleVariance).where(DayEndSaleVariance.id == id)
        )
        record = result.scalar_one_or_none()

        if not record:
            raise HTTPException(
                status_code=404,
                detail=f"No Day-End Sale Variance record found with id={id}",
            )

        return record   

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Unexpected error: {str(e)}"
        )

@router.post("/manager/create-checkwise-entries/")
async def create_checkwise_entries_api(
    data: StatementPostingSummary = Body(...),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Creates checkwise entries in StoreStmtPostingCheckwise table for all unposted receipts.
    This endpoint can be called independently to create checkwise entries.
    """
    try:
        # Get store info
        store_result = await db.execute(
            select(StoreMaster.business_date)
        )
        store_data = store_result.first()

        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400, detail="No active business date found."
            )

        business_date = store_data.business_date
        posting_id, cashier_id, mac_id = data.posting_id, data.cashier_id, data.till_no

        # Get unposted receipts
        unposted_unique_numbers = await get_unposted_receipt_nos(
            db, mac_id, cashier_id, business_date
        )

        if not unposted_unique_numbers:
            return {
                "status": "success", 
                "message": "No unposted receipts found to create checkwise entries",
                "data": []
            }

        # Create checkwise entries
        await create_checkwise_entries(
            db, posting_id, mac_id, cashier_id, business_date, unposted_unique_numbers
        )

        return {
            "status": "success",
            "message": f"Successfully created checkwise entries for {len(unposted_unique_numbers)} receipts",
            "data": {
                "posting_id": posting_id,
                "receipts_processed": len(unposted_unique_numbers),
                "receipt_numbers": unposted_unique_numbers
            }
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {e}")

@router.get("/manager/checkwise-entries/{posting_id}")
async def get_checkwise_entries(
    posting_id: str,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
) -> dict:
    """
    Retrieves all checkwise entries for a specific posting ID.
    """
    try:
        result = await db.execute(
            select(StoreStmtPostingCheckwise)
            .where(StoreStmtPostingCheckwise.posting_id == posting_id)
            .order_by(StoreStmtPostingCheckwise.receipt_no)
        )
        records = result.scalars().all()

        if not records:
            return {
                "status": "success",
                "message": "No checkwise entries found for this posting ID",
                "data": []
            }

        checkwise_data = [
            {
                "receipt_no": record.receipt_no,
                "store_code": record.store_code,
                "mac_id": record.mac_id,
                "cashier_id": record.cashier_id,
                "business_date": str(record.business_date) if record.business_date else None,
                "system_date": str(record.system_date) if record.system_date else None,
                "posting_id": record.posting_id,
                "system_time": str(record.system_time) if record.system_time else None,
            }
            for record in records
        ]

        return {
            "status": "success",
            "message": f"Found {len(checkwise_data)} checkwise entries",
            "data": {
                "posting_id": posting_id,
                "total_entries": len(checkwise_data),
                "entries": checkwise_data
            }
        }

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")