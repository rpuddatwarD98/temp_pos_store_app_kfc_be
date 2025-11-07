from fastapi import APIRouter, Depends, HTTPException, Query
from pos_central.template_helpers import build_till_float_blocks, get_cash_pull_blocks, get_close_till_blocks
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, exists, delete, and_, text
from config.database import get_app_db
from pos_central.helper import get_transaction_header
from datetime import date, datetime as dt
from pos_central.template_helpers import fetch_device_name_by_mac

from .models import *
from .schema import *
from .helper import *
from decimal import Decimal, ROUND_HALF_UP
from access_management.models import *
from access_management.local_authentication import (
    get_current_user,
    check_permissions,
    get_manager_user,
    revoke_user_token_and_session,
)
from master_management.models import *
from config.enum import (
    GLOBAL_VARIABLES,
)
from access_management.local_authentication import get_user_cart_status
from collections import defaultdict
from datetime import datetime
from typing import Optional
from enum import IntEnum
import pytz
# from .pos_central_routers import get_transaction_header
from sqlalchemy.orm import Session
from sqlalchemy import func, cast, Date, Time, and_
from datetime import datetime
from fastapi.concurrency import run_in_threadpool
from pos_central.models import CashPullLog
from pos_central.models import TransactionHeaderPosBilling, StoreSodEod
from fastapi import status

router = APIRouter()


# === Check Till Assign Status ===
@router.get("/getTillAssignStatus")
async def get_till_assign_status(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Check if the current user has an active till assignment.
    """
    try:
        staff_id = current_user.get("user_id")
        if not staff_id:
            raise HTTPException(status_code=400, detail="User ID not found in token")
        stmt = select(TillStatus).where(
            and_(
                TillStatus.active_user_id == staff_id,
                TillStatus.till_assign_status == True,
                TillStatus.active_manager_id.isnot(None),
            )
        )
        result = await db.execute(stmt)
        assignment = result.scalar_one_or_none()

        return {
            "status": "success",
            "till_status": assignment is not None,
            "till_device_id": (
                assignment.till_device_id if assignment is not None else None
            ),
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error checking till status: {str(e)}"
        )


# === Check Assign Till ===
@router.get("/checkAssignTill", dependencies=[Depends(check_permissions)])
async def check_assign_till(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
):
    """
    Check and validate till assignment for a cashier. Only managers can perform this action.
    Validates till amount against store configuration.
    """
    try:

        config = await get_store_config(db)
        # 1. Get business date and store_code from StoreMaster
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code, StoreMaster.eod_popup_time)
        )
        store_data = store_result.first()
        if not store_data or not store_data.business_date:
            return{
                "sod_not_done": True,
                "message":"SOD not done for the day!"
            }
        # Validate amount
        if not (
            config["min_till_amount"]
            <= config["till_assign_amount"]
            <= config["max_till_amount"]
        ):
            raise HTTPException(
                status_code=400,
                detail=f"Till amount must be between {config["min_till_amount"]} and {config["max_till_amount"]}",
            )

        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")

        # Fetch users in one query
        users_stmt = select(
            UserMaster.user_id, UserMaster.user_name, UserMaster.designation
        ).where(UserMaster.user_id.in_([user_id, manager_id]))
        users_result = await db.execute(users_stmt)
        users = {
            row.user_id: {"name": row.user_name, "designation": row.designation}
            for row in users_result.fetchall()
        }

        if user_id not in users:
            raise HTTPException(
                status_code=404, detail="Staff user not found in UserMaster"
            )
        if manager_id not in users:
            raise HTTPException(
                status_code=404, detail="Manager user not found in UserMaster"
            )

        staff_name = users[user_id]["name"]
        staff_designation = users[user_id]["designation"]
        manager_name = users[manager_id]["name"]

        # Get till for current device
        stmt = select(TillStatus).where(TillStatus.till_device_id == mac_id)
        result = await db.execute(stmt)
        existing_till = result.scalar_one_or_none()

        if not existing_till:
            raise HTTPException(
                status_code=404, detail=f"No till found for device ID: {mac_id}"
            )
        mac_id = existing_till.till_device_id
        device_name = await fetch_device_name_by_mac(db, mac_id)
        return {
            "status": "success",
            "message": "Till fetched successfully",
            "till_details": {
                "till_id": device_name,
                "staff_id": existing_till.active_user_id,
                "staff_name": staff_name,
                "staff_role": staff_designation,
                "manager_id": manager_id,
                "manager_name": manager_name,
                # "till_amount": existing_till.till_amount,
                "till_amount": config["till_assign_amount"],
                "till_status": existing_till.till_assign_status,
            },
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error checking till: {str(e)}")


# === Assign Till ===
@router.get("/assignTill/", dependencies=[Depends(check_permissions)])
async def assign_till(
    # till_amount: float = Query(..., description="Amount to be assigned to till"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
):
    """
    Update till assignment for a cashier. Only managers can perform this action.
    Validates till amount against store configuration.
    """
    try:
        config = await get_store_config(db)

        if not (
            config["min_till_amount"]
            <= config["till_assign_amount"]
            <= config["max_till_amount"]
        ):
            raise HTTPException(
                status_code=400,
                detail=f"Till amount must be between {config["min_till_amount"]} and {config["max_till_amount"]}",
            )

        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")

        # Fetch only user_id and username for both users in a single query
        users_stmt = select(
            UserMaster.user_id, UserMaster.user_name, UserMaster.designation
        ).where(UserMaster.user_id.in_([user_id, manager_id]))
        users_result = await db.execute(users_stmt)
        users = {
            row.user_id: {"name": row.user_name, "designation": row.designation}
            for row in users_result.all()
        }

        # Validate both users exist
        if user_id not in users:
            raise HTTPException(
                status_code=404, detail="Staff user not found in UserMaster"
            )
        if manager_id not in users:
            raise HTTPException(
                status_code=404, detail="Manager user not found in UserMaster"
            )

        staff_name = users[user_id]["name"]
        manager_name = users[manager_id]["name"]
        staff_designation = users[user_id]["designation"]

        # Check if till exists for device
        stmt = select(TillStatus).where(TillStatus.till_device_id == mac_id)
        result = await db.execute(stmt)
        existing_till = result.scalar_one_or_none()

        if not existing_till:
            raise HTTPException(
                status_code=404, detail=f"No till found for device ID: {mac_id}"
            )

        # Update existing till
        existing_till.till_assign_status = True
        existing_till.till_amount = Decimal(str(config["till_assign_amount"]))
        existing_till.active_user_id = user_id
        existing_till.active_manager_id = manager_id

        db.add(existing_till)
        await db.commit()

        # Fetch business_date from StoreMaster
        # 1. Get business date and store_code from StoreMaster
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code, StoreMaster.eod_popup_time)
        )
        store_data = store_result.first()
        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400, detail="No active business date found in StoreMaster."
            )
        business_date, store_code, eod_popup_time = store_data
        # === Call EOD/SOD Check Function ===
        sod_eod_status = await check_sod_eod_status(db)

        # --- Add log entry here ---
        log_entry = TillAssignUnassignLog(
            cashier_id=user_id,
            till_amount=existing_till.till_amount,
            mac_id=mac_id,
            manager_code=manager_id,
            action_type="ASSIGN",
            store_code=store_code,
            business_date=business_date,
            created_date=date.today(),
            created_time=datetime.now().time(),
            created_by=current_user.get("user_id")
        )
        db.add(log_entry)
        await db.commit()
        mac_id = existing_till.till_device_id
        device_name = await fetch_device_name_by_mac(db, mac_id)
        # Call reusable function for printing payload
        to_print_blocks = await build_till_float_blocks(
            status="OPEN",  # or "CLOSED" depending on flow
            db=db,
            current_user=current_user,
            manager_user=manager_user,
        )
        print(manager_user)
        print(manager_name)
        manager_data = await log_manager_action(
                db=db,
                # unique_number=data.unique_no,
                manager_code= manager_id,
                manager_name= manager_name,
                # store_code=entries.store_code,
                till_assign=True,
                user_id=user_id,
                mac_id = mac_id,
                store_code = store_code
            )
        db.add(manager_data)
        await db.commit()
        return {
            "status": "success",
            "message": "Till updated successfully",
            "till_details": {
                "till_id": device_name,
                "staff_id": existing_till.active_user_id,
                "staff_name": staff_name,
                "staff_role": staff_designation,
                "manager_id": manager_id,
                "manager_name": manager_name,
                "till_amount": existing_till.till_amount,
                "eodpopuptime": sod_eod_status["eod_warning_message"]
            },
            "to_print": [to_print_blocks],
            # "cash_drawer": True
            "cash_drawer": {"action_type": "Till Assign"}

        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error updating till: {str(e)}")


# === Check Cash Pull ===
@router.get("/checkCashPull", dependencies=[Depends(check_permissions)])
async def check_cash_pull(
    cash_amount: float = Query(..., description="Amount to be pulled from till"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
):
    """
    Check if the requested cash pull is allowed from the till.
    Requires both user and manager authentication.
    The remaining amount in the till must not fall below the defined minimum.
    """
    try:
        config = await get_store_config(db)

        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")

        # Fetch both staff and manager usernames
        users_stmt = select(UserMaster.user_id, UserMaster.user_name).where(
            UserMaster.user_id.in_([user_id, manager_id])
        )
        users_result = await db.execute(users_stmt)
        users = {row.user_id: row.user_name for row in users_result.fetchall()}

        if user_id not in users:
            raise HTTPException(
                status_code=404, detail="Staff user not found in UserMaster"
            )
        if manager_id not in users:
            raise HTTPException(
                status_code=404, detail="Manager user not found in UserMaster"
            )

        staff_name = users[user_id]
        manager_name = users[manager_id]

        # Find till status for current user and device
        stmt = select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == user_id,
            TillStatus.till_assign_status == True,
        )
        result = await db.execute(stmt)
        till = result.scalar_one_or_none()

        if not till:
            raise HTTPException(
                status_code=404, detail="No active till found for this user"
            )

        remaining_amount = till.till_amount - Decimal(str(cash_amount))

        if Decimal(str(cash_amount)) < config["min_cash_pull"]:
            raise HTTPException(
                status_code=400,
                detail=f"Minimum pull amount is ₹{config['min_cash_pull']}.",
            )

        if remaining_amount < config["min_till_amount"]:
            raise HTTPException(
                status_code=400,
                detail=f"Till balance cannot go below ₹{config['min_till_amount']}.",
            )


        return {
            "status": "success",
            "message": "Cash pull allowed",
            "cash_pull_details": {
                "till_id": till.till_device_id,
                "user_id": till.active_user_id,
                "user_name": staff_name,
                "manager_id": manager_id,
                "manager_name": manager_name,
                "cash_pull_amount": cash_amount,
                "remaining_amount": remaining_amount,
            },
        }

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Unexpected error during cash pull check: {str(e)}"
        )


# === Cash Pull ===
# @router.post("/cashPull/", dependencies=[Depends(check_permissions)])
# async def cash_pull(
#     cash_amount: float = Query(..., description="Amount to be pulled from till"),
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
#     manager_user: Optional[dict] = Depends(get_manager_user),
# ):
#     """
#     Pull cash from till. Requires both user and manager authentication.
#     Cash pull amount must be at least MIN_CASH_PULL.
#     """
#     try:

#         config = await get_store_config(db)

#         user_id = current_user.get("user_id")
#         mac_id = current_user.get("mac_id")
#         manager_id = manager_user.get("user_id")

#         if not cash_amount.is_integer():
#             raise HTTPException(
#                 status_code=400, detail="Cash amount must be an integer."
#             )

#         # Fetch only user_id and username for both users in a single query
#         users_stmt = select(UserMaster.user_id, UserMaster.user_name).where(
#             UserMaster.user_id.in_([user_id, manager_id])
#         )
#         users_result = await db.execute(users_stmt)
#         users = {row.user_id: row.user_name for row in users_result.all()}

#         # Validate both users exist
#         if user_id not in users:
#             raise HTTPException(
#                 status_code=404, detail="Staff user not found in UserMaster"
#             )
#         if manager_id not in users:
#             raise HTTPException(
#                 status_code=404, detail="Manager user not found in UserMaster"
#             )

#         staff_name = users[user_id]
#         manager_name = users[manager_id]

#         stmt = select(TillStatus).where(
#             TillStatus.till_device_id == mac_id,
#             TillStatus.active_user_id == user_id,
#             TillStatus.till_assign_status == True,
#         )
#         result = await db.execute(stmt)
#         till = result.scalar_one_or_none()

#         if not till:
#             raise HTTPException(
#                 status_code=404, detail="No active till found for this user"
#             )

#         remaining_amount = till.till_amount - int(cash_amount)

#         # if remaining_amount < config["min_cash_pull"]:
#         #     raise HTTPException(
#         #         status_code=400,
#         #         detail=f"You are not allowed to pull cash below ₹{config["min_cash_pull"]}.",
#         #     )

#         till.till_amount = int(remaining_amount)

#         db.add(till)

#         # Get business date and store_code
#         store_result = await db.execute(
#             select(StoreMaster.business_date, StoreMaster.store_code)
#         )
#         row = store_result.first()
#         if not row:
#             raise HTTPException(status_code=400, detail="Business date not found in StoreMaster.")
        
#         business_date, store_code = row
#         # === Insert CashPullLog entry ===
#         cash_pull_log = CashPullLog(
#             cashier_id=user_id,
#             cash_pull_amount=int(cash_amount),
#             mac_id=mac_id,
#             manager_id=manager_id,
#             cash_pull_date=date.today(),
#             cash_pull_time=dt.now().time(),
#             business_date= business_date
#         )
#         db.add(cash_pull_log)

#         await db.commit()

#         return {
#             "status": "success",
#             "message": "Cash pulled successfully",
#             "cash_pull_details": {
#                 "till_id": till.till_device_id,
#                 "user_id": till.active_user_id,
#                 "user_name": staff_name,
#                 "manager_id": manager_id,
#                 "manager_name": manager_name,
#                 "cash_pull_amount": int(cash_amount),
#                 "remaining_amount": till.till_amount,

#             },
#         }

#     except HTTPException:
#         raise
#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=f"Error pulling cash: {str(e)}")



#=== cash pull latet code ======

@router.post("/cashPull/", dependencies=[Depends(check_permissions)])
async def cash_pull(
    cash_amount: float = Query(..., description="Amount to be pulled from till"),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
):
    """
    Pull cash from till. Requires both user and manager authentication.
    Cash pull amount must be at least MIN_CASH_PULL.
    """
    try:
        config = await get_store_config(db)  
        current_user_name = current_user['user_name']
        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")

        if not cash_amount.is_integer():
            raise HTTPException(
                status_code=400, detail="Cash amount must be an integer."
            )

        # Fetch user and manager names
        users_stmt = select(UserMaster.user_id, UserMaster.user_name).where(
            UserMaster.user_id.in_([user_id, manager_id])
        )
        users_result = await db.execute(users_stmt)
        users = {row.user_id: row.user_name for row in users_result.all()}

        if user_id not in users:
            raise HTTPException(status_code=404, detail="Staff user not found in UserMaster")
        if manager_id not in users:
            raise HTTPException(status_code=404, detail="Manager user not found in UserMaster")

        staff_name = users[user_id]
        manager_name = users[manager_id]


        stmt = select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == user_id,
            TillStatus.till_assign_status == True,
        )
        result = await db.execute(stmt)
        till = result.scalar_one_or_none()

        if not till:
            raise HTTPException(status_code=404, detail="No active till found for this user")

        remaining_amount = till.till_amount - Decimal(str(cash_amount))
        if Decimal(str(cash_amount)) < config["min_cash_pull"]:
            raise HTTPException(
                status_code=400,
                detail=f"Minimum pull amount is ₹{config['min_cash_pull']}.",
            )

        if remaining_amount < config["min_till_amount"]:
            raise HTTPException(
                status_code=400,
                detail=f"Till balance cannot go below ₹{config['min_till_amount']}.",
            )
        
        till.till_amount = int(remaining_amount)
        db.add(till)

        # Get business date and store codecash_drawer
        store_result = await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )
        row = store_result.first()
        if not row:
            raise HTTPException(status_code=400, detail="Business date not found in StoreMaster.")
        
        business_date, store_code = row

        # Insert CashPullLog
        cash_pull_log = CashPullLog(
            cashier_id=user_id,
            cash_pull_amount=int(cash_amount),
            mac_id=mac_id,
            manager_id=manager_id,
            cash_pull_date=date.today(),
            cash_pull_time=dt.now().time(),
            business_date=business_date
        )
        db.add(cash_pull_log)
        await db.commit()

        # Generate to_print blocks
        try:
            to_print = await get_cash_pull_blocks(
                    db=db,
                    current_user=current_user,
                    txn_no=int(cash_amount),
                    manager_user=manager_user
                )
            # to_print = await get_cash_pull_blocks(db=db, current_user=current_user_name, payload=payload)
        except Exception as e:
            raise HTTPException(status_code=500, detail=f"Error generating print blocks: {str(e)}")

        return {
            "status": "success",
            "message": "Cash pulled successfully",
            "cash_pull_details": {
                "till_id": till.till_device_id,
                "user_id": till.active_user_id,
                "user_name": staff_name,
                "manager_id": manager_id,
                "manager_name": manager_name,
                "cash_pull_amount": int(cash_amount),
                "remaining_amount": till.till_amount
            },
            "to_print": to_print
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error pulling cash: {str(e)}")


# === Close Till ===
@router.get("/closeTill/", dependencies=[Depends(check_permissions)])
async def close_till(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
    request: Request = None,
):
    """
    Close the till by updating the till assign status flag. Requires both user and manager authentication.
    """
    try:
        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")
        auth_header = request.headers.get("Authorization") if request else None

        # Step 1: Check user cart status
        cart_status = await get_user_cart_status(user_id, db)
        has_non_empty_cart = any(
            cart_info.get("cart") for cart_info in cart_status.get("cart", [])
        )
        if has_non_empty_cart:
            raise HTTPException(
                status_code=400, detail="Complete the current transaction to proceed."
            )

        # Step 2: Get current business date
        store_result = await db.execute(select(StoreMaster.business_date, StoreMaster.store_code))
        store_data = store_result.first()

        if not store_data:
            raise HTTPException(status_code=400, detail="StoreMaster record not found.")

        business_date, store_code = store_data

        to_print = await get_close_till_blocks(db=db, current_user=current_user,manager_id=manager_id)

        # Step 3: Check for existing transactions in POS bill table
        txn_count_stmt = select(func.count()).select_from(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.store_code == store_code,
            TransactionHeaderPosBilling.mac_id == mac_id,
            TransactionHeaderPosBilling.billing_end_date == business_date,
            TransactionHeaderPosBilling.employee_code == user_id,
            TransactionHeaderPosBilling.status != 'voided'

        )
        txn_result = await db.execute(txn_count_stmt)
        txn_count = txn_result.scalar_one()
        if txn_count > 0:
            raise HTTPException(
                status_code=400,
                detail="Cannot close till. Transactions exist in POS Bill table for this user.",
            )

        # Step 4: Get till status
        stmt = select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == user_id,
        )
        result = await db.execute(stmt)
        till = result.scalar_one_or_none()

        if not till:
            raise HTTPException(
                status_code=404, detail="No active till found for this user"
            )

        # Step 5: Update till assign status to False
        till.till_assign_status = False

        till_details = {
            "till_id": till.till_device_id,
            "till_assign_status": till.till_assign_status,
            "staff_id": till.active_user_id,
            "manager_id": manager_id,
            "final_amount": int(till.till_amount),
        }


        db.add(till)
        await db.commit()

        # Step 6: Log the till close action
        log_entry = TillAssignUnassignLog(
            cashier_id=user_id,
            till_amount=till.till_amount,
            mac_id=mac_id,
            manager_code=manager_id,
            action_type="UNASSIGN",
            store_code=store_code,
            business_date=business_date,
            created_date=date.today(),
            created_time=datetime.now().time(),
            created_by=user_id
        )
        db.add(log_entry)
        await db.commit()

        # Build the log — use empty strings or None depending on your model constraints
        log_entry = TransactionLogs(
            unique_number="",           # or None if column allows NULL
            bill_no="",
            store_code=store_code,
            pos_terminal_no="",
            receipt_no="",              # previously left empty -> syntax error
            action_date=date.today(),
            action_time=datetime.now().time(),
            employee_code=user_id,
            manager_code=manager_id,            # previously left empty -> syntax error
            type="Close Till",           # okay, but consider using type_ if ambiguous
            remarks="Till Open",
            pos_mac_id=mac_id,
        )

        db.add(log_entry)
        await db.commit()
        await db.refresh(log_entry)

        users_stmt = select(
            UserMaster.user_id, UserMaster.user_name, UserMaster.designation
        ).where(UserMaster.user_id.in_([user_id, manager_id]))
        users_result = await db.execute(users_stmt)
        users = {
            row.user_id: {"name": row.user_name, "designation": row.designation}
            for row in users_result.all()
        }
        manager_name = users[manager_id]["name"]

        manager_data = await log_manager_action(
            db=db,
            # unique_number=data.unique_no,
            manager_code= manager_id,
            manager_name= manager_name,
            # store_code=entries.store_code,
            till_close=True,
            user_id=user_id,
            mac_id = mac_id,
            store_code = store_code
        )
        db.add(manager_data)
        await db.commit()

        revoke_summary = await revoke_user_token_and_session(
        db,
        user_id=user_id,
        mac_id=mac_id,
        token_from_header=auth_header,   # optional; helps if no session row found
        )
        await db.commit()

        return {
            "status": "success",
            "message": "Till closed successfully",
            "till_details": till_details,
            "to_print": to_print,
            # "cash_drawer": True,
            "cash_drawer": {"action_type": "Till Close"},
            "revoke_summary": revoke_summary,
            "logout": True
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error closing till: {str(e)}")

async def check_sod_eod_status(db: AsyncSession = Depends(get_app_db)) -> dict:
    """
    Checks SOD/EOD completion and whether a new SOD is required or EOD warning is needed.

    Returns:
        {
            "eod_warning_message": str | None,
            "new_sod_required": bool
        }
    """
    # 1. Fetch StoreMaster data
    store_result = await db.execute(
        select(StoreMaster.business_date, StoreMaster.store_code, StoreMaster.eod_popup_time)
    )
    store_data = store_result.first()
    if not store_data:
        raise HTTPException(status_code=400, detail="No active store data found in StoreMaster.")
    
    master_business_date, store_code, eod_popup_time = store_data

    # 2. Get today's date and time
    current_date = date.today()
    current_time = datetime.now().time()

    # 3. Fetch latest StoreSodEod record
    result = await db.execute(
        select(StoreSodEod)
        .order_by(StoreSodEod.sod_id.desc())
        .limit(1)
    )
    sod_eod_data = result.scalar_one_or_none()

    # 4. Initialize flags
    eod_warning_message = None
    new_sod_required = False

    # 5. Determine business date
    business_date = sod_eod_data.business_date if sod_eod_data and sod_eod_data.business_date else master_business_date

    if not business_date:
        # Still None, cannot proceed with date comparison
        return {
            "eod_warning_message": "Business date is not available.",
            "new_sod_required": False
        }

    # 6. Check if new SOD is required
    if sod_eod_data:
        sod_done = sod_eod_data.sod_date is not None
        eod_done = sod_eod_data.eod_date is not None

        if sod_done and eod_done and business_date < current_date:
            new_sod_required = True
            eod_warning_message = (
                f"SOD not done for the day!"
            )

    # 7. If no new SOD, check if EOD is pending
    if not new_sod_required:
        days_since_sod = (current_date - business_date).days
        if days_since_sod > 1:
            eod_warning_message = f"EOD is not done! Billing is happening for {business_date.strftime('%Y-%m-%d')}"
        elif days_since_sod == 1 and eod_popup_time and current_time >= eod_popup_time:
            eod_warning_message = f"EOD is not done! Billing is happening for {business_date.strftime('%Y-%m-%d')}"

    return {
        "eod_warning_message": eod_warning_message
    }

@router.get("/openTill/", status_code=status.HTTP_201_CREATED)
async def open_till(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
    # request: Request = None,
):
    try:
        user_id = current_user.get("user_id")
        mac_id = current_user.get("mac_id")
        manager_id = manager_user.get("user_id")
        
        # action_type = payload.action_type.value  # "OPEN" or "CLOSE"
        # remark = payload.remark.value

        users_stmt = select(UserMaster.user_id, UserMaster.user_name, UserMaster.designation).where(
            UserMaster.user_id.in_([user_id, manager_id])
        )
        users_result = await db.execute(users_stmt)
        users = {row.user_id: {"name": row.user_name, "designation": row.designation} for row in users_result.all()}
        manager_name = users.get(manager_id, {}).get("name")
    
        # Step 2: Get current business date
        store_result = await db.execute(select(StoreMaster.business_date, StoreMaster.store_code))
        store_data = store_result.first()

        if not store_data:
            raise HTTPException(status_code=400, detail="StoreMaster record not found.")

        business_date, store_code = store_data

        to_print = await get_close_till_blocks(db=db, current_user=current_user,manager_id=manager_id)

        manager_data = await log_manager_action(
            db=db,
            manager_code=manager_id,
            manager_name=manager_name,
            till_close=False,
            user_id=user_id,
            mac_id=mac_id,
            store_code=store_code
        )
        db.add(manager_data)
        # await db.commit()
        
        # Build the log — use empty strings or None depending on your model constraints
        log_entry = TransactionLogs(
            unique_number="",           # or None if column allows NULL
            bill_no="",
            store_code=store_code,
            pos_terminal_no="",
            receipt_no="",              # previously left empty -> syntax error
            action_date=date.today(),
            action_time=datetime.now().time(),
            employee_code=user_id,
            manager_code=manager_id,            # previously left empty -> syntax error
            type="Open Till",           # okay, but consider using type_ if ambiguous
            remarks="Till Open",
            pos_mac_id=mac_id,
        )

        db.add(log_entry)
        await db.commit()
        await db.refresh(log_entry)

        # Return only required fields (or use a Pydantic response model)
        return {
            "status": "success",
            "message": "Till opened successfully",
            "cash_drawer": {"action_type": "Till Open"},
            # "to_print": to_print,
            "store_code": log_entry.store_code,
            "action_date": log_entry.action_date,
            "action_time": log_entry.action_time,
            "employee_code": log_entry.employee_code,
            "manager_code": log_entry.manager_code,
            "type": log_entry.type,
            "remarks": log_entry.remarks,
        }
    
    except SQLAlchemyError as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Database error: {str(e)}")
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


# # === Get Tender ===
# @router.get("/get-tenders/")
# async def get_tenders(
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     """
#     Get list of available tenders for the current store.
#     Returns active tenders that are configured for POS.
#     """
#     try:
#         # store_code = GLOBAL_VARIABLES["store_code"]
#         store_code = "6417"  # Replace with actual dynamic store code when ready

#         stmt = select(TenderMaster).where(
#             and_(
#                 TenderMaster.store_code == store_code,
#                 TenderMaster.active_on_pos == 1,
#                 TenderMaster.status == 1,
#             )
#         )

#         result = await db.execute(stmt)
#         tenders = result.scalars().all()

#         if not tenders:
#             raise HTTPException(
#                 status_code=404, detail="No active tenders found for this store"
#             )

#         # Organize tenders in nested structure
#         grouped_tenders = defaultdict(lambda: defaultdict(list))

#         for tender in tenders:
#             if tender.tender_grouping == "Cash":
#                 min_amount_allowed = tender.min_amount_allowed
#                 max_amount_allowed = tender.max_amount_allowed
#                 denoms = ["50", "100", "200", "500"]

#                 for ind, denom in enumerate(denoms):
#                     denom_value = float(
#                         denom
#                     )  # Convert string to number for comparison
#                     if min_amount_allowed <= denom_value <= max_amount_allowed:
#                         grouped_tenders[tender.tender_grouping]["Cash"].append(
#                             {
#                                 "tender_id": tender.tender_id,
#                                 "tender_name": denom,
#                                 "tender_pos_sequence_id": ind,
#                                 "min_amount_allowed": tender.min_amount_allowed,
#                                 "max_amount_allowed": tender.max_amount_allowed,
#                                 "show_popup": tender.show_popup,
#                                 "over_tender_allowed": tender.over_tender_allowed,
#                                 "pop_up_type": tender.pop_up_type,
#                                 "payment_url": tender.payment_url,
#                             }
#                         )
#             else:

#                 grouped_tenders[tender.tender_grouping][
#                     tender.tender_sub_grouping
#                 ].append(
#                     {
#                         "tender_id": tender.tender_id,
#                         "tender_name": tender.tender_name,
#                         "tender_pos_sequence_id": tender.tender_pos_sequence_id,
#                         "min_amount_allowed": tender.min_amount_allowed,
#                         "max_amount_allowed": tender.max_amount_allowed,
#                         "show_popup": tender.show_popup,
#                         "over_tender_allowed": tender.over_tender_allowed,
#                         "pop_up_type": tender.pop_up_type,
#                         "payment_url": tender.payment_url,
#                     }
#                 )

#         return {"status": "success", "tenders": grouped_tenders}

#     except HTTPException:
#         raise
#     except Exception as e:
#         raise HTTPException(
#             status_code=500, detail=f"Error retrieving tenders: {str(e)}"
#         )


# @router.get("/get-tenders/")
# async def get_tenders(
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         store_code = "6417"

#         stmt = select(TenderMaster).where(
#             and_(
#                 TenderMaster.store_code == store_code,
#                 TenderMaster.active_on_pos == 1,
#                 TenderMaster.status == 1,
#             )
#         ).order_by(TenderMaster.group_sequence, TenderMaster.tender_pos_sequence_id)

#         result = await db.execute(stmt)
#         tenders = result.scalars().all()

#         if not tenders:
#             raise HTTPException(status_code=404, detail="No active tenders found.")

#         structured_output = []
#         category_map = {}

#         for tender in tenders:
#             try:
#                 cat_seq_str, subcat_seq_str = tender.group_sequence.split(".")
#                 cat_seq = int(cat_seq_str)
#                 subcat_seq = int(subcat_seq_str)
#             except ValueError:
#                 raise HTTPException(status_code=400, detail=f"Invalid group_sequence format: {tender.group_sequence}")

#             cat_key = (tender.tender_grouping, cat_seq)
#             subcat_key = (tender.tender_sub_grouping, subcat_seq)

#             # Add or retrieve category
#             if cat_key not in category_map:
#                 category_map[cat_key] = {
#                     "name": tender.tender_grouping,
#                     "sequence": cat_seq,
#                     "subcategory": []
#                 }
#                 structured_output.append(category_map[cat_key])
#             category_entry = category_map[cat_key]

#             # Add or retrieve subcategory
#             subcategory_list = category_entry["subcategory"]
#             subcat_entry = next(
#                 (sc for sc in subcategory_list if sc["name"] == tender.tender_sub_grouping and sc["sequence"] == subcat_seq),
#                 None
#             )
#             if not subcat_entry:
#                 subcat_entry = {
#                     "name": tender.tender_sub_grouping,
#                     "sequence": subcat_seq,
#                     "tenders": []
#                 }
#                 subcategory_list.append(subcat_entry)

#             # Append tender
#             subcat_entry["tenders"].append({
#                 "tender_id": tender.tender_id,
#                 "tender_name": tender.tender_name,
#                 "tender_pos_sequence_id": tender.tender_pos_sequence_id,
#                 "min_amount_allowed": tender.min_amount_allowed,
#                 "max_amount_allowed": tender.max_amount_allowed,
#                 "show_popup": tender.show_popup,
#                 "over_tender_allowed": tender.over_tender_allowed
#             })

#         # Optional: sort category and subcategory by sequence
#         structured_output.sort(key=lambda c: c["sequence"])
#         for category in structured_output:
#             category["subcategory"].sort(key=lambda sc: sc["sequence"])

#         return {"status": "success", "tenders": structured_output}

#     except Exception as e:
#         raise HTTPException(status_code=500, detail=str(e))


# == Start Payment ===
# @router.post("/start-payment/", dependencies=[Depends(check_permissions)])
# async def start_payment(
#     data: UpdatePosHeaderBillingSchema, db: AsyncSession = Depends(get_app_db)
# ):
#     """Update the POS header billing with calculated totals from sales entries."""
#     try:
#         # Fetch sales entries (no deal fields)
#         stmt = select(
#             TransactionSalesEntryPosBilling.item_quantity,
#             TransactionSalesEntryPosBilling.item_code,
#             TransactionSalesEntryPosBilling.line_no,
#             TransactionSalesEntryPosBilling.net_amount,
#             TransactionSalesEntryPosBilling.cgst_amount,
#             TransactionSalesEntryPosBilling.sgst_amount,
#             TransactionSalesEntryPosBilling.gross_amount,
#             TransactionSalesEntryPosBilling.rounded_discount,
#             TransactionSalesEntryPosBilling.roundvalue_post_disc,
#             TransactionSalesEntryPosBilling.actual_tax_amount,
#             TransactionSalesEntryPosBilling.round_tax_amount,
#             TransactionSalesEntryPosBilling.round_gross_amount,
#         ).where(
#             TransactionSalesEntryPosBilling.unique_number == data.unique_no,
#             TransactionSalesEntryPosBilling.status != "voided",
#         )
#         result = await db.execute(stmt)
#         sales_entries = result.all()

#         if not sales_entries:
#             raise HTTPException(
#                 status_code=404, detail="No sales entries found for this transaction"
#             )

#         # Initialize totals
#         total_quantity = 0
#         total_items = 0
#         total_net_amount = Decimal("0")
#         total_cgst = Decimal("0")
#         total_sgst = Decimal("0")
#         total_gross = Decimal("0")
#         total_rounded_discount = Decimal("0")
#         total_roundvalue_post_disc = Decimal("0")
#         total_round_tax_amount = Decimal("0")
#         total_actual_tax_amount = Decimal("0")
#         total_round_gross_amount = Decimal("0")

#         # Track unique items only
#         unique_items = set()

#         # Process each entry
#         for (
#             item_quantity,
#             item_code,
#             line_no,
#             net_amount,
#             cgst_amount,
#             sgst_amount,
#             gross_amount,
#             rounded_discount,
#             roundvalue_post_disc,
#             actual_tax_amount,
#             round_tax_amount,
#             round_gross_amount
#         ) in sales_entries:
#             # Add to total quantity
#             total_quantity += item_quantity or 0

#             # Track unique items
#             item_key = f"{item_code}_{line_no}"
#             if item_key not in unique_items:
#                 unique_items.add(item_key)
#                 total_items += 1

#             # Sum financials
#             total_net_amount += net_amount or Decimal("0")
#             total_cgst += cgst_amount or Decimal("0")
#             total_sgst += sgst_amount or Decimal("0")
#             total_gross += gross_amount or Decimal("0")
#             total_rounded_discount += rounded_discount or Decimal("0")
#             total_roundvalue_post_disc += roundvalue_post_disc or Decimal("0")
#             total_round_tax_amount += round_tax_amount or Decimal("0")
#             total_actual_tax_amount += actual_tax_amount or Decimal("0")
#             total_round_gross_amount += round_gross_amount or Decimal("0")  

#         # Fetch header
#         if total_items == 0 or total_quantity == 0:
#             raise HTTPException(
#                 status_code=404, detail="No sales entries found for this transaction"
#             )

#         header_stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == data.unique_no
#         )
#         header_result = await db.execute(header_stmt)
#         header = header_result.scalar_one_or_none()

#         if not header:
#             raise HTTPException(status_code=404, detail="Transaction header not found")

#         current_time = datetime.now().strftime("%H:%M:%S")

#         # === Calculate Rounding ===
#         # If total_due is not a whole number, calculate rounding
#         rounded_total_due = total_gross.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
#         rounding_difference = rounded_total_due - total_gross

#         # Update header
#         total_discount = header.total_discount_amount or Decimal("0")
#         header.total_quantity_in_bill = total_quantity
#         header.total_items_in_bill = total_items
#         header.total_net_amount = total_net_amount
#         header.cgst_amount = total_cgst
#         header.sgst_amount = total_sgst
#         header.gross_amount = total_gross
#         header.time_when_payment_started = current_time
#         header.payment = rounded_total_due
#         header.rounding = rounding_difference
#         header.rounded_discount=total_rounded_discount
#         header.roundvalue_post_disc=total_roundvalue_post_disc
#         header.actual_tax_amount=total_actual_tax_amount
#         header.round_tax_amount=total_round_tax_amount
#         header.round_gross_amount=total_round_gross_amount

#         await db.commit()
#         await db.refresh(header)

#         # Fetch payment entries
#         payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)

#         # Calculate taxes
#         taxes = float(total_cgst) + float(total_sgst)

#         # Calculate total due
#         # total_due = total_net_amount + total_cgst + total_sgst - total_discount

#         # Calculate total paid so far
#         # total_paid_after = sum([
#         #     float(payment.get("amount", 0))
#         #     for payment in payment_entries
#         #     if payment.get("status") != "voided"
#         # ])
#         total_paid_after = sum(p["payment"] for p in payment_entries)

#         # Calculate remaining amount
#         # remaining_amount = float(max(0, total_due - Decimal(total_paid_after)))
#         remaining_amount =  float(
#             max(
#                 Decimal("0.00"),
#                 header.gross_amount - Decimal(str(total_paid_after)),
#             )
#         )

#         return {
#             "message": "Strat Payment successfully",
#             "totals": {
#                 "sub_total": float(total_net_amount),
#                 "discount": float(total_discount),
#                 "net_amount": float(total_net_amount),
#                 "taxes": taxes,
#                 "total_amount": round(total_gross,2),
#                 "gross_amount": float(total_gross),
#                 "time_when_payment_started": header.time_when_payment_started,
#                 "item_count": header.total_items_in_bill,
#                 "quantity": header.total_quantity_in_bill,
#                 "remaining_amount": round(remaining_amount, 2),
#                 "rounding": float(rounding_difference),
#                 "payment_entries": payment_entries,
#             },
#         }

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(
#             status_code=500, detail=f"Error updating POS header billing: {str(e)}"
#         )


# === Add Payment ===
# @router.post("/add-payment/", dependencies=[Depends(check_permissions)])
# async def add_payment(
#     data: PaymentRequestSchema,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         payment_amount = Decimal(str(data.payment_amount))

#         # Fetch transaction
#         stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == data.unique_no
#         )
#         result = await db.execute(stmt)
#         pos_header_billing = result.scalar_one_or_none()

#         if not pos_header_billing:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         if pos_header_billing.time_when_payment_ended:
#             raise HTTPException(
#                 status_code=400, detail="Payment already completed for this transaction"
#             )

#         tender_id = data.tender_id
#         if tender_id == -1:
#             stmt = select(TenderMaster).where(
#                 TenderMaster.tender_name == data.tender_name
#             )
#         else:
#             stmt = select(TenderMaster).where(
#                 and_(
#                     TenderMaster.tender_id == tender_id,
#                     TenderMaster.tender_name == data.tender_name,
#                 )
#             )
#         # Fetch tender info
#         result = await db.execute(stmt)
#         tender_master = result.scalar_one_or_none()

#         if not tender_master:
#             raise HTTPException(status_code=404, detail="Tender not found")

#         total_due = Decimal(pos_header_billing.gross_amount or 0)
#         min_allowed = Decimal(tender_master.min_amount_allowed or 0)
#         max_allowed = Decimal(tender_master.max_amount_allowed or 0)

#         # Get total payments made so far (exclude change back entries)
#         stmt = select(
#             func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#         ).where(
#             TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
#             TransactionPaymentEntryPosBilling.change_back == False,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         result = await db.execute(stmt)
#         total_paid = result.scalar() or 0
#         remaining_amount = total_due - total_paid

#         # Validation for min and max amount allowed
#         if min_allowed > 0 and payment_amount < min_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount must be at least {min_allowed} for {tender_master.tender_name}",
#             )

#         if max_allowed > 0 and payment_amount > max_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed {max_allowed} for {tender_master.tender_name}",
#             )

#         # Validation for total due and remaining amount
#         if (
#             payment_amount > total_due
#             and tender_master.over_tender_allowed == False
#         ):
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed total due amount of {round(total_due),2}",
#             )
#         if remaining_amount >= 0.5 and payment_amount > remaining_amount and tender_master.over_tender_allowed == False:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed remaining amount of {round(remaining_amount,2)}",
#             )
        
#         # Generate next line number
#         stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
#             TransactionPaymentEntryPosBilling.unique_number == data.unique_no
#         )
#         result = await db.execute(stmt)
#         max_line_no = result.scalar()
#         next_line_no = (max_line_no or 0) + 1

#         current_time = datetime.now()

#         # Add main payment entry
#         payment_entry = TransactionPaymentEntryPosBilling(
#             unique_number=data.unique_no,
#             line_no=next_line_no,
#             receipt_no=pos_header_billing.receipt_no,
#             bill_no=pos_header_billing.bill_no,
#             store_code=pos_header_billing.store_code,
#             pos_terminal_no=pos_header_billing.pos_terminal_no,
#             pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#             billing_end_date=current_time.date(),
#             time=current_time.time(),
#             employee_code=current_user.get("user_id"),
#             tender_code=tender_master.tender_id,
#             tender_name=tender_master.tender_name,
#             payment=payment_amount,
#             change_back=False,
#             rounding=0.0,
#         )

#         db.add(payment_entry)
#         await db.commit()
#         await db.refresh(payment_entry)

#         payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)

#         total_paid_after = sum(p["payment"] for p in payment_entries)

#         remaining_amount = float(
#             max(
#                 Decimal("0.00"),
#                 pos_header_billing.gross_amount - Decimal(str(total_paid_after)),
#             )
#         )
        
#         print(remaining_amount,"remaining_amount==")
#         rounding = 0.0
#         print(rounding,"rounding==")
#         if remaining_amount < Decimal("0.50"):
#             rounding = Decimal(str(total_paid_after)) - Decimal(str(pos_header_billing.gross_amount))
#             print(rounding,"rounding--")
#             remaining_amount = 0.0
#         else:
#             remaining_amount = float(round(remaining_amount, 2))
#             print(remaining_amount,"remaning_amount---")
#         print("===========test",rounding)
#         # Update the just-created payment entry with the remaining_amount
#         payment_entry.rounding = rounding
#         db.add(payment_entry)
#         await db.commit()
#         await db.refresh(payment_entry)

#         return {
#             "message": "Payment added successfully.",
#             "details": {
#                 "sub_total": float(pos_header_billing.total_net_amount),
#                 "discount": float(pos_header_billing.total_discount_amount),
#                 "net_amount": float(pos_header_billing.total_net_amount),
#                 "taxes": float(pos_header_billing.cgst_amount)
#                 + float(pos_header_billing.sgst_amount),
#                 "total_amount": round(pos_header_billing.gross_amount,2),
#                 "item_count": pos_header_billing.total_items_in_bill,
#                 "quantity": pos_header_billing.total_quantity_in_bill,
#                 "remaining_amount": round(remaining_amount,2),
#                 "rounding": rounding,
#                 "payment_entries": payment_entries,
#             },
#         }

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=str(e))


# # === End Payment ===
# @router.post("/end-payment/", dependencies=[Depends(check_permissions)])
# async def end_payment(
#     unique_no: str = Query(..., description="Transaction unique number"),
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         config = await get_store_config(db)

#         # === Fetch Transaction Header ===
#         stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == unique_no
#         )
#         result = await db.execute(stmt)
#         pos_header_billing = result.scalar_one_or_none()

#         if not pos_header_billing:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         # === Fetch Active Till ===
#         mac_id = current_user.get("mac_id")
#         till_stmt = select(TillStatus).where(
#             TillStatus.till_device_id == mac_id,
#             TillStatus.active_user_id == current_user.get("user_id"),
#             TillStatus.till_assign_status == True,
#         )
#         till_result = await db.execute(till_stmt)
#         till = till_result.scalar_one_or_none()

#         if not till:
#             raise HTTPException(
#                 status_code=404, detail="No active till found for this user"
#             )

#         # === Fetch Total Paid (Exclude Change Back) ===
#         stmt = select(
#             func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#         ).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_no,
#             TransactionPaymentEntryPosBilling.change_back == False,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         result = await db.execute(stmt)
#         total_paid = Decimal(result.scalar() or 0)
#         total_due = Decimal(pos_header_billing.gross_amount or 0)
#         remaining_amount = total_due - total_paid
        

#         # === Calculate Change Back and Rounding ===
#         change_back = total_paid - total_due
#         rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
#         rounding_difference = change_back - rounded_change_back

#         if remaining_amount >= 0.5:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Total payment ({round(total_paid, 2)}) is less than the due amount ({round(total_due,2)}).",
#             )

#         # === Calculate Net Cash to Add in Till ===
#         net_cash_to_add = total_paid - rounded_change_back
#         current_till_amount = till.till_amount
#         new_till_amount = current_till_amount + net_cash_to_add

#         # === Determine if Cash Pull is Needed ===
#         cash_pull = False
#         if new_till_amount > config["max_till_amount"]:
#             cash_pull = True

#         entries_to_add = []

#         # === Add Change Back Entry ===
#         if rounded_change_back >= 0.5:
#             stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
#                 TransactionPaymentEntryPosBilling.unique_number == unique_no
#             )
#             result = await db.execute(stmt)
#             max_line_no = result.scalar()
#             next_line_no = (max_line_no or 0) + 1

#             current_time = datetime.now().replace(microsecond=0)

#             entries_to_add.append(
#                 TransactionPaymentEntryPosBilling(
#                     unique_number=unique_no,
#                     line_no=next_line_no,
#                     receipt_no=pos_header_billing.receipt_no,
#                     bill_no=pos_header_billing.bill_no,
#                     store_code=pos_header_billing.store_code,
#                     pos_terminal_no=pos_header_billing.pos_terminal_no,
#                     pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#                     billing_end_date=current_time.date(),
#                     time=current_time.time(),
#                     employee_code=current_user.get("user_id"),
#                     tender_code=1,
#                     tender_name="Cash",
#                     payment=-rounded_change_back,
#                     change_back=True,
#                     rounding=round(rounding_difference, 2)
# ,
#                 )
#             )

#         # === Update Till Amount ===
#         till.till_amount = new_till_amount
#         db.add(till)

#         # === Update Header Time ===
#         formatted_time_str = datetime.now().strftime("%H:%M:%S")
#         pos_header_billing.time_when_payment_ended = formatted_time_str
#         db.add(pos_header_billing)

#         if entries_to_add:
#             db.add_all(entries_to_add)

#         await db.flush()

#         try:
#             # === Call Sync ORM-based close_payment via run_in_threadpool ===
#             result = await close_payment(db, unique_no, current_user["short_code"])
#             if result != 'SUCCESS':
#                 raise HTTPException(status_code=500, detail="Failed to close payment")
            
#             message = "Payment closed successfully."

#         except Exception as sp_error:
#             await db.rollback()
#             raise HTTPException(
#                 status_code=500,
#                 detail=f"Error executing stored procedure: {str(sp_error)}",
#             )

#         return {
#             "message": message,
#             "change_returned": rounded_change_back if rounded_change_back > 0 else 0.0,
#             "item_count": pos_header_billing.total_items_in_bill,
#             "quantity": pos_header_billing.total_quantity_in_bill,
#             "till_amount": float(till.till_amount),
#             "cash_pull": cash_pull,
#             "max_till_amount": config["max_till_amount"],
#         }

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=str(e))


# === Void Line ===
# @router.post("/void-line/", dependencies=[Depends(check_permissions)])
# async def void_line(
#     data: VoidLineRequestSchema,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
#     manager_user: dict = Depends(get_manager_user),
# ):
#     """
#     Void a payment line entry. Requires both user and manager authentication.
#     Only allowed for transactions that haven't been completed.
#     """
#     try:
#         # Validate input
#         if not data.unique_no or not data.line_no:
#             raise HTTPException(
#                 status_code=400,
#                 detail="Transaction number and line number are required",
#             )

#         # Check if transaction exists and is not completed
#         header_stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == data.unique_no
#         )
#         header_result = await db.execute(header_stmt)
#         header = header_result.scalar_one_or_none()

#         if not header:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         if header.time_when_payment_ended:
#             raise HTTPException(
#                 status_code=400, detail="Cannot void payment for completed transaction"
#             )

#         # Get the payment line to void
#         payment_stmt = select(TransactionPaymentEntryPosBilling).where(
#             and_(
#                 TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
#                 TransactionPaymentEntryPosBilling.line_no == data.line_no,
#             )
#         )
#         payment_result = await db.execute(payment_stmt)
#         payment_line = payment_result.scalar_one_or_none()

#         if not payment_line:
#             raise HTTPException(status_code=404, detail="Payment line not found")

#         if payment_line.change_back:
#             raise HTTPException(
#                 status_code=400, detail="Cannot void change back entries"
#             )

#         # Update status to "voided"
#         payment_line.status = "voided"
#         db.add(payment_line)

#         await db.commit()

#         payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)

#         total_paid_after = sum(p["payment"] for p in payment_entries)

        
#         remaining_amount = float(
#             max(
#                 Decimal("0.00"),
#                 header.gross_amount - Decimal(str(total_paid_after)),
#             )
#         )
#         return {
#             "status": "success",
#             "message": "Payment line voided successfully",
#             "details": {
#                 "sub_total": float(header.total_net_amount),
#                 "discount": float(header.total_discount_amount),
#                 "net_amount": float(header.total_net_amount),
#                 "taxes": float(header.cgst_amount) + float(header.sgst_amount),
#                 "total_amount": round(header.gross_amount,2),
#                 "item_count": header.total_items_in_bill,
#                 "quantity": header.total_quantity_in_bill,
#                 "remaining_amount": round(remaining_amount,2),
#                 "voided_amount": float(payment_line.payment),
#                 "payment_entries": payment_entries,
#             },
#         }

#     except HTTPException:
#         raise
#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(
#             status_code=500, detail=f"Error voiding payment line: {str(e)}"
#         )


# def model_to_dict(obj):
#     from decimal import Decimal
#     import datetime

#     if obj is None:
#         return None
#     result = {}
#     for attr in obj.__mapper__.attrs:
#         key = attr.key
#         value = getattr(obj, key)
#         if isinstance(value, Decimal):
#             value = float(value)
#         elif isinstance(value, (datetime.date, datetime.time)):
#             value = value.isoformat() if value else None
#         result[key] = value
#     return result

# FIELD_NAMES = [
#     "tracking_id",
#     "approval_code",
#     "host_response",
#     "card_number",
#     "expiration_date",
#     "cardholder_name",
#     "card_type",
#     "invoice_number",
#     "batch_number",
#     "terminal_id",
#     "loyalty_points_awarded",
#     "remark",
#     "transaction_acquirer_name",
#     "merchant_id",
#     "retrieval_reference_number",
#     "card_entry_mode",
#     "print_cardholder_name_on_receipt",
#     "merchant_name",
#     "merchant_address",
#     "merchant_city",
#     "plutus_version",
#     "acquiring_bank_code",
#     "reward_redeemed_amount",
#     "reward_redeemed_points",
#     "reward_balance_amount",
#     "reward_balance_points",
#     "charge_slip_print_data",
#     "rfu1_coupon_code_loyalty_card_number",
#     "amount_processed_successfully",
#     "rfu3",
#     "settlement_summary",
#     "date_of_transaction",
#     "time_of_transaction",
#     "pinelabs_client_id",
#     "pinelabs_batch_id",
#     "pinelabs_roc"
# ]

# @router.post("/add-payment-online/")
# async def add_payment_online(
#     data: AddPaymentOnlineRequest,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         result = data.plutus_response

#         # Parse CSV string to JSON object
#         values = [v.strip() for v in str(result).split(",")]
#         plutus = {FIELD_NAMES[i]: values[i].strip('"') if i < len(values) and values[i] is not None else None 
#                        for i in range(len(FIELD_NAMES))}
        
#         if plutus.get("host_response") != "APPROVED":
#             raise HTTPException(
#                 status_code=500, 
#                 detail=f"Transaction failed: {plutus.get('remark', 'Unknown error')}"
#             )

#         # Step 1: Insert PlutusTransactionResponse
#         plutus_response = PlutusTransactionResponse(
#             tracking_id=plutus.get("tracking_id"),
#             approval_code=plutus.get("approval_code"),
#             host_response=plutus.get("host_response"),
#             card_number=plutus.get("card_number"),
#             expiration_date=plutus.get("expiration_date"),
#             cardholder_name=plutus.get("cardholder_name"),
#             card_type=plutus.get("card_type"),
#             invoice_number=(
#                 int(plutus.get("invoice_number")) if plutus.get("invoice_number") else None
#             ),
#             batch_number=int(plutus.get("batch_number")) if plutus.get("batch_number") else None,
#             terminal_id=plutus.get("terminal_id"),
#             loyalty_points_awarded=(
#                 int(plutus.get("loyalty_points_awarded"))
#                 if plutus.get("loyalty_points_awarded")
#                 else None
#             ),
#             remark=plutus.get("remark"),
#             transaction_acquirer_name=plutus.get("transaction_acquirer_name"),
#             merchant_id=plutus.get("merchant_id"),
#             retrieval_reference_number=plutus.get("retrieval_reference_number"),
#             card_entry_mode=(
#                 int(plutus.get("card_entry_mode")) if plutus.get("card_entry_mode") else None
#             ),
#             print_cardholder_name=plutus.get("print_cardholder_name_on_receipt"),
#             merchant_name=plutus.get("merchant_name"),
#             merchant_address=plutus.get("merchant_address"),
#             merchant_city=plutus.get("merchant_city"),
#             plutus_version=plutus.get("plutus_version"),
#             acquiring_bank_code=int(plutus.get("acquiring_bank_code")) if plutus.get("acquiring_bank_code") else None,
#             reward_redeemed_amount=(
#                 int(plutus.get("reward_redeemed_amount")) if plutus.get("reward_redeemed_amount") else None
#             ),
#             reward_redeemed_points=(
#                 float(plutus.get("reward_redeemed_points")) if plutus.get("reward_redeemed_points") else None
#             ),
#             reward_balance_amount=plutus.get("reward_balance_amount"),
#             reward_balance_points=(
#                 float(plutus.get("reward_balance_points"))
#                 if plutus.get("reward_balance_points")
#                 else None
#             ),
#             charge_slip_print_data=plutus.get("charge_slip_print_data"),
#             rfu1_coupon_code_loyalty_card_number=plutus.get("rfu1_coupon_code_loyalty_card_number"),
#             amount_processed_successfully=plutus.get("amount_processed_successfully"),
#             rfu3=plutus.get("rfu3"),
#             settlement_summary=plutus.get("settlement_summary"),
#             date_of_transaction=plutus.get("date_of_transaction"),
#             time_of_transaction=plutus.get("time_of_transaction"),
#             pinelabs_client_id=plutus.get("pinelabs_client_id"),
#             pinelabs_batch_id=plutus.get("pinelabs_batch_id"),
#             pinelabs_roc=plutus.get("pinelabs_roc")
#         )
#         db.add(plutus_response)
#         await db.commit()
#         await db.refresh(plutus_response)

#         # Step 2: Validate transaction header
#         pos_header = await get_transaction_header(db, data.unique_no)
#         if not pos_header:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         if pos_header.time_when_payment_ended:
#             raise HTTPException(
#                 status_code=400, detail="Payment already completed for this transaction"
#             )

#         # Step 3: Validate tender
#         stmt = select(TenderMaster).where(
#             and_(
#                 TenderMaster.tender_name == data.tender_name,
#                 TenderMaster.tender_id == data.tender_id,
#             )
#         )
#         result = await db.execute(stmt)
#         tender = result.scalar_one_or_none()

#         if not tender:
#             raise HTTPException(status_code=404, detail="Tender not found")

#         if "online" not in (tender.payment_url or "").lower():
#             raise HTTPException(
#                 status_code=400, detail="Selected tender is not for online payment"
#             )

#         # Step 4: Validate payment rules
#         total_due = Decimal(pos_header.gross_amount or 0)
#         min_allowed = Decimal(tender.min_amount_allowed or 0)
#         max_allowed = Decimal(tender.max_amount_allowed or 0)
#         payment_amount = Decimal(str(data.payment_amount))

#         # Get total amount already paid
#         stmt = select(
#             func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#         ).where(
#             TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
#             TransactionPaymentEntryPosBilling.change_back == False,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         result = await db.execute(stmt)
#         total_paid = result.scalar() or Decimal("0.00")

#         remaining_amount = total_due - total_paid

#         # Validation for min and max amount allowed
#         if min_allowed > 0 and payment_amount < min_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount must be at least {min_allowed} for {tender.tender_name}",
#             )

#         if max_allowed > 0 and payment_amount > max_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed {max_allowed} for {tender.tender_name}",
#             )

#         # Validation for total due and remaining amount
#         if (
#             payment_amount > total_due
#             and tender.over_tender_allowed == False
#         ):
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed total due amount of {total_due}",
#             )
#         if remaining_amount >= 1 and payment_amount > remaining_amount and not tender.over_tender_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed remaining amount of {remaining_amount}",
#             )

        
#         # Step 5: Insert Payment Entry
#         stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
#             TransactionPaymentEntryPosBilling.unique_number == data.unique_no
#         )
#         result = await db.execute(stmt)
#         max_line_no = result.scalar()
#         next_line_no = (max_line_no or 0) + 1

#         current_time = datetime.now(pytz.timezone("Asia/Kolkata"))

#         payment_entry = TransactionPaymentEntryPosBilling(
#             unique_number=data.unique_no,
#             line_no=next_line_no,
#             receipt_no=pos_header.receipt_no,
#             bill_no=pos_header.bill_no,
#             store_code=pos_header.store_code,
#             pos_terminal_no=pos_header.pos_terminal_no,
#             pos_terminal_no_created_on=pos_header.pos_terminal_no_created_on,
#             billing_end_date=current_time.date(),
#             time=current_time.time(),
#             employee_code=current_user.get("user_id"),
#             tender_code=tender.tender_id,
#             tender_name=tender.tender_name,
#             payment=payment_amount,
#             change_back=False,
#             rounding=0.0,
#         )

#         db.add(payment_entry)
#         await db.commit()
#         await db.refresh(payment_entry)

#         # Optional: Fetch all payment entries to calculate remaining amount
#         payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)
#         total_paid_after = sum(p["payment"] for p in payment_entries)
#         remaining_amount = float(
#             max(
#                 Decimal("0.00"),
#                 pos_header.gross_amount - Decimal(str(total_paid_after)),
#             )
#         )

#         return {
#             "status": "success",
#             "message": "Payment and Plutus response saved successfully.",   
#             "details": {
#                     "sub_total": float(pos_header.total_net_amount),
#                     "discount": float(pos_header.total_discount_amount),
#                     "net_amount": float(pos_header.total_net_amount),
#                     "taxes": float(pos_header.cgst_amount)
#                     + float(pos_header.sgst_amount),
#                     "total_amount": round(pos_header.gross_amount, 2),
#                     "item_count": pos_header.total_items_in_bill,
#                     "quantity": pos_header.total_quantity_in_bill,
#                     "remaining_amount": round(remaining_amount, 2),
#                     "plutus_response": plutus_response,
#                     "payment_entries": payment_entries,
#                 }
#             }

#     except HTTPException:
#         raise
#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


# @router.post("/check-tender")
# async def check_tender(
#     payload: PaymentRequestSchema,
#     db: AsyncSession = Depends(get_app_db),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         tender_id = payload.tender_id
#         amount = Decimal(str(payload.payment_amount))

#         if amount <= 0:
#             raise HTTPException(status_code=400, detail="Amount must be greater than 0")

#         stmt = select(TenderMaster).where(TenderMaster.tender_id == tender_id)
#         result = await db.execute(stmt)
#         tender = result.scalar_one_or_none()

#         if not tender:
#             raise HTTPException(status_code=404, detail="Tender not found")

#         # Step 2: Validate transaction header
#         pos_header = await get_transaction_header(db, payload.unique_no)
        
#         payment_entries = await get_payment_entries_by_transaction(payload.unique_no, db)
#         total_paid_after = sum(p["payment"] for p in payment_entries)
#         remaining_amount = float(
#             max(
#                 Decimal("0.00"),
#                 pos_header.gross_amount - Decimal(str(total_paid_after)),
#             )
#         )

#         # Step 4: Validate payment rules
#         total_due = Decimal(pos_header.gross_amount or 0)
#         min_allowed = Decimal(tender.min_amount_allowed or 0)
#         max_allowed = Decimal(tender.max_amount_allowed or 0)
#         over_tender_allowed = tender.over_tender_allowed

#         if not pos_header:
#             raise HTTPException(status_code=404, detail="Transaction not found")

#         if pos_header.time_when_payment_ended:
#             raise HTTPException(
#                 status_code=400, detail="Payment already completed for this transaction"
#             )

#         if min_allowed > 0 and amount < min_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Amount must be at least {min_allowed} for this tender",
#             )
#         if max_allowed > 0 and amount > max_allowed:
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Amount cannot exceed {max_allowed} for this tender",
#             )
        
#         # Validation for total due and remaining amount
#         if (
#             amount > total_due
#             and tender.over_tender_allowed == False
#         ):
#             raise HTTPException(
#                 status_code=400,
#                 detail=f"Payment amount cannot exceed total due amount of {round(total_due, 2)}",
#             )
        
        
#         amount_in_paise = int(payload.payment_amount * 100)
#         # txn_payload = f"{payload.unique_no},{amount_in_paise}"
#         txn_payload = f"{amount_in_paise}"

#         return {
#             "status": "success",
#             "message": "Tender and amount are valid.",
#             "transaction_type": tender.online_transaction_type,
#             "transaction_payload": txn_payload,
#         }
#     except HTTPException:
#         raise
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=str(e))
    

# async def close_payment(db: AsyncSession, unique_number: str, token_id: str) -> str:
#     billing_end_dt = datetime.now()

#     try:
#         # Step 1: Get receipt sequence
#         receipt_seq_stmt = select(TransactionReceiptSequence).where(
#             TransactionReceiptSequence.short_code == token_id
#         )
#         receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

#         if not receipt_seq_obj:
#             raise ValueError(f"Invalid token_id: {token_id}")

#         receipt_sequence = receipt_seq_obj.receipt_sequence

#         # Step 2: Fetch billing header
#         billing_header_stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == unique_number
#         )
#         billing_header = (await db.execute(billing_header_stmt)).scalar_one_or_none()

#         if not billing_header:
#             raise ValueError(f"No transaction found for unique_number: {unique_number}")

#         receipt_no = f"{billing_header.store_code}{token_id}{receipt_sequence}"

#         # Step 3: Sum of payment
#         payment_total_stmt = select(func.sum(TransactionPaymentEntryPosBilling.payment)).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         payment_total = (await db.execute(payment_total_stmt)).scalar() or 0
#         billing_header.payment = payment_total
#         rounding_difference = payment_total-billing_header.gross_amount
#         billing_header.rounding=rounding_difference

#         # Step 4: Insert payment entries
#         payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number
#         )
#         payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()

#         db.add_all([
#             TransactionPaymentEntry(
#                 unique_number=entry.unique_number,
#                 line_no=entry.line_no,
#                 receipt_no=receipt_no,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 billing_end_date=billing_end_dt.date(),
#                 time=billing_end_dt.time(),
#                 employee_code=entry.employee_code,
#                 tender_code=entry.tender_code,
#                 tender_name=entry.tender_name,
#                 payment=entry.payment,
#                 change_back=entry.change_back,
#                 status=entry.status,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 rounding=entry.rounding
#             ) for entry in payment_entries
#         ])

#         # Step 5: Insert sales entries
#         sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
#             TransactionSalesEntryPosBilling.unique_number == unique_number
#             # TransactionSalesEntryPosBilling.status == 'Sales'
#         )
#         sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()

#         db.add_all([
#             TransactionSalesEntry(
#                 unique_number=sale.unique_number,
#                 line_no=sale.line_no,
#                 receipt_no=receipt_no,
#                 bill_no=sale.bill_no,
#                 store_code=sale.store_code,
#                 billing_end_date=billing_end_dt.date(),
#                 time=sale.time,
#                 employee_code=sale.employee_code,
#                 item_code=sale.item_code,
#                 item_description=sale.item_description,
#                 item_unit_price=sale.item_unit_price,
#                 item_quantity=sale.item_quantity,
#                 item_discount_percent=sale.item_discount_percent or 0,
#                 item_discount_amount=sale.item_discount_amount or 0,
#                 manager_code=sale.manager_code,
#                 item_manual_discount_percent=sale.item_manual_discount_percent or 0,
#                 item_manual_discount_amount=sale.item_manual_discount_amount or 0,
#                 cgst_percent=sale.cgst_percent,
#                 cgst_amount=sale.cgst_amount,
#                 sgst_percent=sale.sgst_percent,
#                 sgst_amount=sale.sgst_amount,
#                 net_amount=sale.net_amount,
#                 total_amount=sale.total_amount,
#                 gross_amount=sale.gross_amount,
#                 deal_no=sale.deal_no or None,
#                 deal_line_no=sale.deal_line_no or None,
#                 deal_modifier_added_amount=sale.deal_modifier_added_amount if sale.deal_modifier_added_amount is not None else 0,
#                 deal_modifier_code=sale.deal_modifier_code or '',
#                 status=sale.status,
#                 item_modifier=sale.item_modifier or 0,
#                 channel=sale.channel,
#                 pos_terminal_no=sale.pos_terminal_no,
#                 pos_terminal_no_created_on=sale.pos_terminal_no_created_on,
#                 add_on_no=sale.add_on_no,
#                 add_on_line_no=sale.add_on_line_no,
#                 rounding=sale.rounding,
#                 rounded_discount=sale.rounded_discount,
#                 roundvalue_post_disc=sale.roundvalue_post_disc,
#                 actual_tax_amount=sale.actual_tax_amount,
#                 round_tax_amount=sale.round_tax_amount,
#                 round_gross_amount=sale.round_gross_amount
#             ) for sale in sales_entries
#         ])

#         # Step 6: Insert header entry
#         db.add(TransactionHeader(
#             transaction_number=billing_header.transaction_number,
#             bill_no=billing_header.bill_no,
#             store_code=billing_header.store_code,
#             receipt_no=receipt_no,
#             billing_start_date=billing_header.billing_start_date,
#             billing_end_date=billing_end_dt.date(),
#             billing_start_time=billing_header.billing_start_time,
#             billing_end_time=billing_end_dt.time(),
#             employee_code=billing_header.employee_code,
#             time_when_payment_started=billing_header.time_when_payment_started,
#             time_when_payment_ended=billing_end_dt.time(),
#             total_quantity_in_bill=billing_header.total_quantity_in_bill,
#             total_items_in_bill=billing_header.total_items_in_bill,
#             total_discount_amount=billing_header.total_discount_amount,
#             total_manual_discount_amount=billing_header.total_manual_discount_amount,
#             total_system_discount_amount=billing_header.total_system_discount_amount,
#             total_net_amount=billing_header.total_net_amount,
#             cgst_amount=billing_header.cgst_amount,
#             sgst_amount=billing_header.sgst_amount,
#             gross_amount=billing_header.gross_amount,
#             payment=payment_total,
#             status=billing_header.status,
#             manager_code=billing_header.manager_code,
#             mobile_number=billing_header.mobile_number,
#             channel=billing_header.channel,
#             pos_terminal_no=billing_header.pos_terminal_no,
#             pos_terminal_no_created_on=billing_header.pos_terminal_no_created_on,
#             total_amount=billing_header.total_amount,
#             rounding=billing_header.rounding,
#             rounded_discount=billing_header.rounded_discount,
#             roundvalue_post_disc=billing_header.roundvalue_post_disc,
#             actual_tax_amount=billing_header.actual_tax_amount,
#             round_tax_amount=billing_header.round_tax_amount,
#             round_gross_amount=billing_header.round_gross_amount
#         ))

#         # Step 7: Cleanup temp tables
#         await db.execute(delete(TransactionPaymentEntryPosBilling).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number
#         ))
#         await db.execute(delete(TransactionSalesEntryPosBilling).where(
#             TransactionSalesEntryPosBilling.unique_number == unique_number
#         ))
#         await db.execute(delete(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == unique_number
#         ))

#         # Step 8: Update and pad receipt sequence
#         new_seq = (int(receipt_sequence) + 1) % 10_000_000_000
#         receipt_seq_obj.receipt_sequence = str(new_seq).zfill(10)

#         await db.commit()
#         return 'SUCCESS'

#     except Exception as e:
#         await db.rollback()
#         # Replace print with proper logging in production
#         print(f"[ERROR] close_payment failed: {e}")
#         return 'FAILED'
