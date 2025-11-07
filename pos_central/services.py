from sqlalchemy import Integer, cast
from sqlalchemy.ext.asyncio import AsyncSession
from pos_central.helper import encrypt_data
from pos_central.models import (
    TransactionHeaderPosBilling,
    TransactionReceiptSequence,
    TransactionSalesEntryPosBilling,
    TillStatus,
    BillNoSequence,
)
from pos_central.schema import TransactionHeaderPosBillingSchema
from sqlalchemy.future import select
from datetime import datetime
from fastapi import HTTPException
import time
from config.enum import GLOBAL_VARIABLES
from zoneinfo import ZoneInfo
import pytz
import re
from .helper import get_billing_date


async def generate_unique_number(store_code: str, terminal_code: str) -> str:
    now = datetime.now(pytz.timezone("Asia/Kolkata"))
    timestamp = now.strftime("%d%m%y%H%M%S") + f"{int(now.microsecond / 1000):03d}"
    return f"{GLOBAL_VARIABLES.get('store_code')}{terminal_code.upper()}{timestamp}"


# async def create_transaction_header(db: AsyncSession, transaction_data: TransactionHeaderPosBillingSchema, obj):
#     try:
#         now = datetime.now()
#         time_str = now.strftime('%H:%M:%S.%f')[:-3]
#         today_date = now.date()

#         # Step 1: Generate a unique transaction number
#         store_code_str = str(GLOBAL_VARIABLES.get('store_code')).zfill(4)
#         terminal_code = obj["pos_terminal_no"].upper()

#         transaction_number =await generate_unique_number(store_code_str, terminal_code)
#         print('Initial transaction_number:', transaction_number)

#         # Step 2: Ensure uniqueness in DB
#         while True:
#             result = await db.execute(
#                 select(TransactionHeaderPosBilling).filter(
#                     TransactionHeaderPosBilling.transaction_number == transaction_number
#                 )
#             )
#             if result.scalar_one_or_none():
#                 # Regenerate with new timestamp
#                 transaction_number = generate_unique_number(store_code_str, terminal_code)
#             else:
#                 break
#         # Step 2: Generate bill_no and receipt_no
#         result = await db.execute(select(TransactionHeaderPosBilling).order_by(TransactionHeaderPosBilling.bill_no.desc()).limit(1))
#         last_record = result.scalar_one_or_none()
#         if last_record:
#             bill_no_int = int(last_record.bill_no) + 1
#             if bill_no_int > 9999:
#                 bill_no_int = 10
#             bill_no = str(bill_no_int)

#             # Get the next receipt counter
#             # receipt_counter = (int(last_record.receipt_no[-10:]) % 9999999999) + 1
#         else:
#             bill_no = '10'
#             # receipt_counter = 1

# # Format receipt number: storecode + AA + 10-digit zero-padded number
#         # receipt_suffix = str(receipt_counter).ljust(10, "0")
#         # receipt_no = f"{store_code_str}{transaction_data.pos_terminal_no}{receipt_suffix}"
#         transaction_header = TransactionHeaderPosBilling(
#             transaction_number=transaction_number,
#             bill_no=bill_no,
#             store_code=GLOBAL_VARIABLES.get('store_code'),
#             pos_terminal_no=obj["pos_terminal_no"],
#             billing_start_date=today_date,
#             billing_start_time=time_str,
#             employee_code=obj["employee_code"],
#             total_quantity_in_bill=0,
#             total_items_in_bill=0,
#             total_discount_amount=0,
#             total_manual_discount_amount=0,
#             total_system_discount_amount=0,
#             total_net_amount=0,
#             cgst_amount=0,
#             sgst_amount=0,
#             gross_amount=0,
#             payment=0,
#             manager_code="MNG001",
#             channel=transaction_data.channel
#         )

#         db.add(transaction_header)
#         await db.commit()
#         await db.refresh(transaction_header)

#         return transaction_header

#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Error while creating transaction: {str(e)}")


async def create_transaction_header(
    db: AsyncSession, transaction_data: TransactionHeaderPosBillingSchema, obj
):
    try:
        now = datetime.now(pytz.timezone("Asia/Kolkata"))
        time_str = now.strftime("%H:%M:%S")
        today_date = now.date()

        billing_date = await get_billing_date(db)

        store_code_str = str(GLOBAL_VARIABLES.get("store_code")).zfill(4)
        terminal_code = obj["pos_terminal_no"].upper()
        employee_code = obj["employee_code"]
        mac_id = obj["mac_id"]
        token_id=obj['short_code']
        
        # pattern = r'^(?:\+91)?[6-9]\d{9}$'
        # if transaction_data.mobile_no:
        #     if re.match(pattern, transaction_data.mobile_no):
        #         mobile_no = encrypt_data(transaction_data.mobile_no)
        #     else:
        #         raise HTTPException(status_code=400, detail="Invalid mobile number")
        # else:
        #     mobile_no = None
        # if transaction_data.vehicle_no:
        #     vehicle_no = transaction_data.vehicle_no
        # else:
        #     vehicle_no = None

        try:
            stmt_status_till = select(TillStatus).where(
                TillStatus.active_user_id == employee_code,
                TillStatus.till_assign_status == 1,
            )
            stmt_status_till_result = await db.execute(stmt_status_till)
            stmt_till_entry = stmt_status_till_result.scalar_one_or_none()

            if not stmt_till_entry:
                raise HTTPException(
                    status_code=400, detail="Till is not assigned to the cashier"
                )
        except Exception as e:
            raise HTTPException(
                status_code=500,
                detail=f"Database error while fetching till status: {str(e)}",
            )

        # Step 1: Check for an existing transaction header by this employee
        result_existing_header = await db.execute(
            select(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.employee_code == employee_code,
                TransactionHeaderPosBilling.park_time == None 
            )
        )
        existing_header = result_existing_header.scalars().first()

        if existing_header:
            # Always return existing transaction number (even if sales entries exist)
            return {"transaction_number": existing_header.transaction_number,
                    "bill_no": existing_header.bill_no}

        # No transaction for this employee → generate new one
        transaction_number = await generate_unique_number(store_code_str, terminal_code)

        # Safety check: Ensure it's not already used
        result_check = await db.execute(
            select(TransactionHeaderPosBilling).filter(
                TransactionHeaderPosBilling.transaction_number == transaction_number
            )
        )
        if result_check.scalar_one_or_none():
            raise HTTPException(
                status_code=400,
                detail=f"Generated transaction number '{transaction_number}' already exists.",
            )

        # Get bill number from BillNoSequence table
        bill_no_stmt = (
            select(BillNoSequence)
            .where(BillNoSequence.store_code == GLOBAL_VARIABLES.get("store_code"))
            .order_by(BillNoSequence.bill_no.desc())
            .limit(1)
        )
        # ✅ AFTER (race condition fixed)
        # bill_no_stmt = (
        #     select(BillNoSequence)
        #     .where(BillNoSequence.store_code == GLOBAL_VARIABLES.get("store_code"))
        #     .with_for_update()  # ← Add this line
        #     .order_by(BillNoSequence.bill_no.desc())
        #     .limit(1)
        # )
        bill_no_result = await db.execute(bill_no_stmt)
        bill_no_entry = bill_no_result.scalar_one_or_none()

        if not bill_no_entry:
            # Create initial entry in BillNoSequence with 0001
            bill_no_entry = BillNoSequence(
                bill_no="0001",
                store_code=GLOBAL_VARIABLES.get("store_code"),
                bill_no_length=4,
            )
            db.add(bill_no_entry)
            await db.commit()  # Commit to get the new entry
            bill_no = "0001"
            # Update BillNoSequence to 0002 for next transaction
            bill_no_entry.bill_no = "0002"
        else:
            # Use the current bill number from BillNoSequence
            bill_no = bill_no_entry.bill_no

            # Calculate next bill number for BillNoSequence
            next_bill_no = int(bill_no) + 1

            # Handle different bill number lengths
            length = bill_no_entry.bill_no_length
            max_bill_no = (
                10**length - 1
            )  # This will give 99 for length 2, 999 for length 3, 9999 for length 4, etc.

            if next_bill_no > max_bill_no:
                next_bill_no = 1

            # Update BillNoSequence with next number, padded with zeros based on length
            bill_no_entry.bill_no = str(next_bill_no).zfill(length)

        db.add(bill_no_entry)

        if not stmt_till_entry.active_manager_id:
            raise ValueError("Active manager ID is required to create a transaction.")
         # Step 1: Get receipt sequence
        receipt_seq_stmt = select(TransactionReceiptSequence).where(
            TransactionReceiptSequence.short_code == token_id
        )
        # ✅ Fix receipt sequence too
        # receipt_seq_stmt = (
        #     select(TransactionReceiptSequence)
        #     .where(TransactionReceiptSequence.short_code == token_id)
        #     .with_for_update()  # ← Add this line
        # )
        receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

        if not receipt_seq_obj:
            raise ValueError(f"Invalid token_id: {token_id}")

        receipt_sequence = receipt_seq_obj.receipt_sequence

        # Step 2: Fetch billing header

        receipt_no = f"{store_code_str}{token_id}{receipt_sequence}"

        # Create new transaction header
        transaction_header = TransactionHeaderPosBilling(
            transaction_number=transaction_number,
            bill_no=bill_no,
            store_code=GLOBAL_VARIABLES.get("store_code"),
            pos_terminal_no=terminal_code,
            billing_start_date=billing_date.get("billing_date"),
            billing_start_time=time_str,
            employee_code=employee_code,
            total_quantity_in_bill=0,
            total_items_in_bill=0,
            total_discount_amount=0,
            total_manual_discount_amount=0,
            total_system_discount_amount=0,
            total_net_amount=0,
            cgst_amount=0,
            sgst_amount=0,
            gross_amount=0,
            payment=0,
            total_amount=0,
            # manager_code=stmt_till_entry.active_manager_id,
            channel=transaction_data.channel,
            pos_terminal_no_created_on=terminal_code,
            mac_id=mac_id,
            receipt_no=receipt_no,
            # mobile_number=mobile_no,
            # vehicle_no=vehicle_no,
            system_date=today_date,
            created_by=employee_code,
            pos_mac_id_created_on=mac_id
        )

        db.add(transaction_header)
        await db.commit()
        await db.refresh(transaction_header)

        receipt_seq_stmt = select(TransactionReceiptSequence).where(
            TransactionReceiptSequence.short_code == token_id
        )
        receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

        if not receipt_seq_obj:
            print(f"Invalid token_id: {token_id}")
            raise ValueError(f"Invalid token_id: {token_id}")

        receipt_sequence = receipt_seq_obj.receipt_sequence
        print(f"Initial receipt sequence: {receipt_sequence}")

        new_seq = (int(receipt_sequence) + 1) % 10_000_000_000
        receipt_seq_obj.receipt_sequence = str(new_seq).zfill(10)
        print(f"Updated receipt sequence to: {receipt_seq_obj.receipt_sequence}")
        await db.commit()

        return {"transaction_number": transaction_number,
                "bill_no": bill_no}

    except HTTPException as http_exc:
        raise http_exc
    except Exception as e:
        raise HTTPException(
            status_code=500, detail=f"Error while creating transaction: {str(e)}"
        )
