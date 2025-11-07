from fastapi import APIRouter, Depends, HTTPException, Query, Request, status, BackgroundTasks
from fastapi.responses import JSONResponse
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy import select, func, exists, delete, and_, text, desc
from config.database import get_app_db, get_app_db_no_mars
from dispatcher.models import DispatcherClosedOrder, DispatcherOrder
from pos_central.discount_at_checkout import validate_and_apply_discounts_at_checkout
from pos_central.kds_helpers import ensure_header_operator_fields
from pos_central.template_helpers import (
    get_kot_printer_name,
    kot_receipt_block_handler,
    receipt_block_handler,
)
from pos_central.template_routers import proxy_ebill_request

from print_from_json.async_printer import PrinterError, PrinterTimeoutError, PrinterWorkerCrashed, print_receipt_async
from print_from_json.receipt_printer import print_receipt_from_json
from value_design.models import GiftCardMaster
from pos_central.till import check_sod_eod_status
from dispatcher.models import MfrOrderLogs, OrderServStagHeader
from typing import Any, Union, Optional

# from pos_central.pos_central_routers import update_coupon_entries
# from pos_central.pos_central_routers import get_transaction_header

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
from datetime import datetime
from typing import Optional
from enum import IntEnum
import pytz

# from .pos_central_routers import get_transaction_header
from sqlalchemy.orm import Session
from sqlalchemy import func, cast, Date, Time, and_
from datetime import datetime
from fastapi.concurrency import run_in_threadpool
from pos_central.till import get_store_config
from pos_central.models import (
    TransactionHeaderPosBilling,
    TillStatus,
    TransactionPaymentEntryPosBilling,
    TenderSequence,
    ChannelWiseYumLambda,
    LambdaLogs,
    LambdaEbill
)
from fastapi import APIRouter
from pos_central.helper import get_billing_date
import re
import logging
from logging.handlers import TimedRotatingFileHandler
from sqlalchemy.exc import (
    OperationalError,
    DBAPIError,
    InterfaceError,
    StatementError,
    TimeoutError as SQLAlchemyTimeoutError,
    IntegrityError
)
# from starlette.concurrency import run_in_threadpool
from fastapi import HTTPException
from typing import Dict
import asyncio
from asyncio import sleep

router = APIRouter()

FIELD_NAMES = [
    "tracking_id",
    "approval_code",
    "host_response",
    "card_number",
    "expiration_date",
    "cardholder_name",
    "card_type",
    "invoice_number",
    "batch_number",
    "terminal_id",
    "loyalty_points_awarded",
    "remark",
    "transaction_acquirer_name",
    "merchant_id",
    "retrieval_reference_number",
    "card_entry_mode",
    "print_cardholder_name_on_receipt",
    "merchant_name",
    "merchant_address",
    "merchant_city",
    "plutus_version",
    "acquiring_bank_code",
    "reward_redeemed_amount",
    "reward_redeemed_points",
    "reward_balance_amount",
    "reward_balance_points",
    "charge_slip_print_data",
    "rfu1_coupon_code_loyalty_card_number",
    "amount_processed_successfully",
    "rfu3",
    "settlement_summary",
    "date_of_transaction",
    "time_of_transaction",
    "pinelabs_client_id",
    "pinelabs_batch_id",
    "pinelabs_roc",
]

# logging.basicConfig(level=logging.DEBUG)

integration_logger = logging.getLogger("e_bill")
integration_logger.setLevel(logging.INFO)
logger = logging.getLogger(__name__)

DB_RETRY_EXCEPTIONS = (
    OperationalError,
    DBAPIError,
    InterfaceError,
    StatementError,
    SQLAlchemyTimeoutError
)

if not integration_logger.handlers:
    _fh = TimedRotatingFileHandler(
        "e_bill.log",               
        when="D",                   
        interval=8,
        backupCount=0,              
        encoding="utf-8",
    )
    _fh.setFormatter(logging.Formatter(
        "%(asctime)s %(levelname)s [%(name)s] %(message)s"
    ))
    integration_logger.addHandler(_fh)



# async def atomic_migrate_to_final_tables(
#     db: AsyncSession,
#     unique_number: str,
#     billing_header,
#     billing_date,
#     billing_end_dt,
#     payment_total,
#     receipt_no=None,
#     manager_code=None
# ) -> bool:
#     """Simple atomic migration with proper duplicate checking."""
#     savepoint_name = f"sp_migrate_{unique_number.replace('-', '_')}"
    
#     try:
#         logger.info(f"[ATOMIC] Starting migration for {unique_number}")
        
#         # Check if ALREADY FULLY migrated - check ALL tables, not just header
#         sales_count = (await db.execute(
#             select(func.count()).select_from(TransactionSalesEntry).where(
#                 TransactionSalesEntry.unique_number == unique_number
#             )
#         )).scalar()
        
#         payments_count = (await db.execute(
#             select(func.count()).select_from(TransactionPaymentEntry).where(
#                 TransactionPaymentEntry.unique_number == unique_number
#             )
#         )).scalar()
        
#         header_exists = (await db.execute(
#             select(TransactionHeader).where(
#                 TransactionHeader.transaction_number == unique_number
#             )
#         )).scalar_one_or_none() is not None
        
#         # If data exists in ANY table, we have a problem - clean it up first
#         if sales_count > 0 or payments_count > 0 or header_exists:
#             logger.warning(f"[ATOMIC] Found existing data: {sales_count} sales, {payments_count} payments, header={header_exists}")
#             logger.warning(f"[ATOMIC] Cleaning up partial data")
            
#             # Delete everything from final tables
#             await db.execute(delete(TransactionPaymentEntry).where(
#                 TransactionPaymentEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionSalesEntry).where(
#                 TransactionSalesEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionDiscountEntry).where(
#                 TransactionDiscountEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionHeader).where(
#                 TransactionHeader.transaction_number == unique_number
#             ))
#             await db.commit()
#             logger.info(f"[ATOMIC] Cleaned up existing data, now migrating fresh")
        
#         # Verify temp data exists
#         temp_header = (await db.execute(
#             select(TransactionHeaderPosBilling).where(
#                 TransactionHeaderPosBilling.transaction_number == unique_number
#             )
#         )).scalar_one_or_none()
        
#         if not temp_header:
#             raise ValueError(f"No temp data found")
        
#         # Create savepoint
#         await db.execute(text(f"SAVE TRANSACTION {savepoint_name}"))
#         logger.info(f"[ATOMIC] Created savepoint")
        
#         # Fetch temp data
#         temp_sales = (await db.execute(
#             select(TransactionSalesEntryPosBilling).where(
#                 TransactionSalesEntryPosBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         temp_payments = (await db.execute(
#             select(TransactionPaymentEntryPosBilling).where(
#                 TransactionPaymentEntryPosBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         temp_discounts = (await db.execute(
#             select(TransactionDiscountEntryPOSBilling).where(
#                 TransactionDiscountEntryPOSBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         logger.info(f"[ATOMIC] Fetched: {len(temp_sales)} sales, {len(temp_payments)} payments, {len(temp_discounts)} discounts")
        
#         # Copy everything (using your exact field mappings from line 4135)
#         for sale in temp_sales:
#             db.add(TransactionSalesEntry(
#                 unique_number=sale.unique_number,
#                 line_no=sale.line_no,
#                 receipt_no=sale.receipt_no,
#                 bill_no=sale.bill_no,
#                 store_code=sale.store_code,
#                 billing_end_date=billing_date,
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
#                 deal_modifier_code=sale.deal_modifier_code or "",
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
#                 round_gross_amount=sale.round_gross_amount,
#             ))
        
#         for entry in temp_payments:
#             db.add(TransactionPaymentEntry(
#                 unique_number=entry.unique_number,
#                 line_no=entry.line_no,
#                 receipt_no=entry.receipt_no,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 billing_end_date=billing_date,
#                 time=billing_end_dt.time(),
#                 employee_code=billing_header.employee_code,
#                 tender_code=entry.tender_code,
#                 tender_name=entry.tender_name,
#                 payment=entry.payment,
#                 change_back=entry.change_back,
#                 status=entry.status,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 rounding=Decimal(str(entry.rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#                 coupon_unique_number=entry.coupon_unique_number if entry.coupon_unique_number else None,
#             ))
        
#         for entry in temp_discounts:
#             db.add(TransactionDiscountEntry(
#                 unique_number=entry.unique_number,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 receipt_no=receipt_no,
#                 line_no=entry.line_no,
#                 tse_line_no=entry.tse_line_no,
#                 item_no=entry.item_no,
#                 type_of_discount=entry.type_of_discount,
#                 discount_perc=entry.discount_perc,
#                 discount_amount=entry.discount_amount,
#                 status=entry.status,
#             ))
        
#         db.add(TransactionHeader(
#             transaction_number=billing_header.transaction_number,
#             bill_no=billing_header.bill_no,
#             store_code=billing_header.store_code,
#             receipt_no=billing_header.receipt_no,
#             billing_start_date=billing_header.billing_start_date,
#             billing_end_date=billing_date,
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
#             manager_code=manager_code if manager_code else billing_header.manager_code,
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
#             round_gross_amount=billing_header.round_gross_amount,
#             mac_id=billing_header.mac_id,
#             vehicle_no=billing_header.vehicle_no if billing_header.vehicle_no else None,
#             park_time=billing_header.park_time if billing_header.park_time else None,
#             retrieve_park_time=billing_header.retrieve_park_time if billing_header.retrieve_park_time else None,
#             system_date=billing_header.system_date if billing_header.system_date else None,
#         ))
        
#         # COMMIT everything at once
#         await db.commit()
#         logger.info(f"[ATOMIC] ✓ Committed successfully")
        
#         # Clean up temp tables
#         await db.execute(delete(TransactionPaymentEntryPosBilling).where(TransactionPaymentEntryPosBilling.unique_number == unique_number))
#         await db.execute(delete(TransactionSalesEntryPosBilling).where(TransactionSalesEntryPosBilling.unique_number == unique_number))
#         await db.execute(delete(TransactionDiscountEntryPOSBilling).where(TransactionDiscountEntryPOSBilling.unique_number == unique_number))
#         await db.execute(delete(TransactionHeaderPosBilling).where(TransactionHeaderPosBilling.transaction_number == unique_number))
#         await db.commit()
#         logger.info(f"[ATOMIC] ✓ Cleaned temp tables")
        
#         return True
        
#     except Exception as e:
#         logger.error(f"[ATOMIC] Failed: {e}")
#         try:
#             await db.execute(text(f"ROLLBACK TRANSACTION {savepoint_name}"))
#         except:
#             pass
#         try:
#             await db.rollback()
#         except:
#             pass
#         raise



async def atomic_migrate_to_final_tables(
    db: AsyncSession,
    unique_number: str,
    billing_header,
    billing_date,
    billing_end_dt,
    payment_total,
    receipt_no,
    manager_code=None
) -> bool:
    """
    Atomic migration - commits everything in ONE transaction.
    Handles stale data from previous failures.
    Does NOT delete temp tables - that's done by middleware after API responds.
    """
    
    try:
        logger.info(f"[ATOMIC] Starting migration for {unique_number}")
        
        # ========================================================================
        # CRITICAL: Check for ANY stale data in final tables and clean it
        # ========================================================================
        header_exists = (await db.execute(
            select(TransactionHeader).where(
                TransactionHeader.transaction_number == unique_number
            )
        )).scalar_one_or_none() is not None
        
        sales_count = (await db.execute(
            select(func.count()).select_from(TransactionSalesEntry).where(
                TransactionSalesEntry.unique_number == unique_number
            )
        )).scalar()
        
        payments_count = (await db.execute(
            select(func.count()).select_from(TransactionPaymentEntry).where(
                TransactionPaymentEntry.unique_number == unique_number
            )
        )).scalar()
        
        discounts_count = (await db.execute(
            select(func.count()).select_from(TransactionDiscountEntry).where(
                TransactionDiscountEntry.unique_number == unique_number
            )
        )).scalar()
        
        has_stale_data = header_exists or sales_count > 0 or payments_count > 0 or discounts_count > 0
        
        if has_stale_data:
            logger.warning(
                f"[ATOMIC] STALE DATA DETECTED for {unique_number}: "
                f"header={header_exists}, sales={sales_count}, "
                f"payments={payments_count}, discounts={discounts_count}"
            )
            logger.warning(f"[ATOMIC] Cleaning stale data before migration")
            
            # Log all stale entries before deletion
            if header_exists:
                stale_header = (await db.execute(
                    select(TransactionHeader).where(
                        TransactionHeader.transaction_number == unique_number
                    )
                )).scalar_one_or_none()
                logger.warning(f"[ATOMIC] STALE HEADER: {stale_header.__dict__}")
            
            if sales_count > 0:
                stale_sales = (await db.execute(
                    select(TransactionSalesEntry).where(
                        TransactionSalesEntry.unique_number == unique_number
                    )
                )).scalars().all()
                for idx, sale in enumerate(stale_sales):
                    logger.warning(f"[ATOMIC] STALE SALE {idx+1}/{sales_count}: {sale.__dict__}")
            
            if payments_count > 0:
                stale_payments = (await db.execute(
                    select(TransactionPaymentEntry).where(
                        TransactionPaymentEntry.unique_number == unique_number
                    )
                )).scalars().all()
                for idx, payment in enumerate(stale_payments):
                    logger.warning(f"[ATOMIC] STALE PAYMENT {idx+1}/{payments_count}: {payment.__dict__}")
            
            if discounts_count > 0:
                stale_discounts = (await db.execute(
                    select(TransactionDiscountEntry).where(
                        TransactionDiscountEntry.unique_number == unique_number
                    )
                )).scalars().all()
                for idx, discount in enumerate(stale_discounts):
                    logger.warning(f"[ATOMIC] STALE DISCOUNT {idx+1}/{discounts_count}: {discount.__dict__}")
            
            # Delete ALL stale data from final tables (don't commit yet)
            await db.execute(delete(TransactionPaymentEntry).where(
                TransactionPaymentEntry.unique_number == unique_number
            ))
            await db.execute(delete(TransactionSalesEntry).where(
                TransactionSalesEntry.unique_number == unique_number
            ))
            await db.execute(delete(TransactionDiscountEntry).where(
                TransactionDiscountEntry.unique_number == unique_number
            ))
            await db.execute(delete(TransactionHeader).where(
                TransactionHeader.transaction_number == unique_number
            ))
            # CHANGED: flush instead of commit to keep transaction open
            await db.flush()
            
            logger.info(f"[ATOMIC] ✓ Cleaned stale data, proceeding with fresh migration")
        
        # ========================================================================
        
        # Verify temp data exists
        temp_header = (await db.execute(
            select(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == unique_number
            )
        )).scalar_one_or_none()
        
        if not temp_header:
            raise ValueError(f"No temp data found for {unique_number}")
        
        # Fetch temp data
        temp_sales = (await db.execute(
            select(TransactionSalesEntryPosBilling).where(
                TransactionSalesEntryPosBilling.unique_number == unique_number
            )
        )).scalars().all()
        
        temp_payments = (await db.execute(
            select(TransactionPaymentEntryPosBilling).where(
                TransactionPaymentEntryPosBilling.unique_number == unique_number
            )
        )).scalars().all()
        
        temp_discounts = (await db.execute(
            select(TransactionDiscountEntryPOSBilling).where(
                TransactionDiscountEntryPOSBilling.unique_number == unique_number
            )
        )).scalars().all()
        
        logger.info(f"[ATOMIC] Migrating: {len(temp_sales)} sales, {len(temp_payments)} payments, {len(temp_discounts)} discounts")
        
        if not temp_payments:
            raise ValueError(f"No payment entries found for {unique_number}")
        
        # Copy sales
        for sale in temp_sales:
            db.add(TransactionSalesEntry(
                unique_number=sale.unique_number,
                line_no=sale.line_no,
                receipt_no=receipt_no,
                bill_no=sale.bill_no,
                store_code=sale.store_code,
                billing_end_date=billing_date,
                time=sale.time,
                employee_code=sale.employee_code,
                item_code=sale.item_code,
                item_description=sale.item_description,
                item_unit_price=sale.item_unit_price,
                item_quantity=sale.item_quantity,
                item_discount_percent=sale.item_discount_percent or 0,
                item_discount_amount=sale.item_discount_amount or 0,
                manager_code=sale.manager_code,
                item_manual_discount_percent=sale.item_manual_discount_percent or 0,
                item_manual_discount_amount=sale.item_manual_discount_amount or 0,
                cgst_percent=sale.cgst_percent,
                cgst_amount=sale.cgst_amount,
                sgst_percent=sale.sgst_percent,
                sgst_amount=sale.sgst_amount,
                net_amount=sale.net_amount,
                total_amount=sale.total_amount,
                gross_amount=sale.gross_amount,
                deal_no=sale.deal_no or None,
                deal_line_no=sale.deal_line_no or None,
                deal_modifier_added_amount=sale.deal_modifier_added_amount if sale.deal_modifier_added_amount is not None else 0,
                deal_modifier_code=sale.deal_modifier_code or "",
                status=sale.status,
                item_modifier=sale.item_modifier or 0,
                channel=sale.channel,
                pos_terminal_no=sale.pos_terminal_no,
                pos_terminal_no_created_on=sale.pos_terminal_no_created_on,
                add_on_no=sale.add_on_no,
                add_on_line_no=sale.add_on_line_no,
                rounding=sale.rounding,
                rounded_discount=sale.rounded_discount,
                roundvalue_post_disc=sale.roundvalue_post_disc,
                actual_tax_amount=sale.actual_tax_amount,
                round_tax_amount=sale.round_tax_amount,
                round_gross_amount=sale.round_gross_amount,
            ))
        
        # Copy payments
        for entry in temp_payments:
            db.add(TransactionPaymentEntry(
                unique_number=entry.unique_number,
                line_no=entry.line_no,
                receipt_no=receipt_no,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                billing_end_date=billing_date,
                time=billing_end_dt.time(),
                employee_code=billing_header.employee_code,
                tender_code=entry.tender_code,
                tender_name=entry.tender_name,
                payment=entry.payment,
                change_back=entry.change_back,
                status=entry.status,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                rounding=Decimal(str(entry.rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
                coupon_unique_number=entry.coupon_unique_number if entry.coupon_unique_number else None,
                gift_card_no=entry.gift_card_no if entry.gift_card_no else None,
            ))
        
        # Copy discounts
        for entry in temp_discounts:
            db.add(TransactionDiscountEntry(
                unique_number=entry.unique_number,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                receipt_no=receipt_no,
                line_no=entry.line_no,
                tse_line_no=entry.tse_line_no,
                item_no=entry.item_no,
                type_of_discount=entry.type_of_discount,
                discount_perc=entry.discount_perc,
                discount_amount=entry.discount_amount,
                status=entry.status,
            ))
        
        # Copy header
        db.add(TransactionHeader(
            transaction_number=billing_header.transaction_number,
            bill_no=billing_header.bill_no,
            store_code=billing_header.store_code,
            receipt_no=receipt_no,
            billing_start_date=billing_header.billing_start_date,
            billing_end_date=billing_date,
            billing_start_time=billing_header.billing_start_time,
            billing_end_time=billing_end_dt.time(),
            employee_code=billing_header.employee_code,
            time_when_payment_started=billing_header.time_when_payment_started,
            time_when_payment_ended=billing_end_dt.time(),
            total_quantity_in_bill=billing_header.total_quantity_in_bill,
            total_items_in_bill=billing_header.total_items_in_bill,
            total_discount_amount=billing_header.total_discount_amount,
            total_manual_discount_amount=billing_header.total_manual_discount_amount,
            total_system_discount_amount=billing_header.total_system_discount_amount,
            total_net_amount=billing_header.total_net_amount,
            cgst_amount=billing_header.cgst_amount,
            sgst_amount=billing_header.sgst_amount,
            gross_amount=billing_header.gross_amount,
            payment=payment_total,
            status=billing_header.status,
            manager_code=manager_code if manager_code else billing_header.manager_code,
            mobile_number=billing_header.mobile_number,
            channel=billing_header.channel,
            pos_terminal_no=billing_header.pos_terminal_no,
            pos_terminal_no_created_on=billing_header.pos_terminal_no_created_on,
            total_amount=billing_header.total_amount,
            rounding=billing_header.rounding,
            rounded_discount=billing_header.rounded_discount,
            roundvalue_post_disc=billing_header.roundvalue_post_disc,
            actual_tax_amount=billing_header.actual_tax_amount,
            round_tax_amount=billing_header.round_tax_amount,
            round_gross_amount=billing_header.round_gross_amount,
            mac_id=billing_header.mac_id,
            vehicle_no=billing_header.vehicle_no if billing_header.vehicle_no else None,
            park_time=billing_header.park_time if billing_header.park_time else None,
            retrieve_park_time=billing_header.retrieve_park_time if billing_header.retrieve_park_time else None,
            system_date=billing_header.system_date if billing_header.system_date else None,
        ))
        
        # SINGLE COMMIT - everything or nothing
        await db.commit()
        logger.info(f"[ATOMIC] ✓ Migration committed successfully")
        
        # NOTE: Temp tables are NOT deleted here
        # Middleware will handle cleanup based on final API status code
        
        return True
        
    except Exception as e:
        logger.error(f"[ATOMIC] Migration failed: {e}", exc_info=True)
        try:
            await db.rollback()
        except:
            pass
        raise

# async def atomic_migrate_to_final_tables(
#     db: AsyncSession,
#     unique_number: str,
#     billing_header,
#     billing_date,
#     billing_end_dt,
#     payment_total,
#     receipt_no,
#     manager_code=None
# ) -> bool:
#     """
#     Atomic migration - commits everything in ONE transaction.
#     Handles stale data from previous failures.
#     Does NOT delete temp tables - that's done by middleware after API responds.
#     """
    
#     try:
#         logger.info(f"[ATOMIC] Starting migration for {unique_number}")
        
#         # ========================================================================
#         # CRITICAL: Check for ANY stale data in final tables and clean it
#         # ========================================================================
#         header_exists = (await db.execute(
#             select(TransactionHeader).where(
#                 TransactionHeader.transaction_number == unique_number
#             )
#         )).scalar_one_or_none() is not None
        
#         sales_count = (await db.execute(
#             select(func.count()).select_from(TransactionSalesEntry).where(
#                 TransactionSalesEntry.unique_number == unique_number
#             )
#         )).scalar()
        
#         payments_count = (await db.execute(
#             select(func.count()).select_from(TransactionPaymentEntry).where(
#                 TransactionPaymentEntry.unique_number == unique_number
#             )
#         )).scalar()
        
#         discounts_count = (await db.execute(
#             select(func.count()).select_from(TransactionDiscountEntry).where(
#                 TransactionDiscountEntry.unique_number == unique_number
#             )
#         )).scalar()
        
#         has_stale_data = header_exists or sales_count > 0 or payments_count > 0 or discounts_count > 0
        
#         if has_stale_data:
#             logger.warning(
#                 f"[ATOMIC] STALE DATA DETECTED for {unique_number}: "
#                 f"header={header_exists}, sales={sales_count}, "
#                 f"payments={payments_count}, discounts={discounts_count}"
#             )
#             logger.warning(f"[ATOMIC] Cleaning stale data before migration")
            
#             # Delete ALL stale data from final tables (don't commit yet)
#             await db.execute(delete(TransactionPaymentEntry).where(
#                 TransactionPaymentEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionSalesEntry).where(
#                 TransactionSalesEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionDiscountEntry).where(
#                 TransactionDiscountEntry.unique_number == unique_number
#             ))
#             await db.execute(delete(TransactionHeader).where(
#                 TransactionHeader.transaction_number == unique_number
#             ))
#             # CHANGED: flush instead of commit to keep transaction open
#             await db.flush()
            
#             logger.info(f"[ATOMIC] ✓ Cleaned stale data, proceeding with fresh migration")
        
#         # ========================================================================
        
#         # Verify temp data exists
#         temp_header = (await db.execute(
#             select(TransactionHeaderPosBilling).where(
#                 TransactionHeaderPosBilling.transaction_number == unique_number
#             )
#         )).scalar_one_or_none()
        
#         if not temp_header:
#             raise ValueError(f"No temp data found for {unique_number}")
        
#         # Fetch temp data
#         temp_sales = (await db.execute(
#             select(TransactionSalesEntryPosBilling).where(
#                 TransactionSalesEntryPosBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         temp_payments = (await db.execute(
#             select(TransactionPaymentEntryPosBilling).where(
#                 TransactionPaymentEntryPosBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         temp_discounts = (await db.execute(
#             select(TransactionDiscountEntryPOSBilling).where(
#                 TransactionDiscountEntryPOSBilling.unique_number == unique_number
#             )
#         )).scalars().all()
        
#         logger.info(f"[ATOMIC] Migrating: {len(temp_sales)} sales, {len(temp_payments)} payments, {len(temp_discounts)} discounts")
        
#         if not temp_payments:
#             raise ValueError(f"No payment entries found for {unique_number}")
        
#         # Copy sales
#         for sale in temp_sales:
#             db.add(TransactionSalesEntry(
#                 unique_number=sale.unique_number,
#                 line_no=sale.line_no,
#                 receipt_no=receipt_no,
#                 bill_no=sale.bill_no,
#                 store_code=sale.store_code,
#                 billing_end_date=billing_date,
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
#                 deal_modifier_code=sale.deal_modifier_code or "",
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
#                 round_gross_amount=sale.round_gross_amount,
#             ))
        
#         # Copy payments
#         for entry in temp_payments:
#             db.add(TransactionPaymentEntry(
#                 unique_number=entry.unique_number,
#                 line_no=entry.line_no,
#                 receipt_no=receipt_no,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 billing_end_date=billing_date,
#                 time=billing_end_dt.time(),
#                 employee_code=billing_header.employee_code,
#                 tender_code=entry.tender_code,
#                 tender_name=entry.tender_name,
#                 payment=entry.payment,
#                 change_back=entry.change_back,
#                 status=entry.status,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 rounding=Decimal(str(entry.rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#                 coupon_unique_number=entry.coupon_unique_number if entry.coupon_unique_number else None,
#             ))
        
#         # Copy discounts
#         for entry in temp_discounts:
#             db.add(TransactionDiscountEntry(
#                 unique_number=entry.unique_number,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 receipt_no=receipt_no,
#                 line_no=entry.line_no,
#                 tse_line_no=entry.tse_line_no,
#                 item_no=entry.item_no,
#                 type_of_discount=entry.type_of_discount,
#                 discount_perc=entry.discount_perc,
#                 discount_amount=entry.discount_amount,
#                 status=entry.status,
#             ))
        
#         # Copy header
#         db.add(TransactionHeader(
#             transaction_number=billing_header.transaction_number,
#             bill_no=billing_header.bill_no,
#             store_code=billing_header.store_code,
#             receipt_no=receipt_no,
#             billing_start_date=billing_header.billing_start_date,
#             billing_end_date=billing_date,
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
#             manager_code=manager_code if manager_code else billing_header.manager_code,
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
#             round_gross_amount=billing_header.round_gross_amount,
#             mac_id=billing_header.mac_id,
#             vehicle_no=billing_header.vehicle_no if billing_header.vehicle_no else None,
#             park_time=billing_header.park_time if billing_header.park_time else None,
#             retrieve_park_time=billing_header.retrieve_park_time if billing_header.retrieve_park_time else None,
#             system_date=billing_header.system_date if billing_header.system_date else None,
#         ))
        
#         # SINGLE COMMIT - everything or nothing
#         await db.commit()
#         logger.info(f"[ATOMIC] ✓ Migration committed successfully")
        
#         # NOTE: Temp tables are NOT deleted here
#         # Middleware will handle cleanup based on final API status code
        
#         return True
        
#     except Exception as e:
#         logger.error(f"[ATOMIC] Migration failed: {e}", exc_info=True)
#         try:
#             await db.rollback()
#         except:
#             pass
#         raise

# ============================================================================
# FUNCTION 2: Automatic Recovery (async-safe)
# ============================================================================

async def automatic_recovery_on_error(
    db: AsyncSession,
    unique_number: str,
    error: Exception
) -> Dict[str, Any]:
    """
    Async-safe automatic recovery.
    IMPORTANT: Only call this inside a try/except when migration fails.
    """
    logger.warning(f"[RECOVERY] Starting for {unique_number}")
    
    try:
        # Ensure clean state
        try:
            await db.rollback()
        except:
            pass
        
        # Check temp tables
        try:
            temp_exists = (await db.execute(
                select(TransactionHeaderPosBilling).where(
                    TransactionHeaderPosBilling.transaction_number == unique_number
                )
            )).scalar_one_or_none() is not None
        except Exception as e:
            logger.error(f"[RECOVERY] Cannot check temp: {e}")
            return {"status": "failed", "can_retry": False, "message": str(e)}
        
        # Check final tables
        try:
            final_exists = (await db.execute(
                select(TransactionHeader).where(
                    TransactionHeader.transaction_number == unique_number
                )
            )).scalar_one_or_none() is not None
        except Exception as e:
            logger.error(f"[RECOVERY] Cannot check final: {e}")
            return {"status": "failed", "can_retry": False, "message": str(e)}
        
        # Determine state
        if temp_exists and not final_exists:
            logger.info(f"[RECOVERY] CLEAN state - can retry")
            return {"status": "clean", "can_retry": True, "message": "Ready for retry"}
        
        elif final_exists and not temp_exists:
            logger.info(f"[RECOVERY] COMPLETED - already done")
            return {"status": "completed", "can_retry": False, "message": "Already migrated"}
        
        elif temp_exists and final_exists:
            logger.error(f"[RECOVERY] CORRUPTED - fixing")
            try:
                await db.execute(delete(TransactionPaymentEntry).where(TransactionPaymentEntry.unique_number == unique_number))
                await db.execute(delete(TransactionSalesEntry).where(TransactionSalesEntry.unique_number == unique_number))
                await db.execute(delete(TransactionDiscountEntry).where(TransactionDiscountEntry.unique_number == unique_number))
                await db.execute(delete(TransactionHeader).where(TransactionHeader.transaction_number == unique_number))
                await db.commit()
                logger.info(f"[RECOVERY] ✓ Fixed corruption")
                return {"status": "recovered", "can_retry": True, "message": "Corruption fixed"}
            except Exception as fix_error:
                logger.error(f"[RECOVERY] Fix failed: {fix_error}")
                return {"status": "failed", "can_retry": False, "message": str(fix_error)}
        
        else:
            logger.error(f"[RECOVERY] NOT FOUND")
            return {"status": "not_found", "can_retry": False, "message": "Transaction not found"}
    
    except Exception as recovery_error:
        logger.error(f"[RECOVERY] Failed: {recovery_error}")
        return {"status": "failed", "can_retry": False, "message": str(recovery_error)}






async def calculate_and_update_pos_header_billing(
    db: AsyncSession,
    data: UpdatePosHeaderBillingSchema,
    payment_time: bool = True,
    mac_id: Optional[str] = None,
    user_id: Optional[str] = None,
) -> dict:
    """
    Aggregates all sales entries for a transaction, updates the transaction header with totals,
    and returns a summary for the API response. Designed for reuse in any context where
    recalculation of the POS header is needed.
    """

    # 1. Fetch all non-voided sales entries for the transaction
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
        TransactionSalesEntryPosBilling.employee_code,
    ).where(
        TransactionSalesEntryPosBilling.unique_number == data.unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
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
        if not employee_code and user_id:
            update_stmt = (
                update(TransactionSalesEntryPosBilling)
                .where(
                    TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                    TransactionSalesEntryPosBilling.line_no == line_no,
                )
                .values(employee_code=user_id)
            )
            await db.execute(update_stmt)

    total_items = len(unique_items)
    # 5. Ensure there are valid items and quantities
    if total_items == 0 or total_quantity == 0:
        raise HTTPException(
            status_code=404, detail="No sales entries found for this transaction"
        )

    # 6. Fetch the transaction header to update
    header_stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == data.unique_no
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
    # total_discount = header.total_discount_amount or Decimal("0")
    header.total_quantity_in_bill = total_quantity
    header.total_items_in_bill = total_items
    header.total_net_amount = total_net_amount
    header.cgst_amount = total_cgst
    header.sgst_amount = total_sgst
    header.gross_amount = total_gross
    header.time_when_payment_started = current_time
    header.payment = rounded_total_due
    header.rounding = rounding_difference
    header.rounded_discount = total_rounded_discount
    header.roundvalue_post_disc = total_roundvalue_post_disc
    header.actual_tax_amount = total_actual_tax_amount
    header.round_tax_amount = total_round_tax_amount
    header.round_gross_amount = total_round_gross_amount
    header.total_amount = _total_amount
    if not header.mac_id:
        header.mac_id = mac_id
    if not header.employee_code:
        header.employee_code = user_id

    

    # ➜ NEW: recompute and write the authoritative header discount total, 
#        aligned with the validator’s logic (status == "sales")

    # --- NEW: compute discount totals from line items (non-voided) ---
    manual_sum = (
        await db.execute(
            select(
                func.coalesce(
                    func.sum(TransactionSalesEntryPosBilling.item_manual_discount_amount), 0
                )
            ).where(
                TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                TransactionSalesEntryPosBilling.status != "voided",
            )
        )
    ).scalar() or Decimal("0.00")

    system_sum = (
        await db.execute(
            select(
                func.coalesce(
                    func.sum(TransactionSalesEntryPosBilling.item_discount_amount), 0
                )
            ).where(
                TransactionSalesEntryPosBilling.unique_number == data.unique_no,
                TransactionSalesEntryPosBilling.status != "voided",
            )
        )
    ).scalar() or Decimal("0.00")

    total_discount_amount_db = (Decimal(manual_sum) + Decimal(system_sum)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )

    # Write all three so your final TransactionHeader has complete detail
    # header.total_manual_discount_amount = Decimal(manual_sum)
    # header.total_system_discount_amount = Decimal(system_sum)
    header.total_discount_amount = total_discount_amount_db  # <-- authoritative


    await db.commit()
    await db.refresh(header)

    # print(f"[PAYMENT] header discounts → manual={manual_sum} system={system_sum} total={total_discount_amount_db}")
    logger.info(
    "[PAYMENT] header discounts : manual=%s system=%s total=%s",
    manual_sum,
    system_sum,
    total_discount_amount_db,
    )


    # 9. Fetch all payment entries for the transaction
    payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)
    taxes = float(total_cgst) + float(total_sgst)
    total_paid_after = sum(p["payment"] for p in payment_entries)
    remaining_amount = float(
        max(
            Decimal("0.00"),
            header.gross_amount - Decimal(str(total_paid_after)),
        )
    )

    # 10. Return a summary dict for the API response
    print("header updated successfully..")
    return {
        "message": "Start Payment successfully",
        "totals": {
            "sub_total": float(_total_amount),
            "discount": float(total_discount_amount_db),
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


# @router.post("/start-payment/", dependencies=[Depends(check_permissions)])
# async def start_payment(
#     data: UpdatePosHeaderBillingSchema,
#     db: AsyncSession = Depends(get_app_db),
#     request: Request = None,
#     current_user: dict = Depends(get_current_user),
# ):
    
#     """
#     API endpoint to update the POS header billing with calculated totals from sales entries.
#     """

#     try:
#         await validate_and_apply_discounts_at_checkout(
#             db=db,
#             unique_number=data.unique_no,
#             http_request=request,
#         )
#     except HTTPException:
#         raise
#     except Exception as e:
#         raise HTTPException(status_code=500, detail=f"Checkout validation failed: {e}")


#     try:
#         mac_id = request.headers.get("Mac-Id")
#         user_id = current_user.get("user_id")
#         print("mac_id", mac_id)
#         return await calculate_and_update_pos_header_billing(
#             db, data, mac_id=mac_id, user_id=user_id
#         )
#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(
#             status_code=500, detail=f"Error updating POS header billing: {str(e)}"
#         )



@router.post("/start-payment/", dependencies=[Depends(check_permissions)])
async def start_payment(
    data: UpdatePosHeaderBillingSchema,
    # db: AsyncSession = Depends(get_app_db),
    db: AsyncSession = Depends(get_app_db),
    request: Request = None,
    current_user: dict = Depends(get_current_user),
    remove_if_ineligible: bool = False,
):
    """
    Updates POS header billing totals.

    Semantics for `no_discount`:
      • True  → Discounts are NOT being applied due to validation issues and we did NOT auto-remove them
                 (remove_if_ineligible == False). Frontend should show the "Proceed without discounts?" popup.
      • False → All other cases (discounts applied, removed and proceeded, or there were no discounts).
    """

    # ── 1) Validate/apply discounts at checkout ─────────────────────────
    try:
        validation = await validate_and_apply_discounts_at_checkout(
            db=db,
            unique_number=data.unique_no,
            http_request=request,
            remove_if_ineligible=remove_if_ineligible,
        )
    except HTTPException as err:
        # Convert validator's business-rule errors to a 200 response the UI can handle
        detail = err.detail if isinstance(err.detail, dict) else {"message": str(err.detail)}
        return JSONResponse(
            status_code=200,
            content={
                "success": False,
                "phase": "validation",
                "message": detail.get("message", "Validation failed."),
                "reasons": detail.get("reasons", []),
                "no_discount": True,   # cannot apply discounts; UI should offer proceed/back choice
            },
        )
    except Exception as e:
        # Unexpected server/runtime issue → keep as 500
        raise HTTPException(status_code=500, detail=f"Checkout validation failed: {e}")

    # Extract reasons (if any) from validator's success payload
    reasons = []
    if isinstance(validation, dict):
        reasons = validation.get("reasons") or []

    # If there are validation reasons and we did NOT request auto-removal → 200 with no_discount=True
    if reasons and not remove_if_ineligible:
        return JSONResponse(
            status_code=200,
            content={
                "success": False,
                "phase": "validation",
                "message": "Discount cannot be applied to the current cart.",
                "reasons": reasons,
                "no_discount": True,   # tell the UI to show the popup
            },
        )

    # ── 2) Proceed with billing update ──────────────────────────────────
    try:
        mac_id = request.headers.get("Mac-Id")
        user_id = current_user.get("user_id")

        result = await calculate_and_update_pos_header_billing(
            db, data, mac_id=mac_id, user_id=user_id
        )

        # Build success envelope; include a compact validation summary if available
        # payload = {
        #     "success": True,
        #     "phase": "billing",
        #     "message": "POS header billing updated.",
        #     "no_discount": False,  # success path never needs the popup (even if there were no discounts)
        # }
        # if isinstance(validation, dict):
        #     # Echo high-signal fields only (helps UI/telemetry)
        #     v = {k: validation.get(k) for k in ("applied", "removed", "message") if validation.get(k) is not None}
        #     if v:
        #         payload["validation"] = v

        # return JSONResponse(status_code=200, content=payload)
        return result

    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Error updating POS header billing: {str(e)}"
        )


async def validate_and_prepare_payment(
    db,
    unique_no: str,
    tender_id: int,
    tender_name: str,
    payment_amount: Decimal,
    require_offline: bool = False,
    require_online: bool = False,
):
    # Fetch transaction header
    stmt = select(TransactionHeaderPosBilling).where(
        TransactionHeaderPosBilling.transaction_number == unique_no
    )
    result = await db.execute(stmt)
    pos_header_billing = result.scalar_one_or_none()

    if not pos_header_billing:
        raise HTTPException(status_code=404, detail="Transaction not found")

    if pos_header_billing.time_when_payment_ended:
        raise HTTPException(
            status_code=400, detail="Payment already completed for this transaction"
        )

    # Fetch tender info
    if tender_id == -1:
        stmt = select(TenderMaster).where(TenderMaster.tender_name == tender_name)
    else:
        stmt = select(TenderMaster).where(
            and_(
                TenderMaster.tender_id == tender_id,
                TenderMaster.tender_name == tender_name,
            )
        )
    result = await db.execute(stmt)
    tender_master = result.scalar_one_or_none()

    if not tender_master:
        raise HTTPException(status_code=404, detail="Tender not found")

    # ... fetch tender_master ...
    if require_offline and "offline" not in str(tender_master.payment_url).lower():
        raise HTTPException(
            status_code=400,
            detail="This tender type is not supported for offline payment",
        )
    if require_online and "online" not in str(tender_master.payment_url).lower():
        raise HTTPException(
            status_code=400,
            detail="This tender type is not supported for online payment",
        )

    total_due = Decimal(pos_header_billing.gross_amount or 0)
    min_allowed = Decimal(tender_master.min_amount_allowed or 0)
    max_allowed = Decimal(tender_master.max_amount_allowed or 0)

    # Get total payments made so far (exclude change back entries)
    stmt = select(
        func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
    ).where(
        TransactionPaymentEntryPosBilling.unique_number == unique_no,
        TransactionPaymentEntryPosBilling.change_back == False,
        TransactionPaymentEntryPosBilling.status != "voided",
    )
    result = await db.execute(stmt)
    total_paid = result.scalar() or 0
    remaining_amount = total_due - total_paid

    # Validation for min and max amount allowed
    if min_allowed > 0 and payment_amount < min_allowed:
        raise HTTPException(
            status_code=400,
            detail=f"Payment amount must be at least {min_allowed} for {tender_master.tender_name}",
        )

    if max_allowed > 0 and payment_amount > max_allowed:
        raise HTTPException(
            status_code=400,
            detail=f"Payment amount cannot exceed {max_allowed} for {tender_master.tender_name}",
        )

    payment_amount = Decimal(str(payment_amount)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )
    rounded_total_due = Decimal(str(total_due)).quantize(
        Decimal("0.01"), rounding=ROUND_HALF_UP
    )

    # Validation for total due and remaining amount
    if (
        payment_amount > rounded_total_due
        and tender_master.over_tender_allowed == False
    ):
        raise HTTPException(
            status_code=400,
            detail=f"Payment amount cannot exceed total due amount of {round(total_due,2)}",
        )
    if (
        remaining_amount >= 0.5
        and payment_amount > remaining_amount
        and tender_master.over_tender_allowed == False
    ):
        raise HTTPException(
            status_code=400,
            detail=f"Payment amount cannot exceed remaining amount of {round(remaining_amount,2)}",
        )

    # Generate next line number
    stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
        TransactionPaymentEntryPosBilling.unique_number == unique_no
    )
    result = await db.execute(stmt)
    max_line_no = result.scalar()
    next_line_no = (max_line_no or 0) + 1

    return {
        "pos_header_billing": pos_header_billing,
        "tender_master": tender_master,
        "total_due": total_due,
        "min_allowed": min_allowed,
        "max_allowed": max_allowed,
        "total_paid": total_paid,
        "remaining_amount": remaining_amount,
        "next_line_no": next_line_no,
    }


# async def process_payment_entry(
#     db: AsyncSession,
#     data: PaymentRequestSchema,
#     current_user: dict,
#     pos_header_billing,
#     tender_master,
#     next_line_no,
#     payment_amount: Decimal,
#     use_kolkata_tz: bool = False,
#     is_change_back: bool = True,
#     plutus_response=None,
#     meta_data: Dict = None,
#     card_type = None
# ):
#     # print("process payment started")
#     # Set current time
#     if use_kolkata_tz:
#         current_time = datetime.now(pytz.timezone("Asia/Kolkata"))
#     else:
#         current_time = datetime.now()
#     current_time = datetime.now(pytz.timezone("Asia/Kolkata"))
#     payment_amount = Decimal(str(payment_amount)).quantize(
#         Decimal("0.01"), rounding=ROUND_HALF_UP
#     )

#     # Add main payment entry
#     try:
#         issued_unique_no = meta_data["coupon_entry_issued_unique_no"]
#     except:
#         issued_unique_no = None
#     billing_date = await get_billing_date(db)
#     try:
#         git_card_no = meta_data["card_no"]
#         print("gwtting the gift card no", git_card_no)
#     except:
#         git_card_no = None


#     # print(card_type,'================================')
#     result = await db.execute(
#         select(TenderMaster)
#         .where(
#             and_(
#                 TenderMaster.tender_name == card_type,
#                 TenderMaster.payment_url == '/add-payment-online/',
#             )
#         )
        
#     )
#     tender_obj = result.scalars().first()
    
#     if tender_obj:
#         tender_code = tender_obj.tender_id
#         tender_name = tender_obj.tender_name
#         # print("card_type",'-----------------------------', card_type,tender_code)
       
#     else:
#         tender_code = tender_master.tender_id
#         tender_name = tender_master.tender_name
#         # print('without card type','----------------------------------------', tender_code)
#     try:
        
#         is_withdraw_flag = meta_data.get("is_withdraw_gift_card", False)
#         print("is_withdraw_flag", is_withdraw_flag)
#         now = datetime.now().replace(microsecond=0)

#         if is_withdraw_flag:

#             existing_payment = await db.execute(
#                 select(TransactionPaymentEntryPosBilling).where(
#                     TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
#                     TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
#                     TransactionPaymentEntryPosBilling.status != 'voided'
#                 )
#             )
#             payment_entry = existing_payment.scalar_one_or_none()

#             if payment_entry:
#                 payment_entry.payment = Decimal(payment_amount)
#                 payment_entry.time = now.time()
#                 # payment_entry.billing_end_date = now.date()
#                 print("payment entry updated in the cart...")
#             else:
#                 print("inside the this payment entry where issued coupon is mssing")
#                 payment_entry =(
#                     TransactionPaymentEntryPosBilling(
#                         unique_number=data.unique_no,
#                         line_no=next_line_no,
#                         receipt_no=pos_header_billing.receipt_no,
#                         bill_no=pos_header_billing.bill_no,
#                         store_code=pos_header_billing.store_code,
#                         pos_terminal_no=pos_header_billing.pos_terminal_no,
#                         pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#                         billing_end_date=now.date(),
#                         time=now.time(),
#                         employee_code=current_user["user_id"],
#                         tender_code=tender_code,
#                         tender_name=tender_name,
#                         payment=Decimal(payment_amount),
#                         change_back=False,
#                         rounding=0.0,
#                         gift_card_no=git_card_no
#                     )
#                 )
#                 print("payment added to the cart...")
#                 db.add(payment_entry)
#                 await db.commit()
#                 await db.refresh(payment_entry)
#                 print("payment data added using the withdraw.")

        
#     except:
#         is_withdraw_flag = False
#     # advance_voucher_coupon= None
#     # if meta_data:
#     #     advance_voucher_coupon = meta_data.get("coupon_entry_issued_unique_no")
#     if not is_withdraw_flag:
#         print("getting the is withdraw flag empty...")
#         payment_entry = TransactionPaymentEntryPosBilling(
#             unique_number=data.unique_no,
#             line_no=next_line_no,
#             receipt_no=pos_header_billing.receipt_no,
#             bill_no=pos_header_billing.bill_no,
#             store_code=pos_header_billing.store_code,
#             pos_terminal_no=pos_header_billing.pos_terminal_no,
#             pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#             billing_end_date=billing_date.get("billing_date"),
#             time=current_time.time(),
#             employee_code=current_user.get("user_id"),
#             tender_code=tender_code,
#             tender_name=tender_name,
#             payment=payment_amount,
#             change_back=False,
#             rounding=0.0,
#             coupon_unique_number=issued_unique_no if issued_unique_no else None,
#         )

#         db.add(payment_entry)
#         await db.commit()
#         await db.refresh(payment_entry)
#     print(1)
#     payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)
#     total_paid_after = sum(p["payment"] for p in payment_entries)
#     print(2)
#     remaining_amount = float(
#         max(
#             Decimal("0.00"),
#             pos_header_billing.gross_amount - Decimal(str(total_paid_after)),
#         )
#     )
#     print(3)
#     rounding = 0.0
#     if Decimal(str(pos_header_billing.gross_amount)) == Decimal(str(total_paid_after)):
#         rounding = Decimal("0.00")
#         remaining_amount = 0.0
#     else:
#         if remaining_amount < Decimal("0.50"):
#             rounded_gross = Decimal(str(pos_header_billing.gross_amount)).quantize(
#                 Decimal("1"), rounding=ROUND_HALF_UP
#             )
#             rounding_difference = rounded_gross - Decimal(
#                 str(pos_header_billing.gross_amount)
#             )
#             rounding = Decimal(str(rounding_difference)).quantize(
#                 Decimal("0.01"), rounding=ROUND_HALF_UP
#             )
#             remaining_amount = 0.0
#         else:
#             remaining_amount = float(round(remaining_amount, 2))
#     # Update the just-created payment entry with the rounding value
#     print(4)
#     if is_change_back:
#         payment_entry.rounding = 0.0
#     else:
#         payment_entry.rounding = rounding
#     db.add(payment_entry)
#     await db.commit()
#     await db.refresh(payment_entry)

#     # ----------------------- EOD Popup Logic -------------------

#     # 1. Fetch business date, store code, and EOD popup time from StoreMaster
#     print(5)
#     store_result = await db.execute(
#         select(
#             StoreMaster.business_date,
#             StoreMaster.store_code,
#             StoreMaster.eod_popup_time
#         )
#     )
#     store_data = store_result.first()

#     # 2. If no store data or business date is missing, raise an error
#     if not store_data or not store_data.business_date:
#         raise HTTPException(
#             status_code=400,
#             detail="No active business date found in StoreMaster."
#         )

#     # 3. Unpack store details
#     business_date, store_code, eod_popup_time = store_data
#     print(6)
#     sod_eod_status = await check_sod_eod_status(db)
    
#     print(7)
#     response = {
#         "message": "Payment added successfully.",
#         "details": {
#             "sub_total": float(pos_header_billing.total_net_amount),
#             "discount": float(pos_header_billing.total_discount_amount),
#             "net_amount": float(pos_header_billing.total_net_amount),
#             "taxes": float(pos_header_billing.cgst_amount)
#             + float(pos_header_billing.sgst_amount),
#             "total_amount": round(pos_header_billing.gross_amount, 2),
#             "item_count": pos_header_billing.total_items_in_bill,
#             "quantity": pos_header_billing.total_quantity_in_bill,
#             "remaining_amount": round(remaining_amount, 2),
#             "rounding": rounding,
#             "payment_entries": payment_entries,
#         },
#     }

#     if plutus_response is not None:
#         response["details"]["plutus_response"] = plutus_response
    

#     if remaining_amount == 0.0:
#         autocashout_result = await auto_cashout(db, data, current_user, is_change_back)
#         autocashout_result["eodpopuptime"] = sod_eod_status["eod_warning_message"]
#         response["autocashout"] = autocashout_result
#         response["to_print"] = await receipt_block_handler(
#             title="TAX INVOICE",
#             version="ORIGINAL",
#             transaction_no=data.unique_no,
#             db=db,
#         )
#         # response["cash_drawer"] = True
#         response["cash_drawer"] = {"action_type": "Payment Successful"}


#         try:
#             from pos_central.reports import process_checkwise_tenderwise
#             await process_checkwise_tenderwise(data.unique_no, db)
#         except Exception as e:
#             print(f"Error updating checkwise tenderwise: {e}")
#         try:
#             await complete_transaction_tag_log(data.unique_no, db)
#         except Exception as e:
#             print(f"Error updating transaction tag log: {e}")

#     return response


# ============================================================================
# PROCESS PAYMENT ENTRY FUNCTION
# ============================================================================

async def process_payment_entry(
    db: AsyncSession,
    data: PaymentRequestSchema,
    current_user: dict,
    pos_header_billing,
    tender_master,
    next_line_no,
    payment_amount: Decimal,
    background_tasks: BackgroundTasks,
    use_kolkata_tz: bool = False,
    is_change_back: bool = True,
    plutus_response=None,
    meta_data: Dict = None,
    card_type=None
):
    """
    Process payment entry with improved error handling and Decimal safety.
    """
    logger.info(f"[PROCESS_PAYMENT] Starting for unique_no: {data.unique_no}")

    try:
        # Set current time
        if use_kolkata_tz:
            current_time = datetime.now(pytz.timezone("Asia/Kolkata"))
        else:
            current_time = datetime.now()
        current_time = datetime.now(pytz.timezone("Asia/Kolkata"))

        # Decimal safety for payment amount
        payment_amount = Decimal(str(payment_amount)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        logger.debug(f"[PROCESS_PAYMENT] Payment amount: {payment_amount}")

        # Extract metadata safely
        issued_unique_no = None
        git_card_no = None
        print("meta_data", meta_data)
        try:
            if meta_data:
                issued_unique_no = meta_data.get("coupon_entry_issued_unique_no")
                git_card_no = meta_data.get("card_no")
                if git_card_no:
                    logger.debug(f"[PROCESS_PAYMENT] Gift card no: {git_card_no}")
        except Exception as e:
            logger.warning(f"[PROCESS_PAYMENT] Error extracting metadata: {e}")
        print("git_card_no", git_card_no)
        billing_date = await get_billing_date(db)

        # Determine tender code and name based on card_type
        logger.debug(f"[PROCESS_PAYMENT] Looking up tender for card_type: {card_type}")
        result = await db.execute(
            select(TenderMaster)
            .where(
                and_(
                    TenderMaster.tender_name == card_type,
                    TenderMaster.payment_url == '/add-payment-online/',
                )
            )
        )
        tender_obj = result.scalars().first()

        if tender_obj:
            tender_code = tender_obj.tender_id
            tender_name = tender_obj.tender_name
            logger.debug(f"[PROCESS_PAYMENT] Found tender: {tender_name} ({tender_code})")
        else:
            tender_code = tender_master.tender_id
            tender_name = tender_master.tender_name
            logger.debug(f"[PROCESS_PAYMENT] Using default tender: {tender_name} ({tender_code})")

        # Handle withdraw gift card scenario
        is_withdraw_flag = False
        try:
            is_withdraw_flag = meta_data.get("is_withdraw_gift_card", False) if meta_data else False
            logger.debug(f"[PROCESS_PAYMENT] is_withdraw_flag: {is_withdraw_flag}")

            if is_withdraw_flag:
                now = datetime.now().replace(microsecond=0)

                existing_payment = await db.execute(
                    select(TransactionPaymentEntryPosBilling).where(
                        TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
                        TransactionPaymentEntryPosBilling.tender_code == data.tender_id,
                        TransactionPaymentEntryPosBilling.status != 'voided'
                    )
                )
                payment_entry = existing_payment.scalar_one_or_none()

                if payment_entry:
                    print("gc if part")
                    payment_entry.payment = Decimal(str(payment_amount)).quantize(
                        Decimal("0.01"), rounding=ROUND_HALF_UP
                    )
                    payment_entry.time = now.time()
                    logger.info(f"[PROCESS_PAYMENT] Updated existing payment entry for withdraw")
                else:
                    print("gc else part")
                    logger.debug(f"[PROCESS_PAYMENT] Creating new payment entry for withdraw")
                    payment_entry = TransactionPaymentEntryPosBilling(
                        unique_number=data.unique_no,
                        line_no=next_line_no,
                        receipt_no=pos_header_billing.receipt_no,
                        bill_no=pos_header_billing.bill_no,
                        store_code=pos_header_billing.store_code,
                        pos_terminal_no=pos_header_billing.pos_terminal_no,
                        pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
                        billing_end_date=now.date(),
                        time=now.time(),
                        employee_code=current_user["user_id"],
                        tender_code=tender_code,
                        tender_name=tender_name,
                        payment=Decimal(str(payment_amount)).quantize(
                            Decimal("0.01"), rounding=ROUND_HALF_UP
                        ),
                        change_back=False,
                        rounding=Decimal("0.00"),
                        gift_card_no=git_card_no
                    )
                    db.add(payment_entry)
                    await db.commit()
                    await db.refresh(payment_entry)
                    logger.info(f"[PROCESS_PAYMENT] Payment added using withdraw")
        except Exception as e:
            logger.warning(f"[PROCESS_PAYMENT] Withdraw handling failed: {e}")
            is_withdraw_flag = False

        # Create standard payment entry if not withdraw scenario
        if not is_withdraw_flag:
            logger.debug(f"[PROCESS_PAYMENT] Creating standard payment entry")
            payment_entry = TransactionPaymentEntryPosBilling(
                unique_number=data.unique_no,
                line_no=next_line_no,
                receipt_no=pos_header_billing.receipt_no,
                bill_no=pos_header_billing.bill_no,
                store_code=pos_header_billing.store_code,
                pos_terminal_no=pos_header_billing.pos_terminal_no,
                pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
                billing_end_date=billing_date.get("billing_date"),
                time=current_time.time(),
                employee_code=current_user.get("user_id"),
                tender_code=tender_code,
                tender_name=tender_name,
                payment=payment_amount,
                change_back=False,
                rounding=Decimal("0.00"),
                coupon_unique_number=issued_unique_no if issued_unique_no else None,
            )

            db.add(payment_entry)
            await db.commit()
            await db.refresh(payment_entry)
            logger.info(f"[PROCESS_PAYMENT] Standard payment entry created")

        # Calculate totals with Decimal safety
        logger.debug(f"[PROCESS_PAYMENT] Calculating payment totals")
        payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)
        total_paid_after = sum(Decimal(str(p["payment"])) for p in payment_entries)

        gross_amount = Decimal(str(pos_header_billing.gross_amount)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        remaining_amount = max(
            Decimal("0.00"),
            gross_amount - total_paid_after
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

        logger.debug(
            f"[PROCESS_PAYMENT] Total paid: {total_paid_after}, "
            f"Gross: {gross_amount}, Remaining: {remaining_amount}"
        )

        # Calculate rounding with Decimal safety
        rounding = Decimal("0.00")
        if total_paid_after == gross_amount:
            rounding = Decimal("0.00")
            remaining_amount = Decimal("0.00")
        else:
            if remaining_amount < Decimal("0.50"):
                rounded_gross = gross_amount.quantize(
                    Decimal("1"), rounding=ROUND_HALF_UP
                )
                rounding_difference = rounded_gross - gross_amount
                rounding = rounding_difference.quantize(
                    Decimal("0.01"), rounding=ROUND_HALF_UP
                )
                remaining_amount = Decimal("0.00")
                logger.debug(f"[PROCESS_PAYMENT] Applied rounding: {rounding}")

        # Update payment entry with rounding
        if is_change_back:
            payment_entry.rounding = Decimal("0.00")
        else:
            payment_entry.rounding = rounding

        db.add(payment_entry)
        await db.commit()
        await db.refresh(payment_entry)
        logger.debug(f"[PROCESS_PAYMENT] Payment entry updated with rounding")

        # Fetch EOD popup logic
        logger.debug(f"[PROCESS_PAYMENT] Fetching store master data")
        store_result = await db.execute(
            select(
                StoreMaster.business_date,
                StoreMaster.store_code,
                StoreMaster.eod_popup_time
            )
        )
        store_data = store_result.first()

        if not store_data or not store_data.business_date:
            raise HTTPException(
                status_code=400,
                detail="No active business date found in StoreMaster."
            )

        business_date, store_code, eod_popup_time = store_data
        logger.debug(f"[PROCESS_PAYMENT] Business date: {business_date}")

        sod_eod_status = await check_sod_eod_status(db)

        # Build response
        response = {
            "message": "Payment added successfully.",
            "details": {
                "sub_total": float(pos_header_billing.total_net_amount),
                "discount": float(pos_header_billing.total_discount_amount),
                "net_amount": float(pos_header_billing.total_net_amount),
                "taxes": float(pos_header_billing.cgst_amount) + float(pos_header_billing.sgst_amount),
                "total_amount": float(gross_amount),
                "item_count": pos_header_billing.total_items_in_bill,
                "quantity": pos_header_billing.total_quantity_in_bill,
                "remaining_amount": float(remaining_amount),
                "rounding": float(rounding),
                "payment_entries": payment_entries,
            },
        }

        if plutus_response is not None:
            response["details"]["plutus_response"] = plutus_response

        # Handle auto-cashout if fully paid
        if remaining_amount == Decimal("0.00"):
            logger.info(f"[PROCESS_PAYMENT] Payment complete, triggering auto-cashout")
            autocashout_result = await auto_cashout(db, data, current_user, background_tasks, is_change_back)
            autocashout_result["eodpopuptime"] = sod_eod_status["eod_warning_message"]
            response["autocashout"] = autocashout_result
            response["to_print"] = await receipt_block_handler(
                title="TAX INVOICE",
                version="ORIGINAL",
                transaction_no=data.unique_no,
                db=db,
            )
            response["cash_drawer"] = {"action_type": "Payment Successful"}

            # Update reports (non-critical) - run in background
            background_tasks.add_task(
                background_process_checkwise_tenderwise,
                data.unique_no,
                db
            )
            logger.info(f"[PROCESS_PAYMENT] Checkwise tenderwise queued for background processing")

            try:
                await complete_transaction_tag_log(data.unique_no, db)
                logger.info(f"[PROCESS_PAYMENT] Transaction tag log completed")
            except Exception as e:
                logger.error(f"[PROCESS_PAYMENT] Error updating transaction tag log: {e}")

        logger.info(f"[PROCESS_PAYMENT] Successfully completed for {data.unique_no}")
        return response

    except asyncio.CancelledError:
        logger.warning(f"[PROCESS_PAYMENT] Task cancelled for {data.unique_no}")
        raise
    except Exception as e:
        logger.error(
            f"[PROCESS_PAYMENT] Unexpected error for {data.unique_no}: {type(e).__name__} - {str(e)}",
            exc_info=True
        )
        raise

# @router.post("/add-payment/", dependencies=[Depends(check_permissions)])
# async def add_payment(
#     data: PaymentRequestSchema,
#     # db: AsyncSession = Depends(get_app_db),
#     db: AsyncSession = Depends(get_app_db_no_mars),
#     current_user: dict = Depends(get_current_user),
# ):
#     try:
#         payment_amount = Decimal(str(data.payment_amount))
#         result = await validate_and_prepare_payment(
#             db,
#             data.unique_no,
#             data.tender_id,
#             data.tender_name,
#             payment_amount,
#             require_offline=True,
#         )
#         pos_header_billing = result["pos_header_billing"]
#         tender_master = result["tender_master"]
#         next_line_no = result["next_line_no"]

#         return await process_payment_entry(
#             db,
#             data,
#             current_user,
#             pos_header_billing,
#             tender_master,
#             next_line_no,
#             payment_amount,
#             is_change_back=False,
#         )

#     except Exception as e:
#         await db.rollback()
#         raise HTTPException(status_code=500, detail=str(e))

@router.post("/add-payment/", dependencies=[Depends(check_permissions)])
async def add_payment(
    data: PaymentRequestSchema,
    background_tasks: BackgroundTasks,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Add payment with proper error handling and logging.
    """
    logger.info(f"[ADD_PAYMENT] Request received for unique_no: {data.unique_no}")
    
    try:
        # Step 1: Validate payment amount
        try:
            payment_amount = Decimal(str(data.payment_amount))
            logger.debug(f"[ADD_PAYMENT] Payment amount: {payment_amount}")
        except (ValueError, TypeError, ArithmeticError) as e:
            logger.error(f"[ADD_PAYMENT] Invalid payment amount: {data.payment_amount}")
            raise HTTPException(
                status_code=400,
                detail=f"Invalid payment amount: {data.payment_amount}"
            ) from e
        
        # Step 2: Validate and prepare payment
        logger.debug(f"[ADD_PAYMENT] Validating payment for {data.unique_no}")
        try:
            result = await validate_and_prepare_payment(
                db,
                data.unique_no,
                data.tender_id,
                data.tender_name,
                payment_amount,
                require_offline=True,
            )
        except HTTPException:
            # Re-raise HTTPExceptions as-is
            raise
        except Exception as e:
            logger.error(
                f"[ADD_PAYMENT] Validation failed for {data.unique_no}: "
                f"{type(e).__name__}: {str(e)}",
                exc_info=True
            )
            await db.rollback()
            raise HTTPException(
                status_code=400,
                detail=f"Payment validation failed: {str(e)}"
            ) from e
        
        pos_header_billing = result["pos_header_billing"]
        tender_master = result["tender_master"]
        next_line_no = result["next_line_no"]
        
        logger.info(
            f"[ADD_PAYMENT] Validation successful for {data.unique_no}, "
            f"processing payment entry (line_no: {next_line_no})"
        )
        
        # Step 3: Process payment entry (let exceptions propagate)
        try:
            response = await process_payment_entry(
                db,
                data,
                current_user,
                pos_header_billing,
                tender_master,
                next_line_no,
                payment_amount,
                background_tasks,
                is_change_back=False,
            )
            
            logger.info(f"[ADD_PAYMENT] Success for {data.unique_no}")
            return response
            
        except HTTPException:
            # Re-raise HTTPExceptions with their original status codes
            raise
            
        except asyncio.CancelledError:
            # Handle cancellation during shutdown
            logger.warning(f"[ADD_PAYMENT] Request cancelled for {data.unique_no}")
            await db.rollback()
            raise HTTPException(
                status_code=503,
                detail="Request cancelled - server is shutting down"
            )
            
        except DB_RETRY_EXCEPTIONS as db_error:
            # Database-specific errors
            logger.error(
                f"[ADD_PAYMENT] Database error for {data.unique_no}: "
                f"{type(db_error).__name__}: {str(db_error)}",
                exc_info=True
            )
            await db.rollback()
            
            # Provide more specific error messages
            error_msg = str(db_error).lower()
            if "deadlock" in error_msg:
                detail = "Database deadlock detected. Please retry the payment."
            elif "timeout" in error_msg:
                detail = "Database operation timed out. Please retry the payment."
            elif "connection" in error_msg or "broken" in error_msg:
                detail = "Database connection lost. Please retry the payment."
            else:
                detail = f"Database error: {str(db_error)}"
            
            raise HTTPException(status_code=500, detail=detail) from db_error
            
        except Exception as e:
            # Catch-all for unexpected errors - log full details
            logger.critical(
                f"[ADD_PAYMENT] UNEXPECTED ERROR for {data.unique_no}: "
                f"{type(e).__name__}: {str(e)}",
                exc_info=True,  # Full stack trace in logs
                extra={
                    "unique_no": data.unique_no,
                    "tender_id": data.tender_id,
                    "payment_amount": str(payment_amount),
                    "user_id": current_user.get("user_id"),
                }
            )
            await db.rollback()
            
            # Return detailed error to help debugging
            raise HTTPException(
                status_code=500,
                detail={
                    "error": f"{type(e).__name__}: {str(e)}",
                    "unique_no": data.unique_no,
                    "hint": "Check server logs for full stack trace"
                }
            ) from e
    
    except HTTPException:
        # Pass through HTTPExceptions without wrapping
        raise
    
    except Exception as e:
        # Ultimate safety net (should rarely hit this)
        logger.critical(
            f"[ADD_PAYMENT] CRITICAL ERROR - Outer exception handler triggered: "
            f"{type(e).__name__}: {str(e)}",
            exc_info=True
        )
        # Don't rollback here - already done in inner handlers
        raise HTTPException(
            status_code=500,
            detail=f"Critical error: {type(e).__name__}: {str(e)}"
        ) from e


@router.post("/add-payment-offline/", dependencies=[Depends(check_permissions)])
async def add_payment_offline(
    data: PaymentRequestSchema,
    request: Request,
    background_tasks: BackgroundTasks,
    # db: AsyncSession = Depends(get_app_db),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user)
):
    try:
        payment_amount = Decimal(str(data.payment_amount))
        if payment_amount <= 0:
            raise HTTPException(
                status_code=400, detail="Payment amount must be greater than 0"
            )

        result = await validate_and_prepare_payment(
            db,
            data.unique_no,
            data.tender_id,
            data.tender_name,
            payment_amount,
            require_offline=True,
        )
        pos_header_billing = result["pos_header_billing"]
        tender_master = result["tender_master"]
        next_line_no = result["next_line_no"]
        # print("tender_master",tender_master.tender_name)

        response = await process_payment_entry(
            db,
            data,
            current_user,
            pos_header_billing,
            tender_master,
            next_line_no,
            payment_amount,
            background_tasks,
            is_change_back=False,
        )

        manager_token = request.headers.get("x-manager-token")
        if manager_token:
            # 🔹 Call your existing manager user function
            manager_user = await get_manager_user(manager_token)

            extra_msg = (
                f"Tender Name:- {data.tender_name}, "
                f"Tender Id:- {data.tender_id}, "
                f"Amount:- {payment_amount}"
            )
            store_details = await get_billing_date(db)
            await log_manager_action(
                db=db,
                manager_code=manager_user["user_id"],
                manager_name=await get_manager_name(db, manager_user["user_id"]),
                store_code=store_details.get("store_code"),
                unique_number=data.unique_no,
                extra_actions={"Payment Added": extra_msg},
            )

        return response
    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/add-payment-online/")
async def add_payment_online(
    data: AddPaymentOnlineRequest,
    background_tasks: BackgroundTasks,
    # db: AsyncSession = Depends(get_app_db),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    print("========== START: add_payment_online ==========")
    try:
        print(f"Incoming request data: {data}")

        result = data.plutus_response
        print(f"Raw Plutus response: {result}")

        # Parse CSV string to JSON object
        values = [v.strip() for v in str(result).split(",")]
        print(f"Split values from CSV: {values}")

        plutus = {
            FIELD_NAMES[i]: (
                values[i].strip('"')
                if i < len(values) and values[i] is not None
                else None
            )
            for i in range(len(FIELD_NAMES))
        }
        print(f"Parsed Plutus dict: {plutus}")

        # Validate host response
        if plutus.get("host_response") != "APPROVED":
            print(f"Transaction not approved: {plutus.get('host_response')}")
            raise HTTPException(
                status_code=500,
                detail=f"Transaction failed: {plutus.get('remark', 'Unknown error')}",
            )

        # Step 0: Fetch latest line_no
        print(f"Fetching latest line_no for unique_no: {data.unique_no}")
        entry_result = await db.execute(
            select(TransactionPaymentEntryPosBilling)
            .where(TransactionPaymentEntryPosBilling.unique_number == data.unique_no)
            .order_by(TransactionPaymentEntryPosBilling.line_no.desc())
            .limit(1)
        )
        last_entry = entry_result.scalar_one_or_none()
        print(f"Last payment entry found: {last_entry}")

        if last_entry and last_entry.line_no:
            next_line_no = str(int(last_entry.line_no) + 1)
        else:
            next_line_no = "1"
        print(f"Next line number determined: {next_line_no}")

        # Step 1: Insert PlutusTransactionResponse
        print("Creating PlutusTransactionResponse record...")
        plutus_response = PlutusTransactionResponse(
            tracking_id=plutus.get("tracking_id"),
            line_no=next_line_no,
            approval_code=plutus.get("approval_code"),
            host_response=plutus.get("host_response"),
            card_number=plutus.get("card_number"),
            expiration_date=plutus.get("expiration_date"),
            cardholder_name=plutus.get("cardholder_name"),
            card_type=plutus.get("card_type"),
            invoice_number=(
                int(plutus.get("invoice_number"))
                if plutus.get("invoice_number")
                else None
            ),
            batch_number=(
                int(plutus.get("batch_number")) if plutus.get("batch_number") else None
            ),
            terminal_id=plutus.get("terminal_id"),
            loyalty_points_awarded=(
                int(plutus.get("loyalty_points_awarded"))
                if plutus.get("loyalty_points_awarded")
                else None
            ),
            remark=plutus.get("remark"),
            transaction_acquirer_name=plutus.get("transaction_acquirer_name"),
            merchant_id=plutus.get("merchant_id"),
            retrieval_reference_number=plutus.get("retrieval_reference_number"),
            card_entry_mode=(
                int(plutus.get("card_entry_mode"))
                if plutus.get("card_entry_mode")
                else None
            ),
            print_cardholder_name=plutus.get("print_cardholder_name_on_receipt"),
            merchant_name=plutus.get("merchant_name"),
            merchant_address=plutus.get("merchant_address"),
            merchant_city=plutus.get("merchant_city"),
            plutus_version=plutus.get("plutus_version"),
            acquiring_bank_code=(
                int(plutus.get("acquiring_bank_code"))
                if plutus.get("acquiring_bank_code")
                else None
            ),
            reward_redeemed_amount=(
                int(plutus.get("reward_redeemed_amount"))
                if plutus.get("reward_redeemed_amount")
                else None
            ),
            reward_redeemed_points=(
                float(plutus.get("reward_redeemed_points"))
                if plutus.get("reward_redeemed_points")
                else None
            ),
            reward_balance_amount=plutus.get("reward_balance_amount"),
            reward_balance_points=(
                float(plutus.get("reward_balance_points"))
                if plutus.get("reward_balance_points")
                else None
            ),
            charge_slip_print_data=plutus.get("charge_slip_print_data"),
            rfu1_coupon_code_loyalty_card_number=plutus.get(
                "rfu1_coupon_code_loyalty_card_number"
            ),
            amount_processed_successfully=plutus.get("amount_processed_successfully"),
            rfu3=plutus.get("rfu3"),
            settlement_summary=plutus.get("settlement_summary"),
            date_of_transaction=plutus.get("date_of_transaction"),
            time_of_transaction=plutus.get("time_of_transaction"),
            pinelabs_client_id=plutus.get("pinelabs_client_id"),
            pinelabs_batch_id=plutus.get("pinelabs_batch_id"),
            pinelabs_roc=plutus.get("pinelabs_roc"),
        )

        db.add(plutus_response)
        await db.commit()
        await db.refresh(plutus_response)
        print(f"Inserted PlutusTransactionResponse ID: {plutus_response}")

        # Step 2: Validate and prepare payment
        print("Validating and preparing payment...")
        result = await validate_and_prepare_payment(
            db,
            data.unique_no,
            data.tender_id,
            data.tender_name,
            data.payment_amount,
            require_online=True,
        )

        pos_header_billing = result["pos_header_billing"]
        tender_master = result["tender_master"]
        next_line_no = result["next_line_no"]
        print(f"Validation complete. Next line no: {next_line_no}")
        print(f"POS Header Billing: {pos_header_billing}")
        print(f"Tender Master: {tender_master}")

        # Step 3: Process payment entry
        print("Processing payment entry...")
        response = await process_payment_entry(
            db,
            data,
            current_user,
            pos_header_billing,
            tender_master,
            next_line_no,
            data.payment_amount,
            background_tasks,
            plutus_response=plutus_response,
            is_change_back=False,
            card_type=plutus.get("card_type") or plutus.get("transaction_acquirer_name"),
        )
        print("Payment entry processed successfully.")
        print("========== END: add_payment_online ==========")
        return response

    except HTTPException as e:
        print(f"HTTPException occurred: {e.detail}")
        raise
    except Exception as e:
        print(f"Unexpected error: {str(e)}")
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")

async def send_order_message(unique_number: str, message_type: str, db: AsyncSession):
    """
    Sends order-related messages (Order confirm, Order Ready, Order Delay)
    using the ChannelWiseYumLambda config and logs the response in LambdaLogs.
    """

    integration_logger.info(
        f"[START] send_order_message called for unique_number={unique_number}, message_type={message_type}"
    )

    # Step 1: Get transaction details
    header_result = await db.execute(
        select(TransactionHeader).where(TransactionHeader.transaction_number == unique_number)
    )
    transaction = header_result.scalar_one_or_none()

    if not transaction:
        msg = f"Transaction not found for unique_number={unique_number}"
        integration_logger.error(msg)
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=msg)

    integration_logger.info(
        f"Fetched transaction for store_code={transaction.store_code}, channel={transaction.channel}"
    )

    # Step 2: Check Channel + Type in ChannelWiseYumLambda
    config_result = await db.execute(
        select(ChannelWiseYumLambda).where(
            ChannelWiseYumLambda.type == message_type,
            ChannelWiseYumLambda.channel == transaction.channel,
        )
    )
    config = config_result.scalar_one_or_none()
    if not config:
        msg = f"Skipped — Config not found for channel={transaction.channel}, type={message_type}"
        integration_logger.warning(msg)
        return {"status_code": status.HTTP_200_OK, "response": msg}

    # Step 3: Fetch invoice URL safely
    ebill_result = await db.execute(
        select(LambdaEbill).where(LambdaEbill.unique_number == unique_number)
    )
    ebill = ebill_result.scalar_one_or_none()
    invoice_url = ebill.bill_url.strip() if ebill and ebill.bill_url else None

    if not invoice_url:
        integration_logger.warning(f"Skipped — No invoice URL for unique_number={unique_number}")
        return {
            "status_code": status.HTTP_200_OK,
            "response": "Skipped: No invoice URL",
        }

    # Step 4: Get store details
    store_result = await db.execute(
        select(StoreMaster).where(StoreMaster.store_code == transaction.store_code)
    )
    store = store_result.scalar_one_or_none()
    if not store:
        msg = f"Store not found for store_code={transaction.store_code}"
        integration_logger.error(msg)
        raise HTTPException(status_code=status.HTTP_404_NOT_FOUND, detail=msg)

    # Step 5: Parse headers
    headers = {}
    if config.header:
        try:
            matches = re.findall(r"--header\s+'([^:]+):\s?([^']+)'", config.header)
            headers = {k.strip(): v.strip() for k, v in matches}
        except Exception as e:
            msg = f"Error parsing headers for unique_number={unique_number}: {str(e)}"
            integration_logger.error(msg)
            raise HTTPException(status_code=status.HTTP_500_INTERNAL_SERVER_ERROR, detail=msg)

    # Step 6: Prepare phone number safely
    phone_number = transaction.mobile_number
    integration_logger.debug(f"Fetched mobile_number={phone_number} for unique_number={unique_number}")

    if not phone_number or not str(phone_number).strip():
        integration_logger.warning(f"Skipped — No mobile number for unique_number={unique_number}")
        return {"status_code": status.HTTP_200_OK, "response": "Skipped: No mobile number"}

    phone_number = str(phone_number).strip()

    # Decrypt the phone number if encrypted
    try:
        phone_number = decrypt_data(phone_number)
    except Exception as e:
        integration_logger.error(f"Error decrypting phone number for {unique_number}: {e}")

    phone_number = str(phone_number).strip()
    if phone_number.startswith("0"):
        phone_number = phone_number[1:]
    if len(phone_number) == 10:
        phone_number = "91" + phone_number

    # Step 7: Calculate orderminutes
    display_result = await db.execute(
        select(TransactionHeaderDisplay).where(
            TransactionHeaderDisplay.unique_number == unique_number
        )
    )
    display = display_result.scalar_one_or_none()
    orderminutes = None

    if (
        message_type == "Order Ready"
        and display
        and display.billing_end_time
        and display.presenter_bump_time
    ):
        try:
            # Parse Billing End Time
            if isinstance(display.billing_end_time, datetime):
                billing_dt = display.billing_end_time.replace(tzinfo=None)
            elif isinstance(display.billing_end_time, time):
                billing_dt = display.billing_end_time
            else:
                billing_dt = datetime.strptime(
                    display.billing_end_time.split(".")[0], "%H:%M:%S"
                ).time()

            # Parse Bump Time
            if isinstance(display.presenter_bump_time, datetime):
                bump_dt = display.presenter_bump_time.replace(tzinfo=None)
            else:
                bump_dt = datetime.strptime(
                    display.presenter_bump_time.split(".")[0],
                    "%Y-%m-%d %H:%M:%S",
                )

            if isinstance(billing_dt, time):
                billing_dt = datetime.combine(bump_dt.date(), billing_dt)

            diff = bump_dt - billing_dt
            total_seconds = diff.total_seconds()
            minutes, seconds = divmod(int(total_seconds), 60)
            orderminutes = f"{minutes}:{seconds:02d}"

            sos_seconds = store.sos_seconds or 0
            if total_seconds > sos_seconds:
                message_type = "Order Delay"

            integration_logger.info(
                f"Order timing calculated for unique_number={unique_number}: {orderminutes}, final message_type={message_type}"
            )
        except Exception as e:
            integration_logger.error(
                f"Error calculating orderminutes for unique_number={unique_number}: {e}"
            )

    # Step 8: Prepare payload
    final_url = f"{config.url}{phone_number}"
    store_name = store.store_name
    storename = store.champs_code
    bill_no = transaction.bill_no

    payload_map = {
        "Order confirm": {
            "msg_type": "order_confirm_di_ta_tezty_express",
            "checknum": bill_no,
            "order_type": transaction.channel,
            "invoice_url": invoice_url,
            "customer_mobile": phone_number,
        },
        "Order Ready": {
            "msg_type": "pickup_order_ready",
            "orderminutes": orderminutes or "0:00",
            "pickupreceipt": invoice_url,
        },
        "Order Delay": {
            "msg_type": "pickup_order_delay",
            "orderminutes": orderminutes or "0:00",
            "pickupreceipt": invoice_url,
        },
    }

    if message_type not in payload_map:
        msg = f"Unsupported message_type={message_type}"
        integration_logger.error(msg)
        raise HTTPException(status_code=status.HTTP_400_BAD_REQUEST, detail=msg)

    payload = {
        "personData": {
            "customAttributes": {
                "kfc_storename": store_name,
                "storetype": "Sapphire",
                "storename": storename,
                **payload_map[message_type],
            },
            "contactInformation": {"phone": [{"number": phone_number}]},
        }
    }

    integration_logger.info(
        f"Prepared payload for {unique_number}: {message_type}, URL={final_url}"
    )

    # Step 9: Send request (with fail-safe logging)
    response = None
    response_data = None
    operation_id = None
    error_message = None
    status_code_value = None

    try:
        async with httpx.AsyncClient() as client:
            response = await client.post(final_url, headers=headers, json=payload)
        status_code_value = response.status_code

        if response.is_error:
            error_message = f"API error {response.status_code}: {response.text}"
            integration_logger.error(f"Yum API failed for unique_number={unique_number}: {error_message}")
        else:
            try:
                response_data = response.json()
                operation_id = response_data.get("message", {}).get("operationId")
            except ValueError:
                response_data = response.text

        integration_logger.info(
            f"Yum API response for unique_number={unique_number}: status={status_code_value}"
        )

    except httpx.RequestError as e:
        error_message = f"HTTPX RequestError: {str(e)}"
        integration_logger.error(f"Request failed for unique_number={unique_number}: {error_message}")
        status_code_value = 500

    # Step 10: Always insert LambdaLogs entry
    try:
        encrypted_phone = encrypt_data(phone_number)
        log = LambdaLogs(
            channel=transaction.channel,
            type=message_type,
            url=final_url,
            header=config.header,
            phone_no=encrypted_phone,
            ebill=invoice_url,
            response=operation_id or error_message or str(response_data),
            store_code=transaction.store_code,
        )
        db.add(log)
        await db.commit()

        integration_logger.info(
            f"Inserted LambdaLogs entry for unique_number={unique_number}, "
            f"status={status_code_value}, success={bool(operation_id)}"
        )
    except Exception as log_error:
        integration_logger.error(
            f"Failed to insert LambdaLogs for unique_number={unique_number}: {log_error}"
        )

    # Step 11: Final response or raise on error
    if error_message:
        raise HTTPException(
            status_code=status_code_value or status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=error_message,
        )

    integration_logger.info(
        f"[END] send_order_message completed for unique_number={unique_number}, status={status_code_value}"
    )

    return {"status_code": status_code_value, "response": response_data}


# ============================================================================
# BACKGROUND TASK WRAPPER FUNCTIONS
# ============================================================================

async def background_send_order_message(unique_number: str, message_type: str, db: AsyncSession):
    """
    Background task wrapper for send_order_message.
    Runs in background without blocking the main payment flow.
    """
    try:
        logger.info(f"[BACKGROUND] Starting send_order_message for {unique_number}")
        result = await send_order_message(unique_number, message_type, db)
        logger.info(f"[BACKGROUND] Completed send_order_message for {unique_number}: {result}")
    except Exception as e:
        logger.error(f"[BACKGROUND] Error in send_order_message for {unique_number}: {e}")


async def background_process_checkwise_tenderwise(unique_number: str, db: AsyncSession):
    """
    Background task wrapper for process_checkwise_tenderwise.
    Runs in background without blocking the main payment flow.
    """
    try:
        logger.info(f"[BACKGROUND] Starting process_checkwise_tenderwise for {unique_number}")
        from pos_central.reports import process_checkwise_tenderwise
        await process_checkwise_tenderwise(unique_number, db)
        logger.info(f"[BACKGROUND] Completed process_checkwise_tenderwise for {unique_number}")
    except Exception as e:
        logger.error(f"[BACKGROUND] Error in process_checkwise_tenderwise for {unique_number}: {e}")


# ============================================================================
# AUTO CASHOUT FUNCTION
# ============================================================================

async def auto_cashout(
    db: AsyncSession,
    data: PaymentRequestSchema,
    current_user: dict,
    background_tasks: BackgroundTasks,
    is_change_back: bool = True,
):
    """
    Auto-cashout with improved error handling and Decimal safety.
    """
    logger.info(f"[AUTO_CASHOUT] Starting for unique_no: {data.unique_no}")

    try:
        unique_no = data.unique_no
        config = await get_store_config(db)
        billing_date = await get_billing_date(db)

        # Fetch Transaction Header
        logger.debug(f"[AUTO_CASHOUT] Fetching transaction header")
        stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
        result = await db.execute(stmt)
        pos_header_billing = result.scalar_one_or_none()
        if not pos_header_billing:
            raise HTTPException(status_code=404, detail="Transaction not found")

        # Ensure operator/device fields are populated
        await ensure_header_operator_fields(db, pos_header_billing, current_user)

        # Fetch Total Cash Paid (Decimal safety)
        logger.debug(f"[AUTO_CASHOUT] Calculating cash total")
        total_cash_stmt = select(
            func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
        ).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_no,
            TransactionPaymentEntryPosBilling.change_back == False,
            TransactionPaymentEntryPosBilling.status != "voided",
            TransactionPaymentEntryPosBilling.tender_name == "Cash",
        )

        result = await db.execute(total_cash_stmt)
        total_cash_paid_raw = result.scalar() or 0
        total_cash_paid = Decimal(str(total_cash_paid_raw)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        logger.debug(f"[AUTO_CASHOUT] Total cash paid: {total_cash_paid}")

        # Fetch Active Till
        logger.debug(f"[AUTO_CASHOUT] Fetching active till")
        mac_id = current_user.get("mac_id")
        stmt = select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == current_user.get("user_id"),
            TillStatus.till_assign_status == True,
        )
        result = await db.execute(stmt)
        till = result.scalar_one_or_none()
        if not till:
            raise HTTPException(
                status_code=404, detail="No active till found for this user"
            )

        # Fetch Total Paid (Decimal safety)
        logger.debug(f"[AUTO_CASHOUT] Calculating total paid")
        stmt = select(
            func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
        ).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_no,
            TransactionPaymentEntryPosBilling.change_back == False,
            TransactionPaymentEntryPosBilling.status != "voided",
        )
        result = await db.execute(stmt)
        total_paid_raw = result.scalar() or 0
        total_paid = Decimal(str(total_paid_raw)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        total_due = Decimal(str(pos_header_billing.gross_amount)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        logger.debug(
            f"[AUTO_CASHOUT] Total paid: {total_paid}, Total due: {total_due}"
        )

        # Calculate Change Back and Rounding (Decimal safety)
        rounded_total = total_due.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        change_back = total_paid - rounded_total

        if Decimal("0") < change_back <= Decimal("0.5"):
            rounded_change_back = Decimal("0.0")
        else:
            rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)

        logger.debug(
            f"[AUTO_CASHOUT] Change back: {change_back}, "
            f"Rounded change: {rounded_change_back}"
        )

        # Calculate Net Cash to Add in Till (Decimal safety)
        till_amount = Decimal(str(till.till_amount)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        new_till_amount = till_amount + total_cash_paid - rounded_change_back

        max_till_amount = Decimal(str(config["max_till_amount"])).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        cash_pull = new_till_amount > max_till_amount

        logger.debug(
            f"[AUTO_CASHOUT] New till amount: {new_till_amount}, "
            f"Max: {max_till_amount}, Cash pull: {cash_pull}"
        )

        # Add Change Back Entry if needed
        entries_to_add = []
        stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_no
        )
        result = await db.execute(stmt)
        next_line_no = (result.scalar() or 0) + 1
        current_time = datetime.now().replace(microsecond=0)

        if not is_change_back:
            if rounded_change_back >= Decimal("0.5"):
                logger.debug(f"[AUTO_CASHOUT] Adding cash change back entry")
                entries_to_add.append(
                    TransactionPaymentEntryPosBilling(
                        unique_number=unique_no,
                        line_no=next_line_no,
                        receipt_no=pos_header_billing.receipt_no,
                        bill_no=pos_header_billing.bill_no,
                        store_code=pos_header_billing.store_code,
                        pos_terminal_no=pos_header_billing.pos_terminal_no,
                        pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
                        billing_end_date=billing_date.get("billing_date"),
                        time=current_time.time(),
                        employee_code=current_user.get("user_id"),
                        tender_code=1,
                        tender_name="Cash",
                        payment=-rounded_change_back,
                        change_back=True,
                        rounding=Decimal("0.0"),
                    )
                )
        else:
            if rounded_change_back >= Decimal("0.5"):
                logger.debug(f"[AUTO_CASHOUT] Looking up forfeit tender")
                stmt_main = select(TenderMaster).where(
                    TenderMaster.tender_id == data.tender_id,
                    TenderMaster.tender_name == data.tender_name,
                )
                result_main = await db.execute(stmt_main)
                main_tender = result_main.scalar_one_or_none()

                forfeit_tender = None
                if main_tender and main_tender.forfeit:
                    stmt_forfeit = select(TenderMaster).where(
                        TenderMaster.tender_id == int(main_tender.forfeit)
                    )
                    result_forfeit = await db.execute(stmt_forfeit)
                    forfeit_tender = result_forfeit.scalar_one_or_none()

                    if forfeit_tender:
                        logger.debug(f"[AUTO_CASHOUT] Adding forfeit change back entry")
                        entries_to_add.append(
                            TransactionPaymentEntryPosBilling(
                                unique_number=unique_no,
                                line_no=next_line_no,
                                receipt_no=pos_header_billing.receipt_no,
                                bill_no=pos_header_billing.bill_no,
                                store_code=pos_header_billing.store_code,
                                pos_terminal_no=pos_header_billing.pos_terminal_no,
                                pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
                                billing_end_date=billing_date.get("billing_date"),
                                time=current_time.time(),
                                employee_code=current_user.get("user_id"),
                                tender_code=forfeit_tender.tender_id,
                                tender_name=forfeit_tender.tender_name,
                                payment=-change_back,
                                change_back=False,
                                rounding=Decimal("0.0"),
                            )
                        )

        # Update Till Amount and Header Time
        till.till_amount = new_till_amount
        db.add(till)
        pos_header_billing.time_when_payment_ended = datetime.now().strftime("%H:%M:%S")
        db.add(pos_header_billing)

        if entries_to_add:
            db.add_all(entries_to_add)
            logger.info(f"[AUTO_CASHOUT] Added {len(entries_to_add)} change back entries")

        await db.flush()

        # Check till_open_flag
        logger.debug(f"[AUTO_CASHOUT] Checking till_open_flag")
        stmt = (
            select(
                TransactionPaymentEntryPosBilling,
                TenderMaster.till_open.label("till_open_flag")
            )
            .join(
                TenderMaster,
                TransactionPaymentEntryPosBilling.tender_code == TenderMaster.tender_id,
                isouter=True
            )
            .where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no,
                TransactionPaymentEntryPosBilling.status != 'voided'
            )
        )
        result = await db.execute(stmt)
        rows = result.all()
        till_open_flag = any(till_open is True for _, till_open in rows)
        logger.debug(f"[AUTO_CASHOUT] till_open_flag: {till_open_flag}")

        # Close payment
        logger.info(f"[AUTO_CASHOUT] Calling close_payment")
        try:
            result = await close_payment(
                db, unique_no, current_user["short_code"], background_tasks, is_change_back
            )
            if result != "SUCCESS":
                raise HTTPException(status_code=500, detail="Failed to close payment")

            message = "Payment closed successfully."
            logger.info(f"[AUTO_CASHOUT] Payment closed successfully")

            # Send order message (non-critical) - run in background
            background_tasks.add_task(
                background_send_order_message,
                unique_no,
                'Order confirm',
                db
            )
            logger.info(f"[AUTO_CASHOUT] Order message queued for background processing")

        except Exception as sp_error:
            logger.error(f"[AUTO_CASHOUT] Payment finalization error: {sp_error}", exc_info=True)
            await db.rollback()
            raise HTTPException(
                status_code=500,
                detail=f"Payment finalization error. {str(sp_error)}",
            )

        logger.info(f"[AUTO_CASHOUT] Successfully completed for {unique_no}")
        return {
            "message": message,
            "change_returned": (
                float(rounded_change_back)
                if rounded_change_back > Decimal("0") and not is_change_back
                else 0.0
            ),
            "item_count": pos_header_billing.total_items_in_bill,
            "quantity": pos_header_billing.total_quantity_in_bill,
            "till_amount": float(new_till_amount),
            "cash_pull": cash_pull,
            "max_till_amount": float(max_till_amount),
            "till_open_flag": till_open_flag
        }

    except asyncio.CancelledError:
        logger.warning(f"[AUTO_CASHOUT] Task cancelled for {data.unique_no}")
        raise
    except Exception as e:
        logger.error(
            f"[AUTO_CASHOUT] Unexpected error for {data.unique_no}: {type(e).__name__} - {str(e)}",
            exc_info=True
        )
        raise

# async def auto_cashout(
#     db: AsyncSession,
#     data: PaymentRequestSchema,
#     current_user: dict,
#     is_change_back: bool = True,
# ):
#     print("auto cashout started")
#     # Fetch config if not provided
#     unique_no = data.unique_no
#     config = await get_store_config(db)

#     billing_date = await get_billing_date(db)
#     # Fetch Transaction Header
#     stmt = select(TransactionHeaderPosBilling).where(
#         TransactionHeaderPosBilling.transaction_number == unique_no
#     )
#     result = await db.execute(stmt)
#     pos_header_billing = result.scalar_one_or_none()
#     if not pos_header_billing:
#         raise HTTPException(status_code=404, detail="Transaction not found")
    
#     # NEW: ensure operator/device fields are populated from current_user if NULL
#     await ensure_header_operator_fields(db, pos_header_billing, current_user)

#     # Fetch Total Paid for 'Cash' only (Exclude Change Back and Voided)
#     total_cash = select(
#         func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#     ).where(
#         TransactionPaymentEntryPosBilling.unique_number == unique_no,
#         TransactionPaymentEntryPosBilling.change_back == False,
#         TransactionPaymentEntryPosBilling.status != "voided",
#         TransactionPaymentEntryPosBilling.tender_name == "Cash",
#     )

#     result = await db.execute(total_cash)
#     total_cash_paid = Decimal(result.scalar() or 0)

#     # Fetch Active Till
#     mac_id = current_user.get("mac_id")
#     stmt = select(TillStatus).where(
#         TillStatus.till_device_id == mac_id,
#         TillStatus.active_user_id == current_user.get("user_id"),
#         TillStatus.till_assign_status == True,
#     )
#     result = await db.execute(stmt)
#     till = result.scalar_one_or_none()
#     if not till:
#         raise HTTPException(
#             status_code=404, detail="No active till found for this user"
#         )

#     # Fetch Total Paid (Exclude Change Back)
#     stmt = select(
#         func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
#     ).where(
#         TransactionPaymentEntryPosBilling.unique_number == unique_no,
#         TransactionPaymentEntryPosBilling.change_back == False,
#         TransactionPaymentEntryPosBilling.status != "voided",
#     )
#     result = await db.execute(stmt)
#     total_paid = Decimal(result.scalar() or 0)
#     total_due = Decimal(pos_header_billing.gross_amount or 0)
#     # remaining_amount = total_due - total_paid

#     # Calculate Change Back and Rounding
#     rounded_total = total_due.quantize(Decimal("1"), rounding=ROUND_HALF_UP)

#     change_back = total_paid - rounded_total
#     rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)

#     if 0 < change_back <= Decimal("0.5"):
#         rounded_change_back = Decimal("0.0")
#     else:
#         rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)

#     # Calculate Net Cash to Add in Till
#     new_till_amount = till.till_amount + (total_cash_paid)
#     cash_pull = new_till_amount > config["max_till_amount"]

#     # Add Change Back Entry if needed
#     entries_to_add = []
#     stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
#         TransactionPaymentEntryPosBilling.unique_number == unique_no
#     )
#     result = await db.execute(stmt)
#     next_line_no = (result.scalar() or 0) + 1
#     current_time = datetime.now().replace(microsecond=0)
#     if not is_change_back:
#         if rounded_change_back >= 0.5:

#             entries_to_add.append(
#                 TransactionPaymentEntryPosBilling(
#                     unique_number=unique_no,
#                     line_no=next_line_no,
#                     receipt_no=pos_header_billing.receipt_no,
#                     bill_no=pos_header_billing.bill_no,
#                     store_code=pos_header_billing.store_code,
#                     pos_terminal_no=pos_header_billing.pos_terminal_no,
#                     pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#                     billing_end_date=billing_date.get("billing_date"),
#                     time=current_time.time(),
#                     employee_code=current_user.get("user_id"),
#                     tender_code=1,
#                     tender_name="Cash",
#                     payment=-rounded_change_back,
#                     change_back=True,
#                     rounding=0.0,
#                 )
#             )
#     else:
#         if rounded_change_back >= 0.5:
#             stmt_main = select(TenderMaster).where(
#                 TenderMaster.tender_id == data.tender_id,
#                 TenderMaster.tender_name == data.tender_name,
#             )
#             result_main = await db.execute(stmt_main)
#             main_tender = result_main.scalar_one_or_none()

#             # Step 2: Use the forfeit value to find the forfeit tender
#             forfeit_tender = None
#             if main_tender and main_tender.forfeit:
#                 stmt_forfeit = select(TenderMaster).where(
#                     TenderMaster.tender_id == int(main_tender.forfeit)
#                 )
#                 result_forfeit = await db.execute(stmt_forfeit)
#                 forfeit_tender = result_forfeit.scalar_one_or_none()
#                 if forfeit_tender:
#                     entries_to_add.append(
#                         TransactionPaymentEntryPosBilling(
#                             unique_number=unique_no,
#                             line_no=next_line_no,
#                             receipt_no=pos_header_billing.receipt_no,
#                             bill_no=pos_header_billing.bill_no,
#                             store_code=pos_header_billing.store_code,
#                             pos_terminal_no=pos_header_billing.pos_terminal_no,
#                             pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
#                             billing_end_date=billing_date.get("billing_date"),
#                             time=current_time.time(),
#                             employee_code=current_user.get("user_id"),
#                             tender_code=forfeit_tender.tender_id,
#                             tender_name=forfeit_tender.tender_name,
#                             payment=-change_back,
#                             change_back=False,
#                             rounding=0.0,
#                         )
#                     )

#     # Update Till Amount and Header Time

#     till.till_amount = new_till_amount
#     db.add(till)
#     pos_header_billing.time_when_payment_ended = datetime.now().strftime("%H:%M:%S")
#     db.add(pos_header_billing)
#     if entries_to_add:
#         db.add_all(entries_to_add)

#     await db.flush()

#     stmt = (
#         select(
#             TransactionPaymentEntryPosBilling,
#             TenderMaster.till_open.label("till_open_flag")
#         )
#         .join(
#             TenderMaster,
#             TransactionPaymentEntryPosBilling.tender_code == TenderMaster.tender_id,
#             isouter=True
#         )
#         .where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_no,
#             TransactionPaymentEntryPosBilling.status != 'voided'
#         )
#     )
#     result = await db.execute(stmt)
#     rows = result.all()
#     till_open_flag = any(till_open is True for _, till_open in rows)


#     try:
#         result = await close_payment(
#             db, unique_no, current_user["short_code"], is_change_back
#         )
#         if result != "SUCCESS":
#             raise HTTPException(status_code=500, detail="Failed to close payment")
#         message = "Payment closed successfully."
#         try:
#             await send_order_message(unique_number=unique_no, message_type='Order confirm', db=db)
#             integration_logger.info(
#                 f"[SEND_ORDER_MESSAGE] SUCCESS — unique_no={unique_no}, message_type='Order confirm'"
#             )
#         except Exception as e:
#             error_msg = f"[SEND_ORDER_MESSAGE] FAILED — unique_no={unique_no}, error_type={type(e).__name__}, error={str(e)}"
#             print(error_msg)  # still prints to console for debugging
#             integration_logger.error(error_msg)
#     except Exception as sp_error:
#         await db.rollback()
#         raise HTTPException(
#             status_code=500,
#             detail=f"Payment finalization error. {str(sp_error)}",
#         )

#     return {
#         "message": message,
#         "change_returned": (
#             float(rounded_change_back)
#             if rounded_change_back > 0 and not is_change_back
#             else 0.0
#         ),
#         "item_count": pos_header_billing.total_items_in_bill,
#         "quantity": pos_header_billing.total_quantity_in_bill,
#         "till_amount": float(till.till_amount),
#         "cash_pull": cash_pull,
#         "max_till_amount": config["max_till_amount"],
#         "till_open_flag":till_open_flag
#     }



async def _execute_close_payment(
    db: AsyncSession,
    unique_number: str,
    token_id: str,
    background_tasks: BackgroundTasks,
    is_change_back: bool,
    billing_end_dt: datetime
) -> str:
    """
    BULLETPROOF VERSION with automatic recovery on any error.
    """
    manager_code = None

    try:
        # Step 1-11: All prep work (unchanged from before)
        logger.debug(f"[CLOSE_PAYMENT] Fetching billing date for {unique_number}")
        bill_date_obj = await get_billing_date(db)
        billing_date = bill_date_obj["billing_date"]

        # Get manager code
        try:
            result = await db.execute(
                select(ManagerActionLog)
                .where(ManagerActionLog.unique_number == unique_number)
                .order_by(desc(ManagerActionLog.login_date), desc(ManagerActionLog.login_time))
                .limit(1)
            )
            latest_log = result.scalar_one_or_none()
            if latest_log:
                manager_code = latest_log.manager_code
        except Exception as e:
            logger.warning(f"[CLOSE_PAYMENT] No manager log found: {e}")

        # Get billing header
        billing_header_stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_number
        )
        billing_header = (await db.execute(billing_header_stmt)).scalar_one_or_none()
        if not billing_header:
            raise ValueError(f"No transaction found for unique_number: {unique_number}")

        receipt_no = billing_header.receipt_no
        park_time = billing_header.park_time

        # Update voucher status
        voucher_stmt = select(CouponMaster).where(
            CouponMaster.issued_unique_no == unique_number,
            CouponMaster.status == "in-progress",
        )
        voucher_result = await db.execute(voucher_stmt)
        voucher_entry = voucher_result.scalar_one_or_none()
        if voucher_entry:
            voucher_entry.status = "active"
            db.add(voucher_entry)
            await db.flush()

        # Calculate payment total
        payment_total_stmt = select(func.sum(TransactionPaymentEntryPosBilling.payment)).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_number,
            TransactionPaymentEntryPosBilling.status != "voided",
        )
        payment_total_raw = (await db.execute(payment_total_stmt)).scalar() or 0
        payment_total = Decimal(str(payment_total_raw)).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        # Fetch entries
        payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_number
        )
        payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()
        
        sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == unique_number
        )
        sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()

        # Process advance/gc payments
        try:
            await process_advance_or_gc_payment(
                db=db,
                unique_number=unique_number,
                receipt_no=receipt_no,
                billing_header=billing_header,
                payment_total=payment_total,
                payment_entries=payment_entries,
                billing_date=billing_date,
                billing_end_dt=billing_end_dt,
                is_change_back=is_change_back
            )
        except Exception as e:
            logger.warning(f"[CLOSE_PAYMENT] Advance/GC payment processing failed: {e}")

        # Update POS header
        # await calculate_and_update_pos_header_billing_advance_voucher(db, unique_number)

        # Display data preparation (same as before - omitted for brevity)
        emp_name_stmt = select(UserMaster.user_name).where(
            UserMaster.user_id == billing_header.employee_code
        ).limit(1)
        employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""

        sales_lines = [
            s for s in sales_entries
            if s.status and s.status.lower() == "sales"
            and s.item_code not in ('gift card', 'advance voucher')
        ]

        if sales_lines and park_time is None and billing_header.channel != "WEB-DELIVERY":
            # Add display data (same as before)
            with db.no_autoflush:
                existing_display = (
                    await db.execute(
                        select(TransactionHeaderDisplay).where(
                            TransactionHeaderDisplay.unique_number == billing_header.transaction_number
                        )
                    )
                ).scalar_one_or_none()

            if not existing_display:
                db.add(TransactionHeaderDisplay(
                    unique_number=billing_header.transaction_number,
                    bill_no=billing_header.bill_no,
                    store_code=billing_header.store_code,
                    pos_terminal_no=billing_header.mac_id or "",
                    receipt_no=receipt_no,
                    billing_end_date=billing_date,
                    billing_end_time=billing_end_dt.time(),
                    kds_bump_time=None,
                    presenter_bump_time=None,
                    employee_name=employee_name,
                    employee_code=billing_header.employee_code or "",
                    channel=billing_header.channel,
                    status="KDS",
                    customer_phone_no=billing_header.mobile_number,
                    item_quantity=billing_header.total_quantity_in_bill,
                    items=billing_header.total_items_in_bill,
                ))

                await db.execute(
                    delete(TransactionSalesDisplay).where(
                        TransactionSalesDisplay.unique_number == billing_header.transaction_number
                    )
                )

                db.add_all([
                    TransactionSalesDisplay(
                        unique_number=sale.unique_number,
                        bill_no=sale.bill_no,
                        store_code=sale.store_code,
                        pos_terminal_no=billing_header.mac_id or "",
                        receipt_no=receipt_no,
                        line_no=sale.line_no,
                        item_code=sale.item_code,
                        item_description=sale.item_description,
                        item_quantity=sale.item_quantity,
                        channel=sale.channel,
                        deal_no=sale.deal_no,
                        deal_line_no=sale.deal_line_no,
                        add_on_no=sale.add_on_no,
                        add_on_line_no=sale.add_on_line_no,
                        round_gross_amount=sale.round_gross_amount,
                        billing_time=sale.time,
                    )
                    for sale in sales_lines
                ])

        # Dispatcher order handling (if applicable)
        if billing_header.channel == 'WEB-DELIVERY':
            dispatcher_order_stmt = select(DispatcherOrder).where(
                DispatcherOrder.unique_number == unique_number,
                DispatcherOrder.channel == billing_header.channel
            )
            dispatcher_order_obj = (await db.execute(dispatcher_order_stmt)).scalar_one_or_none()

            if dispatcher_order_obj:
                dispatcher_closed_order = DispatcherClosedOrder(
                    actual_order_timestamp=dispatcher_order_obj.actual_order_timestamp,
                    unique_number=dispatcher_order_obj.unique_number,
                    check_no=dispatcher_order_obj.check_no,
                    order_time=dispatcher_order_obj.order_time,
                    amount=dispatcher_order_obj.amount,
                    paid=dispatcher_order_obj.paid,
                    channel=dispatcher_order_obj.channel,
                    order_status=dispatcher_order_obj.order_status,
                    order_landing_time=dispatcher_order_obj.order_landing_time,
                    aggregator_order_id=dispatcher_order_obj.aggregator_order_id,
                    order_serv_order_id=dispatcher_order_obj.order_serv_order_id,
                    receipt_no=dispatcher_order_obj.receipt_no,
                    mfr=dispatcher_order_obj.mfr,
                    mfr_time=dispatcher_order_obj.mfr_time,
                    is_aggregator=dispatcher_order_obj.is_aggregator,
                )
                db.add(dispatcher_closed_order)
                await db.delete(dispatcher_order_obj)

        # Update coupon entries
        await update_coupon_entries(unique_number, db)

        # ========================================================================
        # CRITICAL: ATOMIC MIGRATION WITH AUTO-RECOVERY
        # ========================================================================
        
        logger.info(f"[CLOSE_PAYMENT] Starting ATOMIC migration for {unique_number}")
        
        # try:
        await atomic_migrate_to_final_tables(
            db=db,
            unique_number=unique_number,
            billing_header=billing_header,
            billing_date=billing_date,
            billing_end_dt=billing_end_dt,
            payment_total=payment_total,
            receipt_no=receipt_no,
            manager_code=manager_code
        )
        logger.info(f"[CLOSE_PAYMENT] ✓ ATOMIC migration completed for {unique_number}")
        # except Exception as migration_error:
        #     logger.error(
        #         f"[CLOSE_PAYMENT] Migration failed for {unique_number}: {migration_error}",
        #         exc_info=True
        #     )
            
        #     # Attempt automatic recovery
        #     recovery_result = await automatic_recovery_on_error(db, unique_number, migration_error)
        #     logger.warning(f"[CLOSE_PAYMENT] Recovery result: {recovery_result}")
            
        #     # Re-raise the error so retry logic can handle it
        #     raise
        # # CRITICAL: Clear any rollback state before external calls
        # # This ensures external calls that use the same session don't fail
        # try:
        #     if db.in_transaction():
        #         # If we're still in a transaction, ensure it's clean
        #         await db.commit()
        # except Exception:
        #     # If commit fails, rollback and start fresh
        #     try:
        #         await db.rollback()
        #     except Exception:
        #         pass
        # ========================================================================
        logger.debug(f"[CLOSE_PAYMENT] Preparing external call data for {unique_number}")
        external_call_data = {
            'unique_number': unique_number,
            'store_code': billing_header.store_code,
            'gift_card_data': None,
            'kot_data': None,
        }
        # Check gift card
        get_gc_card = await db.execute(
            select(GiftCardMaster).where(GiftCardMaster.unique_number == unique_number)
        )
        gift_card_result = get_gc_card.scalar_one_or_none()

        if gift_card_result:
            logger.debug(f"[CLOSE_PAYMENT] Gift card found for {unique_number}")
            stmt = select(func.sum(TransactionSalesEntryPosBilling.round_gross_amount)).where(
                TransactionSalesEntryPosBilling.unique_number == unique_number,
                TransactionSalesEntryPosBilling.status != 'voided',
                TransactionSalesEntryPosBilling.item_code == 'gift card'
            )
            result = await db.execute(stmt)
            total_amount_raw = result.scalar_one_or_none()

            total_amount = Decimal(str(total_amount_raw)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            ) if total_amount_raw else None

            result = await db.execute(
                select(func.sum(TransactionSalesEntryPosBilling.round_gross_amount)).where(
                    TransactionSalesEntryPosBilling.unique_number == unique_number,
                    TransactionSalesEntryPosBilling.status != 'voided'
                )
            )
            total_bill_amount_raw = result.scalar_one_or_none() or 0
            total_bill_amount = Decimal(str(total_bill_amount_raw)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )

            amount = total_amount if total_amount else Decimal(str(gift_card_result.withdraw_amount)).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )

            external_call_data['gift_card_data'] = {
                'card_no': gift_card_result.card_no,
                'pin_no': gift_card_result.pin_no,
                'amount': str(amount),
                'total_bill_amount': str(total_bill_amount),
                'status': gift_card_result.status,
                'is_reloadable': gift_card_result.is_reloadable,
            }

        # Prepare KOT data
        kot_printer = await get_kot_printer_name(billing_header.store_code, db)
        kot_blocks = await kot_receipt_block_handler(transaction_no=unique_number, db=db)
        external_call_data['kot_data'] = {
            'blocks': kot_blocks,
            'printer': kot_printer,
        }

        # # Step 17: CRITICAL - Commit all database changes BEFORE external calls
        # logger.info(f"[CLOSE_PAYMENT] Committing database transaction for {unique_number}")
        # try:
        #     await db.commit()
        #     logger.info(f"[CLOSE_PAYMENT] Database transaction committed successfully for {unique_number}")
        # except Exception as commit_error:
        #     logger.error(
        #         f"[CLOSE_PAYMENT] CRITICAL - Commit failed for {unique_number}: {commit_error}",
        #         exc_info=True
        #     )
        #     raise

        # # Step 18: Delete temporary billing tables AFTER successful commit
        # logger.debug(f"[CLOSE_PAYMENT] Deleting temporary billing tables for {unique_number}")
        # try:
        #     await db.execute(delete(TransactionPaymentEntryPosBilling).where(
        #         TransactionPaymentEntryPosBilling.unique_number == unique_number
        #     ))
        #     logger.debug(f"[CLOSE_PAYMENT] Deleted temporary payment entries for {unique_number}")

        #     await db.execute(delete(TransactionSalesEntryPosBilling).where(
        #         TransactionSalesEntryPosBilling.unique_number == unique_number
        #     ))
        #     logger.debug(f"[CLOSE_PAYMENT] Deleted temporary sales entries for {unique_number}")

        #     await db.execute(delete(TransactionDiscountEntryPOSBilling).where(
        #         TransactionDiscountEntryPOSBilling.unique_number == unique_number
        #     ))
        #     logger.debug(f"[CLOSE_PAYMENT] Deleted temporary discount entries for {unique_number}")

        #     await db.execute(delete(TransactionHeaderPosBilling).where(
        #         TransactionHeaderPosBilling.transaction_number == unique_number
        #     ))
        #     logger.debug(f"[CLOSE_PAYMENT] Deleted temporary header for {unique_number}")

        #     await db.commit()
        #     logger.info(f"[CLOSE_PAYMENT] Temporary tables cleaned up for {unique_number}")
        # except Exception as cleanup_error:
        #     logger.error(
        #         f"[CLOSE_PAYMENT] Cleanup failed for {unique_number}: {cleanup_error}",
        #         exc_info=True
        #     )
        #     try:
        #         await db.rollback()
        #     except Exception:
        #         pass

        # Step 19: Execute external calls AFTER all DB operations are complete
        logger.info(f"[CLOSE_PAYMENT] Starting external calls for {unique_number}")

        # E-bill request (non-critical)
        try:
            logger.debug(f"[CLOSE_PAYMENT] Calling e-bill API for {unique_number}")
            res = await proxy_ebill_request(unique_number, db)
            logger.info(f"[CLOSE_PAYMENT] E-bill response for {unique_number}: {res}")

            if res.get("success") and res.get("url"):
                new_entry = LambdaEbill(
                    unique_number=unique_number,
                    bill_url=res["url"],
                    store_code=external_call_data['store_code'],
                )
                db.add(new_entry)
                await db.commit()
                logger.info(f"[CLOSE_PAYMENT] E-bill URL saved for {unique_number}")
        except asyncio.CancelledError:
            logger.warning(f"[CLOSE_PAYMENT] E-bill cancelled for {unique_number}")
            raise
        except Exception as ebill_error:
            logger.error(f"[CLOSE_PAYMENT] E-bill failed for {unique_number}: {ebill_error}")

        # Gift card operations (non-critical)
        if external_call_data['gift_card_data']:
            try:
                logger.debug(f"[CLOSE_PAYMENT] Processing gift card for {unique_number}")
                gc_data = external_call_data['gift_card_data']
                gc_payload = {
                    "cardNo": gc_data['card_no'],
                    "PIN": gc_data['pin_no'],
                    "amount": gc_data['amount'],
                    "receiptNo": "",
                    "reqId": "",
                    "setTrackData": "",
                    "unique_no": unique_number,
                    "total_bill_amount": gc_data['total_bill_amount']
                }

                if gc_data['status'] == 'not activated':
                    logger.debug(f"[CLOSE_PAYMENT] Activating gift card for {unique_number}")
                    await active_card(data=gc_payload, db=db)
                elif gc_data['status'] == 'withdraw':
                    logger.debug(f"[CLOSE_PAYMENT] Withdrawing from gift card for {unique_number}")
                    await withdraw_card(data=gc_payload, db=db)
                elif gc_data['status'] == 'activated':
                    if gc_data['is_reloadable'] == 1:
                        logger.debug(f"[CLOSE_PAYMENT] Reloading gift card for {unique_number}")
                        await reload_card(data=gc_payload, db=db)
                    else:
                        logger.info(f"[CLOSE_PAYMENT] Gift card not reloadable for {unique_number}")
                else:
                    logger.warning(f"[CLOSE_PAYMENT] Invalid gift card status for {unique_number}")

                logger.info(f"[CLOSE_PAYMENT] Gift card processed for {unique_number}")
            except asyncio.CancelledError:
                logger.warning(f"[CLOSE_PAYMENT] Gift card processing cancelled for {unique_number}")
                raise
            except Exception as gc_error:
                logger.error(f"[CLOSE_PAYMENT] Gift card processing failed for {unique_number}: {gc_error}")

        # KOT printing (non-critical)
        try:
            logger.debug(f"[CLOSE_PAYMENT] Printing KOT for {unique_number}")
            kot_data = external_call_data['kot_data']
            await run_in_threadpool(
                print_receipt_from_json,
                kot_data['blocks'],
                kot_data['printer']
            )
            logger.info(f"[CLOSE_PAYMENT] KOT printed for {unique_number}")
        except asyncio.CancelledError:
            logger.warning(f"[CLOSE_PAYMENT] KOT printing cancelled for {unique_number}")
            raise
        except Exception as print_error:
            logger.error(f"[CLOSE_PAYMENT] KOT printing failed for {unique_number}: {print_error}")

        # try:
        #     logger.debug(f"[CLOSE_PAYMENT] Printing KOT for {unique_number}")
        #     kot_data = external_call_data['kot_data']

        #     await print_receipt_async(
        #         kot_data['blocks'],
        #         kot_data['printer'],
        #         timeout=45.0,              # adjust as needed
        #         max_workers=1,             # keep one OS process for the printer
        #         logger=logger,
        #     )
        #     logger.info(f"[CLOSE_PAYMENT] KOT printed for {unique_number}")

        # except PrinterTimeoutError as exc:
        #     logger.error(
        #         f"[CLOSE_PAYMENT] KOT printing timed out for {unique_number}: {exc}"
        #     )

        # except PrinterWorkerCrashed as exc:
        #     logger.critical(
        #         f"[CLOSE_PAYMENT] Printer worker crashed for {unique_number}: {exc}"
        #     )

        # except PrinterError as exc:
        #     logger.error(
        #         f"[CLOSE_PAYMENT] KOT printing failed for {unique_number}: {exc}"
        #     )

        # except asyncio.CancelledError:
        #     logger.warning(f"[CLOSE_PAYMENT] KOT printing cancelled for {unique_number}")
        #     raise

        # Step 20: Update checkwise tenderwise report (non-critical) - run in background
        # background_tasks.add_task(
        #     background_process_checkwise_tenderwise,
        #     unique_number,
        #     db
        # )
        # logger.info(f"[CLOSE_PAYMENT] Checkwise tenderwise queued for background processing")

        logger.info(f"[CLOSE_PAYMENT] Successfully completed for {unique_number}")
        return "SUCCESS"

        # E-bill, gift cards, KOT printing (same as before - non-critical operations)
        # ... (omitted for brevity, same as in your original code)

    except Exception as e:
        logger.error(
            f"[CLOSE_PAYMENT] Error for {unique_number}: {type(e).__name__}: {e}",
            exc_info=True
        )
        raise


# ============================================================================
# WRAPPER remains the same
# ============================================================================

async def close_payment(
    db: AsyncSession,
    unique_number: str,
    token_id: str,
    background_tasks: BackgroundTasks,
    is_change_back: bool = True
) -> str:
    """
    Wrapper with retry logic and automatic recovery.
    """
    billing_end_dt = datetime.now()
    logger.info(f"[CLOSE_PAYMENT] Starting for unique_number: {unique_number}")

    max_retries = 1
    retry_delay = 0.5

    for attempt in range(max_retries):
        try:
            return await _execute_close_payment(
                db, unique_number, token_id, background_tasks, is_change_back, billing_end_dt
            )

        except asyncio.CancelledError:
            logger.warning(f"[CLOSE_PAYMENT] Cancelled for {unique_number}")
            try:
                await db.rollback()
            except Exception:
                pass
            raise

        except DB_RETRY_EXCEPTIONS as db_error:
            logger.error(
                f"[CLOSE_PAYMENT] DB error (attempt {attempt + 1}/{max_retries}): {db_error}"
            )

            if attempt < max_retries - 1:
                try:
                    await db.rollback()
                except Exception:
                    pass
                await asyncio.sleep(retry_delay * (attempt + 1))
                continue
            else:
                logger.error(f"[CLOSE_PAYMENT] FAILED after {max_retries} attempts")
                try:
                    await db.rollback()
                except Exception:
                    pass
                return "FAILED"

        except Exception as e:
            logger.error(f"[CLOSE_PAYMENT] Unexpected error: {e}", exc_info=True)
            try:
                await db.rollback()
            except Exception:
                pass
            
            # On last attempt, try recovery
            if attempt == max_retries - 1:
                try:
                    recovery_result = await automatic_recovery_on_error(db, unique_number, e)
                    logger.warning(f"[CLOSE_PAYMENT] Final recovery attempt: {recovery_result}")
                except Exception as recovery_error:
                    logger.error(f"[CLOSE_PAYMENT] Recovery failed: {recovery_error}")
            
            return "FAILED"
        


async def rollback_corrupted_transaction(
    db: AsyncSession,
    unique_number: str
) -> Dict[str, Any]:
    """
    Emergency rollback for corrupted transactions.
    Deletes final table data, keeps temp tables intact.
    
    Usage:
        result = await rollback_corrupted_transaction(db, "TXN123456")
    """
    logger.warning(f"[ROLLBACK] Starting rollback for {unique_number}")
    
    try:
        # Check if temp data exists
        temp_check = await db.execute(
            select(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == unique_number
            )
        )
        if not temp_check.scalar_one_or_none():
            return {
                "status": "error",
                "message": f"No temp data found for {unique_number}. Cannot rollback."
            }
        
        # Delete from final tables
        await db.execute(delete(TransactionPaymentEntry).where(
            TransactionPaymentEntry.unique_number == unique_number
        ))
        await db.execute(delete(TransactionSalesEntry).where(
            TransactionSalesEntry.unique_number == unique_number
        ))
        await db.execute(delete(TransactionDiscountEntry).where(
            TransactionDiscountEntry.unique_number == unique_number
        ))
        await db.execute(delete(TransactionHeader).where(
            TransactionHeader.transaction_number == unique_number
        ))
        
        await db.commit()
        
        logger.info(f"[ROLLBACK] Successfully rolled back {unique_number}")
        return {
            "status": "success",
            "message": f"Rolled back {unique_number}. Temp data preserved for retry."
        }
        
    except Exception as e:
        logger.error(f"[ROLLBACK] Failed for {unique_number}: {e}")
        await db.rollback()
        return {
            "status": "error",
            "message": str(e)
        }


# async def close_payment(
#     db: AsyncSession, unique_number: str, token_id: str, is_change_back: bool = True
# ) -> str:
#     billing_end_dt = datetime.now()
#     print(f"Starting close_payment for unique_number: {unique_number}, token_id: {token_id}")

#     manager_code = None
#     try:
#         bill_date_obj = await get_billing_date(db)
#         billing_date = bill_date_obj["billing_date"]
#         print(f"Billing date: {billing_date}")

#         try:
#             result = await db.execute(
#                 select(ManagerActionLog)
#                 .where(ManagerActionLog.unique_number == unique_number)
#                 .order_by(desc(ManagerActionLog.login_date), desc(ManagerActionLog.login_time))
#                 .limit(1)
#             )
#             latest_log = result.scalar_one_or_none()
#             if latest_log:
#                 manager_code = latest_log.manager_code
#                 print(f"Found manager_code from log: {manager_code}")
#         except:
#             print("No latest manager log entry found")

#         # receipt_seq_stmt = select(TransactionReceiptSequence).where(
#         #     TransactionReceiptSequence.short_code == token_id
#         # )
#         # receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

#         # if not receipt_seq_obj:
#         #     print(f"Invalid token_id: {token_id}")
#         #     raise ValueError(f"Invalid token_id: {token_id}")

#         # receipt_sequence = receipt_seq_obj.receipt_sequence
#         # print(f"Initial receipt sequence: {receipt_sequence}")

#         billing_header_stmt = select(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == unique_number
#         )
#         billing_header = (await db.execute(billing_header_stmt)).scalar_one_or_none()
#         if not billing_header:
#             print(f"No transaction found for unique_number: {unique_number}")
#             raise ValueError(f"No transaction found for unique_number: {unique_number}")
#         receipt_no = billing_header.receipt_no
#         park_time = billing_header.park_time
        

#         voucher_stmt = select(CouponMaster).where(
#             CouponMaster.issued_unique_no == unique_number,
#             CouponMaster.status == "in-progress",
#         )
#         voucher_result = await db.execute(voucher_stmt)
#         voucher_entry = voucher_result.scalar_one_or_none()
#         if voucher_entry:
#             voucher_entry.status = "active"
#             db.add(voucher_entry)
#             await db.flush()
#             print("Voucher status set to active")

#         payment_total_stmt = select(func.sum(TransactionPaymentEntryPosBilling.payment)).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         payment_total = (await db.execute(payment_total_stmt)).scalar() or 0
        

#         payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number
#         )
#         payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()
#         print(f"Found {len(payment_entries)} payment entries")

#         # ITEM_TENDER_MAP = {
#         #     'advance voucher': {
#         #         'tender_name': 'Advance Voucher',
#         #         'tender_code': 21
#         #     },
#         #     'gift card': {
#         #         'tender_name': 'Value Design',
#         #         'tender_code': 405
#         #     },
#         #     # Add more mappings here if needed
#         # }

#         # # Fetch sales entries
#         sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
#             TransactionSalesEntryPosBilling.unique_number == unique_number
#         )
#         sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()
#         try:
#             await process_advance_or_gc_payment(
#                 db=db,
#                 unique_number=unique_number,
#                 receipt_no=receipt_no,
#                 billing_header=billing_header,
#                 payment_total=payment_total,
#                 payment_entries=payment_entries,
#                 billing_date=billing_date,
#                 billing_end_dt=billing_end_dt,
#                 is_change_back=True
#             )
#         except:
#             print("process advance or gc payment failed")
#         # temp_amount = 0
#         # tender_details = {}

#         # for entry in sales_entries:
#         #     temp_amount += entry.round_gross_amount
#         #     if entry.item_code in ITEM_TENDER_MAP:
#         #         tender_details = ITEM_TENDER_MAP[entry.item_code]

#         # # Continue with payment processing
#         # max_line_number = max([int(i.line_no) for i in payment_entries], default=0)
#         # billing_header.payment = payment_total - temp_amount

#         # if is_change_back:
#         #     payment_total = billing_header.gross_amount

#         # rounding_difference = payment_total - billing_header.gross_amount
#         # billing_header.rounding = rounding_difference
#         # print(f"Calculated payment_total: {payment_total}, Rounding diff: {rounding_difference}")

#         # db.add(billing_header)
#         # await db.commit()

#         # # Add payment entry if applicable
#         # if temp_amount > 0 :
#         #     payment_object = TransactionPaymentEntryPosBilling(
#         #         unique_number=payment_entries[0].unique_number,
#         #         line_no=max_line_number + 1,
#         #         receipt_no=receipt_no,
#         #         bill_no=payment_entries[0].bill_no,
#         #         store_code=payment_entries[0].store_code,
#         #         billing_end_date=billing_date,
#         #         time=billing_end_dt.time(),
#         #         employee_code=payment_entries[0].employee_code,
#         #         tender_code=tender_details["tender_code"],
#         #         tender_name=tender_details["tender_name"],
#         #         payment=-temp_amount,
#         #         change_back=payment_entries[0].change_back,
#         #         status=payment_entries[0].status,
#         #         pos_terminal_no=payment_entries[0].pos_terminal_no,
#         #         pos_terminal_no_created_on=payment_entries[0].pos_terminal_no_created_on,
#         #         rounding=Decimal(str(payment_entries[0].rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         #         coupon_unique_number=payment_entries[0].coupon_unique_number or None,
#         #     )
#         #     db.add(payment_object)
#         #     await db.flush()
#         #     await db.commit()
#         #     print(f"{tender_details['tender_name']} payment entry added.")
#         # payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
#         #     TransactionPaymentEntryPosBilling.unique_number == unique_number
#         # )
#         # payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()

#         # db.add_all([
#         #     TransactionPaymentEntry(
#         #         unique_number=entry.unique_number,
#         #         line_no=entry.line_no,
#         #         receipt_no=receipt_no,
#         #         bill_no=entry.bill_no,
#         #         store_code=entry.store_code,
#         #         billing_end_date=billing_date,
#         #         time=billing_end_dt.time(),
#         #         employee_code=entry.employee_code,
#         #         tender_code=entry.tender_code,
#         #         tender_name=entry.tender_name,
#         #         payment=entry.payment,
#         #         change_back=entry.change_back,
#         #         status=entry.status,
#         #         pos_terminal_no=entry.pos_terminal_no,
#         #         pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#         #         rounding=Decimal(str(entry.rounding)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
#         #         coupon_unique_number=(entry.coupon_unique_number if entry.coupon_unique_number else None),
#         #     )
#         #     for entry in payment_entries
#         # ])

#         # db.add_all([
#         #     TransactionSalesEntry(
#         #         unique_number=sale.unique_number,
#         #         line_no=sale.line_no,
#         #         receipt_no=receipt_no,
#         #         bill_no=sale.bill_no,
#         #         store_code=sale.store_code,
#         #         billing_end_date=billing_date,
#         #         time=sale.time,
#         #         employee_code=sale.employee_code,
#         #         item_code=sale.item_code,
#         #         item_description=sale.item_description,
#         #         item_unit_price=0 if sale.item_code == 'advance voucher' else sale.item_unit_price,
#         #         item_quantity=sale.item_quantity,
#         #         item_discount_percent=sale.item_discount_percent or 0,
#         #         item_discount_amount=sale.item_discount_amount or 0,
#         #         manager_code=sale.manager_code,
#         #         item_manual_discount_percent=sale.item_manual_discount_percent or 0,
#         #         item_manual_discount_amount=sale.item_manual_discount_amount or 0,
#         #         cgst_percent=sale.cgst_percent,
#         #         cgst_amount=0 if sale.item_code == 'advance voucher' else sale.cgst_amount,
#         #         sgst_percent=sale.sgst_percent,
#         #         sgst_amount=0 if sale.item_code == 'advance voucher' else sale.sgst_amount,
#         #         net_amount=0 if sale.item_code == 'advance voucher' else sale.net_amount,
#         #         total_amount=0 if sale.item_code == 'advance voucher' else sale.total_amount,
#         #         gross_amount=0 if sale.item_code == 'advance voucher' else sale.gross_amount,
#         #         deal_no=sale.deal_no or None,
#         #         deal_line_no=sale.deal_line_no or None,
#         #         deal_modifier_added_amount=sale.deal_modifier_added_amount if sale.deal_modifier_added_amount is not None else 0,
#         #         deal_modifier_code=sale.deal_modifier_code or "",
#         #         status=sale.status,
#         #         item_modifier=sale.item_modifier or 0,
#         #         channel=sale.channel,
#         #         pos_terminal_no=sale.pos_terminal_no,
#         #         pos_terminal_no_created_on=sale.pos_terminal_no_created_on,
#         #         add_on_no=sale.add_on_no,
#         #         add_on_line_no=sale.add_on_line_no,
#         #         rounding=0 if sale.item_code == 'advance voucher' else sale.rounding,
#         #         rounded_discount=0 if sale.item_code == 'advance voucher' else sale.rounded_discount,
#         #         roundvalue_post_disc=0 if sale.item_code == 'advance voucher' else sale.roundvalue_post_disc,
#         #         actual_tax_amount=0 if sale.item_code == 'advance voucher' else sale.actual_tax_amount,
#         #         round_tax_amount=0 if sale.item_code == 'advance voucher' else sale.round_tax_amount,
#         #         round_gross_amount=0 if sale.item_code == 'advance voucher' else sale.round_gross_amount,
#         #     )
#         #     for sale in sales_entries
#         # ])
#         # await db.commit()
#         # print("Cloned final payment and sales entries")

#         await calculate_and_update_pos_header_billing_advance_voucher(db, unique_number)
#         print("Advance voucher POS header calculated and updated")

#         emp_name_stmt = select(UserMaster.user_name).where(UserMaster.user_id == billing_header.employee_code).limit(1)
#         employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""
#         sales_lines = [s for s in sales_entries if s.status and s.status.lower() == "sales" and s.item_code not in ('gift card','advance voucher')]

#         if sales_lines and park_time is None and billing_header.channel != "WEB-DELIVERY":
#             with db.no_autoflush:
#                 existing_display = (
#                     await db.execute(
#                         select(TransactionHeaderDisplay).where(
#                             TransactionHeaderDisplay.unique_number == billing_header.transaction_number
#                         )
#                     )
#                 ).scalar_one_or_none()

#             if not existing_display:
#                 # Insert once
#                 db.add(TransactionHeaderDisplay(
#                     unique_number=billing_header.transaction_number,
#                     bill_no=billing_header.bill_no,
#                     store_code=billing_header.store_code,
#                     pos_terminal_no=billing_header.mac_id or "",  # after helper, this should be set
#                     receipt_no=receipt_no,
#                     billing_end_date=billing_date,
#                     billing_end_time=billing_end_dt.time(),
#                     kds_bump_time=None,
#                     presenter_bump_time=None,
#                     employee_name=employee_name,
#                     employee_code=billing_header.employee_code or "",
#                     channel=billing_header.channel,
#                     status="KDS",
#                     customer_phone_no=billing_header.mobile_number,
#                     item_quantity=billing_header.total_quantity_in_bill,
#                     items=billing_header.total_items_in_bill,
#                 ))

#                 # Optional: ensure line rows are fresh — delete any stale ones first
#                 await db.execute(
#                     delete(TransactionSalesDisplay).where(
#                         TransactionSalesDisplay.unique_number == billing_header.transaction_number
#                     )
#                 )
#                 db.add_all([
#                     TransactionSalesDisplay(
#                         unique_number=sale.unique_number,
#                         bill_no=sale.bill_no,
#                         store_code=sale.store_code,
#                         pos_terminal_no=billing_header.mac_id or "",
#                         receipt_no=receipt_no,
#                         line_no=sale.line_no,
#                         item_code=sale.item_code,
#                         item_description=sale.item_description,
#                         item_quantity=sale.item_quantity,
#                         channel=sale.channel,
#                         deal_no=sale.deal_no,
#                         deal_line_no=sale.deal_line_no,
#                         add_on_no=sale.add_on_no,
#                         add_on_line_no=sale.add_on_line_no,
#                         round_gross_amount=sale.round_gross_amount,
#                         billing_time=sale.time,
#                     )
#                     for sale in sales_lines
#                 ])
#             # db.add(TransactionHeaderDisplay(
#             #     unique_number=billing_header.transaction_number,
#             #     bill_no=billing_header.bill_no,
#             #     store_code=billing_header.store_code,
#             #     pos_terminal_no=billing_header.mac_id,
#             #     receipt_no=receipt_no,
#             #     billing_end_date=billing_date,
#             #     billing_end_time=billing_end_dt.time(),
#             #     kds_bump_time=None,
#             #     presenter_bump_time=None,
#             #     employee_name=employee_name,
#             #     employee_code=billing_header.employee_code,
#             #     channel=billing_header.channel,
#             #     status="KDS",
#             #     customer_phone_no=billing_header.mobile_number,
#             #     item_quantity=billing_header.total_quantity_in_bill,
#             #     items=billing_header.total_items_in_bill,
#             # ))

#             # db.add_all([
#             #     TransactionSalesDisplay(
#             #         unique_number=sale.unique_number,
#             #         bill_no=sale.bill_no,
#             #         store_code=sale.store_code,
#             #         pos_terminal_no=billing_header.mac_id,
#             #         receipt_no=receipt_no,
#             #         line_no=sale.line_no,
#             #         item_code=sale.item_code,
#             #         item_description=sale.item_description,
#             #         item_quantity=sale.item_quantity,
#             #         channel=sale.channel,
#             #         deal_no=sale.deal_no,
#             #         deal_line_no=sale.deal_line_no,
#             #         add_on_no=sale.add_on_no,
#             #         add_on_line_no=sale.add_on_line_no,
#             #         round_gross_amount=sale.round_gross_amount,
#             #         billing_time=sale.time,
#             #     )
#             #     for sale in sales_lines
#             # ])
#             print("Display data added")
#         print(1)
#         discount_entries_stmt = select(TransactionDiscountEntryPOSBilling).where(
#             TransactionDiscountEntryPOSBilling.unique_number == unique_number
#         )
#         discount_entries = (await db.execute(discount_entries_stmt)).scalars().all()
#         print(2)
#         db.add_all([
#             TransactionDiscountEntry(
#                 unique_number=entry.unique_number,
#                 bill_no=entry.bill_no,
#                 store_code=entry.store_code,
#                 pos_terminal_no=entry.pos_terminal_no,
#                 pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
#                 receipt_no=receipt_no,
#                 line_no=entry.line_no,
#                 tse_line_no=entry.tse_line_no,
#                 item_no=entry.item_no,
#                 type_of_discount=entry.type_of_discount,
#                 discount_perc=entry.discount_perc,
#                 discount_amount=entry.discount_amount,
#                 status=entry.status,
#             )
#             for entry in discount_entries
#         ])
#         print(3)

#         # Step 3: Sum of payment
#         payment_total_stmt = select(
#             func.sum(TransactionPaymentEntryPosBilling.payment)
#         ).where(
#             TransactionPaymentEntryPosBilling.unique_number == billing_header.transaction_number,
#             TransactionPaymentEntryPosBilling.status != "voided",
#         )
#         payment_total = (await db.execute(payment_total_stmt)).scalar() or 0
#         rounding_difference = payment_total - billing_header.gross_amount

#         db.add(TransactionHeader(
#             transaction_number=billing_header.transaction_number,
#             bill_no=billing_header.bill_no,
#             store_code=billing_header.store_code,
#             receipt_no=receipt_no,
#             billing_start_date=billing_header.billing_start_date,
#             billing_end_date=billing_date,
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
#             manager_code=manager_code or billing_header.manager_code,
#             mobile_number=billing_header.mobile_number,
#             channel=billing_header.channel,
#             pos_terminal_no=billing_header.pos_terminal_no,
#             pos_terminal_no_created_on=billing_header.pos_terminal_no_created_on,
#             total_amount=billing_header.total_amount,
#             rounding=rounding_difference,
#             rounded_discount=billing_header.rounded_discount,
#             roundvalue_post_disc=billing_header.roundvalue_post_disc,
#             actual_tax_amount=billing_header.actual_tax_amount,
#             round_tax_amount=billing_header.round_tax_amount,
#             round_gross_amount=billing_header.round_gross_amount,
#             mac_id=billing_header.mac_id,
#             vehicle_no=billing_header.vehicle_no,
#             park_time=billing_header.park_time,
#             retrieve_park_time=billing_header.retrieve_park_time,
#             system_date=billing_header.system_date,
#             created_by=billing_header.created_by,
#             pos_mac_id_created_on=billing_header.pos_mac_id_created_on,
#         ))
#         await db.flush()

#         if billing_header.channel == 'WEB-DELIVERY':

#             dispatcher_order_stmt = select(DispatcherOrder).where(DispatcherOrder.unique_number == unique_number, DispatcherOrder.channel == billing_header.channel)
#             dispatcher_order_obj = (await db.execute(dispatcher_order_stmt)).scalar_one_or_none()
#             if not dispatcher_order_obj:
#                 raise HTTPException(status_code=404, detail="Dispatcher order not found")
    
#             dispatcher_closed_order = DispatcherClosedOrder(
#                 actual_order_timestamp=dispatcher_order_obj.actual_order_timestamp,
#                 unique_number=dispatcher_order_obj.unique_number,
#                 check_no=dispatcher_order_obj.check_no,
#                 order_time=dispatcher_order_obj.order_time,
#                 amount=dispatcher_order_obj.amount,
#                 paid=dispatcher_order_obj.paid,
#                 channel=dispatcher_order_obj.channel,
#                 order_status=dispatcher_order_obj.order_status,
#                 order_landing_time=dispatcher_order_obj.order_landing_time,
#                 aggregator_order_id=dispatcher_order_obj.aggregator_order_id,
#                 order_serv_order_id=dispatcher_order_obj.order_serv_order_id,
#                 receipt_no=dispatcher_order_obj.receipt_no,
#                 mfr=dispatcher_order_obj.mfr,
#                 mfr_time=dispatcher_order_obj.mfr_time,
#                 is_aggregator=dispatcher_order_obj.is_aggregator,
#             )
#             db.add(dispatcher_closed_order)
#             await db.delete(dispatcher_order_obj)
        

#         await update_coupon_entries(unique_number, db)

#         get_gc_card = await db.execute(select(GiftCardMaster).where(GiftCardMaster.unique_number == unique_number))
#         gift_card_result = get_gc_card.scalar_one_or_none()

#         if gift_card_result:
#             stmt = select(func.sum(TransactionSalesEntryPosBilling.round_gross_amount)).where(
#                 TransactionSalesEntryPosBilling.unique_number == unique_number,
#                 TransactionSalesEntryPosBilling.status != 'voided',
#                 TransactionSalesEntryPosBilling.item_code == 'gift card'
#             )
#             result = await db.execute(stmt)
#             total_amount = result.scalar_one_or_none()

#             result = await db.execute(
#                 select(func.sum(TransactionSalesEntryPosBilling.round_gross_amount)).where(
#                     TransactionSalesEntryPosBilling.unique_number == unique_number,
#                     TransactionSalesEntryPosBilling.status != 'voided'
#                 )
#             )
#             total_bill_amount = result.scalar_one_or_none() or 0

#             if total_amount:
#                 amount = total_amount
#             else:
#                 amount = gift_card_result.withdraw_amount

#             print("total_bill_amount", total_amount)
#             gc_payload = {
#                 "cardNo": gift_card_result.card_no,
#                 "PIN": gift_card_result.pin_no,
#                 "amount": str(amount),
#                 "receiptNo": "",
#                 "reqId": "",
#                 "setTrackData": "",
#                 "unique_no": unique_number,
#                 "total_bill_amount": str(total_bill_amount)
#             }
#             try:
#                 if gift_card_result.status == 'not activated':
#                     print("inside the active")
#                     await active_card(data=gc_payload, db=db)
                
#                 elif gift_card_result.status =='withdraw':
#                     print("inside the withdraw")
#                     await withdraw_card(data=gc_payload, db=db)

#                 elif gift_card_result.status == 'activated':
#                     print("inside the reload")
#                     if gift_card_result.is_reloadable == 1:
#                         await reload_card(data=gc_payload, db=db)
#                     else:
#                         print("This card is not reloadable.")
#                 else:
#                     print("card status not valid.")
#             except:
#                 pass

#         kot_printer = await get_kot_printer_name(billing_header.store_code, db)
#         kot_blocks = await kot_receipt_block_handler(transaction_no=unique_number, db=db)
#         try:
#             res = await proxy_ebill_request(unique_number, db)
#             print("e-bill --->", res)

#             if res.get("success") and res.get("url"):
#                 new_entry = LambdaEbill(
#                     unique_number=unique_number,
#                     bill_url=res["url"],
#                     store_code=billing_header.store_code,
#                 )
#                 db.add(new_entry)
#                 await db.commit()
                
#         except Exception as exc:
#             print("e-bill failed", exc)
#         try:
#             await run_in_threadpool(print_receipt_from_json, kot_blocks, kot_printer)
#         except Exception as exc:
#             print("printer failed")
#             print(str(exc))
#         await db.execute(delete(TransactionPaymentEntryPosBilling).where(
#             TransactionPaymentEntryPosBilling.unique_number == unique_number
#         ))
#         print("Deleted temporary payment entries")

#         await db.execute(delete(TransactionSalesEntryPosBilling).where(
#             TransactionSalesEntryPosBilling.unique_number == unique_number
#         ))
#         print("Deleted temporary sales entries")

#         await db.execute(delete(TransactionDiscountEntryPOSBilling).where(
#             TransactionDiscountEntryPOSBilling.unique_number == unique_number
#         ))
#         print("Deleted temporary discount entries")

#         await db.execute(delete(TransactionHeaderPosBilling).where(
#             TransactionHeaderPosBilling.transaction_number == unique_number
#         ))
#         print("Deleted temporary header")

#         # new_seq = (int(receipt_sequence) + 1) % 10_000_000_000
#         # receipt_seq_obj.receipt_sequence = str(new_seq).zfill(10)
#         # print(f"Updated receipt sequence to: {receipt_seq_obj.receipt_sequence}")
#         # await db.flush()
#         await db.commit()
#         print("Transaction committed successfully")

#         try:
#             from pos_central.reports import process_checkwise_tenderwise
#             await process_checkwise_tenderwise(unique_number, db)
#         except Exception as e:
#             print(f"Error updating checkwise tenderwise after close_payment: {e}")

#         return "SUCCESS"

#     except Exception as e:
#         await db.rollback()
#         print(f"[ERROR] close_payment failed: {e}")
#         return "FAILED"


@router.post("/void-line/", dependencies=[Depends(check_permissions)])
async def void_line(
    data: VoidLineRequestSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: dict = Depends(get_manager_user),
):
    """
    Void a payment line entry. Requires both user and manager authentication.
    Only allowed for transactions that haven't been completed.
    """
    try:
        # Validate input
        if not data.unique_no or not data.line_no:
            raise HTTPException(
                status_code=400,
                detail="Transaction number and line number are required",
            )
        
        if data.adv_voucher_unique_no:
            voucher_payment_unique_no = (await db.execute(select(TransactionPaymentEntryPosBilling.coupon_unique_number).where(
                TransactionPaymentEntryPosBilling.coupon_unique_number==data.adv_voucher_unique_no
            ))).scalar_one_or_none()


            select_couponmaster =(await db.execute(select(CouponMaster).where(
                CouponMaster.issued_unique_no == voucher_payment_unique_no
                ))).scalar_one_or_none()
            if select_couponmaster:
                if select_couponmaster.status =='redeemed-in-progress':
                    select_couponmaster.status = 'active'
                    print("coupon voided succesfully")
                    await db.commit()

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
            print("failed void line in coupon master.")

        # Check if transaction exists and is not completed
        header_stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == data.unique_no
        )
        header_result = await db.execute(header_stmt)
        header = header_result.scalar_one_or_none()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction not found")

        if header.time_when_payment_ended:
            raise HTTPException(
                status_code=400, detail="Cannot void payment for completed transaction"
            )

        # Get the payment line to void
        payment_stmt = select(TransactionPaymentEntryPosBilling).where(
            and_(
                TransactionPaymentEntryPosBilling.unique_number == data.unique_no,
                TransactionPaymentEntryPosBilling.line_no == data.line_no,
            )
        )
        payment_result = await db.execute(payment_stmt)
        payment_line = payment_result.scalar_one_or_none()

        if not payment_line:
            raise HTTPException(status_code=404, detail="Payment line not found")

        if payment_line.change_back:
            raise HTTPException(
                status_code=400, detail="Cannot void change back entries"
            )

        # Update status to "voided"
        payment_line.status = "voided"
        try:
            manager_data = await log_manager_action(
                db=db,
                unique_number=data.unique_no,
                void_payment=True,
                line_no=payment_line.line_no,
                # item_code = entry.coupon_number,
                manager_code=manager_user.get("user_id"),
                manager_name=manager_user.get("user_name"),
                store_code=header.store_code,
            )
        except:
            print("Manger data is not found")
        db.add(payment_line)

        await db.commit()

        payment_entries = await get_payment_entries_by_transaction(data.unique_no, db)

        total_paid_after = sum(p["payment"] for p in payment_entries)

        remaining_amount = float(
            max(
                Decimal("0.00"),
                header.gross_amount - Decimal(str(total_paid_after)),
            )
        )
        return {
            "status": "success",
            "message": "Payment line voided successfully",
            "details": {
                "sub_total": float(header.total_net_amount),
                "discount": float(header.total_discount_amount),
                "net_amount": float(header.total_net_amount),
                "taxes": float(header.cgst_amount) + float(header.sgst_amount),
                "total_amount": round(header.gross_amount, 2),
                "item_count": header.total_items_in_bill,
                "quantity": header.total_quantity_in_bill,
                "remaining_amount": round(remaining_amount, 2),
                "voided_amount": float(payment_line.payment),
                "payment_entries": payment_entries,
            },
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500, detail=f"Error voiding payment line: {str(e)}"
        )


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
#         store_result = await db.execute(
#             select(StoreMaster.business_date, StoreMaster.store_code)
#         )
#         row = store_result.first()
#         if not row:
#             raise HTTPException(
#                 status_code=400, detail="Business date not found in StoreMaster."
#             )
#         business_date, store_code = row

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


@router.post("/check-tender")
async def check_tender(
    payload: PaymentRequestSchema,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        tender_id = payload.tender_id
        amount = Decimal(str(payload.payment_amount))

        if amount <= 0:
            raise HTTPException(status_code=400, detail="Amount must be greater than 0")

        stmt = select(TenderMaster).where(TenderMaster.tender_id == tender_id)
        result = await db.execute(stmt)
        tender = result.scalar_one_or_none()

        if not tender:
            raise HTTPException(status_code=404, detail="Tender not found")

        # Step 2: Validate transaction header
        pos_header = await get_transaction_header(db, payload.unique_no)

        payment_entries = await get_payment_entries_by_transaction(
            payload.unique_no, db
        )
        total_paid_after = sum(p["payment"] for p in payment_entries)
        remaining_amount = float(
            max(
                Decimal("0.00"),
                pos_header.gross_amount - Decimal(str(total_paid_after)),
            )
        )

        # Step 4: Validate payment rules
        total_due = Decimal(pos_header.gross_amount or 0)
        min_allowed = Decimal(tender.min_amount_allowed or 0)
        max_allowed = Decimal(tender.max_amount_allowed or 0)
        over_tender_allowed = tender.over_tender_allowed

        if not pos_header:
            raise HTTPException(status_code=404, detail="Transaction not found")

        if pos_header.time_when_payment_ended:
            raise HTTPException(
                status_code=400, detail="Payment already completed for this transaction"
            )

        if min_allowed > 0 and amount < min_allowed:
            raise HTTPException(
                status_code=400,
                detail=f"Amount must be at least {min_allowed} for this tender",
            )
        if max_allowed > 0 and amount > max_allowed:
            raise HTTPException(
                status_code=400,
                detail=f"Amount cannot exceed {max_allowed} for this tender",
            )

        # Validation for total due and remaining amount
        if amount > total_due and tender.over_tender_allowed == False:
            raise HTTPException(
                status_code=400,
                detail=f"Payment amount cannot exceed total due amount of {round(total_due, 2)}",
            )

        amount_in_paise = int(payload.payment_amount * 100)
        # txn_payload = f"{payload.unique_no},{amount_in_paise}"
        txn_payload = f"{amount_in_paise}"

        return {
            "status": "success",
            "message": "Tender and amount are valid.",
            "transaction_type": tender.online_transaction_type,
            "transaction_payload": txn_payload,
        }
    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=str(e))


@router.post("/end-payment/", dependencies=[Depends(check_permissions)])
async def end_payment(
    unique_no: str = Query(..., description="Transaction unique number"),
    # db: AsyncSession = Depends(get_app_db),
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    try:
        config = await get_store_config(db)

        # === Fetch Transaction Header ===
        stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
        result = await db.execute(stmt)
        pos_header_billing = result.scalar_one_or_none()

        if not pos_header_billing:
            raise HTTPException(status_code=404, detail="Transaction not found")

        # === Fetch Active Till ===
        mac_id = current_user.get("mac_id")
        till_stmt = select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == current_user.get("user_id"),
            TillStatus.till_assign_status == True,
        )
        till_result = await db.execute(till_stmt)
        till = till_result.scalar_one_or_none()

        if not till:
            raise HTTPException(
                status_code=404, detail="No active till found for this user"
            )

        # === Fetch Total Paid (Exclude Change Back) ===
        stmt = select(
            func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0)
        ).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_no,
            TransactionPaymentEntryPosBilling.change_back == False,
            TransactionPaymentEntryPosBilling.status != "voided",
        )
        result = await db.execute(stmt)
        total_paid = Decimal(result.scalar() or 0)
        total_due = Decimal(pos_header_billing.gross_amount or 0)
        remaining_amount = total_due - total_paid

        # === Calculate Change Back and Rounding ===
        change_back = total_paid - total_due
        rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
        rounding_difference = change_back - rounded_change_back

        if remaining_amount >= 0.5:
            raise HTTPException(
                status_code=400,
                detail=f"Total payment ({round(total_paid, 2)}) is less than the due amount ({round(total_due,2)}).",
            )

        # === Calculate Net Cash to Add in Till ===
        net_cash_to_add = total_paid - rounded_change_back
        current_till_amount = till.till_amount
        new_till_amount = current_till_amount + net_cash_to_add

        # === Determine if Cash Pull is Needed ===
        cash_pull = False
        if new_till_amount > config["max_till_amount"]:
            cash_pull = True

        entries_to_add = []

        # === Add Change Back Entry ===
        if rounded_change_back >= 0.5:
            stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no
            )
            result = await db.execute(stmt)
            max_line_no = result.scalar()
            next_line_no = (max_line_no or 0) + 1

            current_time = datetime.now().replace(microsecond=0)

            entries_to_add.append(
                TransactionPaymentEntryPosBilling(
                    unique_number=unique_no,
                    line_no=next_line_no,
                    receipt_no=pos_header_billing.receipt_no,
                    bill_no=pos_header_billing.bill_no,
                    store_code=pos_header_billing.store_code,
                    pos_terminal_no=pos_header_billing.pos_terminal_no,
                    pos_terminal_no_created_on=pos_header_billing.pos_terminal_no_created_on,
                    billing_end_date=current_time.date(),
                    time=current_time.time(),
                    employee_code=current_user.get("user_id"),
                    tender_code=1,
                    tender_name="Cash",
                    payment=-rounded_change_back,
                    change_back=True,
                    rounding=round(rounding_difference, 2),
                )
            )

        # === Update Till Amount ===
        till.till_amount = new_till_amount
        db.add(till)

        # === Update Header Time ===
        formatted_time_str = datetime.now().strftime("%H:%M:%S")
        pos_header_billing.time_when_payment_ended = formatted_time_str
        db.add(pos_header_billing)

        if entries_to_add:
            db.add_all(entries_to_add)

        await db.flush()

        try:
            # === Call Sync ORM-based close_payment via run_in_threadpool ===
            result = await close_payment(db, unique_no, current_user["short_code"], background_tasks)
            if result != "SUCCESS":
                raise HTTPException(status_code=500, detail="Failed to close payment")

            message = "Payment closed successfully."

        except Exception as sp_error:
            await db.rollback()
            raise HTTPException(
                status_code=500,
                detail=f"Payment finalization error. [{str(sp_error)}]",
            )

        return {
            "message": message,
            "change_returned": rounded_change_back if rounded_change_back > 0 else 0.0,
            "item_count": pos_header_billing.total_items_in_bill,
            "quantity": pos_header_billing.total_quantity_in_bill,
            "till_amount": float(till.till_amount),
            "cash_pull": cash_pull,
            "max_till_amount": config["max_till_amount"],
        }

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=str(e))


async def close_kiosk_transaction(
    db: AsyncSession,
    unique_number: str,
    employee_code: str,
    token_id: str,
    background_tasks: BackgroundTasks,
    is_change_back: bool = True,
) -> str:
    billing_end_dt = datetime.now()

    manager_code = None
    # billing_date = await get_billing_date(db)
    try:
        bill_date_obj = await get_billing_date(db)
        billing_date = bill_date_obj["billing_date"]
        # Step 1: Get receipt sequence
        try:
            result = await db.execute(
                select(ManagerActionLog)
                .where(ManagerActionLog.unique_number == unique_number)
                .order_by(
                    desc(ManagerActionLog.login_date), desc(ManagerActionLog.login_time)
                )
                .limit(1)
            )
            latest_log = result.scalar_one_or_none()

            if latest_log:
                manager_code = latest_log.manager_code
        except:
            print("Latest entry not found in the manager log")

        receipt_seq_stmt = select(TransactionReceiptSequence).where(
            TransactionReceiptSequence.short_code == token_id
        )
        receipt_seq_obj = (await db.execute(receipt_seq_stmt)).scalar_one_or_none()

        if not receipt_seq_obj:
            raise ValueError(f"Invalid token_id: {token_id}")

        receipt_sequence = receipt_seq_obj.receipt_sequence

        # Step 2: Fetch billing header
        billing_header_stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_number
        )
        billing_header = (await db.execute(billing_header_stmt)).scalar_one_or_none()

        if not billing_header:
            raise ValueError(f"No transaction found for unique_number: {unique_number}")

        receipt_no = billing_header.receipt_no
        park_time = billing_header.park_time

        voucher_stmt = select(CouponMaster).where(
            CouponMaster.issued_unique_no == unique_number,
            CouponMaster.status == "in-progress",
        )
        voucher_result = await db.execute(voucher_stmt)
        voucher_entry = voucher_result.scalar_one_or_none()
        if voucher_entry:
            voucher_entry.status = "active"
            db.add(voucher_entry)
            db.commit()

        receipt_sequence = receipt_seq_obj.receipt_sequence

        # Step 3: Sum of payment
        payment_total_stmt = select(
            func.sum(TransactionPaymentEntryPosBilling.payment)
        ).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_number,
            TransactionPaymentEntryPosBilling.status != "voided",
        )
        payment_total = (await db.execute(payment_total_stmt)).scalar() or 0
        billing_header.payment = payment_total
        if is_change_back:
            payment_total = billing_header.gross_amount
        rounding_difference = payment_total - billing_header.gross_amount
        billing_header.rounding = rounding_difference

        # Step 4: Insert payment entries
        payment_entries_stmt = select(TransactionPaymentEntryPosBilling).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_number
        )
        payment_entries = (await db.execute(payment_entries_stmt)).scalars().all()

        db.add_all(
            [
                TransactionPaymentEntry(
                    unique_number=entry.unique_number,
                    line_no=entry.line_no,
                    receipt_no=receipt_no,
                    bill_no=entry.bill_no,
                    store_code=entry.store_code,
                    billing_end_date=billing_date,
                    time=billing_end_dt.time(),
                    employee_code=employee_code,
                    tender_code=entry.tender_code,
                    tender_name=entry.tender_name,
                    payment=entry.payment,
                    change_back=entry.change_back,
                    status=entry.status,
                    pos_terminal_no=entry.pos_terminal_no,
                    pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                    rounding=Decimal(str(entry.rounding)).quantize(
                        Decimal("0.01"), rounding=ROUND_HALF_UP
                    ),
                    coupon_unique_number=(
                        entry.coupon_unique_number
                        if entry.coupon_unique_number
                        else None
                    ),
                )
                for entry in payment_entries
            ]
        )

        # Step 5: Insert sales entries
        sales_entries_stmt = select(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number
            == unique_number
            # TransactionSalesEntryPosBilling.status == 'Sales'
        )
        sales_entries = (await db.execute(sales_entries_stmt)).scalars().all()

        db.add_all(
            [
                TransactionSalesEntry(
                    unique_number=sale.unique_number,
                    line_no=sale.line_no,
                    receipt_no=receipt_no,
                    bill_no=sale.bill_no,
                    store_code=sale.store_code,
                    billing_end_date=billing_date,
                    time=sale.time,
                    employee_code=employee_code,
                    item_code=sale.item_code,
                    item_description=sale.item_description,
                    item_unit_price=sale.item_unit_price,
                    item_quantity=sale.item_quantity,
                    item_discount_percent=sale.item_discount_percent or 0,
                    item_discount_amount=sale.item_discount_amount or 0,
                    manager_code=sale.manager_code,
                    item_manual_discount_percent=sale.item_manual_discount_percent or 0,
                    item_manual_discount_amount=sale.item_manual_discount_amount or 0,
                    cgst_percent=sale.cgst_percent,
                    cgst_amount=sale.cgst_amount,
                    sgst_percent=sale.sgst_percent,
                    sgst_amount=sale.sgst_amount,
                    net_amount=sale.net_amount,
                    total_amount=sale.total_amount,
                    gross_amount=sale.gross_amount,
                    deal_no=sale.deal_no or None,
                    deal_line_no=sale.deal_line_no or None,
                    deal_modifier_added_amount=(
                        sale.deal_modifier_added_amount
                        if sale.deal_modifier_added_amount is not None
                        else 0
                    ),
                    deal_modifier_code=sale.deal_modifier_code or "",
                    status=sale.status,
                    item_modifier=sale.item_modifier or 0,
                    channel=sale.channel,
                    pos_terminal_no=sale.pos_terminal_no,
                    pos_terminal_no_created_on=sale.pos_terminal_no_created_on,
                    add_on_no=sale.add_on_no,
                    add_on_line_no=sale.add_on_line_no,
                    rounding=sale.rounding,
                    rounded_discount=sale.rounded_discount,
                    roundvalue_post_disc=sale.roundvalue_post_disc,
                    actual_tax_amount=sale.actual_tax_amount,
                    round_tax_amount=sale.round_tax_amount,
                    round_gross_amount=sale.round_gross_amount,
                )
                for sale in sales_entries
            ]
        )

        # *******************KDS CODE***********************************************

        # ── NEW: look up employee_name ──────────────────────────────
        # emp_name_stmt = (
        #     select(UserMaster.user_name)
        #     .where(UserMaster.user_id == billing_header.employee_code)
        #     .limit(1)
        # )
        # employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""
        # sales_lines = [
        #     s for s in sales_entries if s.status and s.status.lower() == "sales"
        # ]

        # ── NEW: insert DISPLAY-header row ──────────────────────────
        # if sales_lines and park_time is None:

        #     db.add(
        #         TransactionHeaderDisplay(
        #             unique_number=billing_header.transaction_number,
        #             bill_no=billing_header.bill_no,
        #             store_code=billing_header.store_code,
        #             pos_terminal_no=billing_header.mac_id,
        #             receipt_no=receipt_no,
        #             billing_end_date=billing_date.get("billing_date"),
        #             billing_end_time=billing_end_dt.time(),
        #             kds_bump_time=None,  # waiting on kitchen
        #             presenter_bump_time=None,  # waiting on presenter
        #             employee_name=employee_name,
        #             employee_code=billing_header.employee_code,
        #             channel=billing_header.channel,
        #             status="KDS",  # default, but explicit is safer
        #             customer_phone_no=billing_header.mobile_number,
        #             item_quantity=billing_header.total_quantity_in_bill,
        #             items=billing_header.total_items_in_bill,
        #         )
        #     )

        #     # ── NEW: bulk-insert DISPLAY-sales rows ─────────────────────
        #     db.add_all(
        #         [
        #             TransactionSalesDisplay(
        #                 unique_number=sale.unique_number,
        #                 bill_no=sale.bill_no,
        #                 store_code=sale.store_code,
        #                 pos_terminal_no=billing_header.mac_id,
        #                 receipt_no=receipt_no,
        #                 line_no=sale.line_no,
        #                 item_code=sale.item_code,
        #                 item_description=sale.item_description,
        #                 item_quantity=sale.item_quantity,
        #                 channel=sale.channel,
        #             )
        #             for sale in sales_lines
        #         ]
        #     )

        # *******************END KDS CODE***********************************************

        # Step 6: Insert discount entries
        discount_entries_stmt = select(TransactionDiscountEntryPOSBilling).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number
        )
        discount_entries = (await db.execute(discount_entries_stmt)).scalars().all()

        db.add_all(
            [
                TransactionDiscountEntry(
                    unique_number=entry.unique_number,
                    bill_no=entry.bill_no,
                    store_code=entry.store_code,
                    pos_terminal_no=entry.pos_terminal_no,
                    pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                    receipt_no=receipt_no,
                    line_no=entry.line_no,
                    tse_line_no=entry.tse_line_no,
                    item_no=entry.item_no,
                    type_of_discount=entry.type_of_discount,
                    discount_perc=entry.discount_perc,
                    discount_amount=entry.discount_amount,
                    status=entry.status,
                )
                for entry in discount_entries
            ]
        )

        # Step 7: Insert header entry
        db.add(
            TransactionHeader(
                transaction_number=billing_header.transaction_number,
                bill_no=billing_header.bill_no,
                store_code=billing_header.store_code,
                receipt_no=receipt_no,
                billing_start_date=billing_header.billing_start_date,
                billing_end_date=billing_date,
                billing_start_time=billing_header.billing_start_time,
                billing_end_time=billing_end_dt.time(),
                employee_code=employee_code,
                time_when_payment_started=billing_header.time_when_payment_started,
                time_when_payment_ended=billing_end_dt.time(),
                total_quantity_in_bill=billing_header.total_quantity_in_bill,
                total_items_in_bill=billing_header.total_items_in_bill,
                total_discount_amount=billing_header.total_discount_amount,
                total_manual_discount_amount=billing_header.total_manual_discount_amount,
                total_system_discount_amount=billing_header.total_system_discount_amount,
                total_net_amount=billing_header.total_net_amount,
                cgst_amount=billing_header.cgst_amount,
                sgst_amount=billing_header.sgst_amount,
                gross_amount=billing_header.gross_amount,
                payment=payment_total,
                status=billing_header.status,
                manager_code=(
                    manager_code if manager_code else billing_header.manager_code
                ),
                mobile_number=billing_header.mobile_number,
                channel=billing_header.channel,
                pos_terminal_no=billing_header.pos_terminal_no,
                pos_terminal_no_created_on=billing_header.pos_terminal_no_created_on,
                total_amount=billing_header.total_amount,
                rounding=billing_header.rounding,
                rounded_discount=billing_header.rounded_discount,
                roundvalue_post_disc=billing_header.roundvalue_post_disc,
                actual_tax_amount=billing_header.actual_tax_amount,
                round_tax_amount=billing_header.round_tax_amount,
                round_gross_amount=billing_header.round_gross_amount,
                mac_id=billing_header.mac_id,
                vehicle_no=(
                    billing_header.vehicle_no if billing_header.vehicle_no else None
                ),
                park_time=(
                    billing_header.park_time if billing_header.park_time else None
                ),
                retrieve_park_time=(
                    billing_header.retrieve_park_time
                    if billing_header.retrieve_park_time
                    else None
                ),
                system_date=(
                    billing_header.system_date if billing_header.system_date else None
                ),
            )
        )
        # Update checkwise tenderwise (non-critical) - run in background
        background_tasks.add_task(
            background_process_checkwise_tenderwise,
            unique_number,
            db
        )
        logger.info(f"[CLOSE_KIOSK_TRANSACTION] Checkwise tenderwise queued for background processing")


        # Step 8: Cleanup temp tables
        # coupon_master = select(TransactionDiscountRecords).where(
        #     TransactionDiscountRecords.unique_number == unique_number
        # )
        # coupon_result = await db.execute(coupon_master)
        # coupon_entry = coupon_result.scalar_one_or_none()
        # if coupon_entry:
        #     if coupon_entry.coupon_Master_Id:
        #         try:
        #             print(f"Updating coupon entries for unique_number: {unique_number}")
        # await update_coupon_entries(unique_number, db)
        #     print("Coupon entries updated successfully.")
        # except Exception as e:
        #     print(f"Failed to update coupon entries for unique_number: {unique_number}. Error: {e}")
        # raise HTTPException(
        #     status_code=404, detail="Failed to add the update_coupon_entries."
        # )

        # kot_printer = await get_kot_printer_name(billing_header.store_code, db)

        # kot_blocks = await kot_receipt_block_handler(
        #     transaction_no=unique_number,
        #     db=db,
        # )

        # try:
        #     msg = await run_in_threadpool(
        #         print_receipt_from_json, kot_blocks, kot_printer
        #     )
        #     # return {"status": "success", "detail": msg}
        # except Exception as exc:
        #     # Bubble up any errors from Win32 layer
        #     raise HTTPException(status_code=500, detail=str(exc))

        # print_receipt_from_json(kot_blocks, kot_printer)

        # Delete from TransactionPaymentEntryPosBilling
        print(f"Deleting payment entries for unique_number: {unique_number}")
        await db.execute(
            delete(TransactionPaymentEntryPosBilling).where(
                TransactionPaymentEntryPosBilling.unique_number == unique_number
            )
        )

        # Delete from TransactionSalesEntryPosBilling
        print(f"Deleting sales entries for unique_number: {unique_number}")
        await db.execute(
            delete(TransactionSalesEntryPosBilling).where(
                TransactionSalesEntryPosBilling.unique_number == unique_number
            )
        )

        # Delete from TransactionDiscountEntryPOSBilling
        print(f"Deleting discount entries for unique_number: {unique_number}")
        await db.execute(
            delete(TransactionDiscountEntryPOSBilling).where(
                TransactionDiscountEntryPOSBilling.unique_number == unique_number
            )
        )

        # Delete from TransactionHeaderPosBilling
        print(f"Deleting transaction header for transaction_number: {unique_number}")
        await db.execute(
            delete(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == unique_number
            )
        )

        # Step 9: Update and pad receipt sequence
        new_seq = (int(receipt_sequence) + 1) % 10_000_000_000
        receipt_seq_obj.receipt_sequence = str(new_seq).zfill(10)
        print(f"Updated receipt sequence to: {receipt_seq_obj.receipt_sequence}")

        await db.commit()
        print("Transaction cleanup and receipt sequence update committed successfully.")

        return "SUCCESS"

    except Exception as e:
        await db.rollback()
        # Replace print with proper logging in production
        print(f"[ERROR] close_payment failed: {e}")
        return "FAILED"



@router.get("/get-tenders/")
async def get_tenders(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Get tenders sorted by TenderSequence table (Grouping, Subgroup, Tender Code)
    with sort numbers in each level.
    """
    try:
        # STEP 1: Get business_date & store_code
        store_row = (await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )).first()

        if not store_row:
            raise HTTPException(status_code=400, detail="Business date not found.")

        business_date, store_code = store_row

        # STEP 2: Build sequence mapping from TenderSequence table
        seq_result = await db.execute(select(TenderSequence))
        sequence_map = defaultdict(dict)

        for seq in seq_result.scalars().all():
            sequence_map[seq.type][seq.id] = seq.sequence

        # STEP 3: Fetch active tenders for store
        tenders_result = await db.execute(
            select(TenderMaster).where(
                and_(
                    TenderMaster.store_code == store_code,
                    TenderMaster.active_on_pos == 1,
                    TenderMaster.status == 1,
                )
            )
        )
        tenders = tenders_result.scalars().all()
        if not tenders:
            raise HTTPException(status_code=404, detail="No active tenders found.")

        # STEP 4: Group tenders
        grouped_tenders = defaultdict(lambda: defaultdict(list))
        for tender in tenders:
            if tender.tender_grouping == "Cash":
                denoms = ["50", "100", "200", "500"]
                for ind, denom in enumerate(denoms):
                    denom_value = float(denom)
                    if tender.min_amount_allowed <= denom_value <= tender.max_amount_allowed:
                        grouped_tenders[tender.tender_grouping]["Cash"].append({
                            "tender_id": tender.tender_id,
                            "tender_name": denom,
                            "tender_pos_sequence_id": ind,
                            "min_amount_allowed": tender.min_amount_allowed,
                            "max_amount_allowed": tender.max_amount_allowed,
                            "show_popup": tender.show_popup,
                            "over_tender_allowed": tender.over_tender_allowed,
                            "pop_up_type": tender.pop_up_type,
                            "payment_url": tender.payment_url,
                            "sort": sequence_map.get("Tender Code", {}).get(denom, 999)
                        })
            else:
                grouped_tenders[tender.tender_grouping][tender.tender_sub_grouping].append({
                    "tender_id": tender.tender_id,
                    "tender_name": tender.tender_name,
                    "tender_pos_sequence_id": tender.tender_pos_sequence_id,
                    "min_amount_allowed": tender.min_amount_allowed,
                    "max_amount_allowed": tender.max_amount_allowed,
                    "show_popup": tender.show_popup,
                    "over_tender_allowed": tender.over_tender_allowed,
                    "pop_up_type": tender.pop_up_type,
                    "payment_url": tender.payment_url,
                    "sort": sequence_map.get("Tender Code", {}).get(tender.tender_name, 999)
                })

        # STEP 5: Build final sorted structure with sort numbers
        sorted_response = []
        for grouping_name, sub_groups in grouped_tenders.items():
            grouping_seq = sequence_map.get("Tender Grouping", {}).get(grouping_name, 999)

            sorted_subgroups = []
            for sub_group_name, tenders_list in sub_groups.items():
                sub_group_seq = sequence_map.get("Tender Subgrouping", {}).get(sub_group_name, 999)

                tenders_list_sorted = sorted(tenders_list, key=lambda t: t["sort"])

                sorted_subgroups.append({
                    "sub_group_name": sub_group_name,
                    "sort": sub_group_seq,
                    "tenders": tenders_list_sorted
                })

            sorted_response.append({
                "grouping_name": grouping_name,
                "sort": grouping_seq,
                "sub_groups": sorted(sorted_subgroups, key=lambda x: x["sort"])
            })

        sorted_response = sorted(sorted_response, key=lambda x: x["sort"])

        return {"status": "success", "tenders": sorted_response}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving tenders: {str(e)}")

@router.get("/transaction-tag", response_model=List[str])
async def transaction_tag(db: AsyncSession = Depends(get_app_db)):
    stmt = (
        select(TransactionTagMaster.remark_description)
        .where(TransactionTagMaster.status == "1")
        .order_by(TransactionTagMaster.transaction_tag_id)
    )
    rows = (await db.execute(stmt)).scalars().all()

    if not rows:
        raise HTTPException(status_code=404, detail="No reasons found")

    return rows

@router.post("/transaction-tag-log")
async def create_transaction_log(
    data: TransactionTagIn, 
    db: AsyncSession = Depends(get_app_db)
):
    try:
        # Step 1: Get transaction header by unique_number
        header_stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == data.unique_number
        )
        header_result = await db.execute(header_stmt)
        header = header_result.scalar_one_or_none()

        if not header:
            raise HTTPException(status_code=404, detail="Transaction not found")

        # Step 2: Build log entry
        log_entry = TransactionLogs(
            unique_number=header.transaction_number,
            bill_no=header.bill_no,
            store_code=header.store_code,
            pos_terminal_no=header.pos_terminal_no,
            receipt_no=header.receipt_no,
            action_date=header.billing_end_date,   
            action_time=header.billing_end_time,
            employee_code=header.employee_code,
            manager_code=header.manager_code,
            type="TransTag",
            remarks=data.remark_description,
        )

        db.add(log_entry)
        await db.commit()
        await db.refresh(log_entry)

        # ✅ Step 3: Return ORM object directly
        return {
            "unique_number": log_entry.unique_number,
            "bill_no": log_entry.bill_no,
            "store_code": log_entry.store_code,
            "pos_terminal_no": log_entry.pos_terminal_no,
            "receipt_no": log_entry.receipt_no,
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

@router.put("/transaction-tag-log/complete/{unique_number}")
async def complete_transaction_tag_log(
    unique_number: str,
    db: AsyncSession = Depends(get_app_db)
):
    # 1) Get the (now completed) header
    header = (
        await db.execute(
            select(TransactionHeader).where(
                TransactionHeader.transaction_number == unique_number
            )
        )
    ).scalar_one_or_none()

    if not header:
        raise HTTPException(status_code=404, detail="Transaction not found")

    # 2) Get the TransTag log for this transaction (latest by receipt_no)
    log = (
        await db.execute(
            select(TransactionLogs)
            .where(
                TransactionLogs.unique_number == unique_number,
                TransactionLogs.type == "TransTag"
            )
            .order_by(desc(TransactionLogs.receipt_no))  # no id used
            .limit(1)
        )
    ).scalar_one_or_none()

    if not log:
        raise HTTPException(status_code=404, detail="No TransTag log found for this transaction")

    # 3) Update only the remaining fields you get after completion
    log.action_date   = header.billing_end_date
    log.action_time   = header.billing_end_time
    log.manager_code  = header.manager_code  # may be None if not set yet

    await db.commit()
    await db.refresh(log)

    return {
        "message": "TransTag log updated after transaction completion",
        "unique_number": log.unique_number,
        "bill_no": log.bill_no,
        "receipt_no": log.receipt_no,
        "action_date": log.action_date,
        "action_time": log.action_time,
        "manager_code": log.manager_code,
        "remarks": log.remarks,
    }


@router.get("/get-all-tenders/")
async def get_all_tenders(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Get tenders sorted by TenderSequence table (Grouping, Subgroup, Tender Code)
    with sort numbers in each level.
    """
    try:
        # STEP 1: Get business_date & store_code
        store_row = (await db.execute(
            select(StoreMaster.business_date, StoreMaster.store_code)
        )).first()

        if not store_row:
            raise HTTPException(status_code=400, detail="Business date not found.")

        business_date, store_code = store_row

        # STEP 2: Build sequence mapping from TenderSequence table
        seq_result = await db.execute(select(TenderSequence))
        sequence_map = defaultdict(dict)

        for seq in seq_result.scalars().all():
            sequence_map[seq.type][seq.id] = seq.sequence

        # STEP 3: Fetch active tenders for store
        tenders_result = await db.execute(
            select(TenderMaster).where(
                and_(
                    TenderMaster.store_code == store_code
                )
            )
        )
        tenders = tenders_result.scalars().all()
        if not tenders:
            raise HTTPException(status_code=404, detail="No active tenders found.")

        # STEP 4: Group tenders
        grouped_tenders = defaultdict(lambda: defaultdict(list))
        for tender in tenders:
            if tender.tender_grouping == "Cash":
                denoms = ["50", "100", "200", "500"]
                for ind, denom in enumerate(denoms):
                    denom_value = float(denom)
                    if tender.min_amount_allowed <= denom_value <= tender.max_amount_allowed:
                        grouped_tenders[tender.tender_grouping]["Cash"].append({
                            "tender_id": tender.tender_id,
                            "tender_name": denom,
                            "tender_pos_sequence_id": ind,
                            "min_amount_allowed": tender.min_amount_allowed,
                            "max_amount_allowed": tender.max_amount_allowed,
                            "show_popup": tender.show_popup,
                            "over_tender_allowed": tender.over_tender_allowed,
                            "pop_up_type": tender.pop_up_type,
                            "payment_url": tender.payment_url,
                            "sort": sequence_map.get("Tender Code", {}).get(denom, 999)
                        })
            else:
                grouped_tenders[tender.tender_grouping][tender.tender_sub_grouping].append({
                    "tender_id": tender.tender_id,
                    "tender_name": tender.tender_name,
                    "tender_pos_sequence_id": tender.tender_pos_sequence_id,
                    "min_amount_allowed": tender.min_amount_allowed,
                    "max_amount_allowed": tender.max_amount_allowed,
                    "show_popup": tender.show_popup,
                    "over_tender_allowed": tender.over_tender_allowed,
                    "pop_up_type": tender.pop_up_type,
                    "payment_url": tender.payment_url,
                    "sort": sequence_map.get("Tender Code", {}).get(tender.tender_name, 999)
                })

        # STEP 5: Build final sorted structure with sort numbers
        sorted_response = []
        for grouping_name, sub_groups in grouped_tenders.items():
            grouping_seq = sequence_map.get("Tender Grouping", {}).get(grouping_name, 999)

            sorted_subgroups = []
            for sub_group_name, tenders_list in sub_groups.items():
                sub_group_seq = sequence_map.get("Tender Subgrouping", {}).get(sub_group_name, 999)

                tenders_list_sorted = sorted(tenders_list, key=lambda t: t["sort"])

                sorted_subgroups.append({
                    "sub_group_name": sub_group_name,
                    "sort": sub_group_seq,
                    "tenders": tenders_list_sorted
                })

            sorted_response.append({
                "grouping_name": grouping_name,
                "sort": grouping_seq,
                "sub_groups": sorted(sorted_subgroups, key=lambda x: x["sort"])
            })

        sorted_response = sorted(sorted_response, key=lambda x: x["sort"])

        return {"status": "success", "tenders": sorted_response}

    except HTTPException:
        raise
    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Error retrieving tenders: {str(e)}")