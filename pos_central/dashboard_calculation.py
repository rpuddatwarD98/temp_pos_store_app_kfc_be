from decimal import ROUND_HALF_UP, Decimal
from typing import Optional
from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession
from config.database import get_app_db
from sqlalchemy import Date, DateTime as saDateTime, String, case, cast, extract, literal_column, select, desc,func, text
from fastapi import HTTPException, status
from pos_central.helper import get_billing_date
from pos_central.models import StoreSodEod, TransactionHeader, TransactionHeaderPosBilling, TransactionSalesEntry
from datetime import datetime, timedelta,date
from dateutil.relativedelta import relativedelta
from master_management.models import ChannelMaster, ItemMaster,DealHeader, StoreChannelMaster
from sqlalchemy import select, func, desc, or_, and_
from sqlalchemy.orm import aliased

# router = APIRouter()

router = APIRouter(
    prefix="/manager",  
    tags=["Manager"]
)

def sanitize(value):
    if value is None:
        return 0
    return int(round(float(value), 2))

@router.get("/department/gross-summary")
async def get_department_gross_summary(
    channel: Optional[str] = None,
    db: AsyncSession = Depends(get_app_db)
):
    try:
        sod_eod_result = await db.execute(
            select(StoreSodEod) 
            .order_by(StoreSodEod.sod_id.desc())   # latest entry by ID
            .limit(1)
        )
        eod_record: StoreSodEod = sod_eod_result.scalar()

        # ✅ Corrected business date logic
        if not eod_record:
            # No record at all → take latest billing date
            today = (await db.execute(
                select(func.max(cast(TransactionHeader.billing_end_date, Date)))
            )).scalar()
        elif eod_record.eod_date is None:
            # EOD not done → prefer business_date if present, else fallback
            today = eod_record.business_date or (
                await db.execute(
                    select(func.max(cast(TransactionHeader.billing_end_date, Date)))
                )
            ).scalar()
        else:
            # EOD done
            if eod_record.business_date:
                today = eod_record.business_date
            else:
                today = (await db.execute(
                    select(func.min(cast(TransactionHeader.billing_end_date, Date)))
                    .where(TransactionHeader.billing_end_date > eod_record.eod_date)
                )).scalar()

        print("BUSINESS DATE (calculated) =", today)

        if not today:
            return []

        yesterday = today - timedelta(days=1)
        previous_day = today - timedelta(days=2)
        last_week_same_day = today - timedelta(days=7)
        last_month_same_day = today - relativedelta(months=1)

        # ✅ Build base filters
        filters = [TransactionHeader.status != "voided"]

        if channel and channel.lower() != "all":
            filters.append(func.lower(ChannelMaster.channel_code) == channel.lower())

        # ✅ Query
        stmt = (
            select(
                func.extract("hour", TransactionHeader.billing_end_time).label("hour"),
                func.sum(
                    case(
                        (cast(TransactionHeader.billing_end_date, Date) == today,
                         TransactionHeader.gross_amount),
                        else_=0
                    )
                ).label("today"),
                func.sum(
                    case(
                        (cast(TransactionHeader.billing_end_date, Date) == yesterday,
                         TransactionHeader.gross_amount),
                        else_=0
                    )
                ).label("yesterday"),
                func.sum(
                    case(
                        (cast(TransactionHeader.billing_end_date, Date) == previous_day,
                         TransactionHeader.gross_amount),
                        else_=0
                    )
                ).label("previous"),
                func.sum(
                    case(
                        (cast(TransactionHeader.billing_end_date, Date) == last_week_same_day,
                         TransactionHeader.gross_amount),
                        else_=0
                    )
                ).label("lastweek"),
                func.sum(
                    case(
                        (cast(TransactionHeader.billing_end_date, Date) == last_month_same_day,
                         TransactionHeader.gross_amount),
                        else_=0
                    )
                ).label("lastmonth"),
            )
            .join(ChannelMaster, TransactionHeader.channel == ChannelMaster.channel_code)
            .where(*filters)
            .group_by(func.extract("hour", TransactionHeader.billing_end_time))
        )

        result = await db.execute(stmt)
        rows = {int(r.hour): r._asdict() for r in result.fetchall()}

        # ✅ Fill missing hours with 0
        hourly_data = []
        for hour in range(24):
            row = rows.get(hour, {
                "today": 0,
                "yesterday": 0,
                "previous": 0,
                "lastweek": 0,
                "lastmonth": 0
            })
            hourly_data.append({
                "id": f"{hour % 12 or 12} {'AM' if hour < 12 else 'PM'}",
                "today": sanitize(row["today"]),
                "yesterday": sanitize(row["yesterday"]),
                "previous": sanitize(row["previous"]),
                "lastweek_same_day": sanitize(row["lastweek"]),
                "lastmonth_same_day": sanitize(row["lastmonth"]),
            })

        return hourly_data

    except Exception as e:
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail=f"Error fetching department gross summary: {str(e)}"
        )
    
@router.get("/department/summary")
async def get_daily_summary(db: AsyncSession = Depends(get_app_db)):
    try:
        sod_eod_result = await db.execute(
            select(StoreSodEod) 
            .order_by(StoreSodEod.sod_id.desc())   # latest entry by ID
            .limit(1)
        )
        eod_record: StoreSodEod = sod_eod_result.scalar()

        # ✅ Corrected business date logic
        if not eod_record:
            # No record at all → take latest billing date
            today = (await db.execute(
                select(func.max(cast(TransactionHeader.billing_end_date, Date)))
            )).scalar()
        elif eod_record.eod_date is None:
            # EOD not done → prefer business_date if present, else fallback
            today = eod_record.business_date or (
                await db.execute(
                    select(func.max(cast(TransactionHeader.billing_end_date, Date)))
                )
            ).scalar()
        else:
            # EOD done
            if eod_record.business_date:
                today = eod_record.business_date
            else:
                today = (await db.execute(
                    select(func.min(cast(TransactionHeader.billing_end_date, Date)))
                    .where(TransactionHeader.billing_end_date > eod_record.eod_date)
                )).scalar()

        print("BUSINESS DATE (calculated) =", today)
        
        # billing_info = await get_billing_date(db)
        # billing_date = billing_info.get("billing_date") if isinstance(billing_info, dict) else None
        # print("Billing date =", billing_date)

        if not today:
            return [
                {"title": "Average order value", "value": "N/A", "icon": "rupee"},
                {"title": "Transaction Count", "value": "N/A", "icon": "receipt"},
                {"title": "Todays Best Seller", "value": "N/A", "icon": "meal"},
            ]

        # Filters: same billing date, exclude voided/cancelled
        date_filter = cast(TransactionHeader.billing_end_date, Date) == today
        valid_bill_filter = TransactionHeader.status.notin_(["voided", "cancelled"])

        # 1) Transaction count = DISTINCT bills (use header)
        tx_count_q = await db.execute(
            select(func.count(func.distinct(TransactionHeader.transaction_number)))
            .where(and_(date_filter, valid_bill_filter))
        )
        transaction_count = int(tx_count_q.scalar() or 0)

        # 2) Total gross = sum from header (1 row per bill)
        gross_q = await db.execute(
            select(func.coalesce(func.sum(TransactionHeader.gross_amount), 0))
            .where(and_(date_filter, valid_bill_filter))
        )
        total_gross_raw = gross_q.scalar() or 0
        total_gross = Decimal(str(total_gross_raw))

        # 3) Average order value
        avg_order_value = (
            (total_gross / Decimal(transaction_count)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
            if transaction_count else Decimal("0.00")
        )

        # 4) Today's best seller = top item by qty (exclude SCRAP/PACKAGING)
        best_item_row = await db.execute(
            select(
                ItemMaster.item_description,
                func.sum(TransactionSalesEntry.item_quantity).label("qty")
            )
            .join(ItemMaster, TransactionSalesEntry.item_code == ItemMaster.item_no)
            .join(TransactionHeader, TransactionHeader.transaction_number == TransactionSalesEntry.unique_number)
            .where(
                and_(
                    cast(TransactionHeader.billing_end_date, Date) == today,
                    valid_bill_filter,
                    ItemMaster.pos_menu_category.notin_(["SCRAP", "PACKAGING"]),
                    TransactionSalesEntry.item_quantity > 0,
                )
            )
            .group_by(ItemMaster.item_description)
            .order_by(desc("qty"))
            .limit(1)
        )
        best_item = best_item_row.first()
        best_seller_name = best_item[0] if best_item else None

        return [
            {"title": "Average order value", "value": f"₹{avg_order_value}", "icon": "rupee"},
            {"title": "Transaction Count", "value": transaction_count, "icon": "receipt"},
            {"title": "Todays Best Seller", "value": best_seller_name or "N/A", "icon": "meal"},
        ]

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Unexpected error: {str(e)}")


@router.get("/department/get-channel-dash")
async def get_channel_dash(db: AsyncSession = Depends(get_app_db)):
    try:        
        # Step 1: Get active channel codes for the store
        stmt = select(StoreChannelMaster.channel_code)
        result = await db.execute(stmt)
        channel_codes = result.scalars().all()

        if not channel_codes:
            return {"message": "No active channels found.", "channel": []}

        # Step 2: Get transaction count per channel
        stmt = (
            select(
                TransactionHeaderPosBilling.channel,
                func.count().label("txn_count")
            )
            .where(TransactionHeaderPosBilling.channel.in_(channel_codes))
            .group_by(TransactionHeaderPosBilling.channel)
        )
        result = await db.execute(stmt)
        rows = result.all()  # List of tuples [(channel1, count1), (channel2, count2), ...]

        # Convert to dictionary for fast lookup
        channel_count_map = {channel: count for channel, count in rows}
        # print("channel_count_map", channel_count_map)

        # Step 3: Build final response with name and count
        channel_object = []
        for code in channel_codes:
            channel_object.append({
                "name": code,
                "count": channel_count_map.get(code, 0)
            })

        return {"message": "Channel fetched successfully", "channel": channel_object}

    except Exception as e:
        raise HTTPException(status_code=500, detail=f"Internal Server Error: {e}")
