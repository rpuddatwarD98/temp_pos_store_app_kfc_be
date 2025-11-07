from datetime import datetime
from decimal import Decimal, getcontext, ROUND_HALF_UP
from typing import Any, Dict, Optional
import pytz
from sqlalchemy import desc, literal, select, update, func, text, delete
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi import HTTPException

from access_management.models import UserMaster
from .models import (
    ManagerActionLog,
    TillStatus,
    TransactionHeader,
    TransactionHeaderDisplay,
    TransactionHeaderPosBilling,
    TransactionPaymentEntry,
    TransactionPaymentEntryPosBilling,
    TransactionReceiptSequence,
    TransactionSalesDisplay,
    TransactionSalesEntry,
    TransactionSalesEntryPosBilling,
)
from master_management.models import (
    TransactionDiscountEntry,
    TransactionDiscountEntryPOSBilling,
    TransactionDiscountRecords,
)
from pos_central.helper import get_billing_date, get_store_config

# from pos_central.till import close_payment  # Adjust import

getcontext().prec = 28  # High precision Decimal arithmetic

_Q2 = lambda d: d.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)


# working

# async def apply_discount_to_sales_entries(
#     unique_number: str,
#     discount_type: str,
#     discount_value: Decimal,
#     db: AsyncSession
# ) -> None:
#     # Fetch header
#     header_stmt = select(TransactionHeaderPosBilling).where(
#         TransactionHeaderPosBilling.transaction_number == unique_number
#     )
#     header_result = await db.execute(header_stmt)
#     header = header_result.scalar_one_or_none()
#     if not header:
#         raise ValueError(f"No transaction header found for unique_number: {unique_number}")

#     # Fetch sales items
#     sales_stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales"
#     )
#     result = await db.execute(sales_stmt)
#     entries = result.scalars().all()
#     if not entries:
#         raise ValueError("No valid sales entries found.")

#     # Calculate per-entry effective price (unit_price × quantity)
#     effective_prices = []
#     total_effective_price = Decimal("0")

#     for entry in entries:
#         unit_price = entry.item_unit_price or Decimal("0")
#         quantity = entry.item_quantity or 0
#         effective_price = unit_price * quantity
#         effective_prices.append((entry, effective_price))
#         total_effective_price += effective_price

#     if total_effective_price == 0:
#         raise ValueError("Total effective price is 0; cannot apply discount.")

#     total_discount_applied = Decimal("0")

#     for entry, effective_price in effective_prices:
#         entry.total_amount = effective_price

#         if discount_type == "amount":
#             item_share = effective_price / total_effective_price
#             item_discount_percent = item_share * Decimal("100")
#             item_discount_amount = item_share * discount_value

#         elif discount_type == "percentage":
#             item_discount_percent = discount_value
#             item_discount_amount = (effective_price * discount_value) / Decimal("100")

#         else:
#             raise ValueError("Invalid discount_type")

#         net_amount = effective_price - item_discount_amount
#         cgst = entry.cgst_amount or Decimal("0")
#         sgst = entry.sgst_amount or Decimal("0")
#         gross_amount = net_amount + cgst + sgst

#         entry.item_manual_discount_percent = item_discount_percent
#         entry.item_manual_discount_amount = item_discount_amount
#         entry.net_amount = net_amount
#         entry.gross_amount = gross_amount

#         total_discount_applied += item_discount_amount

#     # Set header discount
#     header.total_discount_amount = discount_value if discount_type == "amount" else total_discount_applied

#     await db.commit()


# async def apply_discount_to_sales_entries(
#     unique_number: str,
#     discount_type: str,
#     discount_value: Decimal,
#     db: AsyncSession
# ):
#     stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales"
#     )
#     result = await db.execute(stmt)
#     sales_items = result.scalars().all()

#     if not sales_items:
#         raise ValueError("No eligible sales items found for discount application.")

#     total_price = sum(
#         (item.item_unit_price or Decimal("0")) * (item.item_quantity or 0)
#         for item in sales_items
#     )
#     print(f"[DISCOUNT APPLY] Total cart value for distribution: {total_price}")

#     discount_stmt = select(TransactionDiscountRecords).where(
#         TransactionDiscountRecords.unique_number == unique_number
#     )
#     discount_result = await db.execute(discount_stmt)
#     discount_records = discount_result.scalars().all()

#     for item in sales_items:
#         item_total = (item.item_unit_price or Decimal("0")) * (item.item_quantity or 0)
#         cumulative_discount_amount = Decimal("0")

#         for disc in discount_records:
#             if disc.type_of_discount == "amount":
#                 share = (item_total / total_price) * Decimal(disc.discount_amount or 0)
#             elif disc.type_of_discount == "percentage":
#                 share = (item_total * Decimal(disc.discount_perc or 0)) / Decimal("100")
#             else:
#                 share = Decimal("0")

#             cumulative_discount_amount += share

#         item.item_manual_discount_amount = cumulative_discount_amount
#         item.item_manual_discount_percent = (cumulative_discount_amount / item_total * 100) if item_total > 0 else 0
#         item.net_amount = item_total - cumulative_discount_amount

#         item.cgst_amount = (item.net_amount * (item.cgst_percent or 0)) / Decimal("100")
#         item.sgst_amount = (item.net_amount * (item.sgst_percent or 0)) / Decimal("100")
#         item.gross_amount = item.net_amount + item.cgst_amount + item.sgst_amount
#         item.total_amount = item_total

#         print(f"[ITEM UPDATED] Item: {item.item_code}, Discount: {cumulative_discount_amount}, Net: {item.net_amount}")
#         db.add(item)

#     await db.commit()
#     print("[DISCOUNT APPLY] Discounts applied and committed.")


# ROUNDED OFF
# async def apply_discount_to_sales_entries(
#     unique_number: str,
#     discount_type: str,  # still passed in but now optional to use
#     discount_value: Decimal,  # idem
#     db: AsyncSession,
# ):
#     # ──────────────────────────────────────────────────────────────────────────
#     # 1️⃣  Fetch eligible sales lines
#     # ──────────────────────────────────────────────────────────────────────────
#     stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales",
#     )
#     sales_items = (await db.execute(stmt)).scalars().all()

#     if not sales_items:
#         raise ValueError("No eligible sales items found for discount application.")

#     # include modifier add-ons in the line total (matches cart total logic)
#     def line_total(item) -> Decimal:
#         unit = item.item_unit_price or Decimal("0")
#         mod = item.deal_modifier_added_amount or Decimal("0")
#         qty = item.item_quantity or 0
#         return (unit + mod) * qty

#     total_price = sum(line_total(item) for item in sales_items)
#     if total_price == 0:
#         return  # avoid divide-by-zero

#     print(f"[DISCOUNT APPLY] Total cart value for distribution: {total_price}")

#     # ──────────────────────────────────────────────────────────────────────────
#     # 2️⃣  Pull all discount records for this cart
#     #     (includes the one just inserted)
#     # ──────────────────────────────────────────────────────────────────────────
#     discount_records = (
#         (
#             await db.execute(
#                 select(TransactionDiscountRecords).where(
#                     TransactionDiscountRecords.unique_number == unique_number
#                 )
#             )
#         )
#         .scalars()
#         .all()
#     )

#     # ──────────────────────────────────────────────────────────────────────────
#     # 3️⃣  Recompute line-level discounts from scratch
#     # ──────────────────────────────────────────────────────────────────────────
#     for item in sales_items:
#         item_total = line_total(item)
#         cumulative_discount_amount = Decimal("0.00")

#         for disc in discount_records:
#             if disc.type_of_discount == "amount":
#                 # Fixed amount — prorate by line share
#                 share = (item_total / total_price) * Decimal(disc.discount_amount or 0)

#             elif disc.type_of_discount == "percentage":
#                 if (
#                     disc.discount_amount_equivalent
#                     and Decimal(disc.discount_amount_equivalent) > 0
#                 ):
#                     # CAP in effect → treat like a fixed amount (prorated)
#                     share = (item_total / total_price) * Decimal(
#                         disc.discount_amount_equivalent
#                     )
#                 else:
#                     # Regular % discount
#                     share = (item_total * Decimal(disc.discount_perc or 0)) / Decimal(
#                         "100"
#                     )
#             else:
#                 share = Decimal("0")

#             cumulative_discount_amount += share

#         # ───────── update the item ─────────
#         item.item_manual_discount_amount = cumulative_discount_amount.quantize(
#             Decimal("0.01")
#         )
#         item.item_manual_discount_percent = (
#             (cumulative_discount_amount / item_total * 100).quantize(Decimal("0.01"))
#             if item_total > 0
#             else Decimal("0.00")
#         )
#         item.net_amount = (item_total - cumulative_discount_amount).quantize(
#             Decimal("0.01")
#         )

#         item.cgst_amount = (
#             item.net_amount * (item.cgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"))
#         item.sgst_amount = (
#             item.net_amount * (item.sgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"))
#         item.gross_amount = (
#             item.net_amount + item.cgst_amount + item.sgst_amount
#         ).quantize(Decimal("0.01"))
#         item.total_amount = item_total

#         print(
#             f"[ITEM UPDATED] Item: {item.item_code}, "
#             f"Discount: {item.item_manual_discount_amount}, "
#             f"Net: {item.net_amount}"
#         )
#         db.add(item)

#     # ──────────────────────────────────────────────────────────────────────────
#     # 4️⃣  Commit once per call
#     # ──────────────────────────────────────────────────────────────────────────
#     await db.commit()
#     print("[DISCOUNT APPLY] Discounts applied and committed.")


# async def reset_discount_on_sales_entries(
#     unique_number: str,
#     db: AsyncSession
# ) -> None:
#     # Step 1: Fetch header
#     header_stmt = select(TransactionHeaderPosBilling).where(
#         TransactionHeaderPosBilling.transaction_number == unique_number
#     )
#     header_result = await db.execute(header_stmt)
#     header = header_result.scalar_one_or_none()
#     if not header:
#         raise ValueError(f"No transaction header found for unique_number: {unique_number}")

#     # Step 2: Fetch sales entries
#     entries_stmt = select(TransactionSalesEntryPosBilling).where(
#         TransactionSalesEntryPosBilling.unique_number == unique_number,
#         TransactionSalesEntryPosBilling.status == "sales"
#     )
#     entries_result = await db.execute(entries_stmt)
#     entries = entries_result.scalars().all()
#     if not entries:
#         raise ValueError(f"No sales entries with status='sales' found for unique_number: {unique_number}")

#     for entry in entries:
#         unit_price = entry.item_unit_price or Decimal("0")
#         quantity = entry.item_quantity or 0
#         effective_price = unit_price * quantity
#         cgst = entry.cgst_amount or Decimal("0")
#         sgst = entry.sgst_amount or Decimal("0")

#         entry.total_amount = effective_price
#         entry.item_manual_discount_percent = None
#         entry.item_manual_discount_amount = None
#         entry.net_amount = effective_price
#         entry.gross_amount = effective_price + cgst + sgst

#     header.total_discount_amount = None

#     await db.commit()


async def apply_discount_to_sales_entries(
    unique_number: str,
    discount_type: str,  # still passed in but now optional to use
    discount_value: Decimal,  # idem
    db: AsyncSession,
):
    # ──────────────────────────────────────────────────────────────────────────
    # 1️⃣  Fetch eligible sales lines
    # ──────────────────────────────────────────────────────────────────────────
    stmt = select(TransactionSalesEntryPosBilling).where(
        TransactionSalesEntryPosBilling.unique_number == unique_number,
        TransactionSalesEntryPosBilling.status == "sales",
    )
    sales_items = (await db.execute(stmt)).scalars().all()

    if not sales_items:
        raise ValueError("No eligible sales items found for discount application.")

    # include modifier add-ons in the line total (matches cart total logic)
    def line_total(item) -> Decimal:
        unit = item.item_unit_price or Decimal("0")
        mod = item.deal_modifier_added_amount or Decimal("0")
        qty = item.item_quantity or 0
        return (unit + mod) * qty

    total_price = sum(line_total(item) for item in sales_items)
    if total_price == 0:
        return  # avoid divide-by-zero

    print(f"[DISCOUNT APPLY] Total cart value for distribution: {total_price}")

    # ──────────────────────────────────────────────────────────────────────────
    # 2️⃣  Pull all discount records for this cart
    # ──────────────────────────────────────────────────────────────────────────
    discount_records = (
        (
            await db.execute(
                select(TransactionDiscountRecords).where(
                    TransactionDiscountRecords.unique_number == unique_number
                )
            )
        )
        .scalars()
        .all()
    )

    # ──────────────────────────────────────────────────────────────────────────
    # 3️⃣  Recompute line-level discounts from scratch
    # ──────────────────────────────────────────────────────────────────────────
    for item in sales_items:
        item_total = line_total(item)
        cumulative_discount_amount = Decimal("0")

        for disc in discount_records:
            if disc.type_of_discount == "amount":
                # Fixed amount — prorate by line share
                share = (item_total / total_price) * Decimal(disc.discount_amount or 0)

            elif disc.type_of_discount == "percentage":
                if (
                    disc.discount_amount_equivalent
                    and Decimal(disc.discount_amount_equivalent) > 0
                ):
                    # CAP in effect → treat like a fixed amount (prorated)
                    share = (item_total / total_price) * Decimal(
                        disc.discount_amount_equivalent
                    )
                else:
                    # Regular % discount
                    share = (item_total * Decimal(disc.discount_perc or 0)) / Decimal(
                        "100"
                    )
            else:
                share = Decimal("0")

            cumulative_discount_amount += share

        # ───────── update the item ─────────
        item.item_manual_discount_amount = cumulative_discount_amount.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.item_manual_discount_percent = (
            (cumulative_discount_amount / item_total * 100).quantize(
                Decimal("0.01"), rounding=ROUND_HALF_UP
            )
            if item_total > 0
            else Decimal("0")
        )
        item.net_amount = (item_total - cumulative_discount_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        item.cgst_amount = (
            item.net_amount * (item.cgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.sgst_amount = (
            item.net_amount * (item.sgst_percent or 0) / Decimal("100")
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.gross_amount = (
            item.net_amount + item.cgst_amount + item.sgst_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.total_amount = item_total.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )  # unchanged
        item.rounded_discount = cumulative_discount_amount.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.roundvalue_post_disc = item.net_amount.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.actual_tax_amount = (item.cgst_amount + item.sgst_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.round_tax_amount = item.actual_tax_amount.quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )
        item.round_gross_amount = (
            item.roundvalue_post_disc + item.round_tax_amount
        ).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
        item.rounding = (item.gross_amount - item.round_gross_amount).quantize(
            Decimal("0.01"), rounding=ROUND_HALF_UP
        )

        print(
            f"[ITEM UPDATED] Item: {item.item_code}, "
            f"Discount: {item.item_manual_discount_amount}, "
            f"Net: {item.net_amount}"
        )
        db.add(item)

    # ──────────────────────────────────────────────────────────────────────────
    # 4️⃣  Commit once per call
    # ──────────────────────────────────────────────────────────────────────────
    await db.commit()
    print("[DISCOUNT APPLY] Discounts applied and committed.")


# async def reset_discount_on_sales_entries(
#     unique_number: str,
#     db: AsyncSession,
# ) -> None:
#     """
#     Archive (not delete) all discounts for the given cart and
#     recompute item/header totals as if no discounts exist.
#     """

#     # ──────────────────────────────────────────────────────────────
#     # 1️⃣  Header row
#     # ──────────────────────────────────────────────────────────────
#     header = (
#         await db.execute(
#             select(TransactionHeaderPosBilling).where(
#                 TransactionHeaderPosBilling.transaction_number == unique_number
#             )
#         )
#     ).scalar_one_or_none()

#     if header is None:
#         raise ValueError(f"No header for unique_number={unique_number}")

#     # ──────────────────────────────────────────────────────────────
#     # 2️⃣  Sales lines
#     # ──────────────────────────────────────────────────────────────
#     sales_items = (
#         (
#             await db.execute(
#                 select(TransactionSalesEntryPosBilling).where(
#                     TransactionSalesEntryPosBilling.unique_number == unique_number,
#                     TransactionSalesEntryPosBilling.status == "sales",
#                 )
#             )
#         )
#         .scalars()
#         .all()
#     )

#     if not sales_items:
#         raise ValueError("No sales-status lines to reset")

#     # Helper: total with modifier add-ons
#     def line_base(item):
#         base = item.item_unit_price or Decimal("0.00")
#         mod = item.deal_modifier_added_amount or Decimal("0.00")
#         qty = item.item_quantity or 0
#         return (base + mod) * qty

#     # ──────────────────────────────────────────────────────────────
#     # 3️⃣  Archive discount records & entry rows
#     # ──────────────────────────────────────────────────────────────
#     await db.execute(
#         update(TransactionDiscountRecords)
#         .where(
#             TransactionDiscountRecords.unique_number == unique_number,
#             TransactionDiscountRecords.is_active == True,
#         )
#         .values(is_active=False)
#     )

#     await db.execute(
#         update(TransactionDiscountEntryPOSBilling)
#         .where(
#             TransactionDiscountEntryPOSBilling.unique_number == unique_number,
#             TransactionDiscountEntryPOSBilling.status != "voided",
#         )
#         .values(status="voided")
#     )

#     # ──────────────────────────────────────────────────────────────
#     # 4️⃣  Recompute each line with no discounts
#     # ──────────────────────────────────────────────────────────────
#     for item in sales_items:
#         base_total = line_base(item)

#         item.item_manual_discount_percent = Decimal("0.00")
#         item.item_manual_discount_amount = Decimal("0.00")

#         item.net_amount = base_total
#         item.cgst_amount = (
#             item.net_amount * (item.cgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"))
#         item.sgst_amount = (
#             item.net_amount * (item.sgst_percent or 0) / Decimal("100")
#         ).quantize(Decimal("0.01"))
#         item.gross_amount = (
#             item.net_amount + item.cgst_amount + item.sgst_amount
#         ).quantize(Decimal("0.01"))
#         item.total_amount = base_total

#         db.add(item)

#     # ──────────────────────────────────────────────────────────────
#     # 5️⃣  Reset header discount total
#     # ──────────────────────────────────────────────────────────────
#     header.total_discount_amount = Decimal("0.00")
#     db.add(header)

#     # ──────────────────────────────────────────────────────────────
#     # 6️⃣  Commit once
#     # ──────────────────────────────────────────────────────────────
#     await db.commit()


# async def reset_discount_on_sales_entries(
#     unique_number: str,
#     db: AsyncSession,
# ) -> None:
#     """
#     Archive (not delete) all discounts for the given cart and
#     recompute item/header totals as if no discounts exist.
#     """

#     # ──────────────────────────────────────────────────────────────
#     # 1️⃣  Header row
#     # ──────────────────────────────────────────────────────────────
#     header = (
#         await db.execute(
#             select(TransactionHeaderPosBilling).where(
#                 TransactionHeaderPosBilling.transaction_number == unique_number
#             )
#         )
#     ).scalar_one_or_none()

#     if header is None:
#         raise ValueError(f"No header for unique_number={unique_number}")

#     # ──────────────────────────────────────────────────────────────
#     # 2️⃣  Sales lines
#     # ──────────────────────────────────────────────────────────────
#     sales_items = (
#         (
#             await db.execute(
#                 select(TransactionSalesEntryPosBilling).where(
#                     TransactionSalesEntryPosBilling.unique_number == unique_number,
#                     TransactionSalesEntryPosBilling.status == "sales",
#                 )
#             )
#         )
#         .scalars()
#         .all()
#     )

#     if not sales_items:
#         raise ValueError("No sales-status lines to reset")

#     # Helper: total with modifier add-ons
#     def line_base(item):
#         base = item.item_unit_price or Decimal("0.00")
#         mod = item.deal_modifier_added_amount or Decimal("0.00")
#         qty = item.item_quantity or 0
#         return (base + mod) * qty

#     # ──────────────────────────────────────────────────────────────
#     # 3️⃣  Archive discount records & entry rows
#     # ──────────────────────────────────────────────────────────────
#     await db.execute(
#         update(TransactionDiscountRecords)
#         .where(
#             TransactionDiscountRecords.unique_number == unique_number,
#             TransactionDiscountRecords.is_active == True,
#         )
#         .values(is_active=False)
#     )

#     await db.execute(
#         update(TransactionDiscountEntryPOSBilling)
#         .where(
#             TransactionDiscountEntryPOSBilling.unique_number == unique_number,
#             TransactionDiscountEntryPOSBilling.status != "voided",
#         )
#         .values(status="voided")
#     )

#     # ──────────────────────────────────────────────────────────────
#     # 4️⃣  Recompute each line with no discounts
#     # ──────────────────────────────────────────────────────────────
#     for item in sales_items:
#         base_total = line_base(item)

#         item.item_manual_discount_percent = Decimal("0.00")
#         item.item_manual_discount_amount = Decimal("0.00")

#         item.net_amount = base_total
#         item.cgst_amount = item.net_amount * (item.cgst_percent or 0) / Decimal("100")
#         item.sgst_amount = item.net_amount * (item.sgst_percent or 0) / Decimal("100")
#         item.gross_amount = item.net_amount + item.cgst_amount + item.sgst_amount
#         item.total_amount = base_total
#         item.rounded_discount = Decimal("0.00")
#         item.roundvalue_post_disc = item.net_amount.quantize(
#             Decimal("0.01"), rounding=ROUND_HALF_UP
#         )
#         item.actual_tax_amount = item.cgst_amount + item.sgst_amount
#         item.round_tax_amount = item.actual_tax_amount.quantize(
#             Decimal("0.01"), rounding=ROUND_HALF_UP
#         )
#         item.round_gross_amount = item.roundvalue_post_disc + item.round_tax_amount
#         item.rounding = item.gross_amount - item.round_gross_amount

#         db.add(item)

#     # ──────────────────────────────────────────────────────────────
#     # 5️⃣  Reset header discount total
#     # ──────────────────────────────────────────────────────────────
#     header.total_discount_amount = Decimal("0.00")
#     db.add(header)

#     # ──────────────────────────────────────────────────────────────
#     # 6️⃣  Commit once
#     # ──────────────────────────────────────────────────────────────
#     await db.commit()


async def reset_discount_on_sales_entries(
    unique_number: str,
    db: AsyncSession,
) -> None:
    """
    Archive (not delete) all discounts for the given cart and
    recompute item/header totals as if no discounts exist.
    """

    # 1️⃣ header row
    header = (
        await db.execute(
            select(TransactionHeaderPosBilling).where(
                TransactionHeaderPosBilling.transaction_number == unique_number
            )
        )
    ).scalar_one_or_none()
    if header is None:
        raise ValueError(f"No header for unique_number={unique_number}")

    # 2️⃣ sales lines
    sales_items = (
        (
            await db.execute(
                select(TransactionSalesEntryPosBilling).where(
                    TransactionSalesEntryPosBilling.unique_number == unique_number,
                    TransactionSalesEntryPosBilling.status == "sales",
                )
            )
        )
        .scalars()
        .all()
    )
    if not sales_items:
        raise ValueError("No sales-status lines to reset")

    # total incl. modifier add-ons
    def line_base(item) -> Decimal:
        unit = item.item_unit_price or Decimal("0")
        mod = item.deal_modifier_added_amount or Decimal("0")
        qty = item.item_quantity or 0
        return (unit + mod) * qty

    # 3️⃣ archive discounts
    await db.execute(
        update(TransactionDiscountRecords)
        .where(
            TransactionDiscountRecords.unique_number == unique_number,
            TransactionDiscountRecords.is_active == True,
        )
        .values(is_active=False)
    )
    await db.execute(
        update(TransactionDiscountEntryPOSBilling)
        .where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_number,
            TransactionDiscountEntryPOSBilling.status != "voided",
        )
        .values(status="voided")
    )

    # 4️⃣ recompute each line with zero discounts
    for item in sales_items:
        base_total = _Q2(line_base(item))

        item.item_manual_discount_percent = Decimal("0.00")
        item.item_manual_discount_amount = Decimal("0.00")

        item.net_amount = base_total  # already 2-dp
        item.cgst_amount = _Q2(
            item.net_amount * (item.cgst_percent or Decimal("0")) / Decimal("100")
        )
        item.sgst_amount = _Q2(
            item.net_amount * (item.sgst_percent or Decimal("0")) / Decimal("100")
        )
        item.gross_amount = _Q2(item.net_amount + item.cgst_amount + item.sgst_amount)
        item.total_amount = base_total  # already 2-dp
        item.rounded_discount = Decimal("0.00")
        item.roundvalue_post_disc = item.net_amount  # already 2-dp
        item.actual_tax_amount = _Q2(item.cgst_amount + item.sgst_amount)
        item.round_tax_amount = item.actual_tax_amount  # already 2-dp
        item.round_gross_amount = _Q2(item.roundvalue_post_disc + item.round_tax_amount)
        item.rounding = _Q2(item.gross_amount - item.round_gross_amount)

        db.add(item)

    # 5️⃣ reset header-level discount
    header.total_discount_amount = Decimal("0.00")
    db.add(header)

    # 6️⃣ commit once
    await db.commit()


def build_base_payment_entry(
    *,
    unique_no: str,
    next_line_no: int,
    pos_header: "TransactionHeaderPosBilling",
    employee_code: str,
    timestamp: datetime | None = None,
) -> Dict[str, Any]:
    """
    Return the common kwargs needed for a TransactionPaymentEntryPosBilling row.

    Parameters
    ----------
    unique_no : str
        The transaction (unique) number.
    next_line_no : int
        Line number to assign inside TransactionPaymentEntryPosBilling.
    pos_header : TransactionHeaderPosBilling
        Row already fetched for this transaction.
    employee_code : str
        Code of the cashier currently logged in.
    timestamp : datetime, optional
        Use a custom time (mostly for tests); defaults to `datetime.now()`.

    Returns
    -------
    dict[str, Any]
        Key-value pairs ready to unpack (`**`) into
        `TransactionPaymentEntryPosBilling(...)`, **excluding**
        tender-specific fields.
    """
    ts = datetime.now(pytz.timezone("Asia/Kolkata"))

    return {
        "unique_number": unique_no,
        "line_no": next_line_no,
        "receipt_no": pos_header.receipt_no,
        "bill_no": pos_header.bill_no,
        "store_code": pos_header.store_code,
        "pos_terminal_no": pos_header.pos_terminal_no,
        "pos_terminal_no_created_on": pos_header.pos_terminal_no_created_on,
        "billing_end_date": ts.date(),
        "time": ts.time(),
        "employee_code": employee_code,
    }

    # # Generate next line number
    # stmt = select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
    #     TransactionPaymentEntryPosBilling.unique_number == data.unique_no
    # )
    # result = await db.execute(stmt)
    # max_line_no = result.scalar()
    # next_line_no = (max_line_no or 0) + 1


# base_kwargs = build_base_payment_entry(
#     unique_no=data.unique_no,
#     next_line_no=next_line_no,
#     pos_header=pos_header_billing,
#     employee_code=current_user["user_id"],
# )

# payment_entry = TransactionPaymentEntryPosBilling(
#     **base_kwargs,
#     tender_code=data.tender_code,          # passed in statically
#     tender_name=data.tender_name,          #  "
#     payment=Decimal(str(data.payment_amount)),
#     change_back=False,
#     rounding=0.0,
# )
# db.add(payment_entry)


# ── 1️⃣  Start-payment business logic ───────────────────────────────────────────
async def start_payment_logic(unique_no: str, db):
    """
    Does everything /start-payment used to do *except* commit/rollback/HTTP handling.
    Mutates the session; caller decides when to commit.
    Returns a dict with the calculated totals (useful for responses if you like).
    """
    # ── Fetch live sales rows (omitting deal fields) ────────────────
    stmt = select(
        TransactionSalesEntryPosBilling.item_quantity,
        TransactionSalesEntryPosBilling.item_code,
        TransactionSalesEntryPosBilling.line_no,
        TransactionSalesEntryPosBilling.net_amount,
        TransactionSalesEntryPosBilling.cgst_amount,
        TransactionSalesEntryPosBilling.sgst_amount,
        TransactionSalesEntryPosBilling.gross_amount,
    ).where(
        TransactionSalesEntryPosBilling.unique_number == unique_no,
        TransactionSalesEntryPosBilling.status != "voided",
    )
    rows = (await db.execute(stmt)).all()
    if not rows:
        raise HTTPException(404, "No sales entries found for this transaction")

    # ── Aggregate ───────────────────────────────────────────────────
    uniq_items, total_q, total_items = set(), 0, 0
    net = cgst = sgst = gross = Decimal("0")
    for q, item_code, line_no, n, c, s, g in rows:
        total_q += q or 0
        if f"{item_code}_{line_no}" not in uniq_items:
            uniq_items.add(f"{item_code}_{line_no}")
            total_items += 1
        net += n or 0
        cgst += c or 0
        sgst += s or 0
        gross += g or 0

    header: TransactionHeaderPosBilling | None = await db.scalar(
        select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
    )
    if not header:
        raise HTTPException(404, "Transaction header not found")

    rounded_total = gross.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    rounding = rounded_total - gross
    header.total_quantity_in_bill = total_q
    header.total_items_in_bill = total_items
    header.total_net_amount = net
    header.cgst_amount = cgst
    header.sgst_amount = sgst
    header.gross_amount = gross
    header.time_when_payment_started = datetime.now().strftime("%H:%M:%S")
    header.payment = rounded_total
    header.rounding = rounding
    # if not header.mac_id:
    #     header.mac_id = mac_id

    # return whatever the caller might need
    return {
        "sub_total": float(net),
        "taxes": float(cgst + sgst),
        "gross_amount": float(gross),
        "rounding": float(rounding),
    }


# ── 2️⃣  End-payment business logic ─────────────────────────────────────────────
async def end_payment_logic(
    unique_no: str,
    db: AsyncSession,
    current_user: dict,
    is_sos_item_flag: bool = False,
    receipt_no: Optional[str]=None
):
    """
    Does the work of /end-payment without HTTP / commit side-effects.
    """

    config = await get_store_config(db)
    print("inside this api..")
    
    if receipt_no:
        retreive_receipt_no = receipt_no
    else:
        retreive_receipt_no = None

    header: TransactionHeaderPosBilling | None = await db.scalar(
        select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
    )
    if not header:
        raise HTTPException(404, "Transaction not found")
    await db.refresh(header)
    print("transaction_number", header.transaction_number)
    print("unique_no", unique_no)
    print("total_discount_amount", header.total_discount_amount)

    mac_id = current_user["mac_id"]
    till: TillStatus | None = await db.scalar(
        select(TillStatus).where(
            TillStatus.till_device_id == mac_id,
            TillStatus.active_user_id == current_user["user_id"],
            TillStatus.till_assign_status == literal(True),
        )
    )
    if not till:
        raise HTTPException(404, "No active till found for this user")

    total_paid: Decimal = (
        await db.scalar(
            select(func.coalesce(func.sum(TransactionPaymentEntryPosBilling.payment), 0))
            .where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no,
                TransactionPaymentEntryPosBilling.change_back == literal(False),
                TransactionPaymentEntryPosBilling.status != "voided",
            )
        )
    ) or Decimal("0.00")

    total_due = Decimal(header.gross_amount or 0)
    if not is_sos_item_flag and total_paid < total_due:
        raise HTTPException(
            400,
            f"Total payment ({round(total_paid,2)}) is less than due ({round(total_due,2)}).",
        )

    change_back = total_paid - total_due
    rounded_change_back = change_back.quantize(Decimal("1"), rounding=ROUND_HALF_UP)
    rounding_diff = change_back - rounded_change_back

    net_cash = total_paid - rounded_change_back
    till.till_amount += net_cash

    # reset rounding fields (safe defaults)
    header.rounding = 0.0
    header.roundvalue_post_disc = 0.0
    header.actual_tax_amount = 0.0
    header.round_tax_amount = 0.0
    header.round_gross_amount = 0.0

    db.add(header)
    db.add(till)

    # Handle change back entry
    if change_back >= 1:
        max_ln = await db.scalar(
            select(func.max(TransactionPaymentEntryPosBilling.line_no)).where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no
            )
        )
        ln = (max_ln or 0) + 1
        now = datetime.now().replace(microsecond=0)
        db.add(
            TransactionPaymentEntryPosBilling(
                unique_number=unique_no,
                line_no=ln,
                receipt_no=header.receipt_no,
                bill_no=header.bill_no,
                store_code=header.store_code,
                pos_terminal_no=header.pos_terminal_no,
                pos_terminal_no_created_on=header.pos_terminal_no_created_on,
                billing_end_date=now.date(),
                time=now.time(),
                employee_code=current_user["user_id"],
                tender_code=1,
                tender_name="Cash",
                payment=float(-rounded_change_back),  # cast to float if column is Float
                change_back=False,
                rounding=float(rounding_diff),
            )
        )

    billing_end_dt = datetime.now()
    token_id = current_user["short_code"]

    print(f"Starting close_payment for unique_number: {unique_no}, token_id: {token_id}")
    bill_date_obj = await get_billing_date(db)
    billing_date = bill_date_obj["billing_date"]

    # Manager log fetch
    result = await db.execute(
        select(ManagerActionLog)
        .where(ManagerActionLog.unique_number == unique_no)
        .order_by(desc(ManagerActionLog.login_date), desc(ManagerActionLog.login_time))
        .limit(1)
    )
    latest_log = result.scalar_one_or_none()
    manager_code = latest_log.manager_code if latest_log else None

    try:
        # Refresh header (for final updates)
        billing_header_stmt = select(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        )
        billing_header = (await db.execute(billing_header_stmt)).scalar_one_or_none()
        if not billing_header:
            raise ValueError(f"No transaction found for unique_number: {unique_no}")

        # Payment sum
        payment_total = (
            (await db.execute(
                select(func.sum(TransactionPaymentEntryPosBilling.payment)).where(
                    TransactionPaymentEntryPosBilling.unique_number == unique_no,
                    TransactionPaymentEntryPosBilling.status != "voided",
                )
            )).scalar()
        ) or Decimal("0.00")

        billing_header.payment = payment_total
        billing_header.rounding = float(payment_total - (billing_header.gross_amount or 0))

        # Insert permanent payment entries
        payment_entries = (
            (await db.execute(
                select(TransactionPaymentEntryPosBilling).where(
                    TransactionPaymentEntryPosBilling.unique_number == unique_no
                )
            )).scalars().all()
        )
        db.add_all([
            TransactionPaymentEntry(
                unique_number=entry.unique_number,
                line_no=entry.line_no,
                receipt_no=billing_header.receipt_no,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                billing_end_date=billing_end_dt.date(),
                time=billing_end_dt.time(),
                employee_code=entry.employee_code,
                tender_code=entry.tender_code,
                tender_name=entry.tender_name,
                payment=entry.payment,
                change_back=entry.change_back,
                status=entry.status,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                rounding=entry.rounding,
            )
            for entry in payment_entries
        ])

        # Insert sales entries
        sales_entries = (
            (await db.execute(
                select(TransactionSalesEntryPosBilling).where(
                    TransactionSalesEntryPosBilling.unique_number == unique_no
                )
            )).scalars().all()
        )
        db.add_all([
            TransactionSalesEntry(
                unique_number=sale.unique_number,
                line_no=sale.line_no,
                receipt_no=billing_header.receipt_no,
                bill_no=sale.bill_no,
                store_code=sale.store_code,
                billing_end_date=billing_end_dt.date(),
                time=sale.time,
                employee_code=sale.employee_code,
                item_code=sale.item_code,
                item_description=sale.item_description,
                item_unit_price=sale.item_unit_price,
                item_quantity=sale.item_quantity,
                item_discount_percent=sale.item_discount_percent or 0,
                item_discount_amount=sale.item_discount_amount or 0,
                manager_code=manager_code if manager_code else sale.manager_code,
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
                deal_modifier_added_amount=sale.deal_modifier_added_amount or Decimal("0.00"),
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
        ])

        emp_name_stmt = select(UserMaster.user_name).where(UserMaster.user_id == billing_header.employee_code).limit(1)
        employee_name = (await db.execute(emp_name_stmt)).scalar_one_or_none() or ""
        sales_lines = [s for s in sales_entries if s.status and s.status.lower() == "sales"]

        if sales_lines and billing_header.channel != "WEB-DELIVERY":
            db.add(TransactionHeaderDisplay(
                unique_number=billing_header.transaction_number,
                bill_no=billing_header.bill_no,
                store_code=billing_header.store_code,
                pos_terminal_no=billing_header.mac_id,
                receipt_no=billing_header.receipt_no,
                billing_end_date=billing_date,
                billing_end_time=billing_end_dt.time(),
                kds_bump_time=None,
                presenter_bump_time=None,
                employee_name=employee_name,
                employee_code=billing_header.employee_code,
                channel=billing_header.channel,
                status="KDS",
                customer_phone_no=billing_header.mobile_number,
                item_quantity=billing_header.total_quantity_in_bill,
                items=billing_header.total_items_in_bill,
            ))

            db.add_all([
                TransactionSalesDisplay(
                    unique_number=sale.unique_number,
                    bill_no=sale.bill_no,
                    store_code=sale.store_code,
                    pos_terminal_no=billing_header.mac_id,
                    receipt_no=billing_header.receipt_no,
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
            print("Display data added")
        print(1)
        discount_entries_stmt = select(TransactionDiscountEntryPOSBilling).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_no
        )
        discount_entries = (await db.execute(discount_entries_stmt)).scalars().all()
        print(2)
        db.add_all([
            TransactionDiscountEntry(
                unique_number=entry.unique_number,
                bill_no=entry.bill_no,
                store_code=entry.store_code,
                pos_terminal_no=entry.pos_terminal_no,
                pos_terminal_no_created_on=entry.pos_terminal_no_created_on,
                receipt_no=billing_header.receipt_no,
                line_no=entry.line_no,
                tse_line_no=entry.tse_line_no,
                item_no=entry.item_no,
                type_of_discount=entry.type_of_discount,
                discount_perc=entry.discount_perc,
                discount_amount=entry.discount_amount,
                status=entry.status,
            )
            for entry in discount_entries
        ])

        # Insert final header (handle None safely)
        print(f"TransactionHeaderPosBilling.total_discount_amount: {billing_header.total_discount_amount}")
        transaction_header = TransactionHeader(
            transaction_number=billing_header.transaction_number,
            bill_no=billing_header.bill_no,
            store_code=billing_header.store_code,
            receipt_no=billing_header.receipt_no,
            billing_start_date=billing_header.billing_start_date,
            billing_end_date=billing_date,
            billing_start_time=billing_header.billing_start_time,
            billing_end_time=billing_end_dt.time(),
            employee_code=billing_header.employee_code,
            time_when_payment_started=billing_header.time_when_payment_started or billing_end_dt.time(),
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
            payment=billing_header.payment,
            status=billing_header.status,
            manager_code=manager_code or billing_header.manager_code,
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
            vehicle_no=billing_header.vehicle_no,
            park_time=billing_header.park_time,
            retrieve_park_time=billing_header.retrieve_park_time,
            system_date=billing_header.system_date,
            created_by=billing_header.created_by,
            pos_mac_id_created_on=billing_header.pos_mac_id_created_on,
            retrieved_from_receipt_number=retreive_receipt_no
        )

        db.add(transaction_header)
        print(f"TransactionHeader.total_discount_amount: {transaction_header.total_discount_amount}")
        await db.flush()

        # Cleanup temp tables
        await db.execute(delete(TransactionPaymentEntryPosBilling).where(
            TransactionPaymentEntryPosBilling.unique_number == unique_no
        ))
        await db.execute(delete(TransactionSalesEntryPosBilling).where(
            TransactionSalesEntryPosBilling.unique_number == unique_no
        ))
        await db.execute(delete(TransactionHeaderPosBilling).where(
            TransactionHeaderPosBilling.transaction_number == unique_no
        ))

        await db.execute(delete(TransactionDiscountEntryPOSBilling).where(
            TransactionDiscountEntryPOSBilling.unique_number == unique_no
        ))
        print("Deleted temporary discount entries")

        # Commit once at the end
        await db.commit()
        return "SUCCESS"

    except Exception as e:
        await db.rollback()
        print(f"[ERROR] close_payment failed: {e}")
        return "FAILED"

    # caller may want to return info
    # return {
    #     "change_returned": float(max(rounded_change_back, 0)),
    #     "till_amount": float(till.till_amount),
    # }
