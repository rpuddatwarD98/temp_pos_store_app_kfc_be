from decimal import Decimal
from typing import Optional
from sqlalchemy import (
    Identity,
    String,
    Boolean,
    Date,
    Time,
    Text,
    DECIMAL,
    Integer,
    BigInteger,
    PrimaryKeyConstraint,
    CheckConstraint,
    UnicodeText,
    TIMESTAMP,
    text,
    Enum,
)
from sqlalchemy.orm import Mapped, mapped_column
from config.database import AppBase
from sqlalchemy import event
from datetime import date as dt_date, datetime, time
import enum
from sqlalchemy import String, DECIMAL, DateTime, Date, Time, CheckConstraint, PrimaryKeyConstraint


class TransactionHeader(AppBase):
    __tablename__ = "SF_PXL_Transaction_Header"
    __table_args__ = (
        PrimaryKeyConstraint("Unique Number", name="PK_SF_PXL_Transaction_Header"),
    )

    transaction_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    mac_id: Mapped[str] = mapped_column("Mac Id", String(100), nullable=True)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    billing_start_date: Mapped[Date] = mapped_column(
        "Billing Start Date", Date, nullable=False
    )
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=False
    )
    billing_start_time: Mapped[Time] = mapped_column(
        "Billing Start Time", Time, nullable=False
    )
    billing_end_time: Mapped[Time] = mapped_column(
        "Billing End Time", Time, nullable=False
    )
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    time_when_payment_started: Mapped[Time] = mapped_column(
        "Time When Payment Started", Time, nullable=False
    )
    time_when_payment_ended: Mapped[Time] = mapped_column(
        "Time When Payment Ended", Time, nullable=False
    )
    total_quantity_in_bill: Mapped[int] = mapped_column(
        "Total Quantity in Bill", Integer, nullable=False
    )
    total_items_in_bill: Mapped[int] = mapped_column(
        "Total Items in Bill", Integer, nullable=False
    )
    total_discount_amount: Mapped[Decimal] = mapped_column(
        "Total Discount Amount", DECIMAL(38, 20), nullable=False
    )
    total_manual_discount_amount: Mapped[Decimal] = mapped_column(
        "Total Manual Discount Amount", DECIMAL(38, 20), nullable=False
    )
    total_system_discount_amount: Mapped[Decimal] = mapped_column(
        "Total System Discount Amount", DECIMAL(38, 20), nullable=False
    )
    total_net_amount: Mapped[Decimal] = mapped_column(
        "Total Net Amount", DECIMAL(38, 20), nullable=False
    )
    cgst_amount: Mapped[Decimal] = mapped_column(
        "CGST Amount", DECIMAL(38, 20), nullable=False
    )
    sgst_amount: Mapped[Decimal] = mapped_column(
        "SGST Amount", DECIMAL(38, 20), nullable=False
    )
    gross_amount: Mapped[Decimal] = mapped_column(
        "Gross Amount", DECIMAL(38, 20), nullable=False
    )
    payment: Mapped[Decimal] = mapped_column("Payment", DECIMAL(38, 20), nullable=False)
    status: Mapped[str] = mapped_column("Status", String(20), nullable=False)
    manager_code: Mapped[str] = mapped_column("Manager Code", String(20), nullable=True)
    mobile_number: Mapped[str] = mapped_column(
        "Mobile Number", String(20), nullable=False
    )
    channel: Mapped[str] = mapped_column("Channel", String(20), nullable=False)
    total_amount: Mapped[Decimal] = mapped_column(
        "Total Amount", DECIMAL(38, 20), nullable=False
    )
    rounding: Mapped[Decimal] = mapped_column(
        "Rounding", DECIMAL(38, 20), nullable=True
    )
    rounded_discount: Mapped[Decimal] = mapped_column(
        "Rounded Disc", DECIMAL(38, 2), nullable=True
    )
    roundvalue_post_disc: Mapped[Decimal] = mapped_column(
        "Round Value Post Disc", DECIMAL(38, 2), nullable=True
    )
    actual_tax_amount: Mapped[Decimal] = mapped_column(
        "Actual Tax Amt", DECIMAL(38, 20), nullable=True
    )
    round_tax_amount: Mapped[Decimal] = mapped_column(
        "Round Tax Amt", DECIMAL(38, 2), nullable=True
    )
    round_gross_amount: Mapped[Decimal] = mapped_column(
        "Round Gross Amount", DECIMAL(38, 2), nullable=True
    )
    retrieved_from_receipt_number: Mapped[str] = mapped_column(
        "Retrieved From Receipt Number", String(50), nullable=True
    )
    is_refund: Mapped[bool] = mapped_column(
        "Is Refund",  # the physical column name (with the space)
        Boolean,  # Bit in SQL Server → 0 / 1
        key="is_refund",  # nice Python-side attribute name
        nullable=False,  # keep NULLs out if you really want a default
        default=False,  # Python-side default (set by SQLAlchemy before INSERT)
        server_default=text("0"),  # DB-side default (runs when column omitted)
    )
    print_count: Mapped[int] = mapped_column("print_count", Integer, nullable=True)
    vehicle_no: Mapped[str] = mapped_column("Vehicle No", String(20), nullable=True)
    park_time: Mapped[Time] = mapped_column("Park Time", Time, nullable=True)
    retrieve_park_time: Mapped[Time] = mapped_column(
        "Retrieve Park Time", Time, nullable=True
    )
    system_date: Mapped[Date] = mapped_column("System Date", Date, nullable=True)
    retrieved_on_mac_id: Mapped[str] = mapped_column(
        "Retrieved On Mac Id", String(20), nullable=True
    )
    created_by: Mapped[str] = mapped_column("Created By", String(20), nullable=True)
    pos_mac_id_created_on: Mapped[str]= mapped_column("Pos Mac Id Created On", String(20), nullable=True)


class TransactionSalesEntry(AppBase):
    __tablename__ = "SF_PXL_Transaction_Sales_Entry"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number", "Line No_", name="PK_SF_PXL_Transaction_Sales_Entry"
        ),
    )

    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger, nullable=False)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=False
    )
    time: Mapped[Time] = mapped_column("Time", Time, nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    item_code: Mapped[str] = mapped_column("Item Code", String(20), nullable=False)
    item_description: Mapped[str] = mapped_column(
        "Item Description", String(150), nullable=False
    )
    item_unit_price: Mapped[Decimal] = mapped_column(
        "Item Unit Price", DECIMAL(38, 20), nullable=False
    )
    item_quantity: Mapped[int] = mapped_column("Item Quantity", Integer, nullable=False)
    item_discount_percent: Mapped[Decimal] = mapped_column(
        "Item Discount Percent", DECIMAL(8, 4), nullable=False
    )
    item_discount_amount: Mapped[Decimal] = mapped_column(
        "Item Discount Amount", DECIMAL(38, 20), nullable=False
    )
    manager_code: Mapped[str] = mapped_column("Manager Code", String(20), nullable=True)
    item_manual_discount_percent: Mapped[Decimal] = mapped_column(
        "Item Manual Discount Percent", DECIMAL(8, 4), nullable=False
    )
    item_manual_discount_amount: Mapped[Decimal] = mapped_column(
        "Item Manual Discount Amount", DECIMAL(38, 20), nullable=False
    )
    cgst_percent: Mapped[Decimal] = mapped_column(
        "CGST Percent", DECIMAL(8, 4), nullable=False
    )
    cgst_amount: Mapped[Decimal] = mapped_column(
        "CGST Amount", DECIMAL(38, 20), nullable=False
    )
    sgst_percent: Mapped[Decimal] = mapped_column(
        "SGST Percent", DECIMAL(8, 4), nullable=False
    )
    sgst_amount: Mapped[Decimal] = mapped_column(
        "SGST Amount", DECIMAL(38, 20), nullable=False
    )
    net_amount: Mapped[Decimal] = mapped_column(
        "Net Amount", DECIMAL(38, 20), nullable=False
    )
    total_amount: Mapped[Decimal] = mapped_column(
        "Total Amount", DECIMAL(38, 20), nullable=False
    )
    gross_amount: Mapped[Decimal] = mapped_column(
        "Gross Amount", DECIMAL(38, 20), nullable=False
    )
    deal_no: Mapped[str] = mapped_column("Deal No_", String(20), nullable=True)
    deal_line_no: Mapped[int] = mapped_column(
        "Deal Line No_", BigInteger, nullable=True
    )
    deal_modifier_added_amount: Mapped[Decimal] = mapped_column(
        "Deal Modifier Added Amount", DECIMAL(38, 20), nullable=False
    )
    deal_modifier_code: Mapped[str] = mapped_column(
        "Deal Modifier Code", String(20), nullable=False
    )
    status: Mapped[str] = mapped_column("Status", String(50), nullable=False)
    item_modifier: Mapped[bool] = mapped_column(
        "Item Modifier", Boolean, nullable=False
    )
    channel: Mapped[str] = mapped_column("Channel", String(20), nullable=False)
    add_on_no: Mapped[str] = mapped_column("Add On No_", String(20), nullable=False)
    add_on_line_no: Mapped[str] = mapped_column(
        "Add On Line No_", String(20), nullable=False
    )
    rounding: Mapped[Decimal] = mapped_column("Rounding", DECIMAL(38, 2), nullable=True)
    rounded_discount: Mapped[Decimal] = mapped_column(
        "Rounded Disc", DECIMAL(38, 2), nullable=True
    )
    roundvalue_post_disc: Mapped[Decimal] = mapped_column(
        "Round Value Post Disc", DECIMAL(38, 2), nullable=True
    )
    actual_tax_amount: Mapped[Decimal] = mapped_column(
        "Actual Tax Amt", DECIMAL(38, 20), nullable=True
    )
    round_tax_amount: Mapped[Decimal] = mapped_column(
        "Round Tax Amt", DECIMAL(38, 2), nullable=True
    )
    round_gross_amount: Mapped[Decimal] = mapped_column(
        "Round Gross Amount", DECIMAL(38, 2), nullable=True
    )
    retrieved_from_receipt_number: Mapped[str] = mapped_column(
        "Retrieved From Receipt Number", String(50), nullable=True
    )
    is_refund: Mapped[bool] = mapped_column(
        "Is Refund",  # the physical column name (with the space)
        Boolean,  # Bit in SQL Server → 0 / 1
        key="is_refund",  # nice Python-side attribute name
        nullable=False,  # keep NULLs out if you really want a default
        default=False,  # Python-side default (set by SQLAlchemy before INSERT)
        server_default=text("0"),  # DB-side default (runs when column omitted)
    )


class TransactionPaymentEntry(AppBase):
    __tablename__ = "SF_PXL_Transaction_Payment_Entry"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number", "Line No_", name="PK_SF_PXL_Transaction_Payment_Entry"
        ),
    )

    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger, nullable=False)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=False
    )
    time: Mapped[Time] = mapped_column("Time", Time, nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    tender_code: Mapped[str] = mapped_column("Tender Code", String(20), nullable=False)
    tender_name: Mapped[str] = mapped_column("Tender Name", Text, nullable=False)
    payment: Mapped[Decimal] = mapped_column("Payment", DECIMAL(38, 20), nullable=False)
    change_back: Mapped[bool] = mapped_column("Change Back", Boolean, nullable=False)
    status: Mapped[str] = mapped_column(
        "Status", String(20), nullable=False, default="sales"
    )
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=True
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    rounding: Mapped[Decimal] = mapped_column(
        "Rounding", DECIMAL(38, 20), nullable=True
    )
    coupon_unique_number: Mapped[str] = mapped_column(
        "Coupon Unique Number", String(50), nullable=True
    )
    gift_card_no: Mapped[Optional[str]] = mapped_column(
        "Gift Card No", String(20), nullable= True
    )


class TransactionHeaderPosBilling(AppBase):
    __tablename__ = "SF_PXL_Transaction_Header_Pos_Billing"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number", name="PK_SF_PXL_Transaction_Header_Pos_Billing"
        ),
    )

    transaction_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    mac_id: Mapped[str] = mapped_column("Mac Id", String(100), nullable=True)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(21), nullable=True)
    billing_start_date: Mapped[Date] = mapped_column(
        "Billing Start Date", Date, nullable=False
    )
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=True
    )
    billing_start_time: Mapped[Time] = mapped_column(
        "Billing Start Time", Time, nullable=False
    )
    billing_end_time: Mapped[Time] = mapped_column(
        "Billing End Time", Time, nullable=True
    )
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    time_when_payment_started: Mapped[Time] = mapped_column(
        "Time When Payment Started", Time, nullable=True
    )
    time_when_payment_ended: Mapped[Time] = mapped_column(
        "Time When Payment Ended", Time, nullable=True
    )
    total_quantity_in_bill: Mapped[int] = mapped_column(
        "Total Quantity in Bill", Integer, nullable=True
    )
    total_items_in_bill: Mapped[int] = mapped_column(
        "Total Items in Bill", Integer, nullable=True
    )
    total_discount_amount: Mapped[Decimal] = mapped_column(
        "Total Discount Amount", DECIMAL(38, 20), nullable=True
    )
    total_manual_discount_amount: Mapped[Decimal] = mapped_column(
        "Total Manual Discount Amount", DECIMAL(38, 20), nullable=True
    )
    total_system_discount_amount: Mapped[Decimal] = mapped_column(
        "Total System Discount Amount", DECIMAL(38, 20), nullable=True
    )
    total_net_amount: Mapped[Decimal] = mapped_column(
        "Total Net Amount", DECIMAL(38, 20), nullable=True
    )
    cgst_amount: Mapped[Decimal] = mapped_column(
        "CGST Amount", DECIMAL(38, 20), nullable=True
    )
    sgst_amount: Mapped[Decimal] = mapped_column(
        "SGST Amount", DECIMAL(38, 20), nullable=True
    )
    gross_amount: Mapped[Decimal] = mapped_column(
        "Gross Amount", DECIMAL(38, 20), nullable=True
    )
    payment: Mapped[Decimal] = mapped_column("Payment", DECIMAL(38, 20), nullable=True)
    rounding: Mapped[Decimal] = mapped_column(
        "Rounding", DECIMAL(38, 20), nullable=True
    )
    status: Mapped[str] = mapped_column(
        "Status", String(20), default="sales", nullable=True
    )
    manager_code: Mapped[str] = mapped_column("Manager Code", String(20), nullable=True)
    mobile_number: Mapped[str] = mapped_column(
        "Mobile Number", String(20), nullable=True
    )
    channel: Mapped[str] = mapped_column("Channel", String(20), nullable=False)
    total_amount: Mapped[Decimal] = mapped_column(
        "Total Amount", DECIMAL(38, 20), nullable=False
    )
    rounded_discount: Mapped[Decimal] = mapped_column(
        "Rounded Disc", DECIMAL(38, 2), nullable=True
    )
    roundvalue_post_disc: Mapped[Decimal] = mapped_column(
        "Round Value Post Disc", DECIMAL(38, 2), nullable=True
    )
    actual_tax_amount: Mapped[Decimal] = mapped_column(
        "Actual Tax Amt", DECIMAL(38, 20), nullable=True
    )
    round_tax_amount: Mapped[Decimal] = mapped_column(
        "Round Tax Amt", DECIMAL(38, 2), nullable=True
    )
    round_gross_amount: Mapped[Decimal] = mapped_column(
        "Round Gross Amount", DECIMAL(38, 2), nullable=True
    )
    vehicle_no: Mapped[str] = mapped_column("Vehicle No", String(20), nullable=True)
    park_time: Mapped[Time] = mapped_column("Park Time", Time, nullable=True)
    retrieve_park_time: Mapped[Time] = mapped_column(
        "Retrieve Park Time", Time, nullable=True
    )
    system_date: Mapped[Date] = mapped_column("System Date", Date, nullable=True)
    retrieved_on_mac_id: Mapped[str] = mapped_column(
        "Retrieved On Mac Id", String(20), nullable=True
    )
    created_by: Mapped[str] = mapped_column("Created By", String(20), nullable=True)
    pos_mac_id_created_on: Mapped[str]= mapped_column("Pos Mac Id Created On", String(20), nullable=True)


class TransactionSalesEntryPosBilling(AppBase):
    __tablename__ = "SF_PXL_Transaction_Sales_Entry_Pos_Billing"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number",
            "Line No_",
            name="PK_SF_PXL_Transaction_Sales_Entry_Pos_Billing",
        ),
    )

    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger, nullable=False)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(21), nullable=True)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=True
    )
    time: Mapped[Time] = mapped_column("Time", Time, nullable=True)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    item_code: Mapped[str] = mapped_column("Item Code", String(20), nullable=True)
    item_description: Mapped[str] = mapped_column(
        "Item Description", String(150), nullable=True
    )
    item_unit_price: Mapped[Decimal] = mapped_column(
        "Item Unit Price", DECIMAL(38, 20), nullable=True
    )
    item_quantity: Mapped[int] = mapped_column("Item Quantity", Integer, nullable=True)
    item_discount_percent: Mapped[Decimal] = mapped_column(
        "Item Discount Percent", DECIMAL(8, 4), nullable=True
    )
    item_discount_amount: Mapped[Decimal] = mapped_column(
        "Item Discount Amount", DECIMAL(38, 20), nullable=True
    )
    manager_code: Mapped[str] = mapped_column(
        "Manager Code", String(20), nullable=False
    )
    item_manual_discount_percent: Mapped[Decimal] = mapped_column(
        "Item Manual Discount Percent", DECIMAL(8, 4), nullable=True
    )
    item_manual_discount_amount: Mapped[Decimal] = mapped_column(
        "Item Manual Discount Amount", DECIMAL(38, 20), nullable=True
    )
    cgst_percent: Mapped[Decimal] = mapped_column(
        "CGST Percent", DECIMAL(8, 4), nullable=True
    )
    cgst_amount: Mapped[Decimal] = mapped_column(
        "CGST Amount", DECIMAL(38, 20), nullable=True
    )
    sgst_percent: Mapped[Decimal] = mapped_column(
        "SGST Percent", DECIMAL(8, 4), nullable=True
    )
    sgst_amount: Mapped[Decimal] = mapped_column(
        "SGST Amount", DECIMAL(38, 20), nullable=True
    )
    net_amount: Mapped[Decimal] = mapped_column(
        "Net Amount", DECIMAL(38, 20), nullable=True
    )
    total_amount: Mapped[Decimal] = mapped_column(
        "Total Amount", DECIMAL(38, 20), nullable=True
    )
    gross_amount: Mapped[Decimal] = mapped_column(
        "Gross Amount", DECIMAL(38, 20), nullable=True
    )
    deal_no: Mapped[str] = mapped_column("Deal No_", String(20), nullable=True)
    deal_line_no: Mapped[int] = mapped_column(
        "Deal Line No_", BigInteger, nullable=True
    )
    deal_modifier_added_amount: Mapped[Decimal] = mapped_column(
        "Deal Modifier Added Amount", DECIMAL(38, 20), nullable=True
    )
    deal_modifier_code: Mapped[str] = mapped_column(
        "Deal Modifier Code", String(20), nullable=True
    )
    status: Mapped[str] = mapped_column(
        "Status", String(50), default="sales", nullable=True
    )
    item_modifier: Mapped[bool] = mapped_column("Item Modifier", Boolean, nullable=True)
    channel: Mapped[str] = mapped_column("Channel", String(20), nullable=False)
    add_on_no: Mapped[str] = mapped_column("Add On No_", String(20), nullable=True)
    add_on_line_no: Mapped[str] = mapped_column(
        "Add On Line No_", String(20), nullable=True
    )
    note: Mapped[str] = mapped_column("Note", UnicodeText, nullable=True)
    # item_regular_price = mapped_column(
    #     "Item Regular Price", DECIMAL(38, 20), nullable=True
    # )
    rounding: Mapped[Decimal] = mapped_column("Rounding", DECIMAL(38, 2), nullable=True)
    rounded_discount: Mapped[Decimal] = mapped_column(
        "Rounded Disc", DECIMAL(38, 2), nullable=True
    )
    roundvalue_post_disc: Mapped[Decimal] = mapped_column(
        "Round Value Post Disc", DECIMAL(38, 2), nullable=True
    )
    actual_tax_amount: Mapped[Decimal] = mapped_column(
        "Actual Tax Amt", DECIMAL(38, 20), nullable=True
    )
    round_tax_amount: Mapped[Decimal] = mapped_column(
        "Round Tax Amt", DECIMAL(38, 2), nullable=True
    )
    round_gross_amount: Mapped[Decimal] = mapped_column(
        "Round Gross Amount", DECIMAL(38, 2), nullable=True
    )
    deal_mod_size_group: Mapped[str] = mapped_column(
        "Deal Mod Size Group", String(10), key="deal_mod_size_group", quote=True, nullable=True
    )
    deal_mod_size_index: Mapped[int] = mapped_column(
        "Deal Mod Size Index", Integer, key="deal_mod_size_index", quote=True, nullable=True
    )
    # deal_upgrade = mapped_column("Deal Upgrade", Boolean, default=0)
    # deal_added_amount = mapped_column("Deal Added Amount", DECIMAL(38, 20), nullable=True)


# @event.listens_for(TransactionSalesEntryPosBilling, 'before_insert')
# @event.listens_for(TransactionSalesEntryPosBilling, 'before_update')
# def calculate_amounts(mapper, connection, target):
#     """
#     Automatically calculate gross_amount and total_amount before insert or update.
#     """
#     def to_decimal(value):
#         if value is None:
#             return Decimal('0.00')
#         elif isinstance(value, float):
#             return Decimal(str(value))
#         return value

#     net = to_decimal(target.net_amount)
#     cgst = to_decimal(target.cgst_amount)
#     sgst = to_decimal(target.sgst_amount)

#     target.gross_amount = net + cgst + sgst
#     target.total_amount = target.gross_amount


class TransactionPaymentEntryPosBilling(AppBase):
    __tablename__ = "SF_PXL_Transaction_Payment_Entry_Pos_Billing"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number",
            "Line No_",
            name="PK_SF_PXL_Transaction_Payment_Entry_Pos_Billing",
        ),
    )

    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger, nullable=False)
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(21), nullable=True)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    pos_terminal_no_created_on: Mapped[str] = mapped_column(
        "POS Terminal No Created On", String(20), nullable=True
    )
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=False
    )
    time: Mapped[Time] = mapped_column("Time", Time, nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    tender_code: Mapped[str] = mapped_column("Tender Code", String(20), nullable=False)
    tender_name: Mapped[str] = mapped_column("Tender Name", Text, nullable=False)
    payment: Mapped[Decimal] = mapped_column("Payment", DECIMAL(38, 20), nullable=False)
    change_back: Mapped[bool] = mapped_column("Change Back", Boolean, nullable=False)
    status: Mapped[str] = mapped_column(
        "Status", String(20), nullable=False, default="sales"
    )
    rounding: Mapped[Decimal] = mapped_column(
        "Rounding", DECIMAL(38, 20), nullable=True
    )
    coupon_unique_number: Mapped[str] = mapped_column(
        "Coupon Unique Number", String(50), nullable=True
    )
    gift_card_no: Mapped[Optional[str]] = mapped_column(
        "Gift Card No", String(20), nullable= True
    )


class TillStatus(AppBase):
    __tablename__ = "SF_PXL_Status_Till"
    __table_args__ = (
        PrimaryKeyConstraint("Till Device ID", name="PK_SF_PXL_Master_Till_Status"),
    )

    till_device_id: Mapped[str] = mapped_column(
        "Till Device ID", String(20), nullable=False
    )
    till_assign_status: Mapped[bool] = mapped_column(
        "Till Assign Status", Boolean, nullable=False
    )
    till_amount: Mapped[Decimal] = mapped_column(
        "Till Amount", DECIMAL(18, 2), nullable=False
    )
    active_user_id: Mapped[str] = mapped_column(
        "Active User ID", String(20), nullable=True
    )
    active_manager_id: Mapped[str] = mapped_column(
        "Active Manager ID", String(20), nullable=True
    )


class TransactionReasonLog(AppBase):
    __tablename__ = "SF_PXL_Transaction_Reason_Log"
    __table_args__ = (
        PrimaryKeyConstraint("Unique Number", "Line No_", "Type", name="PK_ReasonLog"),
    )

    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger, nullable=False)
    type: Mapped[str] = mapped_column(
        "Type", String(50), nullable=False
    )  # 'Note' or 'Void Transaction'
    reason_text: Mapped[str] = mapped_column("Reason Text", UnicodeText, nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(50), nullable=False
    )
    manager_code: Mapped[str] = mapped_column("Manager Code", String(50), nullable=True)
    pos_terminal: Mapped[str] = mapped_column(
        "POS Terminal", String(100), nullable=False
    )
    date: Mapped[Date] = mapped_column("Date", Date, nullable=False)
    time: Mapped[Time] = mapped_column("Time", Time, nullable=False)
    old_transaction_number: Mapped[str] = mapped_column(
        "Old Transaction Number", String(50), nullable=True
    )


class BillNoSequence(AppBase):
    __tablename__ = "SF_PXL_Bill_No_Sequence"
    __table_args__ = (
        PrimaryKeyConstraint("Bill No_", name="PK_SF_PXL_Bill_No_Sequence"),
    )

    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)
    bill_no_length: Mapped[int] = mapped_column(
        "Bill No Length", Integer, nullable=True
    )


class EmployeeMeal(AppBase):
    __tablename__ = "SF_PXL_Employee_Meal"
    __table_args__ = (
        PrimaryKeyConstraint("Unique Number", "Line No", name="PK_PXL_Employee_Meal"),
    )

    line_no: Mapped[str] = mapped_column("Line No", String(20), nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=True
    )
    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=False
    )
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    billing_date: Mapped[Date] = mapped_column("BillingDate", Date, nullable=False)
    deal_no: Mapped[str] = mapped_column("DealNo", String(20), nullable=True)


class PlutusTransactionResponse(AppBase):
    __tablename__ = "SF_PXL_Plutus_Transaction_Response"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Tracking Id", "Line No", name="PK_SF_PXL_Plutus_Transaction_Response"
        ),
    )

    tracking_id: Mapped[str] = mapped_column("Tracking Id", String(50), nullable=True)
    line_no: Mapped[str] = mapped_column("Line No", String(20), nullable=True)
    approval_code: Mapped[str] = mapped_column(
        "Approval Code", String(6), nullable=True
    )
    host_response: Mapped[str] = mapped_column(
        "Host Response", String(50), nullable=True
    )
    card_number: Mapped[str] = mapped_column("Card Number", String(225), nullable=True)
    expiration_date: Mapped[str] = mapped_column(
        "Expiration Date", String(4), nullable=True
    )
    cardholder_name: Mapped[str] = mapped_column(
        "Cardholder Name", String(100), nullable=True
    )
    card_type: Mapped[str] = mapped_column("Card Type", String(12), nullable=True)
    invoice_number: Mapped[int] = mapped_column(
        "Invoice Number", Integer, nullable=True
    )
    batch_number: Mapped[int] = mapped_column("Batch Number", Integer, nullable=True)
    terminal_id: Mapped[str] = mapped_column("Terminal Id", String(8), nullable=True)
    loyalty_points_awarded: Mapped[int] = mapped_column(
        "Loyalty Points Awarded", BigInteger, nullable=True
    )
    remark: Mapped[str] = mapped_column("Remark", String(100), nullable=True)
    transaction_acquirer_name: Mapped[str] = mapped_column(
        "Transaction Acquirer Name", String(48), nullable=True
    )
    merchant_id: Mapped[str] = mapped_column("Merchant Id", String(225), nullable=True)
    retrieval_reference_number: Mapped[str] = mapped_column(
        "Retrieval Reference Number", String(12), nullable=True
    )
    card_entry_mode: Mapped[int] = mapped_column(
        "Card Entry Mode", Integer, nullable=True
    )
    print_cardholder_name: Mapped[str] = mapped_column(
        "Print Cardholder Name On Receipt", String(23), nullable=True
    )
    merchant_name: Mapped[str] = mapped_column(
        "Merchant Name", String(255), nullable=True
    )
    merchant_address: Mapped[str] = mapped_column(
        "Merchant Address", String(255), nullable=True
    )
    merchant_city: Mapped[str] = mapped_column(
        "Merchant City", String(23), nullable=True
    )
    plutus_version: Mapped[str] = mapped_column("Plutus Version", Text, nullable=True)
    acquiring_bank_code: Mapped[int] = mapped_column(
        "Acquiring Bank Code", Integer, nullable=True
    )
    reward_redeemed_amount: Mapped[int] = mapped_column(
        "Reward Redeemed Amount", BigInteger, nullable=True
    )
    reward_redeemed_points: Mapped[float] = mapped_column(
        "Reward Redeemed Points", DECIMAL(10, 2), nullable=True
    )
    reward_balance_amount: Mapped[str] = mapped_column(
        "Reward Balance Amount", String(10), nullable=True
    )
    reward_balance_points: Mapped[float] = mapped_column(
        "Reward Balance Points", DECIMAL(10, 2), nullable=True
    )
    charge_slip_print_data: Mapped[str] = mapped_column(
        "Charge Slip Print Data", Text, nullable=True
    )
    rfu1_coupon_code_loyalty_card_number: Mapped[str] = mapped_column(
        "RFU1 Coupon Loyalty Card Number", String(23), nullable=True
    )
    amount_processed_successfully: Mapped[str] = mapped_column(
        "Amount Processed Successfully", String(99), nullable=True
    )
    rfu3: Mapped[str] = mapped_column("RFU3", String(23), nullable=True)
    settlement_summary: Mapped[str] = mapped_column(
        "Settlement Summary", Text, nullable=True
    )
    date_of_transaction: Mapped[str] = mapped_column(
        "Date Of Transaction", String(8), nullable=True
    )  # MMDDYYYY format
    time_of_transaction: Mapped[str] = mapped_column(
        "Time Of Transaction", String(6), nullable=True
    )  # HHMMSS format
    pinelabs_client_id: Mapped[str] = mapped_column(
        "Pinelabs Client Id", String(50), nullable=True
    )
    pinelabs_batch_id: Mapped[str] = mapped_column(
        "Pinelabs Batch Id", String(50), nullable=True
    )
    pinelabs_roc: Mapped[str] = mapped_column("Pinelabs Roc", String(50), nullable=True)
    created_at: Mapped[DateTime] = mapped_column(
        "Created At", DateTime, nullable=True, server_default=text("GETDATE()")
    )


class TransactionReceiptSequence(AppBase):
    __tablename__ = "SF_PXL_Transaction_Receipt_Sequence"
    __table_args__ = (
        PrimaryKeyConstraint(
            "short_code", name="PK_SF_PXL_Transaction_Receipt_Sequence"
        ),
    )

    short_code: Mapped[str] = mapped_column("short_code", String(20), nullable=False)
    receipt_sequence: Mapped[str] = mapped_column(
        "receipt_sequence", String(10), nullable=False
    )


class MyEnum(enum.Enum):
    offline = "offline"
    online = "online"


class CouponMaster(AppBase):
    __tablename__ = "SF_PXL_Coupon_Master"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Coupon Number", "Line No", name="PK_SF_PXL_Coupon_Master"
        ),
    )
    issued_unique_no: Mapped[str] = mapped_column(
        "Issued Unique Number", String(50), nullable=True
    )
    coupon_no: Mapped[str] = mapped_column("Coupon Number", String(20), nullable=False)
    amount: Mapped[Decimal] = mapped_column("Amount", DECIMAL(38, 2), nullable=True)
    expiry_date: Mapped[Date] = mapped_column("Expiry Date", Date, nullable=False)
    issued_store_code: Mapped[str] = mapped_column(
        "Issued Store Code", String(20), nullable=True
    )
    issued_date: Mapped[Date] = mapped_column("Issued Date", Date, nullable=True)
    redemption_store_code: Mapped[str] = mapped_column(
        "Redemption Store Code", String(20), nullable=True
    )
    redemption_unique_number: Mapped[str] = mapped_column(
        "Redemption Unique Number", String(50), nullable=True
    )
    redemption_date: Mapped[Date] = mapped_column(
        "Redemption Date", Date, nullable=True
    )
    redemption: Mapped[bool] = mapped_column("Redemption", Boolean, default=0)
    redemption_type: Mapped[MyEnum] = mapped_column(
        "Redemption Type", Enum(MyEnum), nullable=True
    )
    created_by: Mapped[str] = mapped_column("Created By", String(20), nullable=True)
    creation_date: Mapped[Date] = mapped_column("Creation Date", Date, nullable=True)
    creation_date: Mapped[Date] = mapped_column("Creation Date", Date, nullable=True)
    min_bill_value: Mapped[Decimal] = mapped_column(
        "Min Bill Value", DECIMAL(38, 2), nullable=True
    )
    coupon_cap: Mapped[Decimal] = mapped_column(
        "Coupon Cap", DECIMAL(38, 2), nullable=True
    )
    coupon_type: Mapped[str] = mapped_column("Coupon Type", String(20), nullable=True)
    coupon_description: Mapped[str] = mapped_column(
        "Coupon Description", String(20), nullable=True
    )
    line_no: Mapped[str] = mapped_column("Line No", String(20), nullable=True)
    status: Mapped[str] = mapped_column("Status", String(20), default="in-progress")
    coupon_cap_percentage: Mapped[str] = mapped_column(
        "Coupon Cap Percentage", DECIMAL(5, 2), nullable=True
    )
    discount_id: Mapped[int] = mapped_column("Discount ID", BigInteger, nullable=True)


class StoreSodEod(AppBase):
    __tablename__ = "SF_PXL_Store_SOD_EOD"
    __table_args__ = (PrimaryKeyConstraint("SOD ID", name="PK_SF_PXL_Store_SOD_EOD"),)

    sod_id: Mapped[str] = mapped_column(
        "SOD ID", Integer, primary_key=True, autoincrement=True
    )
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)
    business_date: Mapped[Date] = mapped_column("Business Date", Date, nullable=True)
    sod_date: Mapped[Date] = mapped_column("SOD Date", Date, nullable=True)
    sod_time: Mapped[Time] = mapped_column("SOD Time", Time(7), nullable=True)
    eod_date: Mapped[Date] = mapped_column("EOD Date", Date, nullable=True)
    eod_time: Mapped[Time] = mapped_column("EOD Time", Time(7), nullable=True)
    sod_by: Mapped[str] = mapped_column("SOD By", String(50), nullable=True)
    eod_by: Mapped[str] = mapped_column("EOD By", String(50), nullable=True)
    sales_varience_id: Mapped[str] = mapped_column("Sales Variance ID", String(20), nullable=True)


class StoreStatementPostingHeader(AppBase):
    __tablename__ = "SF_PXL_Store_Stmt_Posting_Header"
    __table_args__ = (
        PrimaryKeyConstraint("Posting ID", name="PK_SF_PXL_Store_Stmt_Posting_Header"),
    )
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20))
    store_code: Mapped[str] = mapped_column("Store Code", String(20))
    mac_id: Mapped[str] = mapped_column("MAC ID", String(20))
    system_name: Mapped[str] = mapped_column("System Name", String(20))
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(20))
    manager_id: Mapped[str] = mapped_column("Manager ID", String(20))

    cash_total_amount: Mapped[float] = mapped_column(
        "Cash Total Amount", DECIMAL(38, 20)
    )
    float_amount: Mapped[float] = mapped_column("Float Amount", DECIMAL(38, 20))
    cash_pull_amount: Mapped[float] = mapped_column("Cash Pull Amount", DECIMAL(38, 20))
    system_sales_total_amount: Mapped[float] = mapped_column(
        "System Sales Total Amount", DECIMAL(38, 20)
    )
    declared_total_amount: Mapped[float] = mapped_column(
        "Declared Total Amount", DECIMAL(38, 20)
    )
    cash_pull_total_amount: Mapped[float] = mapped_column(
        "Cash Pull Total Amount", DECIMAL(38, 20)
    )
    tender_jumbling_total_amount: Mapped[float] = mapped_column(
        "Tender Jumbling Total Amount", DECIMAL(38, 20)
    )
    recovery_jumbling_total_amount: Mapped[float] = mapped_column(
        "Recovery Jumbling Total Amount", DECIMAL(38, 20)
    )
    excess_total_amount: Mapped[float] = mapped_column(
        "Excess Total Amount", DECIMAL(38, 20)
    )
    difference_total_amount: Mapped[float] = mapped_column(
        "Difference Total Amount", DECIMAL(38, 20)
    )
    business_date: Mapped[Date] = mapped_column("Business Date", Date, nullable=True)
    creation_date: Mapped[dt_date] = mapped_column("Creation Date", Date)
    creation_time: Mapped[time] = mapped_column("Creation Time", Time)
    created_by: Mapped[str] = mapped_column("Created By", String(20))
    updated_date: Mapped[dt_date] = mapped_column("Updated Date", Date, nullable=True)
    updated_time: Mapped[time] = mapped_column("Updated Time", Time)
    updated_by: Mapped[str] = mapped_column("Updated By", String(20), nullable=True)
    status: Mapped[str] = mapped_column("Status", String(20))
    cashier_validated: Mapped[bool] = mapped_column("Cashier Validated", Boolean, default=0)


class StoreStatementPostingCash(AppBase):
    __tablename__ = "SF_PXL_Store_Stmt_Posting_Cash"

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20))
    denomination: Mapped[str] = mapped_column("Denomination", String(20), nullable=True)
    count_of_denomination: Mapped[int] = mapped_column(
        "Count of Denomination", Integer, nullable=True
    )
    amount: Mapped[float] = mapped_column("Amount", DECIMAL(38, 20), nullable=True)


class DenominationMaster(AppBase):
    __tablename__ = "SF_PXL_Master_Denomination"

    denomination_id: Mapped[int] = mapped_column(
        "Denomination ID", Integer, primary_key=True, autoincrement=True
    )
    denomination_value: Mapped[float] = mapped_column(
        "Denomination Value", nullable=False
    )
    status: Mapped[bool] = mapped_column("Status", Boolean, default=True)


class StoreStatementPostingBank(AppBase):
    __tablename__ = "SF_PXL_Store_Stmt_Posting_Bank"

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20))
    tid: Mapped[str] = mapped_column("TID", String(20), nullable=True)
    bank_name: Mapped[str] = mapped_column("Bank Name", String(20), nullable=True)
    tender_posting_grouping: Mapped[str] = mapped_column(
        "Tender Posting Grouping", String(100), nullable=True
    )
    batch_number: Mapped[str] = mapped_column("Batch Number", String(20), nullable=True)
    amount: Mapped[float] = mapped_column("Amount", DECIMAL(38, 20), nullable=True)


class StoreStatementPostingSummary(AppBase):
    __tablename__ = "SF_PXL_Store_Stmt_Posting_Summary"
    # __table_args__ = (
    #     PrimaryKeyConstraint("Posting ID", name="PK_SF_PXL_Store_Stmt_Posting_Summary"),
    # )
    id: Mapped[int] = mapped_column(primary_key=True, autoincrement=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20))
    tender_id: Mapped[str] = mapped_column("Tender ID", String(20), nullable=True)
    tender_name: Mapped[str] = mapped_column("Tender Name", String(100), nullable=True)
    tender_grouping: Mapped[str] = mapped_column("Tender Grouping", String(20), nullable=True)
    tender_posting_grouping: Mapped[str] = mapped_column("Tender Posting Grouping", String(20), nullable=True)
    system_amount: Mapped[float] = mapped_column(
        "System Amount", DECIMAL(38, 20), nullable=True
    )
    declared_amount: Mapped[float] = mapped_column(
        "Declared Amount", DECIMAL(38, 20), nullable=True
    )
    cash_pull_amount: Mapped[float] = mapped_column(
        "Cash Pull Amount", DECIMAL(38, 20), nullable=True
    )
    tender_jumbling: Mapped[float] = mapped_column(
        "Tender Jumbling", DECIMAL(38, 20), nullable=True
    )
    recovery_amount: Mapped[float] = mapped_column(
        "Recovery Amount", DECIMAL(38, 20), nullable=True
    )
    excess_amount: Mapped[float] = mapped_column(
        "Excess Amount", DECIMAL(38, 20), nullable=True
    )
    difference_amount: Mapped[float] = mapped_column(
        "Difference Amount", DECIMAL(38, 20), nullable=True
    )
    remarks: Mapped[str] = mapped_column("Remarks", String(5000), nullable=True)


class BankMaster(AppBase):
    __tablename__ = "SF_PXL_Bank_Master"
    __table_args__ = (
        PrimaryKeyConstraint("TID", "Tender Posting Grouping", name="PK_SF_PXL_Bank_Master"),
    )
    tid: Mapped[str] = mapped_column(
        "TID", String(20))
    bank_name: Mapped[str] = mapped_column("Bank Name", String(20), nullable=True)
    active: Mapped[bool] = mapped_column("Active", Boolean, nullable=True, default=True)
    tender_posting_grouping: Mapped[str] = mapped_column(
        "Tender Posting Grouping", String(100), nullable=True
    )
    new_column: Mapped[bool] = mapped_column(
        "NewColumn", Boolean, nullable=True, default=False
    )


class TransactionHeaderDisplay(AppBase):
    """
    SF_PXL_Transaction_Header_Display
    """

    __tablename__ = "SF_PXL_Transaction_Header_Display"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number",
            name="PK_SF_PXL_Transaction_Header_Display",
        ),
    )

    # ── Columns ─────────────────────────────────────────────
    unique_number: Mapped[str] = mapped_column("Unique Number", String(50))
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20))
    store_code: Mapped[str] = mapped_column("Store Code", String(20))
    pos_terminal_no: Mapped[str] = mapped_column("POS Terminal No_", String(20))
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20))
    billing_end_date: Mapped[dt_date] = mapped_column("Billing End Date", Date)
    billing_end_time: Mapped[time] = mapped_column("Billing End Time", Time)

    kds_bump_time: Mapped[Optional[DateTime]] = mapped_column(
        "KDS Bump Time", DateTime, nullable=True
    )
    presenter_bump_time: Mapped[Optional[DateTime]] = mapped_column(
        "Presenter Bump Time", DateTime, nullable=True
    )
    order_ready_bump_time: Mapped[Optional[DateTime]] = mapped_column(
        "Order Ready Bump Time", DateTime, nullable=True
    )
    kds_dispatcher_bump_time: Mapped[Optional[DateTime]] = mapped_column(
        "KDS Dispatcher Bump Time", DateTime, nullable=True
    )
    kds_drive_thru_bump_time: Mapped[Optional[DateTime]] = mapped_column(
        "KDS DriveThru Bump Time", DateTime, nullable=True
    )
    employee_name: Mapped[str] = mapped_column("Employee Name", String(100))
    employee_code: Mapped[str] = mapped_column("Employee Code", String(20))
    channel: Mapped[str] = mapped_column("Channel", String(50))
    status: Mapped[str] = mapped_column(
        "Status", String(50), server_default=text("'KDS'")
    )

    customer_phone_no: Mapped[Optional[str]] = mapped_column(
        "Customer Phone No_", String, nullable=True
    )
    item_quantity: Mapped[int] = mapped_column("Item Quantity", Integer)
    items: Mapped[str] = mapped_column("Items", Integer)  # nvarchar-MAX equivalent
    system_date: Mapped[dt_date] = mapped_column(
        "System Date",
        Date,
        nullable=False,
        # Uses Windows TZ name recognized by SQL Server
        server_default=text("(CONVERT(date, SYSDATETIMEOFFSET() AT TIME ZONE 'India Standard Time'))"),
    )
    is_voided: Mapped[bool] = mapped_column(
        "Voided",
        Boolean,
        nullable=False,
        server_default=text("0") # FALSE => 0 TRUE => 1
    )


class TransactionSalesDisplay(AppBase):
    """
    SF_PXL_Transaction_Sales_Display
    """

    __tablename__ = "SF_PXL_Transaction_Sales_Display"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Unique Number",  # composite PK → row-level uniqueness
            "Line No_",
            name="PK_SF_PXL_Transaction_Sales_Display",
        ),
    )

    # ── Columns ─────────────────────────────────────────────
    unique_number: Mapped[str] = mapped_column("Unique Number", String(50))
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20))
    store_code: Mapped[str] = mapped_column("Store Code", String(20))
    pos_terminal_no: Mapped[str] = mapped_column("POS Terminal No_", String(20))
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20))
    line_no: Mapped[int] = mapped_column("Line No_", BigInteger)
    item_code: Mapped[str] = mapped_column("Item Code", String(20))
    item_description: Mapped[str] = mapped_column("Item Description", String(150))
    item_quantity: Mapped[int] = mapped_column("Item Quantity", Integer)
    channel: Mapped[str] = mapped_column("Channel", String(20))
    deal_no: Mapped[str] = mapped_column("Deal No_", String(20), nullable=True)
    deal_line_no: Mapped[int] = mapped_column(
        "Deal Line No_", BigInteger, nullable=True
    )
    add_on_no: Mapped[str] = mapped_column("Add On No_", String(20), nullable=True)
    add_on_line_no: Mapped[str] = mapped_column(
        "Add On Line No_", String(20), nullable=True
    )
    round_gross_amount: Mapped[Decimal] = mapped_column(
        "Round Gross Amount", DECIMAL(38, 2), nullable=True
    )
    billing_time: Mapped[Time] = mapped_column("Billing Time", Time, nullable=True)


class CashPullLog(AppBase):
    __tablename__ = "SF_PXL_Cash_Pull_Logs"

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(50), nullable=False)
    cash_pull_amount: Mapped[Decimal] = mapped_column(
        "Cash Pull Amount", DECIMAL(18, 2), nullable=False
    )
    mac_id: Mapped[str] = mapped_column("Mac ID", String(50), nullable=False)
    manager_id: Mapped[str] = mapped_column("Manager ID", String(50), nullable=False)
    cash_pull_date: Mapped[dt_date] = mapped_column("Cash Pull Date", Date)
    cash_pull_time: Mapped[time] = mapped_column("Cash Pull Time", Time)
    business_date: Mapped[Date] = mapped_column("Business Date", Date, nullable=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20), nullable=True)




class ManagerActionLog(AppBase):
    __tablename__ = "SF_PXL_Manager_Actions_Log"

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    unique_number: Mapped[str] = mapped_column(
        "Unique Number", String(50), nullable=True
    )
    manager_code: Mapped[str] = mapped_column("Manager Code", String(20), nullable=True)
    manager_name: Mapped[str] = mapped_column("Manager Name", String(20), nullable=True)
    login_date: Mapped[Date] = mapped_column("Login Date", Date, nullable=True)
    login_time: Mapped[Time] = mapped_column("Login Time", Time, nullable=True)
    line_no: Mapped[str] = mapped_column("Line No", String(20), nullable=True)
    reason: Mapped[str] = mapped_column("Reason", Text, nullable=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)


class TillAssignUnassignLog(AppBase):
    __tablename__ = "SF_PXL_Till_Assign_Unassign_Log"

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(50), nullable=True)
    till_amount: Mapped[float] = mapped_column(
        "Till Amount", DECIMAL(38, 20), nullable=True
    )
    mac_id: Mapped[str] = mapped_column("Mac ID", String(100), nullable=True)
    manager_code: Mapped[str] = mapped_column("Manager Code", String(50), nullable=True)
    action_type: Mapped[str] = mapped_column("Action Type", String(10), nullable=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    business_date: Mapped[Date] = mapped_column("Business Date", Date, nullable=True)
    created_date: Mapped[Date] = mapped_column("Created Date", Date, nullable=True)
    created_time: Mapped[Time] = mapped_column("Created Time", Time, nullable=True)
    created_by: Mapped[str] = mapped_column("Created By", String(20), nullable=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20), nullable=True)


class StoreStmtPostingCheckwise(AppBase):
    __tablename__ = "SF_PXL_Store_Stmt_Posting_Checkwise"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Receipt No_",
            name="PK_SF_PXL_Store_Stmt_Posting_Checkwise",
        ),
    )
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)
    mac_id: Mapped[str] = mapped_column("Mac Id", String(100), nullable=True)
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(20), nullable=True)
    business_date: Mapped[str] = mapped_column("Business Date", Date, nullable=True)
    system_date: Mapped[str] = mapped_column("System Date", Date, nullable=True)
    posting_id: Mapped[str] = mapped_column("Posting ID", String(20), nullable=True)
    system_time: Mapped[str] = mapped_column("System Time", Time, nullable=True)
    

class DisplayLogs(AppBase):
    __tablename__ = "SF_PXL_Display_Logs"
    __table_args__ = (
        PrimaryKeyConstraint("Unique Number", "Event Timestamp", name="PK_SF_PXL_Display_Logs"),
        CheckConstraint("Action IN ('Bump','Recall')", name="CK_SF_PXL_Display_Logs_Action"),
    )

    transaction_number: Mapped[str] = mapped_column("Unique Number", String(50), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    source: Mapped[str] = mapped_column("Source", String(50), nullable=False)
    business_date: Mapped[dt_date] = mapped_column("Business Date", Date, nullable=True)
    action: Mapped[str] = mapped_column("Action", String(50), nullable=False)
    event_timestamp: Mapped[DateTime] = mapped_column("Event Timestamp", DateTime, nullable=False)


class TenderSequence(AppBase):
    __tablename__ = "SF_PXL_Tender_Sequence"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Id","Type",
            name="PK_SF_PXL_Tender_Sequence",
        ),
    )

    type: Mapped[str] = mapped_column("Type", String(50), nullable=True)
    id: Mapped[str] = mapped_column("Id", String(100), nullable=True)
    sequence: Mapped[int] = mapped_column("Sequence", Integer, nullable=True) 
   

class CheckWiseTenderWise(AppBase):
    __tablename__ = "SF_PXL_Check_Wise_Tender_Wise"
    # __table_args__ = (
    #     PrimaryKeyConstraint("Unique Number", "Receipt No_", name="PK_SF_PXL_Check_Wise_Tender_Wise"),
    # )

    id: Mapped[int] = mapped_column(Integer, Identity(start=1, increment=1), primary_key=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    store_name: Mapped[str] = mapped_column("Store Name", String(250), nullable=False)
    unique_number: Mapped[str] = mapped_column("Unique Number", String(50), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    billing_end_date: Mapped[Date] = mapped_column(
        "Billing End Date", Date, nullable=False
    )
    billing_start_time: Mapped[Time] = mapped_column(
        "Billing Start Time", Time, nullable=False
    )
    billing_end_time: Mapped[Time] = mapped_column(
        "Billing End Time", Time, nullable=False
    )
    channel: Mapped[str] = mapped_column("Channel", String(20), nullable=False)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    gross_amount: Mapped[Decimal] = mapped_column(
        "GrossAmt", DECIMAL(38, 20), nullable=False
    )
    net_amount: Mapped[Decimal] = mapped_column(
        "NetAmt", DECIMAL(38, 20), nullable=False
    )
    discount_amount: Mapped[Decimal] = mapped_column(
        "DiscountAmt", DECIMAL(38, 20), nullable=True
    )

    discount_coupons: Mapped[Optional[str]] = mapped_column("DiscountCoupons", String(150), nullable=True)
    delivery_charges: Mapped[Decimal] = mapped_column("DeliveryCharges", DECIMAL(38, 20), nullable=True)
    coupon_type: Mapped[str] = mapped_column("CouponType", String(100), nullable=True)
    refund_original_receipt_no: Mapped[str] = mapped_column("RefundOriginalReceiptNo", String(100), nullable=True)
    refund_original_receipt_payment_amt: Mapped[Decimal] = mapped_column("RefundOriginalReciptPaymentAmt", DECIMAL(38, 20), nullable=True)
    
    resturant_handling_charges: Mapped[Decimal] = mapped_column(
        "ResturantHandlingCharges", DECIMAL(38, 20), nullable=True
    )
    total_net_amount: Mapped[Decimal] = mapped_column(
        "TotalNetAmt", DECIMAL(38, 20), nullable=False
    )
    cgst_amount: Mapped[Decimal] = mapped_column(
        "CGST", DECIMAL(38, 20), nullable=True
    )
    sgst_amount: Mapped[Decimal] = mapped_column(
        "SGST", DECIMAL(38, 20), nullable=True
    )
    total_tax: Mapped[Decimal] = mapped_column("TotalTax", DECIMAL(38,20), nullable=False)
    gift_card_advance: Mapped[Decimal] = mapped_column("GiftCardAdvance", DECIMAL(38,20), nullable=False)
    advance: Mapped[Decimal] = mapped_column("Advances", DECIMAL(38,20), nullable=False)
    roudning_off_sales: Mapped[Decimal] = mapped_column("RoundingOffSales", DECIMAL(38,20), nullable=True)
    tender_amount: Mapped[Decimal] = mapped_column("TenderAmount", DECIMAL(38,20), nullable=True)
    rounding: Mapped[Decimal] = mapped_column("Rounding", DECIMAL(38,20), nullable=False)
    tender_name: Mapped[str] = mapped_column("Tender Name", String(50), nullable=True)
    tender_code: Mapped[str] = mapped_column("Tender Code", String(20), nullable=True)
    auth_code: Mapped[str] = mapped_column("AuthCode", String(50), nullable=True)
    employee_meal: Mapped[bool] = mapped_column("EmployeeMeal",  Boolean, nullable=True)
    online_order_status: Mapped[str] = mapped_column("OnlineOrderStatus", String(50), nullable=True)
    web_order_id: Mapped[str] = mapped_column("WebOrderID", String(50), nullable=True)
    aggregator_order_id: Mapped[str] = mapped_column("AggregatorOrderID", String(50), nullable=True)
    mfr_time: Mapped[Time] = mapped_column(
        "MFRTime", Time, nullable=True
    )
    oreder_disptached_time: Mapped[Time] = mapped_column(
        "OrderDispatchedTime", Time, nullable=True
    )
    check_dispatcher_id: Mapped[str] = mapped_column("CheckDispatcherID", String(20), nullable=True)
    order_type: Mapped[str] = mapped_column("OrderType", String(20), nullable=True)
    void_time: Mapped[Time] = mapped_column(
        "VoidTime", Time, nullable=True
    )
    void_mod_id: Mapped[str] = mapped_column("VoidMODID", String(20), nullable=True)
    status: Mapped[str] = mapped_column("TransStatus", String(20), nullable=True)


class DayEndSaleVariance(AppBase):
    __tablename__ = "SF_PXL_Day_End_Sale_Variance"
    __table_args__ = (
        PrimaryKeyConstraint("ID", name="PK_SF_PXL_Day_End_Sale_Variance"),
    )

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    dsr_cash_sales: Mapped[float] = mapped_column("DSR Cash Sales", DECIMAL(38, 20))
    cash_cc_mismatch: Mapped[float] = mapped_column("Cash CC Mismatch", DECIMAL(38, 20))
    petty_cash_pull: Mapped[float] = mapped_column("Petty Cash Pull", DECIMAL(38, 20))
    petty_cash_document_id: Mapped[str] = mapped_column("Petty Cash Document ID", String(50))
    cash_to_be_deposited: Mapped[float] = mapped_column("Cash To Be Deposited", DECIMAL(38, 20))
    banking_made_for_day: Mapped[float] = mapped_column("Banking Made For Day", DECIMAL(38, 20))
    difference_in_banking: Mapped[float] = mapped_column("Difference In Banking", DECIMAL(38, 20))
    day_end_remark: Mapped[str] = mapped_column("Day End Remark", Text, nullable=True)
    unposted_day_end: Mapped[Date] = mapped_column("Unposted Day End", Date)
    missing_eod_reason_code: Mapped[str] = mapped_column("Missing EOD Reason Code", String(100))
    
    last_six_week_sales: Mapped[float] = mapped_column("Last Six Week Sales", DECIMAL(38, 20))
    average_sales: Mapped[float] = mapped_column("Average Sales", DECIMAL(38, 20))
    todays_sales: Mapped[float] = mapped_column("Todays Sales", DECIMAL(38, 20))
    sales_difference: Mapped[float] = mapped_column("Sales Difference", DECIMAL(38, 20))
    sales_variance_percent: Mapped[float] = mapped_column("Sales Variance Percent", DECIMAL(38, 20))
    remarks: Mapped[str] = mapped_column("Remarks", Text)
    start_time: Mapped[Time] = mapped_column("Start Time", Time)
    end_time: Mapped[Time] = mapped_column("End Time", Time)
    reason_sales: Mapped[str] = mapped_column("Reason Sales", String(100))
    other_reason: Mapped[str] = mapped_column("Other Reason", String(100))
    sales_gain_loss: Mapped[str] = mapped_column("Sales Gain Loss", String(100))
    sales_gain_loss_amount: Mapped[float] = mapped_column("Sales Gain Loss Amount", DECIMAL(38, 20))

    store_code: Mapped[str] = mapped_column("Store Code", String(20))
    business_date: Mapped[Date] = mapped_column("Business Date", Date)
    status: Mapped[str] = mapped_column("Status", String(20), nullable=True)
    created_by: Mapped[str] = mapped_column("Created By", String(20))
    created_date: Mapped[Date] = mapped_column("Created Date", Date)
    created_time: Mapped[Time] = mapped_column("Created Time", Time)


class SalesReason(AppBase):
    __tablename__ = "SF_PXL_Sales_Reason"
    __table_args__ = (
        PrimaryKeyConstraint("ReasonId", "StoreCode", name="PK_SF_PXL_Sales_Reason"),
    )
    reason_id: Mapped[int] = mapped_column(
        "ReasonId", Integer, nullable=False
    )
    reason_name: Mapped[str] = mapped_column(
        "ReasonName", String(255), nullable=False
    )
    is_active: Mapped[bool] = mapped_column(
        "IsActive", Boolean, nullable=True, default=True
    )
    store_code: Mapped[str] = mapped_column(
        "StoreCode", String(50), nullable=False
    )

class FreeItemsMap(AppBase):
    __tablename__ = "SF_PXL_Free_Items_Map"
    __table_args__ = (
        PrimaryKeyConstraint("Category Id", "Hierarchy Id", name="PK_SF_PXL_Free_Items_Map"),
        CheckConstraint(
            "[Category] IN ('Discounts','Coupons','Value_Design','SOS')",
            name="CK_SF_PXL_Free_Items_Map_Category",
        ),
        CheckConstraint(
            "[Item Hierarchy] IN ('Item','Deal')",
            name="CK_SF_PXL_Free_Items_Map_ItemHierarchy",
        ),
    )

    # allowed: Discounts | Coupons | Value_Design | SOS
    category: Mapped[str] = mapped_column("Category", String(50), nullable=False)

    # fixed typo: "Tyoe Id" → "Type Id"
    category_id: Mapped[str] = mapped_column("Category Id", String(50), nullable=False)

    # allowed: Item | Deal
    item_hierarchy: Mapped[str] = mapped_column("Item Hierarchy", String(20), nullable=False)

    hierarchy_id: Mapped[str] = mapped_column("Hierarchy Id", String(50), nullable=False)

    # boolean (BIT) with default TRUE
    is_active: Mapped[bool] = mapped_column(
        "Is Active", Boolean, nullable=False, server_default=text("1")
    )

    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)

    # default to today's date at the DB
    created_date: Mapped[dt_date] = mapped_column(
        "Created Date", Date, nullable=False, server_default=text("CONVERT(date, GETDATE())")
    )

    created_by: Mapped[Optional[str]] = mapped_column("Created By", String(20), nullable=True)

class SAPEODResponse(AppBase):
    __tablename__ = "SF_PXL_SAP_EOD_Response"
    __table_args__ = (
        PrimaryKeyConstraint("ID", name="PK_SF_PXL_SAP_EOD_Response"),
    )

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)
    business_date: Mapped[Date] = mapped_column("Business Date", Date, nullable=True)
    status: Mapped[str] = mapped_column("Status", String(225), nullable=True)
    external_response: Mapped[str] = mapped_column("External Response", Text, nullable=True)
    created_date: Mapped[Date] = mapped_column("Created Date", Date, nullable=True)
    created_time: Mapped[Time] = mapped_column("Created Time", Time, nullable=True)


class ReportChannelMapping(AppBase):
    """
    SF_PXL_Report_Channel_Mapping
    """

    __tablename__ = "SF_PXL_Report_Channel_Mapping"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Report No_",
            "Channel Type",
            name="PK_SF_PXL_Report_Channel_Mapping",
        ),
    )

    report_no: Mapped[int] = mapped_column("Report No_", Integer, nullable=False)
    report_name: Mapped[str] = mapped_column("Report Name", String(150), nullable=False)
    channel_type: Mapped[str] = mapped_column("Channel Type", String(20), nullable=False)
    status: Mapped[bool] = mapped_column("Status", Boolean, nullable=False)
    modified_by: Mapped[str] = mapped_column("Modified By", String(20), nullable=True)
    modified_on: Mapped[DateTime] = mapped_column("Modified On", DateTime, nullable=True)


class IncentiveDriverMaster(AppBase):
    __tablename__ = "SF_PXL_Incentive_Driver_Master"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Store Code",
            "Item Code",
            name="PK_SF_PXL_Incentive_Driver_Master",
        ),
    )
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    item_code: Mapped[str] = mapped_column("Item Code", String(20), nullable=False)
    status: Mapped[bool]=mapped_column("Status", Boolean, nullable=True)
    modified_by: Mapped[str]=mapped_column("Modified By", String(20), nullable=True)
    modified_on: Mapped[DateTime]=mapped_column("Modified On", DateTime, nullable=True)
    deal_no: Mapped[str] = mapped_column("Deal No", String(20), nullable=True)
    item_category: Mapped[str] = mapped_column("Item Category", String(50), nullable=True)


class TransactionTagMaster(AppBase):
    __tablename__ = "SF_PXL_Transaction_Tag_Master"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Store Code",
            "Transaction TagId",
            name="PK_SF_PXL_Transaction_Tag_Master",
        ),
    )
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    transaction_tag_id: Mapped[str] = mapped_column("Transaction TagId", String(20), nullable=False)
    status: Mapped[bool]=mapped_column("Status", Boolean, nullable=True)
    remark_description: Mapped[str]=mapped_column("Remark Description", String(150), nullable=True)
    modified_by: Mapped[str]=mapped_column("Modified By", String(20), nullable=True)
    modified_on: Mapped[DateTime]=mapped_column("Modified On", DateTime, nullable=True)


class TransactionLogs(AppBase):
    __tablename__ = "SF_PXL_Transaction_Logs"
    # __table_args__ = (
    #     PrimaryKeyConstraint(
    #         "Unique Number",
    #         "Bill No_",
    #         name="PK_SF_PXL_Transaction_Logs",
    #     ),
    # )
    id: Mapped[int] = mapped_column(Integer, Identity(start=1, increment=1), primary_key=True)
    unique_number: Mapped[str] = mapped_column("Unique Number", String(50), nullable=False)
    bill_no: Mapped[str] = mapped_column("Bill No_", String(20), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=False)
    pos_terminal_no: Mapped[str] = mapped_column(
        "POS Terminal No_", String(20), nullable=False
    )
    receipt_no: Mapped[str] = mapped_column("Receipt No_", String(20), nullable=False)
    action_date: Mapped[Date]= mapped_column("Action Date", Date, nullable=True)
    action_time: Mapped[Time]= mapped_column("Action Time", Time, nullable=True)
    employee_code: Mapped[str] = mapped_column(
        "Employee Code", String(20), nullable=False
    )
    manager_code: Mapped[str] = mapped_column("Manager Code", String(20), nullable=True)
    type: Mapped[str] = mapped_column("Type", String(20), nullable=False)  # TransTag / Drawer Status
    remarks: Mapped[str] = mapped_column("Remarks", String(150), nullable=True)
    pos_mac_id: Mapped[str] = mapped_column("POS Mac ID", String(20), nullable=True)

class SAPAPICredentials(AppBase):
    __tablename__ = "SF_PXL_SAP_API_Credentials"
    __table_args__ = (
        PrimaryKeyConstraint(
            "ID",
            name="PK_SF_PXL_SAP_API_Credentials",
        ),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    sap_username: Mapped[str] = mapped_column("SAP Username", String(500), nullable=True)
    sap_password: Mapped[str] = mapped_column("SAP Password", String(500), nullable=True)
    api_link: Mapped[str] = mapped_column("API Link", String(500), nullable=True)
    success_status_code: Mapped[str] = mapped_column("Success Status Code", String(50), nullable=True)

class SAPEODData(AppBase):
    __tablename__ = "SF_PXL_SAP_EOD_Data"
    __table_args__ = (
        PrimaryKeyConstraint(
            "ID",
            name="PK_SF_PXL_SAP_EOD_Data",
        ),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(20), nullable=True)
    txn_count: Mapped[str] = mapped_column("Txn Count", String(20), nullable=True)
    zdate: Mapped[str] = mapped_column("Zdate", String(20), nullable=True)
    check_no: Mapped[str] = mapped_column("Check No", String(50), nullable=True)
    status: Mapped[bool] = mapped_column("Status", Boolean, nullable=True)
    created_date: Mapped[Date] = mapped_column("Created Date", Date, nullable=True)
    created_time: Mapped[Time] = mapped_column("Created Time", Time, nullable=True)
    updated_date: Mapped[Date] = mapped_column("Updated Date", Date, nullable=True)
    updated_time: Mapped[Time] = mapped_column("Updated Time", Time, nullable=True)


class CouponStaging(AppBase):
    __tablename__ = "CouponStaging"

    coupon_code: Mapped[str] = mapped_column(
        "coupon_code",
        String(50),
        primary_key=True,
        nullable=False
    )
class SAPExclusionItems(AppBase):
    __tablename__ = "SF_PXL_SAP_Exclusion_Items"
    __table_args__ = (
        PrimaryKeyConstraint(
            "ID",
            name="PK_SF_PXL_SAP_Exclusion_Items",
        ),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    item_code: Mapped[str] = mapped_column("Item Code", String(20),nullable=True )
    item_description: Mapped[str] = mapped_column("Item Description", String(150), nullable=True)
    status: Mapped[bool] = mapped_column("Status", Boolean, default=1)


class ChannelWiseYumLambda(AppBase):
    __tablename__ = "SF_PXL_Channel_Wise_Yum_Lambda"
    __table_args__ = (
        CheckConstraint(
            "[Type] IN ('Order confirm','Order Ready','Order Delay')",
            name="CK_SF_PXL_Channel_Wise_Yum_Lambda_Type",
        ),
    )

    id: Mapped[int] = mapped_column("Id", Integer, primary_key=True, autoincrement=True)
    channel: Mapped[str] = mapped_column("Channel", String(100), nullable=False)
    type: Mapped[str] = mapped_column("Type", String(50), nullable=False)
    url: Mapped[str] = mapped_column("URL", String(500), nullable=False)
    header: Mapped[Optional[str]] = mapped_column("Header", Text, nullable=True)
    store_code: Mapped[Optional[str]] = mapped_column("Store Code", String(50), nullable=True)

class LambdaLogs(AppBase):
    __tablename__ = "SF_PXL_Lambda_logs"
    __table_args__ = (
        CheckConstraint(
            "[Type] IN ('Order confirm','Order Ready','Order Delay')",
            name="CK_SF_PXL_Lambda_logs_Type",
        ),
    )

    id: Mapped[int] = mapped_column("Id", Integer, primary_key=True, autoincrement=True)
    channel: Mapped[str] = mapped_column("Channel", String(100), nullable=False)
    type: Mapped[str] = mapped_column("Type", String(50), nullable=False)
    url: Mapped[str] = mapped_column("URL", String(500), nullable=False)
    header: Mapped[Optional[str]] = mapped_column("Header", Text, nullable=True)
    phone_no: Mapped[Optional[str]] = mapped_column("Phone No", String(200), nullable=True)
    ebill: Mapped[Optional[str]] = mapped_column("Ebill", String(200), nullable=True)
    response: Mapped[Optional[str]] = mapped_column("Response", Text, nullable=True)
    store_code: Mapped[Optional[str]] = mapped_column("Store Code", String(50), nullable=True)

class LambdaEbill(AppBase):
    __tablename__ = "SF_PXL_Lambda_Ebill"

    id: Mapped[int] = mapped_column("Id", Integer, primary_key=True, autoincrement=True)
    unique_number: Mapped[str] = mapped_column("Unique Number", String(100), nullable=False)
    bill_url: Mapped[str] = mapped_column("Bill URL", String(500), nullable=False)
    store_code: Mapped[Optional[str]] = mapped_column("Store Code", String(50),nullable=True)


class ReprintLogs(AppBase):
    __tablename__ = "SF_PXL_Reprint_Logs"

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(20), nullable=False)
    reprint_time: Mapped[Time] = mapped_column("Reprint Time", Time, nullable=False)
    reprint_date: Mapped[Date] = mapped_column("Reprint Date", Date, nullable=False)
    manager_id: Mapped[str] = mapped_column("Manager ID", String(20), nullable=True)
    unique_no: Mapped[str] = mapped_column("Unique Number", String(50), nullable=False)
    store_code: Mapped[str] = mapped_column("Store Code", String(10), nullable=False)
    mac_id: Mapped[str] = mapped_column("Mac ID", String(20), nullable=False)


class TablewiseTransactionCount(AppBase):
    __tablename__ = "SF_PXL_Tablewise_Transaction_Count"

    id: Mapped[int] = mapped_column(BigInteger, Identity(start=1, increment=1), primary_key=True)
    store_code: Mapped[str] = mapped_column("Store_Code", String(50), nullable=False)
    unique_number: Mapped[str] = mapped_column("Unique_Number", String(50), nullable=False)
    SF_PXL_Transaction_Header: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Header_Display: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Sales_Entry: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Sales_Display: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Payment_Entry: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Logs: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Manager_Actions_Log: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Coupon_Master: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Master_Discount_Header: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Master_Discount_Line: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Discount_Records: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Plutus_Transaction_Response: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Logs_Value_Design_Card_Action: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Logs_Value_Design_Card_Enquiry: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Order_Serv_Bill_No_Sequence: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Order_Serv_Tender_Mapping: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Order_Serv_Header: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Order_Serv_Line: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Transaction_Reason_Log: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Lambda_logs: Mapped[int] = mapped_column(BigInteger, default=0)
    SF_PXL_Lambda_Ebill: Mapped[int] = mapped_column(BigInteger, default=0)

    created_at: Mapped[datetime] = mapped_column(DateTime, default=datetime.utcnow)


class AggregatorReasons(AppBase):
    __tablename__ = "SF_PXL_Aggregator_Reasons"
    __table_args__ = (
        PrimaryKeyConstraint(
            "Channel",
            "Rejection_Message_ID",
            name="PK_SF_PXL_Aggregator_Reasons",
        ),
    )

    channel: Mapped[str] = mapped_column("Channel", String(50), nullable=False)
    rejection_message_id: Mapped[str] = mapped_column("Rejection_Message_ID", String(10), nullable=False)
    sequence: Mapped[int] = mapped_column("Sequence", BigInteger, nullable=False)
    reasons_for_rejection: Mapped[str] = mapped_column("Rejection_Reasons", String(200), nullable=True)
    is_active: Mapped[bool] = mapped_column("Is_Active", Boolean, default=1)
    api_key: Mapped[str] = mapped_column("Api_Key", String(100),nullable=True)
    api_value: Mapped[str] = mapped_column("Api_Value", String(100),nullable=True)
    agg_url: Mapped[str] = mapped_column("Aggregator_Url", String(200), nullable=True)
    
class TillAuditHeader(AppBase):
    __tablename__ = "SF_PXL_Till_Audit_Header"
    __table_args__ = (
        PrimaryKeyConstraint("Audit ID", name="PK_Till_Audit_Header"),
    )

    audit_id: Mapped[int] = mapped_column("Audit ID", Integer, primary_key=True, autoincrement=True)
    business_date: Mapped[Date] = mapped_column("Business Date", Date)
    store_code: Mapped[str] = mapped_column("Store Code", String(50))
    mac_id: Mapped[str] = mapped_column("Mac Id", String(100), nullable=True)
    manager_id: Mapped[str] = mapped_column("Manager ID", String(50))
    cashier_id: Mapped[str] = mapped_column("Cashier ID", String(50))
    status: Mapped[str] = mapped_column("Status", String(50))
    total_cash: Mapped[float] = mapped_column("Total Cash", DECIMAL(10, 2))
    cash_float: Mapped[float] = mapped_column("Cash Float", DECIMAL(10, 2))
    cash_tender: Mapped[float] = mapped_column("Cash Tender", DECIMAL(10, 2))
    cashier_validate_one : Mapped[bool] = mapped_column("Cashier Validate One", Boolean, default=False)
    cashier_validate_two: Mapped[bool] = mapped_column("Cashier Validate Two", Boolean, default=False)
    till_assigned_time: Mapped[time] = mapped_column("Till Assigned Time", Time)
    created_date: Mapped[Date] = mapped_column("Created Date", Date)
    created_time: Mapped[time] = mapped_column("Created Time", Time)
    updated_date: Mapped[Optional[Date]] = mapped_column("Updated Date", Date, nullable=True)
    updated_time: Mapped[Optional[time]] = mapped_column("Updated Time", Time, nullable=True)

class TillAuditTenderDetails(AppBase):
    __tablename__ = "SF_PXL_Till_Audit_Tender_Details"
    __table_args__ = (
        PrimaryKeyConstraint("ID", name="PK_SF_PXL_Till_Audit_Tender_Details"),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    audit_id: Mapped[str] = mapped_column("Audit ID", String(50))
    tender_type: Mapped[str] = mapped_column("Tender Type", String(50))
    declared_amount: Mapped[float] = mapped_column("Declared Amount", DECIMAL(10, 2))
    system_sale: Mapped[float] = mapped_column("System Sale", DECIMAL(10, 2))
    difference: Mapped[float] = mapped_column("Difference", DECIMAL(10, 2))
    created_date: Mapped[Date] = mapped_column("Created Date", Date)
    created_time: Mapped[time] = mapped_column("Created Time", Time)
    updated_date: Mapped[Optional[Date]] = mapped_column("Updated Date", Date, nullable=True)
    updated_time: Mapped[Optional[time]] = mapped_column("Updated Time", Time, nullable=True)

class TillAuditCashDenominations(AppBase):
    __tablename__ = "SF_PXL_Till_Audit_Cash_Denominations"
    __table_args__ = (
        PrimaryKeyConstraint("ID", name="PK_SF_PXL_Till_Audit_Cash_Denominations"),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    audit_id: Mapped[str] = mapped_column("Audit ID", String(50))
    denomination_value: Mapped[int] = mapped_column("Denomination Value", Integer)
    count: Mapped[int] = mapped_column("Count", Integer)
    total: Mapped[float] = mapped_column("Total", DECIMAL(10, 2))
    created_date: Mapped[Date] = mapped_column("Created Date", Date)
    created_time: Mapped[time] = mapped_column("Created Time", Time)
    updated_date: Mapped[Optional[Date]] = mapped_column("Updated Date", Date, nullable=True)
    updated_time: Mapped[Optional[time]] = mapped_column("Updated Time", Time, nullable=True)


class ExclusionItemsReports(AppBase):
    __tablename__ = "SF_PXL_Exclusion_Item_Reports"
    __table_args__ = (
        PrimaryKeyConstraint("ID", name="PK_SF_PXL_Exclusion_Item_Reports"),
    )

    id: Mapped[int] = mapped_column("ID", Integer, primary_key=True, autoincrement=True)
    item_code: Mapped[str] = mapped_column("Item Code", String(20), nullable=False)
    item_description: Mapped[str] = mapped_column("Item Description", String(250), nullable=False)
    category: Mapped[str] = mapped_column("Category", String(50), nullable=False)
    sub_category: Mapped[str] = mapped_column("Sub Category", String(50), nullable=False)
    is_active: Mapped[bool] = mapped_column("Is Active", Boolean, default=1)
    created_at: Mapped[DateTime] = mapped_column(
        "Created At", DateTime, nullable=True, server_default=text("GETDATE()")
    )


class OrderServeCancellationLogs(AppBase):
    __tablename__ = "SF_PXL_Order_Serv_Cancellation_Logs"

    id: Mapped[int] = mapped_column("ID", primary_key=True, autoincrement=True)
    unique_number: Mapped[str] = mapped_column("Unique Number", String(25), nullable=True)
    order_serve_order_id: Mapped[str] = mapped_column("Order Serve ID", String(100), nullable=True)
    bill_no: Mapped[str] = mapped_column("Bill No", String(10), nullable=True)
    store_code: Mapped[str] = mapped_column("Store Code", String(10), nullable=True)
    manager_id: Mapped[str] = mapped_column("Manager ID", String(20), nullable=True)
    manager_name: Mapped[str] = mapped_column("Manager Name", String(100), nullable=True)
    employee_id: Mapped[str] = mapped_column("Employee ID", String(20), nullable=True)
    employee_name: Mapped[str] = mapped_column("Employee Name", String(100), nullable=True)
    url: Mapped[str] = mapped_column("URL", String(500), nullable=True)
    payload: Mapped[str] = mapped_column("Payload", Text, nullable=True)
    response_data: Mapped[str] = mapped_column("Response Data", Text, nullable=True)
    store_cancellation: Mapped[bool] = mapped_column("Store Cancellation", Boolean, default=False)
    customer_cancellation: Mapped[bool] = mapped_column("Customer Cancellation", Boolean, default=False)
    reason_for_cancellation: Mapped[str] = mapped_column("Reason for Cancellation", String(500), nullable=True)
    error_message: Mapped[str] = mapped_column("Error Message", Text, nullable=True)
    created_at: Mapped[DateTime] = mapped_column(
        "Created At", DateTime, nullable=True, server_default=text("GETDATE()")
    )