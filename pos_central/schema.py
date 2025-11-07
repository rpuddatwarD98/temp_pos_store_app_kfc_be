# from pydantic import BaseModel, constr, condecimal
# from datetime import date
# from decimal import Decimal
# from typing import Optional, Union
# from typing_extensions import Literal


# class TransactionHeaderPosBillingSchema(BaseModel):
#     # These fields will be handled by the backend
#     # transaction_number: Optional[str]  # Will be assigned by the backend
#     # bill_no: Optional[str]  # Will be assigned by the backend
#     # receipt_no: Optional[str]  # Will be assigned by the backend
#     # billing_start_date: Optional[date]  # Will be assigned by the backend
#     # billing_end_date: Optional[date]  # Will be assigned by the backend
#     # billing_start_time: Optional[str]  # Will be assigned by the backend
#     # billing_end_time: Optional[str]  # Will be assigned by the backend
#     employee_code: Optional[str]  # Will be assigned by the backend
#     # time_when_payment_started: Optional[str]  # Will be assigned by the backend
#     # time_when_payment_ended: Optional[str]  # Will be assigned by the backend
#     # total_quantity_in_bill: Optional[int]  # Will be assigned by the backend
#     # total_items_in_bill: Optional[int]  # Will be assigned by the backend
#     # total_discount_amount: Optional[Decimal]  # Will be assigned by the backend
#     # total_manual_discount_amount: Optional[Decimal]  # Will be assigned by the backend
#     # total_system_discount_amount: Optional[Decimal]  # Will be assigned by the backend
#     # total_net_amount: Optional[Decimal]  # Will be assigned by the backend
#     # cgst_amount: Optional[Decimal]  # Will be assigned by the backend
#     # sgst_amount: Optional[Decimal]  # Will be assigned by the backend
#     # gross_amount: Optional[Decimal]  # Will be assigned by the backend
#     # payment: Optional[Decimal]  # Will be assigned by the backend
#     # status: Optional[str]  # Will be assigned by the backend
#     manager_code: Optional[str]  # Will be assigned by the backend
#     # mobile_number: Optional[str]  # Will be assigned by the backend

#     # These fields will come from the frontend
#     store_code: str  # Will be sent by the frontend
#     pos_terminal_no: str
#     channel: str  # Will be sent by the frontend

#     class Config:
#         orm_mode = True


# class AddToCartRequestSchema(BaseModel):
#     type: Literal["item", "deal"]
#     unique_no: str
#     employee_code: str
#     manager_code: str
#     pos_terminal_no: str
#     # Fields for item
#     item_code: str = None
#     # Fields for deal
#     deal_no: str = None

# class VoidItemOrDeals(BaseModel):
#     type: Literal["item", "deal"]
#     deal_no: Optional[str]
#     deal_line_no: Optional[str]
#     line_no: Optional[str]
#     item_code: Optional[str]
#     unique_no: str

#     class Config:
#         orm_mode = True


# class UpdateItemsInCart(BaseModel):
#     item_code: str
#     employee_code: str
#     unique_no: str
#     line_no: str

#     class Config:
#         orm_mode = True

# class AddOnToItemSchema(BaseModel):
#     item_code: str
#     add_on_no: str
#     unique_no: str
#     type: Literal["Item", "POS Menu Category"]

#     class Config:
#         orm_mode = True


"""new schema for pos menu category"""

from datetime import date, datetime, time
from decimal import Decimal, ROUND_HALF_UP
from enum import Enum
from pydantic import BaseModel, ConfigDict, condecimal, Field, conint, constr, model_validator
from typing import Optional, List, Dict, Any
from typing_extensions import Literal


class TransactionHeaderPosBillingSchema(BaseModel):
    channel: str
    # mobile_no: Optional[str] = None
    # vehicle_no: Optional[str] = None

    class Config:
        orm_mode = True


class TransactionSalesEntryPosBillingItemSchema(BaseModel):
    item_code: str
    add_on_no: Optional[Dict[str, Any]] = None
    unique_no: str
    order_type: str

    class Config:
        orm_mode = True


class TransactionSalesEntryPosBillingDealSchema(BaseModel):
    deal_no: str
    unique_no: str
    add_on_no: Optional[Dict[str, Any]] = None
    item_code: Optional[str]
    type: Optional[str]
    order_type: str

    class Config:
        orm_mode = True


class AddToCartRequestSchema(BaseModel):
    type: Literal["item", "deal"]
    unique_no: str
    employee_code: str
    manager_code: str
    pos_terminal_no: str
    # Fields for item
    item_code: str = None
    # Fields for deal
    deal_no: str = None

    class Config:
        orm_mode = True


class VoidLine(BaseModel):
    type: Literal["item", "deal"]
    item_code: Optional[str]
    deal_no: Optional[str]
    deal_line_no: Optional[str]
    line_no: Optional[str]
    unique_no: str

    class Config:
        orm_mode = True


class VoideTransactionSchema(BaseModel):
    unique_no: str
    reason: str
    is_dispatcher_order: bool = False
    rejection_id: Optional[str] = None

    class Config:
        orm_mode = True


class UpdateItemsInCart(BaseModel):
    deal_no: str
    item_code: str
    unique_no: str
    line_no: str
    modifier_id: str

    class Config:
        orm_mode = True


class AddOnToItemDealSchema(BaseModel):
    item_code: Optional[str]
    line_no: Optional[str]
    add_on_no: Dict[str, Any]
    unique_no: str
    deal_no: Optional[str]
    deal_line_no: Optional[str]
    type: Literal["Item", "POS Menu Category", "Deal"]

    class Config:
        orm_mode = True


class UpdateQuantityOfItemSchema(BaseModel):
    item_code: Optional[str]
    line_no: Optional[str]
    type: str
    deal_no: Optional[str]
    deal_line_no: Optional[str]
    add_on_no: Optional[str]
    unique_no: str
    quantity: int
    order_type: str


class RemoveItemOrAddOnSchema(BaseModel):
    line_no: Optional[str]
    add_on_no: Optional[str]
    unique_no: str

    class Config:
        orm_mode = True


class UpgradeDealSchema(BaseModel):
    deal_no: str
    deal_line_no: str
    unique_no: str
    item_no: str = ""
    class Config:
        orm_mode = True


class UpdatePosHeaderBillingSchema(BaseModel):
    unique_no: str

    class Config:
        orm_mode = True


class TillAssignmentSchema(BaseModel):
    manager_token: str


class TransferTransectionSchema(BaseModel):
    unique_no: str

    class Config:
        orm_mode = True


class MobileNumberSchema(BaseModel):
    unique_no: str
    mobile_no: str
    vehicle_no: Optional[str] = None

    class Config:
        orm_mode = True


class UpdateAddOn(BaseModel):
    unique_no: str
    add_on_no: str
    add_on_line_no: str
    item_line_no: str

    class Config:
        orm_mode = True


class PaymentStartSchema(BaseModel):
    unique_no: str

    class Config:
        orm_mode = True


class PaymentRequestSchema(BaseModel):
    """
    Schema for payment request data.
    """

    unique_no: str
    tender_id: int
    tender_name: str
    payment_amount: float

    class Config:
        orm_mode = True


class VoidLineRequestSchema(BaseModel):
    unique_no: str
    line_no: int
    adv_voucher_unique_no: Optional[str] = None

    class Config:
        orm_mode = True


class DiscountDeleteRequest(BaseModel):
    unique_number: str
    discount_line_id: str


# class DiscountRequest(BaseModel):
#     unique_number: str
#     discount_type: str  # 'amount' or 'percentage'
#     discount_value: condecimal(max_digits=38, decimal_places=20)


class DiscountRequest(BaseModel):
    unique_number: str
    id: str = Field(
        ..., description="ID from predefined discounts or '0' for custom entry"
    )
    discount_type: Optional[str] = None  # Required if id == "0"
    discount_value: Optional[condecimal(max_digits=38, decimal_places=20)] = (
        None  # Required if id == "0"
    )
    label: Optional[str] = (
        None  # Optional for override, else set to 'Manager Discretion'
    )
    single_item: bool = False
    item_code: Optional[str]=None


class UpdateTransactionSchema(BaseModel):
    unique_no: str
    order_type: str

    class Config:
        orm_mode = True


class AddScarpSchema(BaseModel):
    unique_no: str
    item_code: str
    scrap_item_price: str
    quantity: int
    category: str

    class Config:
        orm_mode = True


class AddEmployeeMealSchema(BaseModel):
    unique_no: str
    deal_no: str
    employee_code: Optional[str]
    order_type: str
    input_type: str

    class Config:
        orm_mode = True


# === Response Schema ===
# class PlutusTransactionResponseSchema(BaseModel):
#     tracking_id: Optional[str]
#     approval_code: Optional[str]
#     host_response: Optional[str]
#     card_number: Optional[str]
#     expiration_date: Optional[str]
#     cardholder_name: Optional[str]
#     card_type: Optional[str]
#     invoice_number: Optional[int]
#     batch_number: Optional[int]
#     terminal_id: Optional[str]
#     loyalty_points_awarded: Optional[int]
#     remark: Optional[str]
#     transaction_acquirer_name: Optional[str]
#     merchant_id: Optional[str]
#     retrieval_reference_number: Optional[str]
#     card_entry_mode: Optional[int]
#     print_cardholder_name: Optional[str]
#     merchant_name: Optional[str]
#     merchant_address: Optional[str]
#     merchant_city: Optional[str]
#     plutus_version: Optional[str]
#     acquiring_bank_code: Optional[int]
#     reward_redeemed_amount: Optional[int]
#     reward_redeemed_points: Optional[Decimal]
#     reward_balance_amount: Optional[str]
#     reward_balance_points: Optional[Decimal]
#     charge_slip_print_data: Optional[str]
#     rfu1_coupon_code_loyalty_card_number: Optional[str]
#     amount_processed_successfully: Optional[str]
#     rfu3: Optional[str]
#     settlement_summary: Optional[str]
#     date_of_transaction: Optional[str]
#     time_of_transaction: Optional[str]
#     pinelabs_client_id: Optional[str]
#     pinelabs_batch_id: Optional[str]
#     pinelabs_roc: Optional[str]

#     class Config:
#         orm_mode = True


class pay_employee_meal_schema(BaseModel):
    unique_no: str
    line_no: List[str]

    class Config:
        orm_mode = True


class AddPaymentOnlineRequest(BaseModel):
    unique_no: str
    payment_amount: float
    tender_id: int
    tender_name: str
    plutus_response: str


class ApplyEEDiscountRequest(BaseModel):
    unique_number: str
    reason_text: str
    old_transaction_number: str


class UniqueNumberSchema(BaseModel):
    unique_no: constr(strip_whitespace=True, min_length=1)


class TransactionHeaderOut(BaseModel):
    transaction_number: str
    bill_no: str
    store_code: str
    pos_terminal_no: str
    receipt_no: str
    billing_start_date: date
    billing_end_date: date
    billing_start_time: time
    billing_end_time: time
    employee_code: str
    total_quantity_in_bill: int
    total_items_in_bill: int
    total_discount_amount: Decimal
    total_manual_discount_amount: Decimal
    total_system_discount_amount: Decimal
    total_net_amount: Decimal
    cgst_amount: Decimal
    sgst_amount: Decimal
    gross_amount: Decimal
    payment: Optional[Decimal]
    status: str
    manager_code: Optional[str] = None
    mobile_number: Optional[str] = None  # ← nullable
    channel: str
    total_amount: Optional[Decimal] = None  # ← nullable
    rounding: Optional[Decimal] = None
    time_when_payment_started: Optional[time]  # ← NEW
    time_when_payment_ended: Optional[time]  # ← NEW
    payment_mode: Optional[str] = None  # 'Multi' | tender name | None
    mac_id: Optional[str] = None

    # class Config:
    #     orm_mode = True
    #     json_encoders = {
    #         Decimal: str,
    #         date: lambda v: v.isoformat(),
    #         time: lambda v: v.isoformat(timespec="seconds"),
    #     }

    # ― v2 config ―
    model_config = ConfigDict(
        from_attributes=True,  # replaces orm_mode
        json_encoders={
            Decimal: str,
            date: lambda d: d.isoformat(),
            time: lambda d: d.isoformat(timespec="seconds"),
        },
    )


# ── Request & response models ────────────────────────────────────────────
class ReturnLine(BaseModel):
    line_no: conint(gt=0)
    return_quantity: conint(gt=0)


class RefundRequest(BaseModel):
    transaction_no: str
    changes: List[ReturnLine]


class RefundLineOut(BaseModel):
    line_no: int
    refund_amount: float


# class RefundResponse(BaseModel):
#     refund_breakup: List[RefundLineOut]
#     total_refund_amount: float


class ChangeIn(BaseModel):
    line_no: conint(gt=0)
    return_quantity: conint(gt=0)


class ApplyRefundRequest(BaseModel):
    transaction_no: str
    changes: List[ChangeIn]
    reason: str


class ApplyRefundResponse(BaseModel):
    new_transaction_no: str
    refund_breakup: List[RefundLineOut]
    total_refund_amount: float


class BirthdayPartyCouponsSchema(BaseModel):
    unique_no: str
    coupon_amount: int
    coupon_type: str

    class Config:
        orm_mode = True


class PayRedeemBirthdayCoupon(BaseModel):
    unique_no: str
    coupon_code: str
    tender_id: int
    tender_name: str
    store_code: str

    class Config:
        orm_mode = True


class EmployeeVoucherRedeemSchema(BaseModel):
    unique_no: str
    coupon_code: str

    class Config:
        orm_mode = True


class StoreSodEodCreateUpdateRequest(BaseModel):
    sod_id: Optional[int] = None
    store_code: Optional[str] = None
    sod_date: Optional[date] = None
    sod_time: Optional[time] = None
    eod_date: Optional[date] = None
    eod_time: Optional[time] = None
    sod_by: Optional[str] = None
    eod_by: Optional[str] = None

    class Config:
        orm_mode = True


class PaymentModeOut(BaseModel):
    payment_mode: str
    refund_amount: float


class ApplyRefundResponse(BaseModel):
    new_transaction_no: str
    refund_breakup: list[RefundLineOut]
    payment_mode_breakup: list[PaymentModeOut]
    cash_refund_amount: float
    total_refund_amount: float
    receipt_json: list
    to_print: list
    cash_drawer: bool= False

    # already rounded money actually returned


class RefundResponse(BaseModel):
    refund_breakup: list[RefundLineOut]
    payment_mode_breakup: list[PaymentModeOut]
    cash_refund_amount: float
    total_refund_amount: float


class ApplyCoporateCouponDiscount(BaseModel):
    unique_no: Optional[str]
    coupon_code: Optional[str]

    class Config:
        orm_mode = True


class StatementPostingCashIn(BaseModel):
    posting_id: str
    denomination: str
    count_of_denomination: Optional[int]


class StatementHeaderIn(BaseModel):
    store_code: str
    till_no: str
    system_name: Optional[str]
    cashier_id: str
    manager_id: str
    cash_total_amount: float
    float_amount: float
    cash_pull_amount: float
    system_sales_total_amount: float
    declared_total_amount: float
    cash_pull_total_amount: float
    tender_jumbling_total_amount: float
    recovery_jumbling_total_amount: float
    excess_total_amount: float
    difference_total_amount: float
    status: str
    business_date: Optional[date] = None


class StatementPostingBankIn(BaseModel):
    posting_id: str
    tid: str
    bank_name: str
    tender_posting_grouping: str
    batch_number: Optional[str] = None
    amount: Optional[Decimal] = None


class StatementPostingSummary(BaseModel):
    posting_id: str
    store_code: str
    cashier_id: str
    till_no: str


class CahierAuthRequest(BaseModel):
    username: str
    password: str
    posting_id: str


class UpdateRemarkRequest(BaseModel):
    posting_id: str
    tender_id: str
    remarks: Optional[str] = None
    tender_jumbling: Optional[float] = None


class _Base(BaseModel):
    unique_number: str = Field(..., alias="unique_number")
    bill_no: str = Field(..., alias="bill_no")
    store_code: str = Field(..., alias="store_code")
    pos_terminal_no: str = Field(..., alias="pos_terminal_no")
    receipt_no: str = Field(..., alias="receipt_no")
    line_no: int = Field(..., alias="line_no")
    item_code: str = Field(..., alias="item_code")
    item_description: str = Field(..., alias="item_description")
    item_quantity: int = Field(..., alias="item_quantity")
    channel: str = Field(..., alias="channel")


class TransactionSalesDisplayCreate(_Base):
    """Used when inserting rows (POST)."""

    pass


class TransactionSalesDisplayRead(_Base):
    """Used when returning rows (GET)."""

    class Config:
        orm_mode = True  # ← lets Pydantic read directly from SQLAlchemy objects


class KdsTicketRead(BaseModel):
    unique_number: str = Field(..., alias="unique_number")
    billing_end_time: time = Field(..., alias="billing_end_time")
    sales_lines: List[TransactionSalesDisplayRead] = Field(..., alias="sales_lines")

    class Config:
        orm_mode = True


class TransactionSalesDisplayWithNote(TransactionSalesDisplayRead):
    line_note: Optional[str] = Field(None, alias="line_note")


class KdsTicketWithNote(BaseModel):
    unique_number: str = Field(..., alias="unique_number")
    employee_code: str = Field(..., alias="employee_code")
    employee_name: Optional[str] = Field(None, alias="employee_name")
    billing_end_date: date = Field(..., alias="billing_end_date")
    billing_end_time: time = Field(..., alias="billing_end_time")
    global_note: Optional[str] = Field(None, alias="global_note")
    sales_lines: List[TransactionSalesDisplayWithNote] = Field(..., alias="sales_lines")

    class Config:
        orm_mode = True


class SalesObject(BaseModel):
    """Item / deal / add-on as returned by build_order_summaries."""

    # minimal validation – accept arbitrary keys
    class Config:
        extra = "allow"


# class KdsTicket(BaseModel):
#     unique_number: str = Field(..., alias="unique_number")
#     employee_code: str = Field(..., alias="employee_code")
#     employee_name: Optional[str] = Field(None, alias="employee_name")
#     billing_end_date: date = Field(..., alias="billing_end_date")
#     billing_end_time: time = Field(..., alias="billing_end_time")
#     global_note: Optional[str] = Field(None, alias="global_note")
#     sales_lines: List[SalesObject] = Field(..., alias="sales_lines")

#     class Config:
#         orm_mode = True



class KdsTicket(BaseModel):
    unique_number: str
    employee_code: str
    employee_name: Optional[str]
    channel: str  # ← NEW
    bill_no: str
    billing_end_date: date
    billing_end_time: time
    kds_bump_time: Optional[datetime]
    kds_dispatcher_bump_time: Optional[datetime]
    kds_drive_thru_bump_time: Optional[datetime]
    is_voided:bool= False
    system_date: Optional[date]
    global_note: Optional[str]
    sales_lines: List[SalesObject]


    class Config:
        orm_mode = True

class KdsTicketsWithDbTime(BaseModel):
    db_server_time: datetime  # or `str` if you prefer
    user_id: Optional[str] = None
    user_name: Optional[str] = None
    tickets: List[KdsTicket]
    


class KdsBumpRequest(BaseModel):
    transaction_no: str = Field(..., alias="transaction_no")
    source: str  # or “unique_number”


class TransactionHeaderDisplayRead(BaseModel):
    unique_number: str = Field(..., alias="unique_number")
    bill_no: str = Field(..., alias="bill_no")
    store_code: str = Field(..., alias="store_code")
    pos_terminal_no: str = Field(..., alias="pos_terminal_no")
    receipt_no: str = Field(..., alias="receipt_no")
    billing_end_date: date = Field(..., alias="billing_end_date")
    billing_end_time: time = Field(..., alias="billing_end_time")
    kds_bump_time: Optional[datetime] = Field(None, alias="kds_bump_time")
    kds_dispatcher_bump_time: Optional[datetime] = Field(None, alias="kds_dispatcher_bump_time")
    kds_drive_thru_bump_time: Optional[datetime] = Field(None, alias="kds_drive_thru_bump_time")
    presenter_bump_time: Optional[datetime] = Field(None, alias="presenter_bump_time")
    employee_name: str = Field(..., alias="employee_name")
    employee_code: str = Field(..., alias="employee_code")
    channel: str = Field(..., alias="channel")
    status: str = Field(..., alias="status")
    customer_phone_no: Optional[str] = Field(None, alias="customer_phone_no")
    item_quantity: int = Field(..., alias="item_quantity")
    items: int = Field(..., alias="items")

    class Config:
        orm_mode = True


class UpdateUniqueNumberCM(BaseModel):
    unique_no: Optional[str] = None
    coupon_code: Optional[str] = None
    store_code: Optional[str] = None
    billing_date: Optional[str] = None


class TicketStatus(str, Enum):
    KDS = "KDS"
    PRESENTER = "PRESENTER"
    ORDER_READY = "ORDER READY"


class StoreStatementPostingHeaderUpdate(BaseModel):
    posting_id: str
    store_code: Optional[str] = None
    mac_id: Optional[str] = None
    system_name: Optional[str] = None
    cashier_id: Optional[str] = None
    manager_id: Optional[str] = None
    cash_total_amount: Optional[float] = None
    float_amount: Optional[float] = None
    cash_pull_amount: Optional[float] = None
    system_sales_total_amount: Optional[float] = None
    declared_total_amount: Optional[float] = None
    cash_pull_total_amount: Optional[float] = None
    tender_jumbling_total_amount: Optional[float] = None
    recovery_jumbling_total_amount: Optional[float] = None
    excess_total_amount: Optional[float] = None
    difference_total_amount: Optional[float] = None
    status: Optional[str] = None

    class Config:
        orm_mode = True


class AddParkingDetails(BaseModel):
    unique_no: str
    # mac_id: Optional[str]
    # vehicle_no: str

    class Config:
        orm_mode = True

class HeaderRecordRequest(BaseModel):
    business_date: date
    cashier_id: str
    till_no: str


# Payload structure
class Records(BaseModel):
    STORE_NO: str
    ZDATE: str
    CHK_NO: Optional[str] = None

class DayEndStoreRequest(BaseModel):
    RECORDS: Records


class GetBalanceSchema(BaseModel):
    cardNo: str
    PIN: str
    setTrackData: Optional[str]
    unique_no: Optional[str]

    class Config:   
        orm_mode = True
    

class GcActivationSchema(BaseModel):
    cardNo: str
    PIN: str
    amount: str
    receiptNo: str
    reqId: str
    setTrackData: Optional[str]
    unique_no: Optional[str]
    
    class config:
        orm_mode = True


class GcReloadSchema(BaseModel):
    cardNo: str
    PIN: str
    amount: str
    receiptNo: str
    reqId: str
    setTrackData: Optional[str]
    unique_no: Optional[str]

    class Config:
        orm_mode = True

class PrintTemplateResponse(BaseModel):
    to_print: List[List[Dict[str, Any]]]


class DayEndSaleVarianceBase(BaseModel):
    id: Optional[int] = None
    dsr_cash_sales: Optional[float] = None
    cash_cc_mismatch: Optional[float] = None
    petty_cash_pull: Optional[float] = None
    petty_cash_document_id: Optional[str] = None
    cash_to_be_deposited: Optional[float] = None
    banking_made_for_day: Optional[float] = None
    difference_in_banking: Optional[float] = None
    day_end_remark: Optional[str] = None
    unposted_day_end: Optional[date] = None
    missing_eod_reason_code: Optional[str] = None
    last_six_week_sales: Optional[float] = None
    average_sales: Optional[float] = None
    todays_sales: Optional[float] = None
    sales_difference: Optional[float] = None
    sales_variance_percent: Optional[float] = None
    remarks: Optional[str] = None
    start_time: Optional[time] = None
    end_time: Optional[time] = None
    reason_sales: Optional[str] = None
    other_reason: Optional[str] = None
    sales_gain_loss: Optional[str] = None
    sales_gain_loss_amount: Optional[float] = None
    store_code: Optional[str] = None
    business_date: Optional[date] = None
    created_by: Optional[str] = None
    created_date: Optional[date] = None
    created_time: Optional[time] = None

class SosSchema(BaseModel):
    unique_no: str
    receipt_no: str
    # mac_id: Optional[str]
    # vehicle_no: str

    class Config:
        orm_mode = True


class PaySosItemSchema(BaseModel):
    unique_no: str
    receipt_no: str
    item_code: str
    channel: Optional[str] = None

    class config:
        orm_mode = True

class TenderSummarySchema(BaseModel):
    start_date: str
    end_date: str
    channel: Optional[List[str]] = None
    tender_type: Optional[List[str]] = None
    status: Optional[List[str]] = None
    page: int = 1
    page_size: Optional[int] = None


class TransactionFilter(BaseModel):
    transaction_no: Optional[str] = None
    receipt_no: Optional[str] = None
    bill_no: Optional[str] = None
    channel: Optional[List[str]] = None
    payment_mode: Optional[List[str]] = None
    # mac_id: Optional[str] = None
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    page: int = 1
    page_size: int = 10


class GcWithdrawSchema(BaseModel):
    cardNo: str
    PIN: str
    amount: str
    total_bill_amount: Optional[str] = None
    receiptNo: str
    reqId: str
    setTrackData: Optional[str]
    unique_no: Optional[str]
    tender_id: int
    tender_name: str
    class Config:
        orm_mode = True

class TransactionTagChoose(BaseModel):
    unique_number: str
    remark_description: str

class TransactionTagIn(BaseModel):
    unique_number: str
    remark_description: str



class DiscountReportResponse(BaseModel):
    StoreCode: str
    MacId: str
    BillingEndDate: date
    UniqueNumber: str
    ReceiptNo: str
    BillNo: str
    Channel: str
    BillingEndTime: Optional[time]
    DiscountDescription: Optional[str]
    DiscountAmount: float
    CashierID: str
    CashierName: Optional[str]
    ManagerCode: Optional[str]
    ManagerName: Optional[str]
    TotalNetAmount: float
    TotalAmount: float
    GrossAmt: Optional[float] = 0.0
    DiscPerc: Optional[float] = 0.0

class DiscountReportListResponse(BaseModel):
    count: int
    data: List[DiscountReportResponse]

class TillAction(str, Enum):
    payment = "Payment Successful"  
    till_close = "Till Close"
    till_assign = "Till Assign"
    manual = "Manual"  

class TillRemark(str, Enum):
    open = "Open"
    close = "Close"
    manual = "Manual"
class OpenTillSchema(BaseModel):
    action_type: TillAction
    remark: TillRemark

class TenderPostingFilterSchema(BaseModel):
    start_date: str
    end_date: str
    tender_names: Optional[List[str]] = None 
    store_codes: Optional[List[str]] = None  
    page: int = 1
    page_size: Optional[int] = None

class TransactionHeaderResponse(BaseModel):
    transaction_number: str
    bill_no: str
    store_code: str
    channel: str
    pos_terminal_no: str
    pos_terminal_no_created_on: Optional[str]
    mac_id: Optional[str]
    receipt_no: str
    billing_start_date: date
    billing_end_date: date
    billing_start_time: time
    billing_end_time: time
    employee_code: str
    time_when_payment_started: time
    time_when_payment_ended: time
    total_quantity_in_bill: int
    total_items_in_bill: int
    total_discount_amount: Decimal
    total_manual_discount_amount: Decimal
    total_system_discount_amount: Decimal
    total_net_amount: Decimal
    cgst_amount: Decimal
    sgst_amount: Decimal
    gross_amount: Decimal
    payment: Decimal
    status: str
    manager_code: Optional[str]
    mobile_number: Optional[str] = None
    total_amount: Optional[Decimal]
    rounding: Optional[Decimal]
    rounded_discount: Optional[Decimal]
    roundvalue_post_disc: Optional[Decimal]
    actual_tax_amount: Optional[Decimal]
    round_tax_amount: Optional[Decimal]
    round_gross_amount: Optional[Decimal]
    retrieved_from_receipt_number: Optional[str]
    is_refund: bool
    print_count: Optional[int]
    vehicle_no: Optional[str]
    park_time: Optional[time]
    retrieve_park_time: Optional[time]
    system_date: Optional[date]
    retrieved_on_mac_id: Optional[str]
    created_by: Optional[str]
    pos_mac_id_created_on: Optional[str]

    model_config = {"from_attributes": True}

    @model_validator(mode="after")
    def round_decimals(cls, model):
        """Round decimal fields to 2 decimal places after model creation."""
        decimal_fields = [
            "total_discount_amount",
            "total_manual_discount_amount",
            "total_system_discount_amount",
            "total_net_amount",
            "cgst_amount",
            "sgst_amount",
            "gross_amount",
            "payment",
            "total_amount",
            "rounding",
            "rounded_discount",
            "roundvalue_post_disc",
            "actual_tax_amount",
            "round_tax_amount",
            "round_gross_amount",
        ]
        for field in decimal_fields:
            value = getattr(model, field, None)
            if value is not None:
                setattr(
                    model,
                    field,
                    Decimal(value).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP),
                )
        return model


class PaginatedResponse(BaseModel):
    total: int
    page: int
    page_size: int
    data: List[TransactionHeaderResponse]
    headers: List[str]

class TransactionHeaderFilter(BaseModel):
    start_date: Optional[date] = None
    end_date: Optional[date] = None
    stores: Optional[List[str]] = None
    region: Optional[List[str]] = None
    sub_region: Optional[List[str]] = None
    employees: Optional[List[str]] = None
    page: int = 1
    page_size: Optional[int] = None
    search: Optional[str] = None


class StoreCancelRequest(BaseModel):
    pos_order_id: str
    orderserv_order_id: str
    external_order_id: Optional[str] = ""
    store: str
    channel: str
    pos_cancel_datetime: str = Field(..., example="2024-01-15 13:24:17")
    reason_for_rejection: str
    rejection_message_id: Optional[str] = ""
    order_status: Optional[str] = None
    is_store_manual_cancel: Optional[str] = None
    dms_order_status: Optional[str] = None

class UserCancelRequest(BaseModel):
    pos_order_id: str
    orderserv_order_id: str
    external_order_id: str
    store: str
    channel: str
    is_mac: bool = False
    mac_status: Optional[str] = ""
    mac_initiated_datetime: Optional[str] = ""
    reason_for_cancellation: str

def round2(value: Decimal) -> Decimal:
    return value.quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)

class ItemEntry(BaseModel):
    item_no: str
    item_description: str
    deal_name: Optional[str] = None
    price: Decimal
    quantity: int
    discount: Decimal
    net_amount: Decimal
    cgst: Decimal
    sgst: Decimal
    gross_amount: Decimal

class PaymentEntry(BaseModel):
    tender_type: str
    description: str
    amount: Decimal

class VoidedLineEntry(BaseModel):
    adjustment_type: str
    void_time: time
    deal_name: Optional[str] = None
    description: str
    quantity: int
    price: Decimal
    discount: Decimal
    amount: Decimal

class DetailedReceiptResponse(BaseModel):
    store: str
    receipt_no: str
    transaction_no: str
    date: str
    time: str
    pos_terminal_no: str
    staff_id: str
    transaction_type: str
    channel: str
    items: List[ItemEntry]
    total_quantity: int
    total_discount: Decimal
    total_net_amount: Decimal
    total_gst: Decimal
    total_gross: Decimal
    payments: List[PaymentEntry]
    total_payment: Decimal
    voided_lines: List[VoidedLineEntry] = []

class TillAuditCashierAuthRequest(BaseModel):
    username: str
    password: str
    audit_id: int
    validate_step: int

class TenderDetailsRequest(BaseModel):
    audit_id: int
    tender_type: str
    declared_amount: Optional[float]
    # system_sale: float

class TillAuditCashDenominationsRequest(BaseModel):
    audit_id: str
    denomination: str
    count_of_denomination: Optional[int]