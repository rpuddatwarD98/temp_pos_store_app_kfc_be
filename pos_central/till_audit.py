from pos_central.models import TillAuditHeader, TillAuditCashDenominations, TillAuditTenderDetails, BankMaster,TransactionPaymentEntry, TillAssignUnassignLog, CashPullLog
from access_management.models import UserMaster
from master_management.models import StoreMaster, TenderMaster
from pos_central.schema import TillAuditCashierAuthRequest, TenderDetailsRequest, TillAuditCashDenominationsRequest
from sqlalchemy.ext.asyncio import AsyncSession
from fastapi import APIRouter, Depends, HTTPException, Query, Request
from sqlalchemy import select, update, func, distinct,asc, and_, desc
from typing import Optional,List
from config.database import get_app_db
from access_management.local_authentication import (
    check_permissions,
    verify_password,
    get_current_user,
    get_manager_user
)
from datetime import date, datetime
from decimal import Decimal, ROUND_HALF_UP
from pos_central.helper import get_manager_name


router = APIRouter()

# ------------------------------------------------------------------------------------
#  Start Till Audit - create header record
# ------------------------------------------------------------------------------------
@router.post("/till-audit/start")
async def start_till_audit(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
    manager_user: Optional[dict] = Depends(get_manager_user),
    request: Request = None,
):
    """
    Start a new till audit session for the given store and cashier.
    Ensures StoreMaster entry exists and prevents duplicate audits.
    """
    try:
        # Get business date & store_code from StoreMaster
        store_result = await db.execute(
            select(StoreMaster)
        )
        row = store_result.scalar_one_or_none()

        business_date = row.business_date
        store_code = row.store_code
        till_assign_amount = row.till_assign_amount

        if not row:
            raise HTTPException(
                status_code=400, detail="Business date not found in StoreMaster."
            )
        
        # Extract current users
        cashier_id = current_user.get("user_id")
        manager_id = manager_user.get("user_id") if manager_user else None

        if not cashier_id or not manager_id:
            raise HTTPException(status_code=400, detail="Invalid user context for till audit.")

       
        # Create new till audit header
        new_audit = TillAuditHeader(
            business_date=business_date,
            store_code=store_code,
            mac_id = request.headers.get("Mac-Id"),
            manager_id=manager_id,
            cashier_id=cashier_id,
            status="InProgress",
            total_cash=0,
            cash_float=float(till_assign_amount or 0),
            cash_tender=0,
            cashier_validate_one=False,
            cashier_validate_two=False,
            created_date=date.today(),
            created_time=datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S"),
        )

        db.add(new_audit)
        await db.commit()
        await db.refresh(new_audit)

        cashier = await db.scalar(select(UserMaster.user_name).where(UserMaster.user_id == cashier_id))
        manager = await db.scalar(select(UserMaster.user_name).where(UserMaster.user_id == manager_id))

        # ---------------------------------------------------------------------
        # Construct final response
        # ---------------------------------------------------------------------
        response_data = {
            "audit_id": new_audit.audit_id,
            "business_date": new_audit.business_date,
            "store_code": new_audit.store_code,
            "status": new_audit.status,
            "cashier_id": new_audit.cashier_id,
            "cashier_name": cashier,
            "manager_id": new_audit.manager_id,
            "manager_name": manager,
            "cash_float": float(new_audit.cash_float or 0),
            "total_cash": float(new_audit.total_cash or 0),
            "cash_tender": float(new_audit.cash_tender or 0),
            "cashier_validate_one": new_audit.cashier_validate_one,
            "cashier_validate_two": new_audit.cashier_validate_two,
            "created_date": str(new_audit.created_date),
            "created_time": str(new_audit.created_time),
        }
        return {"message": "Till audit started successfully", "data": response_data}

    except HTTPException as e:
        await db.rollback()
        raise e

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error starting till audit: {str(e)}")


# ------------------------------------------------------------------------------------
#  Cashier Authentication Step (validate cashier)
# ------------------------------------------------------------------------------------
@router.post("/till-audit/cashier-auth")
async def cashier_auth(
    data: TillAuditCashierAuthRequest,
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Mark cashier validation as True (step 1 or 2).
    Validation 1 = initial confirmation
    Validation 2 = final confirmation before submit
    """
    try:
        audit = await db.get(TillAuditHeader, data.audit_id)
        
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
        

        # Update correct flag
        if data.validate_step == 1:
            if audit.cashier_validate_one:
                raise HTTPException(status_code=400, detail="Cashier validation step 1 already completed.")
            audit.cashier_validate_one = True

        elif data.validate_step == 2:
            if not audit.cashier_validate_one:
                raise HTTPException(status_code=400, detail="Step 1 must be completed before Step 2.")
            if audit.cashier_validate_two:
                raise HTTPException(status_code=400, detail="Cashier validation step 2 already completed.")
            audit.cashier_validate_two = True

        audit.updated_date = date.today()
        audit.updated_time = datetime.now().replace(microsecond=0).time()

        await db.commit()
        return {"message": f"Cashier validation step {data.validate_step} completed successfully.",
                "cash_drawer": {"action_type": "Till Open"}}

    except HTTPException as e:
        await db.rollback()
        raise e

    except Exception as e:
        await db.rollback()
        raise HTTPException(status_code=500, detail=f"Error validating cashier: {str(e)}")
    

@router.post("/till-audit/cash-denomination")
async def add_cash_denomination(
    data: List[TillAuditCashDenominationsRequest],
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Add or update cash denomination details for Till Audit.
    - Performs UPSERT for each denomination.
    - Calculates total cash declared.
    - Fetches cash float from StoreMaster.
    - Updates TillAuditHeader with total_cash, cash_float, and cash_tender.
    """
    try:
        if not data:
            raise HTTPException(status_code=400, detail="No denomination data provided.")

        results = []

        # ------------------------------------------------
        # Step 1: Insert / Update (UPSERT) denomination entries
        # ------------------------------------------------
        for row in data:
            # Calculate total amount for each denomination
            if row.count_of_denomination is None:
                amount = None
            else:
                try:
                    amount = float(row.denomination) * int(row.count_of_denomination)
                    amount = Decimal(str(amount)).quantize(Decimal("0.01"), rounding=ROUND_HALF_UP)
                except (ValueError, TypeError):
                    raise HTTPException(
                        status_code=422,
                        detail=f"Invalid denomination or count for audit_id={row.audit_id}.",
                    )

            # Check if record already exists
            result = await db.execute(
                select(TillAuditCashDenominations).where(
                    TillAuditCashDenominations.audit_id == row.audit_id,
                    TillAuditCashDenominations.denomination_value == row.denomination,
                )
            )
            cash_entry = result.scalar_one_or_none()

            now = datetime.now()
            current_date = now.date()
            current_time = now.time().replace(microsecond=0)

            if cash_entry:
                # Update existing record
                cash_entry.count = row.count_of_denomination
                cash_entry.total = amount
                cash_entry.updated_date = current_date
                cash_entry.updated_time = current_time
            else:
                # Insert new record
                cash_entry = TillAuditCashDenominations(
                    audit_id=row.audit_id,
                    denomination_value=row.denomination,
                    count=row.count_of_denomination,
                    total=amount,
                    created_date=current_date,
                    created_time=current_time,
                    updated_date=current_date,
                    updated_time=current_time,
                )
                db.add(cash_entry)

            # Prepare result object
            results.append({
                "audit_id": cash_entry.audit_id,
                "denomination_value": cash_entry.denomination_value,
                "count_of_denomination": cash_entry.count,
                "total": float(cash_entry.total) if cash_entry.total is not None else None,
            })

            await db.flush()
            await db.refresh(cash_entry)

        # ------------------------------------------------
        # Step 2: Calculate total declared cash (sum of denominations)
        # ------------------------------------------------
        audit_id = data[0].audit_id
        result = await db.execute(
            select(func.sum(TillAuditCashDenominations.total)).where(
                TillAuditCashDenominations.audit_id == audit_id
            )
        )
        total_cash = result.scalar() or Decimal("0.00")

        # ------------------------------------------------
        # Step 3: Fetch store and audit info
        # ------------------------------------------------
        audit = await db.get(TillAuditHeader, audit_id)
        if not audit:
            raise HTTPException(status_code=404, detail="Audit not found.")

        # ------------------------------------------------
        # Step 4: Compute difference and update audit header
        # ------------------------------------------------
        difference = total_cash - audit.cash_float

        # Fetch audit header record
        result = await db.execute(
            select(TillAuditHeader).where(TillAuditHeader.audit_id == audit_id)
        )
        audit_header = result.scalar_one_or_none()

        if audit_header:
            audit_header.cash_float = audit.cash_float
            audit_header.total_cash = total_cash
            audit_header.cash_tender = difference

        # Commit all DB changes
        await db.commit()

        # ------------------------------------------------
        # Step 5: Final response
        # ------------------------------------------------
        return {
            "status": "success",
            "data": results
        }

    except HTTPException:
        raise

    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500,
            detail=f"Internal Server Error: {str(e)}"
        )


@router.get("/till-audit/tender-groupings")
async def get_distinct_tender_groupings(
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Get distinct Tender Posting Grouping values from SF_PXL_Bank_Master.
    Add 'Total Cash' as the first key in the list.
    """
    try:
        # Fetch distinct groupings
        result = await db.execute(
            select(distinct(BankMaster.tender_posting_grouping))
        )
        groupings = result.scalars().all()

        # Remove None or empty values
        groupings = [g for g in groupings if g]

        # Add "Total Cash" as the first entry if not already present
        if "Total Cash" not in groupings:
            groupings.insert(0, "Total Cash")

        return {
            "status": "success",
            "data": groupings
        }

    except Exception as e:
        raise HTTPException(
            status_code=500,
            detail=f"Error fetching tender groupings: {str(e)}"
        )


# ------------------------------------------------------------------------------------
# Tender Entry - Save declared vs system sale per tender
# ------------------------------------------------------------------------------------
@router.post("/till-audit/tender-entry")
async def add_tender_entry(
    data: List[TenderDetailsRequest],
    db: AsyncSession = Depends(get_app_db),
    current_user: dict = Depends(get_current_user),
):
    """
    Save declared vs system sale per tender grouping (e.g., Total Cash, Total CC, etc.).

    - Fetch unique tender groupings from BankMaster.
    - For each grouping, calculate declared vs system sale and save/update.
    - Handle "Total Cash" separately based on TillAuditCashDenominations.
    - If record exists → update; else → insert.
    """
    if not data:
        raise HTTPException(status_code=400, detail="No tender data provided.")

    try:
        # --------------------------------------------------------------------------
        # 1️⃣ Fetch audit and context info
        # --------------------------------------------------------------------------
        audit_id = data[0].audit_id
        audit = await db.get(TillAuditHeader, audit_id)
        if not audit:
            raise HTTPException(status_code=404, detail="Audit not found.")

        store_code = audit.store_code
        business_date = audit.business_date
        cashier_id = current_user.get("user_id")

        tender_summary = []

        # --------------------------------------------------------------------------
        # 2️⃣ Fetch unique tender posting groupings
        # --------------------------------------------------------------------------
        groupings_result = await db.execute(
            select(func.distinct(BankMaster.tender_posting_grouping))
            .where(BankMaster.tender_posting_grouping.isnot(None))
            .where(BankMaster.tender_posting_grouping != "")
        )
        unique_groupings = [row[0] for row in groupings_result.fetchall()]

        # --------------------------------------------------------------------------
        # 3️⃣ Fetch active tenders for store
        # --------------------------------------------------------------------------
        tenders_result = await db.execute(
            select(TenderMaster)
            .where(TenderMaster.store_code == store_code)
            .where(TenderMaster.status ==True)
            .order_by(asc(TenderMaster.tender_id))
        )
        tenders = tenders_result.scalars().all()
        if not tenders:
            raise HTTPException(status_code=404, detail="No active tenders found.")

        # --------------------------------------------------------------------------
        # 4️⃣ Process each tender grouping
        # --------------------------------------------------------------------------
        for grouping in unique_groupings:
            group_tender_ids = [
                t.tender_id for t in tenders if t.tender_posting_grouping == grouping
            ]
            if not group_tender_ids:
                continue

            # Calculate system sale
            system_sale_result = await db.execute(
                select(func.sum(TransactionPaymentEntry.payment))
                .where(TransactionPaymentEntry.tender_code.in_(group_tender_ids))
                .where(TransactionPaymentEntry.store_code == store_code)
                .where(TransactionPaymentEntry.status != "voided")
                .where(TransactionPaymentEntry.billing_end_date == business_date)
                .where(TransactionPaymentEntry.employee_code == cashier_id)
            )
            system_sale = system_sale_result.scalar() or 0

            # Get declared amount from input
            declared_entry = next(
                (item for item in data if item.tender_type.lower() == grouping.lower()),
                None,
            )
            declared_amount = declared_entry.declared_amount if declared_entry else 0

            declared_dec = Decimal(str(declared_amount))
            system_sale_dec = Decimal(str(system_sale))
            difference = declared_dec - system_sale_dec

            # Upsert: check if tender record exists
            existing_record = (
                await db.execute(
                    select(TillAuditTenderDetails).where(
                        TillAuditTenderDetails.audit_id == audit_id,
                        TillAuditTenderDetails.tender_type == grouping,
                    )
                )
            ).scalar_one_or_none()

           
            if existing_record:
                # Update existing record
                existing_record.declared_amount = declared_dec
                existing_record.system_sale = system_sale_dec
                existing_record.difference = difference
                existing_record.updated_date = date.today()
                existing_record.updated_time = datetime.now().replace(microsecond=0).time()
                
            else:
                # Insert new record
                db.add(
                    TillAuditTenderDetails(
                        audit_id=audit_id,
                        tender_type=grouping,
                        declared_amount=declared_dec,
                        system_sale=system_sale_dec,
                        difference=difference,
                        created_date=date.today(),
                        created_time=datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S"),
                        updated_date = date.today(),
                        updated_time = datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S")
                    )
                )

            tender_summary.append(
                {
                    "tender_type": grouping,
                    "declared_amount": float(declared_dec),
                    "system_sale": float(system_sale_dec),
                    "difference": float(difference),
                }
            )

        # --------------------------------------------------------------------------
        # 5️⃣ Handle 'Total Cash' separately (from TillAuditCashDenominations)
        # --------------------------------------------------------------------------
      
        # --------------------------------------------------------------------------
        # Fetch latest cash pull log entry for this store, cashier, and date
        # --------------------------------------------------------------------------
        latest_cash_pull_result = await db.execute(
            select(CashPullLog.cash_pull_amount)
            .where(
                func.lower(CashPullLog.cashier_id) == cashier_id.lower(),
                CashPullLog.business_date == business_date,
            )
            .order_by(desc(CashPullLog.cash_pull_time))
            .limit(1)
        )

        latest_cash_pull = latest_cash_pull_result.scalar() or 0

        cash_system_sale_result = await db.execute(
            select(func.sum(TransactionPaymentEntry.payment))
            .where(TransactionPaymentEntry.tender_code == 1)  # Tender ID = 1
            .where(TransactionPaymentEntry.store_code == store_code)
            .where(TransactionPaymentEntry.status != "voided")
            .where(TransactionPaymentEntry.billing_end_date == business_date)
            .where(TransactionPaymentEntry.employee_code == cashier_id)
        )
        cash_system_sale = cash_system_sale_result.scalar() or 0


        adjusted_cash_system_sale = Decimal(str(cash_system_sale)) - Decimal(str(latest_cash_pull))
        
        cash_system_sale_dec = Decimal(str(adjusted_cash_system_sale))
        cash_amount = audit.total_cash-audit.cash_float
        cash_diff = cash_amount - cash_system_sale_dec

        # Upsert 'Total Cash'
        cash_record = (
            await db.execute(
                select(TillAuditTenderDetails).where(
                    TillAuditTenderDetails.audit_id == audit_id,
                    TillAuditTenderDetails.tender_type == "Total Cash",
                )
            )
        ).scalar_one_or_none()

        if cash_record:
            cash_record.declared_amount = cash_amount
            cash_record.system_sale = cash_system_sale_dec
            cash_record.difference = cash_diff
            cash_record.updated_date = date.today()
            cash_record.updated_time = datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S")

        else:
            db.add(
                TillAuditTenderDetails(
                    audit_id=audit_id,
                    tender_type="Total Cash",
                    declared_amount=cash_amount,
                    system_sale=cash_system_sale_dec,
                    difference=cash_diff,
                    created_date=date.today(),
                    created_time=datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S"),
                    updated_date = date.today(),
                    updated_time = datetime.now().replace(microsecond=0).time().strftime("%H:%M:%S")
                )
            )

        tender_summary.append(
            {
                "tender_type": "Total Cash",
                "declared_amount": float(cash_amount),
                "system_sale": float(cash_system_sale),
                "difference": float(cash_diff),
            }
        )

        # --------------------------------------------------------------------------
        # 6️⃣ Commit changes
        # --------------------------------------------------------------------------
        await db.commit()

        return {
            "status": "success",
            "message": "Tender entries saved or updated successfully.",
            "data": tender_summary,
        }

    except HTTPException:
        raise
    except Exception as e:
        await db.rollback()
        raise HTTPException(
            status_code=500,
            detail=f"Internal Server Error while saving tender entries: {str(e)}",
        )

# -------------------------------------------------------------------------------------
#  Preview Till Audit - get full audit data
# -------------------------------------------------------------------------------------
@router.get("/till-audit/preview")
async def preview_till_audit(audit_id: int, db: AsyncSession = Depends(get_app_db)):
    """Preview all till audit data before submission."""
    audit = await db.get(TillAuditHeader, audit_id)
    if not audit:
        raise HTTPException(status_code=404, detail="Audit not found")

    tender_rows = await db.execute(
        select(TillAuditTenderDetails).where(TillAuditTenderDetails.audit_id == audit_id)
    )
    tenders = tender_rows.scalars().all()

    denom_rows = await db.execute(
        select(TillAuditCashDenominations).where(TillAuditCashDenominations.audit_id == audit_id)
    )
    denominations = denom_rows.scalars().all()

    return {
        "header": audit.__dict__,
        "tenders": [t.__dict__ for t in tenders],
        "denominations": [d.__dict__ for d in denominations],
    }


# ------------------------------------------------------------------------------------
#  Submit Till Audit - finalize
# ------------------------------------------------------------------------------------
@router.post("/till-audit/submit")
async def submit_till_audit(audit_id: int, db: AsyncSession = Depends(get_app_db)):
    """Submit till audit (mark as Completed)."""
    audit = await db.get(TillAuditHeader, audit_id)
    if not audit:
        raise HTTPException(status_code=404, detail="Audit not found")

    if not (audit.cashier_validate_one and audit.cashier_validate_two):
        raise HTTPException(status_code=400, detail="Both cashier validations are required before submission")

    # Fetch latest Till Assign record (for that Cashier + Mac ID + Store)
    stmt = (
        select(TillAssignUnassignLog)
        .where(
            and_(
                TillAssignUnassignLog.store_code == audit.store_code,
                TillAssignUnassignLog.cashier_id == audit.cashier_id,
                TillAssignUnassignLog.mac_id == audit.mac_id,
                TillAssignUnassignLog.action_type == "Assign",
            )
        )
        .order_by(desc(TillAssignUnassignLog.created_date), desc(TillAssignUnassignLog.created_time))
        .limit(1)
    )

    result = await db.execute(stmt)
    till_assign_record = result.scalar_one_or_none()

    # If found, attach assign info to audit for traceability (optional)
    if till_assign_record:
        audit.till_assigned_time = till_assign_record.created_time
    
    audit.status = "Submitted"
    audit.updated_date = date.today()
    audit.updated_time = datetime.now().replace(microsecond=0).time()

    await db.commit()
    return {"message": "Till audit submitted successfully", "audit_id": audit_id}