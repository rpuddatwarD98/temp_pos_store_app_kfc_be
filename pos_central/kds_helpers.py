from fastapi import HTTPException
from sqlalchemy import or_, select, and_, update
from sqlalchemy.ext.asyncio import AsyncSession

from access_management.models import DeviceMaster, UserTerminalSession
from pos_central.models import TillStatus, TransactionHeaderPosBilling, TransactionPaymentEntryPosBilling, TransactionSalesEntryPosBilling





async def get_first_active_till_user(db: AsyncSession) -> dict:
    """
    Find the first user who:
      1) Is on an ACTIVE Till device (DeviceMaster: device_type='Till', active=True)
      2) Has an assigned till (TillStatus: till_assign_status=True, active_user_id IS NOT NULL)
      3) Has an active terminal session on that same till (UserTerminalSession: active=True,
         user_id=active_user_id, mac_id=till_device_id)

    Returns:
        {"user_id": str, "mac_id": str, "short_code": str}

    Raises:
        HTTPException(400) if no qualifying user is found.
    """
    stmt = (
        select(
            UserTerminalSession.user_id,
            UserTerminalSession.mac_id,
            UserTerminalSession.short_code,
        )
        .join(
            TillStatus,
            and_(
                UserTerminalSession.mac_id == TillStatus.till_device_id,
                UserTerminalSession.user_id == TillStatus.active_user_id,
            ),
        )
        .join(
            DeviceMaster,
            DeviceMaster.device_id == TillStatus.till_device_id,
        )
        .where(
            DeviceMaster.device_type == "Till",
            DeviceMaster.active == True,                 # noqa: E712 (intentional SQLAlchemy boolean compare)
            TillStatus.till_assign_status == True,       # noqa: E712
            TillStatus.active_user_id.is_not(None),
            UserTerminalSession.active == True,          # noqa: E712
        )
        .limit(1)
    )

    result = await db.execute(stmt)
    row = result.first()
    if not row:
        raise HTTPException(status_code=400, detail="No active till user found")

    user_id, mac_id, short_code = row
    return {"user_id": user_id, "mac_id": mac_id, "short_code": short_code}



# async def ensure_header_operator_fields(
#     db: AsyncSession,
#     header: TransactionHeaderPosBilling,
#     current_user: dict,
# ) -> None:
#     """
#     If and only if any of these columns are NULL on TransactionHeaderPosBilling,
#     fill from current_user and save (flush):
#       - employee_code               <- current_user['user_id']
#       - mac_id                      <- current_user['mac_id']
#       - pos_terminal_no             <- current_user['short_code']
#       - pos_terminal_no_created_on  <- current_user['short_code']

#     Raises 400 if (after attempting the fill) any NOT NULL fields remain NULL.
#     """
#     changed = False

#     user_id    = current_user.get("user_id")
#     mac_id     = current_user.get("mac_id")
#     short_code = current_user.get("short_code")

#     if header.employee_code is None and user_id is not None:
#         header.employee_code = user_id
#         changed = True

#     if header.mac_id is None and mac_id is not None:
#         header.mac_id = mac_id
#         changed = True

#     if header.pos_terminal_no is None and short_code is not None:
#         header.pos_terminal_no = short_code
#         changed = True

#     if header.pos_terminal_no_created_on is None and short_code is not None:
#         header.pos_terminal_no_created_on = short_code
#         changed = True

#     if changed:
#         db.add(header)
#         await db.flush()

#     # Enforce NOT NULL columns are now set
#     if header.employee_code is None or header.pos_terminal_no is None:
#         raise HTTPException(
#             status_code=400,
#             detail=(
#                 "Cannot proceed: missing required operator fields on header "
#                 "(employee_code/pos_terminal_no) and current_user did not provide them."
#             ),
#         )


def _empty(s: str | None) -> bool:
    return s is None or (isinstance(s, str) and s.strip() == "")

# async def ensure_header_operator_fields(
#     db: AsyncSession,
#     header: TransactionHeaderPosBilling,
#     current_user: dict,
# ) -> None:
#     """
#     Fill *only if missing* (None or empty string):
#       - employee_code               <- current_user['user_id']
#       - mac_id                      <- current_user['mac_id']
#       - pos_terminal_no             <- current_user['short_code']
#       - pos_terminal_no_created_on  <- current_user['short_code']
#     """
#     changed = False

#     user_id    = current_user.get("user_id")
#     mac_id     = current_user.get("mac_id")
#     short_code = current_user.get("short_code")

#     if _empty(header.employee_code) and user_id:
#         header.employee_code = user_id
#         changed = True

#     if _empty(header.mac_id) and mac_id:
#         header.mac_id = mac_id
#         changed = True

#     if _empty(header.pos_terminal_no) and short_code:
#         header.pos_terminal_no = short_code
#         changed = True

#     if _empty(header.pos_terminal_no_created_on) and short_code:
#         header.pos_terminal_no_created_on = short_code
#         changed = True

#     if changed:
#         db.add(header)
#         await db.flush()

#     # Enforce critical fields present
#     if _empty(header.employee_code) or _empty(header.pos_terminal_no):
#         raise HTTPException(
#             status_code=400,
#             detail="Missing required operator fields on header (employee_code/pos_terminal_no).",
#         )




async def ensure_header_operator_fields(
    db: AsyncSession,
    header: TransactionHeaderPosBilling,
    current_user: dict,
) -> None:
    """
    Fill *only if missing* (None or empty string) on the header and all temp entries:
      - employee_code               <- current_user['user_id']
      - mac_id                      <- current_user['mac_id']                 (header only; temp rows don't have mac_id)
      - pos_terminal_no             <- current_user['short_code']
      - pos_terminal_no_created_on  <- current_user['short_code']
    """
    changed = False

    user_id    = current_user.get("user_id")
    mac_id     = current_user.get("mac_id")
    short_code = current_user.get("short_code")

    # --- 1) Ensure Header fields ---
    if _empty(header.employee_code) and user_id:
        header.employee_code = user_id
        changed = True

    if _empty(header.mac_id) and mac_id:
        header.mac_id = mac_id
        changed = True

    if _empty(header.pos_terminal_no) and short_code:
        header.pos_terminal_no = short_code
        changed = True

    if _empty(header.pos_terminal_no_created_on) and short_code:
        header.pos_terminal_no_created_on = short_code
        changed = True

    if changed:
        db.add(header)
        await db.flush()

    # Enforce critical fields present on header before propagating
    if _empty(header.employee_code) or _empty(header.pos_terminal_no):
        raise HTTPException(
            status_code=400,
            detail="Missing required operator fields on header (employee_code/pos_terminal_no).",
        )

    # Values to propagate (prefer the values we just ensured on the header)
    unique_no   = header.transaction_number
    emp_code    = header.employee_code or user_id
    short_final = header.pos_terminal_no or short_code
    short_created_on = header.pos_terminal_no_created_on or short_code

    # Nothing to do if we still don't have sources
    if not emp_code and not short_final and not short_created_on:
        return

    # Helper: predicate "is empty"
    def is_empty(col):
        return or_(col.is_(None), col == "")

    # --- 2) Propagate to TransactionPaymentEntryPosBilling (only empty fields) ---
    # employee_code
    if emp_code:
        await db.execute(
            update(TransactionPaymentEntryPosBilling)
            .where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionPaymentEntryPosBilling.employee_code),
            )
            .values(employee_code=emp_code)
            .execution_options(synchronize_session=False)
        )

    # pos_terminal_no
    if short_final:
        await db.execute(
            update(TransactionPaymentEntryPosBilling)
            .where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionPaymentEntryPosBilling.pos_terminal_no),
            )
            .values(pos_terminal_no=short_final)
            .execution_options(synchronize_session=False)
        )

    # pos_terminal_no_created_on
    if short_created_on:
        await db.execute(
            update(TransactionPaymentEntryPosBilling)
            .where(
                TransactionPaymentEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionPaymentEntryPosBilling.pos_terminal_no_created_on),
            )
            .values(pos_terminal_no_created_on=short_created_on)
            .execution_options(synchronize_session=False)
        )

    # --- 3) Propagate to TransactionSalesEntryPosBilling (only empty fields) ---
    if emp_code:
        await db.execute(
            update(TransactionSalesEntryPosBilling)
            .where(
                TransactionSalesEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionSalesEntryPosBilling.employee_code),
            )
            .values(employee_code=emp_code)
            .execution_options(synchronize_session=False)
        )

    if short_final:
        await db.execute(
            update(TransactionSalesEntryPosBilling)
            .where(
                TransactionSalesEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionSalesEntryPosBilling.pos_terminal_no),
            )
            .values(pos_terminal_no=short_final)
            .execution_options(synchronize_session=False)
        )

    if short_created_on:
        await db.execute(
            update(TransactionSalesEntryPosBilling)
            .where(
                TransactionSalesEntryPosBilling.unique_number == unique_no,
                is_empty(TransactionSalesEntryPosBilling.pos_terminal_no_created_on),
            )
            .values(pos_terminal_no_created_on=short_created_on)
            .execution_options(synchronize_session=False)
        )

    await db.flush()