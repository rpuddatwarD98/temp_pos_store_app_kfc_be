from apscheduler.schedulers.asyncio import AsyncIOScheduler
from apscheduler.triggers.cron import CronTrigger
from sqlalchemy import select
from config.database import get_app_db
from pos_central.models import SAPEODData  
from datetime import datetime, timedelta
from apscheduler.triggers.date import DateTrigger
# Global scheduler instance
scheduler = AsyncIOScheduler()


# ---------------- Daily Job ---------------- #
async def scheduled_daily_sap_flag_job():
    """Daily SAP flag update job"""
    try:
        from pos_central.sod_eod import update_sap_flags_daily
        async for session in get_app_db():  # async generator must be iterated
            await update_sap_flags_daily(db=session)
            break
        print("Scheduled daily EOD executed.")
    except Exception as e:
        print(f"Scheduled daily EOD failed: {e}")


def start_daily_scheduler():
    """Start or add daily scheduler job"""
    if scheduler.get_job("daily_sap_flag"):
        scheduler.remove_job("daily_sap_flag")  # prevent duplication
    scheduler.add_job(
        scheduled_daily_sap_flag_job,
        "interval",
        hours=2,  
        id="daily_sap_flag"
    )
    if not scheduler.running:
        scheduler.start()
    print("Daily Scheduler job added")


def stop_daily_scheduler():
    """Stop the daily job (but keep scheduler running)"""
    if scheduler.get_job("daily_sap_flag"):
        scheduler.remove_job("daily_sap_flag")
        print("Daily Scheduler stopped")


# ---------------- End-of-Month Job ---------------- #
async def scheduled_eom_job():
    """End-of-Month job: process all pending SAP EOD data"""
    try:
        async for db in get_app_db():  # get_app_db is an async generator
            # Fetch all pending SAP EOD records
            result = await db.execute(select(SAPEODData).where(SAPEODData.status == 0))
            pending_records = result.scalars().all()

            if not pending_records:
                # print("No pending SAP EOD data for EOM.")
                break

            # Process each pending record with monthly logic
            from pos_central.sod_eod import update_sap_flags_monthly
            for record in pending_records:
                await update_sap_flags_monthly(db=db, record=record)

            # Commit after processing all
            await db.commit()
            print(f"Processed {len(pending_records)} pending SAP EOD records for EOM.")

            break  # only take the first yielded session

    except Exception as e:
        print(f"Scheduled EOM job failed: {e}")




def start_eom_scheduler(test_mode: bool = False):
    """Schedule the EOM job"""

    if scheduler.get_job("monthly_sap_eom"):
        scheduler.remove_job("monthly_sap_eom")  # prevent duplication

    if test_mode:
        # Run 1 minute from now
        run_time = datetime.now() + timedelta(seconds=30)  
        trigger = DateTrigger(run_date=run_time)
        print(f"Test Mode: EOM job scheduled at {run_time}")
    else:
        # Real schedule → last day of month at 23:59
        from apscheduler.triggers.cron import CronTrigger
        trigger = CronTrigger(day="last", hour=23, minute=59)
        print(f"Real Mode: EOM job scheduled with {trigger}")

    scheduler.add_job(scheduled_eom_job, trigger, id="monthly_sap_eom")

    if not scheduler.running:
        scheduler.start()

    print("EOM Scheduler job added")


def stop_eom_scheduler():
    """Stop only the EOM job"""
    if scheduler.get_job("monthly_sap_eom"):
        scheduler.remove_job("monthly_sap_eom")
        print("EOM Scheduler stopped")
