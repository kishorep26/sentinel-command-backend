"""The global hourly cap on new reports, counted so that simultaneous requests cannot pass it.

The old check counted the incidents of the last hour and then inserted: requests that arrived
together all read the same count and all went through. Here a slot is taken with one
conditional UPDATE on the hour's row, before the LLM is called.
"""

from datetime import datetime

from sqlalchemy import update
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from app.models.models import HourlyQuotaDB


def take_slot(db: Session, cap: int, now: datetime | None = None) -> bool:
    """Reserve one report in the current clock hour. False when the hour is full."""
    if cap <= 0:
        return False
    bucket = (now or datetime.now()).replace(minute=0, second=0, microsecond=0)
    take = (
        update(HourlyQuotaDB)
        .where(HourlyQuotaDB.bucket == bucket, HourlyQuotaDB.used < cap)
        .values(used=HourlyQuotaDB.used + 1)
        .execution_options(synchronize_session=False)
    )
    if db.execute(take).rowcount == 1:
        db.commit()
        return True
    # Either the hour is full or it has no row yet. Creating the row can lose a race with
    # another request doing the same; the loser then takes its slot from the winner's row.
    try:
        db.add(HourlyQuotaDB(bucket=bucket, used=1))
        db.commit()
        return True
    except IntegrityError:
        db.rollback()
    taken = db.execute(take).rowcount == 1
    db.commit()
    return taken
