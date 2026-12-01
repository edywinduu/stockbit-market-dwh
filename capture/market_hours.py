from datetime import date, datetime, time, timedelta
from zoneinfo import ZoneInfo

WIB_TZ = ZoneInfo("Asia/Jakarta")


def _to_wib(now: datetime | None = None) -> datetime:
    if now is None:
        return datetime.now(WIB_TZ)
    if now.tzinfo is None:
        return now.replace(tzinfo=WIB_TZ)
    return now.astimezone(WIB_TZ)


def _sessions_for_weekday(weekday: int) -> list[tuple[time, time]]:
    if weekday in (0, 1, 2, 3):  # Monday - Thursday
        return [(time(9, 0), time(12, 0)), (time(13, 30), time(16, 0))]
    if weekday == 4:  # Friday
        return [(time(9, 0), time(11, 30)), (time(14, 0), time(16, 0))]
    return []


def is_trading_day(target_date: date, holidays: set[date] | None = None) -> bool:
    if target_date.weekday() >= 5:
        return False
    return target_date not in (holidays or set())


def is_market_open(now: datetime | None = None, holidays: set[date] | None = None) -> bool:
    now_wib = _to_wib(now)
    if not is_trading_day(now_wib.date(), holidays):
        return False

    cur_time = now_wib.timetz().replace(tzinfo=None)
    for start_t, end_t in _sessions_for_weekday(now_wib.weekday()):
        if start_t <= cur_time < end_t:
            return True
    return False


def seconds_until_next_session(now: datetime | None = None, holidays: set[date] | None = None) -> int:
    now_wib = _to_wib(now)
    if is_market_open(now_wib, holidays):
        return 0

    holiday_set = holidays or set()
    cur_date = now_wib.date()
    cur_time = now_wib.timetz().replace(tzinfo=None)

    for day_offset in range(0, 35):
        candidate_date = cur_date + timedelta(days=day_offset)
        if not is_trading_day(candidate_date, holiday_set):
            continue

        sessions = _sessions_for_weekday(candidate_date.weekday())
        for start_t, _end_t in sessions:
            if day_offset == 0 and cur_time >= start_t:
                continue
            target_dt = datetime.combine(candidate_date, start_t, tzinfo=WIB_TZ)
            delta = int((target_dt - now_wib).total_seconds())
            if delta > 0:
                return delta

    return 3600
