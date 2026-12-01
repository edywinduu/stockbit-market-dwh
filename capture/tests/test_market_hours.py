from datetime import date, datetime

from capture.market_hours import WIB_TZ, is_market_open, seconds_until_next_session


def test_idx_market_hours_wib():
    holidays = {date(2026, 12, 25)}  # Friday Christmas

    # Jumat 12:00 tutup (istirahat 11:30-14:00)
    assert is_market_open(datetime(2026, 12, 4, 12, 0, tzinfo=WIB_TZ), holidays) is False
    # Jumat 14:00 buka
    assert is_market_open(datetime(2026, 12, 4, 14, 0, tzinfo=WIB_TZ), holidays) is True
    # Senin 12:30 tutup (istirahat 12:00-13:30)
    assert is_market_open(datetime(2026, 11, 30, 12, 30, tzinfo=WIB_TZ), holidays) is False
    # Senin 13:30 buka
    assert is_market_open(datetime(2026, 11, 30, 13, 30, tzinfo=WIB_TZ), holidays) is True
    # Sabtu tutup
    assert is_market_open(datetime(2026, 12, 5, 10, 0, tzinfo=WIB_TZ), holidays) is False
    # Hari libur tutup
    assert is_market_open(datetime(2026, 12, 25, 10, 0, tzinfo=WIB_TZ), holidays) is False


def test_seconds_until_next_session():
    holidays = {date(2026, 12, 25)}
    # Inside session -> 0
    assert seconds_until_next_session(datetime(2026, 11, 30, 10, 0, tzinfo=WIB_TZ), holidays) == 0
    # Monday 12:30 -> Monday 13:30 = 3600s
    assert seconds_until_next_session(datetime(2026, 11, 30, 12, 30, tzinfo=WIB_TZ), holidays) == 3600
    # Friday 12:00 -> Friday 14:00 = 7200s
    assert seconds_until_next_session(datetime(2026, 12, 4, 12, 0, tzinfo=WIB_TZ), holidays) == 7200
