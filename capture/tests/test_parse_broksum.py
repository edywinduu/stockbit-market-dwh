from datetime import date
from decimal import Decimal
import json
import os

from capture.broksum_job import normalize_market_board, parse_broksum


def test_parse_broksum_gross_merge_abs_net_and_types():
    fixture_path = os.path.join(
        os.path.dirname(os.path.dirname(os.path.abspath(__file__))),
        "fixtures",
        "broksum_gross_sample.json",
    )
    with open(fixture_path, "r", encoding="utf-8") as f:
        payload = json.load(f)

    rows = parse_broksum(
        payload,
        ticker="bbca",
        trade_date=date(2026, 11, 24),
        board="MARKET_BOARD_REGULER",
        broker_type_map={"PD": "Lokal"},
    )
    by_code = {r["broker_code"]: r for r in rows}

    assert set(by_code.keys()) == {"AK", "YP", "XL", "CC", "BK", "PD"}

    # AK appears on both buy and sell sides -> merged gross + net + combined freq
    ak = by_code["AK"]
    assert ak["ticker"] == "BBCA"
    assert ak["market_board"] == "REGULER"
    assert ak["broker_type"] == "Asing"
    assert ak["buy_lot"] == 12500
    assert ak["buy_val"] == 10625000000
    assert ak["buy_avg"] == Decimal("8500.00")
    assert ak["sell_lot"] == 4500
    assert ak["sell_val"] == 3829500000
    assert ak["sell_avg"] == Decimal("8510.00")
    assert ak["net_lot"] == 8000
    assert ak["net_val"] == 6795500000
    assert ak["freq"] == 600

    # Sell-only broker with negative raw values converted via abs
    bk = by_code["BK"]
    assert bk["buy_lot"] == 0
    assert bk["sell_lot"] == 15000
    assert bk["sell_val"] == 12750000000
    assert bk["net_lot"] == -15000
    assert bk["net_val"] == -12750000000
    assert bk["broker_type"] == "Asing"

    # Decimal 2-digit rounding on avg
    assert by_code["YP"]["buy_avg"] == Decimal("8505.50")
    assert by_code["PD"]["sell_avg"] == Decimal("8495.25")
    assert by_code["CC"]["broker_type"] == "Pemerintah"
    assert by_code["XL"]["broker_type"] == "Lokal"


def test_parse_broksum_empty_payload_returns_empty_list():
    assert parse_broksum({}, "BBCA", date(2026, 11, 24)) == []
    assert parse_broksum({"data": {"broker_summary": {"brokers_buy": [], "brokers_sell": []}}}, "BBCA", date(2026, 11, 24)) == []


def test_normalize_market_board():
    assert normalize_market_board("MARKET_BOARD_REGULER") == "REGULER"
    assert normalize_market_board("MARKET_BOARD_NEGO") == "NEGO"
    assert normalize_market_board("MARKET_BOARD_TUNAI") == "TUNAI"
    assert normalize_market_board("MARKET_BOARD_ALL") == "ALL"


def test_parse_broksum_scientific_notation_and_gross_freq():
    payload = {
        "data": {
            "broker_summary": {
                "brokers_buy": [
                    {
                        "netbs_broker_code": "AK",
                        "type": "Asing",
                        "blot": "26279",
                        "bval": "2.62299825e+10",
                        "netbs_buy_avg_price": "9981.347273488336",
                        "freq": "3914",
                    }
                ],
                "brokers_sell": [
                    {
                        "netbs_broker_code": "AK",
                        "type": "Asing",
                        "slot": "10770",
                        "sval": "1.07567275e+10",
                        "netbs_sell_avg_price": "9987.676415970287",
                        "freq": "1291",
                    }
                ],
            }
        }
    }
    rows = parse_broksum(payload, "AADI", date(2026, 11, 24))
    assert len(rows) == 1
    r = rows[0]
    assert r["buy_val"] == 26229982500
    assert r["sell_val"] == 10756727500
    assert r["net_lot"] == 26279 - 10770
    assert r["net_val"] == 26229982500 - 10756727500
    assert r["buy_avg"] == Decimal("9981.35")
    assert r["sell_avg"] == Decimal("9987.68")
    assert r["freq"] == 3914 + 1291
