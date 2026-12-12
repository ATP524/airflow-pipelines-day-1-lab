"""dedupe_and_clean() must produce rows that pass the audit's quality checks."""
import unittest

from wap_day2.stock_wap import dedupe_and_clean


def passes_quality_checks(rows):
    """The Python audit's checks, evaluated in Python for a plain list of rows."""
    tickers = [r.get("ticker") for r in rows]
    return {
        "there_is_no_duplicates": len(tickers) == len(set(tickers)),
        "ticker_is_always_not_null": all(t is not None for t in tickers),
        "all_us_stocks_in_usd": not any(
            r.get("locale") == "us" and r.get("market") != "indices"
            and r.get("currency_name") != "usd"
            for r in rows
        ),
        "all_otc_stocks_in_grey_or_otc": not any(
            r.get("market") == "otc"
            and (r.get("primary_exchange") or "empty") not in ("Grey Market", "OTC Link")
            for r in rows
        ),
    }


class DedupeAndCleanTests(unittest.TestCase):
    def test_keeps_first_row_for_each_ticker(self):
        rows = [{"ticker": "A", "name": "first"}, {"ticker": "A", "name": "second"}, {"ticker": "B"}]
        self.assertEqual(dedupe_and_clean(rows), [{"ticker": "A", "name": "first"}, {"ticker": "B"}])

    def test_drops_missing_none_and_blank_tickers(self):
        rows = [{"name": "no key"}, {"ticker": None}, {"ticker": ""}, {"ticker": "  "}, {"ticker": "OK"}]
        self.assertEqual(dedupe_and_clean(rows), [{"ticker": "OK"}])

    def test_lowercases_currency_and_leaves_indices_without_one(self):
        rows = [
            {"ticker": "A", "currency_name": "USD"},
            {"ticker": "I1", "market": "indices"},
            {"ticker": "I2", "market": "indices", "currency_name": None},
        ]
        out = dedupe_and_clean(rows)
        self.assertEqual(out[0]["currency_name"], "usd")
        self.assertNotIn("currency_name", out[1])
        self.assertIsNone(out[2]["currency_name"])

    def test_fills_only_empty_otc_primary_exchange(self):
        rows = [
            {"ticker": "O1", "market": "otc"},
            {"ticker": "O2", "market": "otc", "primary_exchange": None},
            {"ticker": "O3", "market": "otc", "primary_exchange": ""},
            {"ticker": "O4", "market": "otc", "primary_exchange": "Grey Market"},
            {"ticker": "O5", "market": "otc", "primary_exchange": "SOMETHING ELSE"},
            {"ticker": "S1", "market": "stocks"},
        ]
        out = {r["ticker"]: r for r in dedupe_and_clean(rows)}
        for ticker in ("O1", "O2", "O3"):
            self.assertEqual(out[ticker]["primary_exchange"], "OTC Link")
        self.assertEqual(out["O4"]["primary_exchange"], "Grey Market")
        self.assertEqual(out["O5"]["primary_exchange"], "SOMETHING ELSE")
        self.assertNotIn("primary_exchange", out["S1"])

    def test_does_not_mutate_the_input(self):
        rows = [{"ticker": "O1", "market": "otc", "currency_name": "USD"}]
        dedupe_and_clean(rows)
        self.assertEqual(rows, [{"ticker": "O1", "market": "otc", "currency_name": "USD"}])

    def test_messy_feed_passes_every_quality_check(self):
        messy = [
            {"ticker": "AAPL", "locale": "us", "market": "stocks", "currency_name": "USD", "primary_exchange": "XNAS"},
            {"ticker": "AAPL", "locale": "us", "market": "stocks", "currency_name": "USD", "primary_exchange": "XNAS"},
            {"ticker": None, "locale": "us", "market": "stocks", "currency_name": "usd"},
            {"ticker": "PENNY", "locale": "us", "market": "otc", "currency_name": "Usd", "primary_exchange": None},
            {"ticker": "I:SPX", "locale": "us", "market": "indices"},
        ]
        self.assertTrue(all(passes_quality_checks(dedupe_and_clean(messy)).values()))
        self.assertFalse(all(passes_quality_checks(messy).values()))


if __name__ == "__main__":
    unittest.main()
