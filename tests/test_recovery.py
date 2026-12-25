"""The bad file, what it breaks, and the lakehouse recovery, all without Fabric."""
from datetime import date
from decimal import Decimal

import pytest
from reference import AFTER, BAD, CORRECTED, HISTORY, build
from star import Star

COLUMNS = ["order_date", "order_status", "customer_id", "customer_from", "product_id", "product_from", "quantity",
           "net_sales", "cost_amount", "gross_profit"]


@pytest.fixture(scope="module")
def correct(base):
    return build(base, HISTORY + [CORRECTED] + AFTER)


@pytest.fixture(scope="module")
def damaged(base):
    return build(base, HISTORY + [BAD] + AFTER)


def sales(star):
    return {(r.order_id, r.line_number): {c: r[c] for c in COLUMNS} for r in star.table("fact_sales").collect()}


def load(star, loads):
    for folder, day in loads:
        star.load_day(folder, str(day), has_products=folder in ("raw", "incoming/2026-01-02", "incoming/2026-01-05",
                                                              "corrected/2026-01-05", "incoming/2026-01-07"))


def test_history_still_matches_the_published_totals(base):
    raw = build(base, HISTORY[:1])
    year = raw.totals(date(2025, 1, 1), date(2026, 1, 1))
    assert (year["orders"], year["net_sales"], year["gross_profit"]) == (19450, Decimal("10745565.22"), Decimal("3670516.02"))


def test_the_bad_file_damages_more_than_its_own_day(correct, damaged):
    week, after = (date(2025, 12, 15), date(2025, 12, 22)), (date(2026, 1, 5), date(2026, 1, 9))
    assert damaged.totals(*week)["lines"] == 0 and correct.totals(*week)["lines"] == 1163
    assert damaged.totals(*after)["net_sales"] == correct.totals(*after)["net_sales"]
    assert damaged.totals(*after)["gross_profit"] < correct.totals(*after)["gross_profit"]


def test_restoring_every_table_and_loading_again_gives_the_correct_star(spark, files, correct, damaged):
    star = Star(spark, str(files), "every_table")
    load(star, HISTORY)
    before = star.versions()
    load(star, [BAD] + AFTER)
    assert sales(star) == damaged.sales

    star.restore(before)
    load(star, [CORRECTED] + AFTER)
    assert sales(star) == correct.sales and star.table("fact_sales").count() == len(correct.sales)
    versions = {(r.customer_id, r.valid_from, r.valid_to) for r in star.table("dim_customer").collect()}
    assert versions == {(k, v["valid_from"], v["valid_to"]) for k, vs in correct.customers.items() for v in vs}

    # loading a day twice changes nothing
    load(star, AFTER[-1:])
    assert star.table("fact_sales").count() == len(correct.sales)


def test_restoring_only_the_damaged_tables_counts_sales_twice(spark, files, correct):
    star = Star(spark, str(files), "damaged_tables")
    load(star, HISTORY)
    before = star.versions()
    load(star, [BAD] + AFTER)

    star.restore({t: v for t, v in before.items() if t != "dim_customer"})
    load(star, [CORRECTED] + AFTER)
    # two customers moved twice after the bad day, so their history is written a second time on top of the first
    assert star.table("dim_customer").where("valid_to < valid_from").count() == 2
    assert star.table("fact_sales").count() > len(correct.sales)
