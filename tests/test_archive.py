import os

import pytest

pytestmark = pytest.mark.skipif(
    os.getenv("ARCHIVE_TEST") != "1", reason="Archive PaySim requise"
)


def test_paysim_archive():
    from decimal import Decimal
    from ingestion.cdc import db

    with db() as conn, conn.cursor() as c:
        c.execute("""select count(*),sum(amount),sum(confirmed),sum(prediction),
                     count(*) filter(where fraud_probability between 0 and 1),
                     count(distinct model_version) from paysim.fact_transactions""")
        count, total, frauds, alerts, valid_scores, versions = c.fetchone()
        assert count == valid_scores == 6362620
        assert total == Decimal("1144392944759.77")
        assert frauds == 8213 and versions == 1 and alerts > 0
        for table in (
            "gold_hourly_statistics",
            "gold_daily_statistics",
            "gold_transaction_types",
        ):
            c.execute(
                f"select sum(transactions),sum(volume),sum(alerts) from paysim.{table}"
            )
            assert c.fetchone() == (count, total, alerts)
        c.execute(
            "select transactions,volume,alerts from paysim.gold_cube where type is null and risk_level is null"
        )
        assert c.fetchall() == [(count, total, alerts)]
        c.execute(
            "select transactions,volume from paysim.gold_rollup where type is null and business_date is null"
        )
        assert c.fetchall() == [(count, total)]
        c.execute("select count(*) from paysim.alerts")
        assert c.fetchone()[0] == alerts
        c.execute("select count(*) from paysim.dim_time")
        assert c.fetchone()[0] == 743
        c.execute("select count(*) from paysim.dim_transaction_type")
        assert c.fetchone()[0] == 5
