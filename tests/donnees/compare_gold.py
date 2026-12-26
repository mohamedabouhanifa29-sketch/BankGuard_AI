"""Compare materialized aggregates with independently recomputed SQL."""

from pathlib import Path
from ingestion.cdc import db


def compare(conn):
    tables = [
        "hourly_statistics",
        "daily_statistics",
        "transaction_types",
        "account_risk",
        "cube",
        "rollup",
    ]
    with conn.cursor() as c:
        c.execute("set local time zone 'UTC'")
        c.execute(
            "select count(*),count(distinct transaction_id),sum(amount),sum(prediction) from serving.fact_transactions"
        )
        print(c.fetchone())
        for table, query in zip(
            tables, Path("spark/sql/analytics.sql").read_text().split(";"), strict=True
        ):
            query = query.replace("FROM fact", "FROM serving.fact_transactions")
            c.execute("select * from serving.gold_" + table + " limit 0")
            cols = ",".join(
                "round(" + d.name + "::numeric,4)"
                if d.name in ("suspect_rate", "confirmed_rate", "average_amount")
                else d.name
                for d in c.description
            )
            c.execute(f"""with expected as ({query}), a as(select {cols} from expected), b as(select {cols} from serving.gold_{table})
            select count(*) from ((table a except all table b) union all (table b except all table a)) diff""")
            diff = c.fetchone()[0]
            print(table, diff)
            assert diff == 0


if __name__ == "__main__":
    with db() as conn:
        compare(conn)
