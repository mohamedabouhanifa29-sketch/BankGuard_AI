"""Contrôle indépendant du CSV original. Ne participe pas à l’apprentissage."""

import duckdb

db = duckdb.connect(config={"threads": "1", "memory_limit": "256MB"})
db.execute("set enable_progress_bar=false")
for row in db.execute("""
SELECT case when step<=323 then '1.train' when step<=378 then '2.validation' else '3.test' end as period,
isFraud, count(*) as n,
count(*) filter(where abs(amount-oldbalanceOrg)<0.005) equal_amount,
count(*) filter(where abs(amount/(oldbalanceOrg+1)-1)<0.001) near_one
FROM read_csv_auto('data/raw/paysim.csv') GROUP BY 1,2 ORDER BY 1,2
""").fetchall():
    print(*row)
