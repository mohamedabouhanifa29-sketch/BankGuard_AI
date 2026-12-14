SELECT transaction_id, step, type, cast(amount as double) amount,
 cast(amount/(oldbalanceOrg+1) as double) balance_ratio,
 cast(oldbalanceOrg as double) available, cast(oldbalanceDest as double) destination_balance,
 hour(business_time) hour_of_day
FROM transactions
