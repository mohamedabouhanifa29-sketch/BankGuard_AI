-- hour
SELECT business_time, count(*) transactions, sum(amount) volume, sum(prediction) alerts,
sum(amount*prediction) suspect_amount, avg(prediction) suspect_rate,
avg(confirmed) confirmed_rate, avg(amount) average_amount FROM fact GROUP BY business_time;
-- day
SELECT date(business_time) business_date,count(*) transactions,sum(amount) volume,sum(prediction) alerts FROM fact GROUP BY date(business_time);
-- type
SELECT type,count(*) transactions,sum(amount) volume,avg(amount) average_amount,sum(prediction) alerts FROM fact GROUP BY type;
-- account
SELECT account,count(*) transactions,sum(amount) volume,max(fraud_probability) peak_score,sum(prediction) alerts FROM fact GROUP BY account;
-- cube
SELECT type,risk_level,count(*) transactions,sum(amount) volume,sum(prediction) alerts FROM fact GROUP BY CUBE(type,risk_level);
-- rollup
SELECT date(business_time) business_date,type,count(*) transactions,sum(amount) volume FROM fact GROUP BY ROLLUP(date(business_time),type)
