-- Pagination des alertes Superset sans balayage complet de l'archive.
CREATE INDEX IF NOT EXISTS paysim_alerts_recent
ON paysim.fact_transactions (prediction_timestamp DESC, type) WHERE prediction=1;
CREATE OR REPLACE VIEW paysim.ps_fact_transactions AS SELECT * FROM paysim.fact_transactions;
GRANT SELECT ON paysim.ps_fact_transactions TO analyst;
CREATE OR REPLACE VIEW paysim.ps_gold_hourly_statistics AS SELECT * FROM paysim.gold_hourly_statistics;
GRANT SELECT ON paysim.ps_gold_hourly_statistics TO analyst;
CREATE OR REPLACE VIEW paysim.ps_gold_daily_statistics AS SELECT * FROM paysim.gold_daily_statistics;
GRANT SELECT ON paysim.ps_gold_daily_statistics TO analyst;
CREATE OR REPLACE VIEW paysim.ps_gold_transaction_types AS SELECT * FROM paysim.gold_transaction_types;
GRANT SELECT ON paysim.ps_gold_transaction_types TO analyst;
CREATE OR REPLACE VIEW paysim.ps_alerts AS SELECT * FROM paysim.alerts;
GRANT SELECT ON paysim.ps_alerts TO analyst;
CREATE OR REPLACE VIEW paysim.ps_gold_data_quality_metrics AS SELECT * FROM paysim.gold_data_quality_metrics;
GRANT SELECT ON paysim.ps_gold_data_quality_metrics TO analyst;
