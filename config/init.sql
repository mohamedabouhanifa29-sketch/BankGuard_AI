\getenv pass BI_PASSWORD
CREATE ROLE analyst LOGIN PASSWORD :'pass';
CREATE SCHEMA serving;
GRANT USAGE ON SCHEMA serving TO analyst;
ALTER DEFAULT PRIVILEGES IN SCHEMA serving GRANT SELECT ON TABLES TO analyst;
CREATE TABLE public.events (event_id uuid PRIMARY KEY, transaction_id text NOT NULL, body text NOT NULL);
CREATE PUBLICATION bankguard FOR TABLE public.events;
CREATE TABLE serving.catalog(name text primary key,description text,columns_json jsonb,source text,owner_name text,updated timestamptz,classification text,rules text,lineage text);
CREATE TABLE serving.metrics(ts timestamptz default now(), metric text, value double precision);
CREATE TABLE serving.models(version text,algorithm text,split text,precision_score float, recall float,f1 float,pr_auc float,roc_auc float,fpr float,tp bigint,tn bigint,fp bigint,fn bigint,threshold float, dataset text,primary key(version,algorithm,split));
