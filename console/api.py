"""Console locale. Un processus Uvicorn, aucune commande fournie par le client."""

import asyncio
import csv
import io
import json
import os
import secrets
import sqlite3
import threading
import time
from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from typing import Literal
from concurrent.futures import ThreadPoolExecutor
import requests
from fastapi import FastAPI, HTTPException, Request, Response, Query
from fastapi.responses import StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel, Field
from psycopg2.extras import RealDictCursor
from ingestion.cdc import db, status, replay
from scripts.simulation import sample, emission_delay

app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
sessions = {}
guard = threading.Lock()
cancel = threading.Event()
current = {}
metrics = {}
tools = {}
archive = None


def now():
    return datetime.now(timezone.utc).isoformat()


@contextmanager
def local():
    with closing(sqlite3.connect("/state/session.db", timeout=10)) as con, con:
        yield con


with local() as con:
    con.executescript("""
 CREATE TABLE IF NOT EXISTS reviews(id TEXT PRIMARY KEY, decision TEXT, stamp TEXT);
 CREATE TABLE IF NOT EXISTS runs(id TEXT PRIMARY KEY, data TEXT);
 CREATE TABLE IF NOT EXISTS inputs(id TEXT PRIMARY KEY, run TEXT, details TEXT);
 """)
    previous = con.execute(
        "select data from runs order by rowid desc limit 1"
    ).fetchone()
    if previous:
        current = json.loads(previous[0])
        if current["state"] == "active":
            current.update(
                state="interrompue",
                message="Reprise du service. Vérifiez les compteurs avant un nouvel envoi.",
            )
            con.execute(
                "update runs set data=? where id=?",
                (json.dumps(current), current["id"]),
            )


def query(sql, args=(), meter=False):
    if meter:
        import psycopg2

        conn = psycopg2.connect(
            host="db",
            dbname="postgres",
            user="bg_grafana",
            password=os.environ["BG_GRAFANA_PASSWORD"],
            connect_timeout=4,
        )
    else:
        conn = db()
    with closing(conn), conn.cursor(cursor_factory=RealDictCursor) as c:
        c.execute("set statement_timeout='120s'")
        c.execute(sql, args)
        return [dict(r) for r in c.fetchall()]


@app.middleware("http")
async def protect(req: Request, call_next):
    if req.headers.get("host") not in (
        "127.0.0.1:3001",
        "localhost:3001",
        "127.0.0.1:8100",
        "localhost:8100",
    ):
        return Response(status_code=403)
    if req.method != "GET" and (
        req.headers.get("origin") != "http://" + req.headers["host"]
        or req.headers.get("X-BankGuard") != "1"
    ):
        return Response(status_code=403)
    if (
        req.url.path.startswith("/api/")
        and req.url.path not in ("/api/login", "/api/health")
        and sessions.get(req.cookies.get("bg_session"), 0) < time.time()
    ):
        return Response(status_code=401)
    r = await call_next(req)
    r.headers["Cache-Control"] = "no-store"
    r.headers["X-Frame-Options"] = "DENY"
    r.headers["X-Content-Type-Options"] = "nosniff"
    r.headers["Content-Security-Policy"] = (
        "default-src 'self'; style-src 'self' 'unsafe-inline'; img-src 'self' data:; frame-ancestors 'none'"
    )
    return r


class Credentials(BaseModel):
    password: str = Field(min_length=1, max_length=256)


@app.post("/api/login")
def login(body: Credentials, response: Response):
    for key, expiry in list(sessions.items()):
        if expiry < time.time():
            sessions.pop(key, None)
    try:
        with requests.Session() as s:
            r = s.post(
                "http://grafana:3000/login",
                json={"user": "admin", "password": body.password},
                timeout=6,
            )
            if not r.ok or not s.get(
                "http://grafana:3000/api/user", timeout=5
            ).json().get("isGrafanaAdmin"):
                raise HTTPException(401)
    except requests.RequestException:
        raise HTTPException(503)
    token = secrets.token_urlsafe(32)
    sessions[token] = time.time() + 28800
    response.set_cookie(
        "bg_session", token, max_age=28800, httponly=True, samesite="strict"
    )
    return True


@app.post("/api/logout")
def logout(req: Request, response: Response):
    sessions.pop(req.cookies.get("bg_session"), None)
    response.delete_cookie("bg_session")
    return True


@app.get("/api/health")
def health():
    return query("select 1 as ok from serving.fact_transactions limit 1")[0]


def monitor():
    global metrics, tools
    urls = {
        "Airflow": "http://airflow:8080/health",
        "Superset": "http://superset:8088/health",
        "Grafana": "http://grafana:3000/api/health",
        "MLflow": "http://mlflow:5000/health",
    }

    def probe(name):
        try:
            r = requests.get(urls[name], timeout=3)
            return (
                r.ok
                and (
                    name != "Airflow"
                    or all(
                        r.json()[k]["status"] == "healthy"
                        for k in ("metadatabase", "scheduler")
                    )
                )
                and (name != "Grafana" or r.json()["database"] == "ok")
                and (name != "Superset" or r.text.strip() == "OK")
            )
        except Exception:
            return False

    while True:
        try:
            metrics = {
                r["metric"]: r
                for r in query(
                    "select distinct on(metric) metric,value,ts,ts>now()-interval '75 seconds' fresh from serving.metrics order by metric,ts desc",
                    meter=True,
                )
            }
            with ThreadPoolExecutor(4) as pool:
                tools = dict(zip(urls, pool.map(probe, urls)))
            tools["PostgreSQL"] = True
            for name, k in [
                ("Kafka", "events"),
                ("Debezium", "connect"),
                ("Spark Streaming", "spark_heartbeat"),
            ]:
                m = metrics.get(k, {})
                tools[name] = bool(
                    m.get("fresh") and (k == "events" or m["value"] == 1)
                )
        except Exception:
            metrics = {}
            tools = {"PostgreSQL": False}
        time.sleep(6)


@app.get("/api/events")
async def events(req: Request):
    async def stream():
        while sessions.get(req.cookies.get("bg_session"), 0) > time.time():
            yield (
                "data: "
                + json.dumps(
                    jsonable_encoder(
                        dict(job=current, metrics=metrics, services=tools, stamp=now())
                    )
                )
                + "\n\n"
            )
            await asyncio.sleep(2)

    return StreamingResponse(stream(), media_type="text/event-stream")


def history():
    global archive
    try:
        # Archive publiée hors du flux. Invalidation après remplacement de table,
        # changement des totaux ou expiration, même après redémarrage.
        key = json.dumps(
            jsonable_encoder(
                query(
                    """select pg_relation_filenode('paysim.fact_transactions'::regclass) file,
            type,transactions,volume,alerts from paysim.ps_gold_transaction_types order by type"""
                )
            )
        )
        with local() as con:
            con.execute(
                "create table if not exists cache(key text,stamp real,data text)"
            )
            cached = con.execute(
                "select data from cache where key=? and stamp>?",
                (key, time.time() - 86400),
            ).fetchone()
        if cached:
            rows = json.loads(cached[0])
            for row in rows:
                row["t"] = datetime.fromisoformat(row["t"])
            archive = rows
            return
        rows = query(
            """select business_time t,type,risk_level,count(*) n,sum(amount) volume,sum(prediction) alerts,sum(confirmed) labels,sum(amount*prediction) suspect from paysim.ps_fact_transactions group by 1,2,3 order by 1"""
        )
        with local() as con:
            con.execute("delete from cache")
            con.execute(
                "insert into cache values(?,?,?)",
                (key, time.time(), json.dumps(jsonable_encoder(rows))),
            )
        archive = rows
    except Exception:
        archive = None
        print("Agrégats historiques indisponibles", flush=True)


def update_archive():
    while True:
        history()
        time.sleep(86400 if archive is not None else 180)


@app.on_event("startup")
def start():
    threading.Thread(target=monitor, daemon=True).start()
    threading.Thread(target=update_archive, daemon=True).start()


Source = Literal["live", "test", "paysim"]
Kind = Literal["", "TRANSFER", "CASH_OUT", "CASH_IN", "DEBIT", "PAYMENT"]
Risk = Literal["", "LOW", "MEDIUM", "HIGH", "CRITICAL"]


class Filters(BaseModel):
    source: Source = "live"
    kind: Kind = ""
    risk: Risk = ""
    start: date | None = None
    end: date | None = None
    run: str = Field("", max_length=32)
    search: str = Field("", max_length=100, pattern=r"^[a-zA-Z0-9-]*$")
    alerts: bool = False
    sort: Literal[
        "amount",
        "business_time",
        "prediction_timestamp",
        "fraud_probability",
        "transaction_id",
    ] = "prediction_timestamp"
    asc: bool = False
    page: int = Field(1, ge=1, le=650000)
    export: bool = False


def scope(f):
    table = (
        "paysim.ps_fact_transactions"
        if f.source == "paysim"
        else "serving.fact_transactions"
    )
    terms = ["true"]
    args = []
    for cond, val in [
        ("source=%s", f.source if f.source != "paysim" else ""),
        ("type=%s", f.kind),
        ("risk_level=%s", f.risk),
        ("business_time>=%s", f.start),
        ("business_time<%s+interval '1 day'", f.end),
        ("transaction_id like %s", "%" + f.search + "%" if f.search else ""),
    ]:
        if val:
            terms.append(cond)
            args.append(val)
    if f.alerts:
        terms.append("prediction=1")
    if f.run:
        with local() as con:
            ids = [
                r[0] for r in con.execute("select id from inputs where run=?", (f.run,))
            ]
        terms.append("transaction_id=any(%s)")
        args.append(ids)
    return table + " where " + " and ".join(terms), args


@app.get("/api/overview")
def overview(f: Filters = Query()):
    if f.start and f.end and f.start > f.end:
        raise HTTPException(422)
    table, args = scope(f)
    if f.source == "paysim":
        if archive is None:
            raise HTTPException(
                503, "Calcul des agrégats PaySim en cours ou archive indisponible."
            )
        rows = [
            r
            for r in archive
            if (not f.kind or r["type"] == f.kind)
            and (not f.risk or r["risk_level"] == f.risk)
            and (not f.start or r["t"].date() >= f.start)
            and (not f.end or r["t"].date() <= f.end)
        ]
    else:
        rows = query(
            "select business_time t,type,risk_level,count(*) n,sum(amount) volume,sum(prediction) alerts,sum(confirmed) labels,sum(amount*prediction) suspect from "
            + table
            + " group by 1,2,3 order by 1",
            args,
        )
    groups = {k: {} for k in ["total", "type", "risk_level", "hour", "day"]}
    for r in rows:
        for k, label in zip(
            groups,
            [
                "all",
                r["type"],
                r["risk_level"],
                r["t"].strftime("%Y-%m-%d %H:%M"),
                str(r["t"].date()),
            ],
        ):
            item = groups[k].setdefault(
                label, dict(name=label, n=0, alerts=0, labels=0, suspect=0, volume=0)
            )
            for col in ["n", "alerts", "labels", "volume", "suspect"]:
                item[col] += r[col] or 0
    with local() as con:
        runs = [
            json.loads(x[0])
            for x in con.execute("select data from runs order by rowid desc limit 100")
        ]
    return dict(
        **{k: list(v.values()) for k, v in groups.items()},
        runs=[r for r in runs if r["mode"] == "live"],
        at=now(),
    )


@app.get("/api/rows")
def rows(f: Filters = Query()):
    if f.start and f.end and f.start > f.end:
        raise HTTPException(422)
    table, args = scope(f)
    limit = 500 if f.export else 12
    data = query(
        "select transaction_id, business_time,left(account,10) sender,left(destination,10) recipient,type,amount,fraud_probability,risk_level,prediction,model_version,source,prediction_timestamp from "
        + table
        + " order by "
        + f.sort
        + (" asc" if f.asc else " desc")
        + ",transaction_id limit %s offset %s",
        args + [limit + 1, 0 if f.export else (f.page - 1) * 12],
    )
    with local() as con:
        for r in data:
            review = con.execute(
                "select decision,stamp from reviews where id=?", (r["transaction_id"],)
            ).fetchone()
            r["review"], r["reviewed"] = review or ("Nouvelle", None)
            extra = con.execute(
                "select details from inputs where id=?", (r["transaction_id"],)
            ).fetchone()
            r["details"] = json.loads(extra[0]) if extra else None
    if f.export:
        out = io.StringIO()
        writer = csv.writer(out, delimiter=";")
        writer.writerow(
            "Identifiant;Heure métier;Origine;Destination;Type;Montant;Score;Niveau;Alerte;Version;Source;Prédiction;Statut de revue;Date de revue".split(
                ";"
            )
        )
        for r in data[:limit]:
            writer.writerow(
                [
                    ("'" + str(v) if str(v).startswith(("=", "+", "-", "@")) else v)
                    for k, v in r.items()
                    if k != "details"
                ]
            )
        return Response(
            "\ufeff" + out.getvalue(),
            media_type="text/csv",
            headers={"Content-Disposition": "attachment; filename=bankguard.csv"},
        )
    return dict(rows=data[:limit], more=len(data) > limit)


class Review(BaseModel):
    id: str = Field(max_length=100)
    decision: Literal[
        "Nouvelle",
        "En analyse",
        "Confirmée par un analyste",
        "Faux positif",
        "Clôturée",
    ]


@app.post("/api/review")
def review(body: Review):
    table = (
        "paysim.ps_fact_transactions"
        if body.id.startswith("paysim-")
        else "serving.fact_transactions"
    )
    if not query(
        "select 1 from " + table + " where prediction=1 and transaction_id=%s",
        (body.id,),
    ):
        raise HTTPException(404)
    with local() as con:
        con.execute(
            "insert or replace into reviews values(?,?,?)",
            (body.id, body.decision, now()),
        )
    return True


@app.get("/api/info")
def info():
    models = {}
    for name in ("test", "paysim"):
        try:
            url = "http://mlflow:5000/api/2.0/mlflow/"
            v = requests.get(
                url + "registered-models/alias",
                params={"name": "BankGuard-" + name, "alias": "active"},
                timeout=4,
            ).json()["model_version"]
            run = requests.get(
                url + "runs/get", params={"run_id": v["run_id"]}, timeout=4
            ).json()["run"]
            params = {x["key"]: x["value"] for x in run["data"]["params"]}
            models[name] = dict(
                version=v["version"],
                algorithm=run["info"]["run_name"],
                date=run["info"]["start_time"],
                train=params["train_end"],
                validation=params["validation_end"],
                fraction=params.get("negative_fraction"),
                run=v["run_id"],
                size=query(
                    "select sum(transactions) n from "
                    + (
                        "paysim.ps_gold_transaction_types"
                        if name == "paysim"
                        else "(select count(*) transactions from serving.fact_transactions where source='test') t"
                    )
                )[0]["n"],
                threshold=next(
                    x["value"] for x in v["tags"] if x["key"] == "threshold"
                ),
            )
        except Exception:
            models[name] = None
    return dict(
        models=models,
        scores=query("select * from serving.models order by dataset,split,algorithm"),
        quality=query("select * from serving.gold_data_quality_metrics"),
        history=query(
            "select * from serving.quality_history order by updated desc limit 30"
        ),
        risk=[float(os.environ[x]) for x in ("MEDIUM", "HIGH", "CRITICAL")],
        live=0.85,
    )


class Options(BaseModel):
    count: int = Field(ge=1, le=1200, strict=True)
    rate: int = Field(ge=1, le=500, strict=True)
    scenario: Literal["mixte", "normale", "suspecte"] = "mixte"
    kind: Kind = ""
    mode: Literal["live", "replay"] = "live"


def save(**values):
    global current
    current = {**current, **values}
    with local() as con:
        con.execute(
            "insert into runs values(?,?) on conflict(id) do update set data=excluded.data",
            (current["id"], json.dumps(current)),
        )


def totals():
    return query(
        "select count(*) n,sum(amount)::float volume,sum(prediction) alerts from serving.fact_transactions"
    )[0]


def simulate(o):
    from kafka import KafkaConsumer, TopicPartition
    from psycopg2.extras import execute_values

    started = time.monotonic()
    ids = []
    try:
        with closing(db()) as conn, conn.cursor() as cur:
            conn.autocommit = True
            cur.execute("select pg_try_advisory_lock(42012)")
            if not cur.fetchone()[0]:
                raise ValueError("Une autre simulation est active.")
            if not status():
                raise ValueError("Capture Debezium indisponible.")
            with closing(
                KafkaConsumer(
                    bootstrap_servers="kafka:9092",
                    enable_auto_commit=False,
                    group_id=None,
                )
            ) as consumer:
                tp = TopicPartition("transactions.raw", 0)

                def end():
                    return consumer.end_offsets([tp])[tp]

                def done():
                    return int(
                        query(
                            "select max(value) n from serving.metrics where metric='offset'",
                            meter=True,
                        )[0]["n"]
                    )

                origin = end()
                if origin != done() or not tools.get("Spark Streaming"):
                    raise ValueError("Attendez le rattrapage de Spark.")
                before = totals()
                save(before=before, origin=origin)

                def progress():
                    tail = end()
                    off = done()
                    values = query(
                        "select count(*) scored,coalesce(sum(prediction),0) alerts,max(model_version) version from serving.fact_transactions where transaction_id=any(%s)",
                        (ids,),
                    )[0]
                    save(
                        kafka=max(0, tail - origin),
                        spark=max(0, off - origin),
                        lag=max(0, tail - off),
                        seconds=round(time.monotonic() - started, 1),
                        **values,
                    )

                cancel.wait(emission_delay(o.count, o.rate))
                t = time.monotonic()
                if o.mode == "replay":

                    def sent(n):
                        save(
                            generated=n,
                            inserted=n,
                            seconds=round(time.monotonic() - started, 1),
                        )

                    try:
                        replay(o.rate, o.count, cancelled=cancel.is_set, progress=sent)
                    except KeyboardInterrupt:
                        pass
                else:
                    with closing(db(writer=True)) as writer, writer.cursor() as out:
                        writer.autocommit = True
                        last = t
                        while len(ids) < o.count and not cancel.is_set():
                            batch = [
                                sample(i, o.kind, o.scenario)
                                for i in range(
                                    len(ids),
                                    min(o.count, len(ids) + max(1, o.rate // 5)),
                                )
                            ]
                            save(generated=len(ids) + len(batch))
                            execute_values(
                                out, "insert into public.events values %s", batch
                            )
                            with local() as con:
                                for _, key, raw in batch:
                                    d = json.loads(raw)
                                    con.execute(
                                        "insert into inputs values(?,?,?)",
                                        (
                                            key,
                                            current["id"],
                                            json.dumps(
                                                {
                                                    k: d[k]
                                                    for k in (
                                                        "ingested",
                                                        "oldbalanceOrg",
                                                        "oldbalanceDest",
                                                        "type",
                                                        "amount",
                                                    )
                                                }
                                            ),
                                        ),
                                    )
                                    ids.append(key)
                            save(
                                inserted=len(ids),
                                last=ids[-1],
                                preview=[
                                    dict(
                                        id=key,
                                        kind=json.loads(raw)["type"],
                                        amount=json.loads(raw)["amount"],
                                    )
                                    for _, key, raw in batch[-5:]
                                ]
                                + current.get("preview", [])[: max(0, 5 - len(batch))],
                                seconds=round(time.monotonic() - started, 1),
                            )
                            if time.monotonic() - last > 2:
                                progress()
                                last = time.monotonic()
                            cancel.wait(
                                max(0, t + len(ids) / o.rate - time.monotonic())
                            )
                save(draining=True)
                while True:
                    progress()
                    if (
                        current["spark"] >= current["inserted"]
                        and current["kafka"] >= current["inserted"]
                        and current["scored"] == len(ids)
                    ):
                        break
                    if time.monotonic() - started > o.count / o.rate + 900:
                        raise ValueError(
                            "Traitement incomplet. Contrôlez le retard avant tout nouvel envoi."
                        )
                    time.sleep(2)
                after = totals()
                if after["n"] != before["n"] + len(ids) or (
                    o.mode == "replay" and after != before
                ):
                    raise ValueError("Écart de réconciliation. Vérifiez les compteurs.")
                save(
                    after=after,
                    state="arrêtée" if current["inserted"] < o.count else "terminée",
                    seconds=round(time.monotonic() - started, 1),
                )
    except ValueError as e:
        save(
            state="erreur",
            message=str(e)
            if str(e).startswith(
                ("Une autre", "Capture", "Attendez", "Traitement", "Écart")
            )
            else "Paramètre ou service invalide.",
        )
    except Exception as e:
        print("Simulation", type(e).__name__, flush=True)
        save(
            state="erreur",
            message="Connexion interrompue. Contrôlez les services et les totaux avant de relancer.",
        )
    finally:
        guard.release()


@app.post("/api/start")
def launch(body: Options):
    global current
    if not guard.acquire(False):
        raise HTTPException(409)
    cancel.clear()
    current = dict(
        id=secrets.token_hex(12),
        state="active",
        start=now(),
        generated=0,
        inserted=0,
        seconds=0,
        **body.model_dump(),
    )
    threading.Thread(target=simulate, args=(body,), daemon=True).start()
    return current


@app.post("/api/stop")
def stop():
    if not guard.locked():
        raise HTTPException(409)
    cancel.set()
    return True


app.mount("/", StaticFiles(directory="/app/console/dist", html=True), name="ui")
