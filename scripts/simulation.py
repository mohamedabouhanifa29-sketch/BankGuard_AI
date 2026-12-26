"""Simulation sur le circuit CDC local. Aucune écriture directe dans Gold."""

from contextlib import closing
import json
import random
from pathlib import Path
import sys
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaConsumer, TopicPartition
from kafka.errors import KafkaError
import psycopg2
from psycopg2.extras import execute_values

from ingestion.cdc import SOURCE, db, replay, status


def emission_delay(count, rate):
    """Aligner un envoi court sur la cadence Spark de cinq secondes.

    Une marge laisse à Debezium le temps de publier. La séparation en
    plusieurs lots reste possible et les offsets font toujours foi.
    """
    duration = count / rate
    phase = time.time() % 5
    if duration <= 3 and phase + duration + 0.7 >= 5:
        return 5.2 - phase
    return 0


def sample(i, selected="", scenario="mixte"):
    now = datetime.now(timezone.utc)
    suspect = scenario == "suspecte" or (scenario == "mixte" and i % 4 == 0)
    kind = selected or random.choice(
        ["TRANSFER", "CASH_OUT"]
        if suspect
        else ["PAYMENT", "CASH_IN", "DEBIT", "TRANSFER", "CASH_OUT"]
    )
    cents = random.randint(30000, 90000) if suspect else random.randint(100, 35000)
    balance = cents if suspect else cents + random.randint(10000, 160000)
    dest = random.randint(0, 50000)
    if kind == "CASH_IN":
        dest += cents
        cents = -cents
    key = "live-" + uuid.uuid4().hex
    row = dict(
        transaction_id=key,
        source="live",
        ingested=now.isoformat(),
        step=(now.day - 1) * 24 + now.hour + 1,
        type=kind,
        amount=abs(cents) / 100,
        nameOrig="C" + uuid.uuid4().hex,
        nameDest=("M" if kind == "PAYMENT" else "C") + uuid.uuid4().hex,
        oldbalanceOrg=balance / 100,
        newbalanceOrig=(balance - cents) / 100,
        oldbalanceDest=dest / 100,
        newbalanceDest=(dest + cents) / 100,
    )
    return str(uuid.uuid4()), key, json.dumps(row)


def main(mode, count, rate, marker=None):
    def cancelled():
        return marker is not None and Path(marker).exists()

    if SOURCE != "test" or not status() or mode not in ("live", "replay"):
        raise RuntimeError("Profil test et CDC actif requis")
    if not (1 <= count <= (1200 if mode == "replay" else 10000) and 1 <= rate <= 500):
        raise ValueError("Nombre ou débit hors limites")
    tp = TopicPartition("transactions.raw", 0)
    k = KafkaConsumer(
        bootstrap_servers="kafka:9092", group_id=None, enable_auto_commit=False
    )
    with closing(db()) as conn, conn.cursor() as c:
        conn.autocommit = True

        def one(sql, params=()):
            c.execute(sql, params)
            return c.fetchone()

        def totals():
            return one(
                "select count(*),count(distinct transaction_id),sum(amount),sum(prediction) from serving.fact_transactions"
            )

        def offset():
            return int(
                one(
                    "select coalesce(max(value),0) from serving.metrics where metric='offset'"
                )[0]
            )

        if not one("select pg_try_advisory_lock(42012)")[0]:
            raise RuntimeError("Simulation déjà en cours")
        start = k.end_offsets([tp])[tp]
        if (
            offset() != start
            or not one(
                "select max(ts)>now()-interval '90 seconds' from serving.metrics where metric='spark_heartbeat'"
            )[0]
        ):
            raise RuntimeError("Attendre le rattrapage Spark")
        before = totals()
        keys = []
        if mode == "replay":
            import csv

            with open("data/ready/test.csv") as f:
                ids = [r["transaction_id"] for r in csv.DictReader(f)][:count]
            if (
                one(
                    "select count(*) from serving.fact_transactions where transaction_id=any(%s)",
                    (ids,),
                )[0]
                != count
            ):
                raise RuntimeError("Clés absentes de la base initiale")
        t = time.monotonic()
        time.sleep(emission_delay(count, rate))
        emission = time.monotonic()
        if mode == "replay":
            replay(rate, count, cancelled=cancelled)
        else:
            with closing(db(writer=True)) as writer, writer.cursor() as out:
                writer.autocommit = True
                while len(keys) < count:
                    if cancelled():
                        raise KeyboardInterrupt
                    pos = len(keys)
                    batch = [
                        sample(i)
                        for i in range(pos, min(count, pos + max(1, rate // 5)))
                    ]
                    execute_values(out, "insert into public.events values %s", batch)
                    keys.extend(x[1] for x in batch)
                    print(f"Enregistrées {len(keys)}/{count}", flush=True)
                    time.sleep(max(0, emission + len(keys) / rate - time.monotonic()))
        deadline = time.monotonic() + 900
        # Le producteur a fini. Une coupure du client Kafka ne doit jamais
        # conduire à réémettre le lot. Le moniteur conserve également la borne.
        k.close()
        while time.monotonic() < deadline:
            if cancelled():
                raise KeyboardInterrupt
            try:
                with closing(db()) as probe, probe.cursor() as cur:
                    cur.execute("""
                        select
                          (select value from serving.metrics where metric='events'
                           and ts>now()-interval '60 seconds' order by ts desc limit 1),
                          (select max(value) from serving.metrics where metric='offset')
                    """)
                    end, done = cur.fetchone()
                if end is None:
                    print("Attente du collecteur Kafka…", flush=True)
                    time.sleep(5)
                    continue
                end, done = int(end), int(done or 0)
            except psycopg2.OperationalError:
                print("Reconnexion PostgreSQL…", flush=True)
                time.sleep(5)
                continue
            if end < max(start + count, done):
                print(
                    f"Kafka +{end - start} | Spark +{done - start} | collecte en cours…",
                    flush=True,
                )
                time.sleep(4)
                continue
            print(
                f"Kafka +{end - start} | Spark +{done - start} | retard {end - done}",
                flush=True,
            )
            if done >= start + count and end >= start + count:
                break
            time.sleep(8)
        else:
            raise TimeoutError("Traitement incomplet, consulter le diagnostic")
        if conn.closed:
            raise RuntimeError(
                "Session interrompue. Vérifier les totaux avant une nouvelle simulation."
            )
        after = totals()
        duration, latency = one("""
            select
              (select value from serving.metrics where metric='duration' order by ts desc limit 1),
              (select value from serving.metrics where metric='latency' order by ts desc limit 1)
        """)
        if duration is not None and latency is not None:
            print(f"Dernier micro-lot Spark {duration:.1f} s | latence maximale {latency:.1f} s")
        n, unique, amount, alerts = after
        print(
            f"{n} faits, volume {amount}, {alerts} alertes ({alerts / n:.2%}), durée {time.monotonic() - t:.1f} s"
        )
        assert n == unique and n == before[0] + len(keys)
        if keys:
            c.execute(
                """select fraud_probability,prediction,risk_level,model_version
                         from serving.fact_transactions where transaction_id=any(%s)
                         and source='live' and confirmed is null order by fraud_probability desc""",
                (keys,),
            )
            rows = c.fetchall()
            assert len(rows) == count
            assert all(
                0 <= p <= 1 and y == (p >= 0.85) and str(v) == "1"
                for p, y, _, v in rows
            )
            print(
                "Alertes du lot",
                sum(r[1] for r in rows),
                "Volume ajouté",
                amount - before[2],
            )
            for p, y, r, v in rows[:6]:
                print(f"Score {p:.5f} | alerte {y} | {r} | modèle v{v}")
        else:
            assert before == after
            print("Rejeu validé, aucun double comptage")


if __name__ == "__main__":
    try:
        main(sys.argv[1], *map(int, sys.argv[2:4]), *sys.argv[4:])
    except (KafkaError, psycopg2.Error, AttributeError) as exc:
        sys.exit(
            f"Connexion interrompue ({type(exc).__name__}). Vérifiez le diagnostic avant de relancer."
        )
    except KeyboardInterrupt:
        sys.exit("Arrêt demandé. Les événements validés restent en traitement.")
