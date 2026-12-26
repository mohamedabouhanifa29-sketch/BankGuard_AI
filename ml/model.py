from functools import lru_cache
import os
import tempfile

import mlflow
from mlflow import MlflowClient
from pyspark import StorageLevel
from pyspark.ml import Pipeline, PipelineModel
from pyspark.ml.classification import (
    GBTClassifier,
    LogisticRegression,
    RandomForestClassifier,
)
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import OneHotEncoder, StringIndexer, VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.sql import functions as F

from ingestion.cdc import SOURCE, db

NAME = "BankGuard-" + SOURCE
INPUTS = [
    "amount",
    "available",
    "destination_balance",
    "balance_ratio",
    "hour_of_day",
    "encoded",
]


def scores(model, df):
    return model.transform(df).withColumn("p", vector_to_array("probability")[1])


def evaluate(scored, thresholds):
    df = scored.select("label", "p").cache()
    auc = [
        BinaryClassificationEvaluator(
            rawPredictionCol="p", metricName="areaUnder" + k
        ).evaluate(df)
        for k in ("PR", "ROC")
    ]
    results = []
    for t in thresholds:
        counts = {
            (x.label, x.alert): x["count"]
            for x in df.selectExpr("label", f"p >= {t} as alert")
            .groupBy("label", "alert")
            .count()
            .collect()
        }
        tp, tn, fp, fn = [
            counts.get(x, 0) for x in [(1, True), (0, False), (0, True), (1, False)]
        ]
        results.append(
            dict(
                precision=tp / max(1, tp + fp),
                recall=tp / max(1, tp + fn),
                f1=2 * tp / max(1, 2 * tp + fp + fn),
                pr_auc=auc[0],
                roc_auc=auc[1],
                fpr=fp / max(1, fp + tn),
                tp=tp,
                tn=tn,
                fp=fp,
                fn=fn,
                threshold=t,
            )
        )
    df.unpersist()
    return max(results, key=lambda x: (x["f1"], -x["fpr"]))


def record(version, algo, split, m):
    print(algo, split, m)
    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "insert into serving.models values ("
            + ",".join(["%s"] * 15)
            + ") on conflict do nothing",
            (SOURCE + "-" + str(version), algo, split, *m.values(), SOURCE),
        )


def train(read, meta):
    client = MlflowClient()
    mlflow.set_experiment(NAME)
    features = read("gold_ml_features")
    df = (
        features.join(
            read("gold_transactions").selectExpr(
                "transaction_id", "cast(isFraud as double) label"
            ),
            "transaction_id",
        )
        .dropna(subset=["label"])
        .persist(StorageLevel.DISK_ONLY)
    )
    a, b = map(int, df.approxQuantile("step", [0.70, 0.85], 0.0001))
    base = df.filter(f"step<={a}")
    mean_amount = base.agg(F.avg("amount")).first()[0]
    negative_fraction = float(os.getenv("TRAIN_NEGATIVE_FRACTION", "1"))
    if not 0 < negative_fraction <= 1:
        raise ValueError("TRAIN_NEGATIVE_FRACTION doit être dans ]0, 1]")
    if negative_fraction < 1:
        base = base.filter(
            (F.col("label") == 1)
            | (
                F.pmod(F.xxhash64("transaction_id"), F.lit(1000000))
                < int(negative_fraction * 1000000)
            )
        )
    valid = df.filter(f"step>{a} and step<={b}")
    test = df.filter(f"step>{b}")
    neg, pos = [base.filter(F.col("label") == v).count() for v in (0, 1)]
    weight = neg / pos
    trainset = base.withColumn(
        "weight", F.when(F.col("label") == 1, weight).otherwise(1.0)
    ).persist(StorageLevel.DISK_ONLY)
    params = dict(
        dataset=meta["sha256"],
        train_end=a,
        validation_end=b,
        positive_weight=weight,
        mean_amount=mean_amount,
        negative_fraction=negative_fraction,
        positives=pos,
        negatives=neg,
    )
    print(params)
    stages = [
        StringIndexer(inputCol="type", outputCol="category", handleInvalid="keep"),
        OneHotEncoder(inputCol="category", outputCol="encoded"),
        VectorAssembler(inputCols=INPUTS, outputCol="features"),
    ]
    candidates = []
    for clf in [
        LogisticRegression(maxIter=15, regParam=0.01, weightCol="weight"),
        RandomForestClassifier(numTrees=12, maxDepth=5, seed=42, weightCol="weight"),
        GBTClassifier(maxIter=8, maxDepth=4, seed=42, weightCol="weight"),
    ]:
        algo = type(clf).__name__
        print("fit", algo)
        with mlflow.start_run(run_name=algo) as run:
            mlflow.log_params(
                params | {p.name: str(v) for p, v in clf.extractParamMap().items()}
            )
            mlflow.log_dict(features.schema.jsonValue(), "features.json")
            model = Pipeline(stages=stages + [clf]).fit(trainset)
            m = evaluate(scores(model, valid), [0.1, 0.25, 0.5, 0.7, 0.85, 0.95, 0.99])
            mlflow.log_metrics({"validation_" + k: v for k, v in m.items()})
            mlflow.log_dict(m, "validation.json")
            with tempfile.TemporaryDirectory() as folder:
                model.save(folder + "/pipeline")
                mlflow.log_artifacts(folder + "/pipeline", "pipeline")
            rid = run.info.run_id
            record(rid, algo, "validation", m)
            candidates.append((m, model, rid, algo))
    m, model, rid, algo = max(candidates, key=lambda x: (x[0]["pr_auc"], x[0]["f1"]))
    final = evaluate(scores(model, test), [m["threshold"]])
    with mlflow.start_run(run_id=rid):
        mlflow.log_metrics({"test_" + k: v for k, v in final.items()})
        mlflow.log_dict(final, "test.json")
    if not client.search_registered_models(f"name = '{NAME}'"):
        client.create_registered_model(NAME)
    version = client.create_model_version(
        NAME,
        client.get_run(rid).info.artifact_uri + "/pipeline",
        rid,
        tags={"threshold": str(m["threshold"]), "dataset": meta["sha256"]},
    )
    client.set_registered_model_alias(NAME, "candidate", version.version)
    record(version.version, algo, "test", final)
    print("candidate", version.version)


def promote(alias="candidate"):
    client = MlflowClient()
    target = client.get_model_version_by_alias(NAME, alias)
    aliases = client.get_registered_model(NAME).aliases
    if "active" in aliases and aliases["active"] != target.version:
        client.set_registered_model_alias(NAME, "previous", aliases["active"])
    client.set_registered_model_alias(NAME, "active", target.version)
    print("active", target.version)


@lru_cache(maxsize=1)
def load_active(run_id):
    client = MlflowClient()
    path = client.download_artifacts(run_id, "pipeline")
    return PipelineModel.load(path), float(
        client.get_run(run_id).data.params["mean_amount"]
    )


def infer(features, meta, version=None):
    client = MlflowClient()
    v = version or client.get_model_version_by_alias(NAME, "active")
    if v.tags["dataset"] != meta["sha256"]:
        raise ValueError("dataset incompatible")
    import time

    stamp = time.monotonic()
    model, baseline = load_active(v.run_id)
    print("phase model_load", time.monotonic() - stamp, flush=True)
    recent = (
        features.orderBy(F.desc("step"), "transaction_id")
        .limit(10000)
        .agg(F.avg("amount"))
        .first()[0]
    )
    with db() as conn, conn.cursor() as cur:
        cur.execute(
            "insert into serving.metrics(metric,value) values ('drift',%s)",
            (abs(recent - baseline) / max(1, baseline),),
        )
    medium, high, critical = [
        float(os.environ[x]) for x in ("MEDIUM", "HIGH", "CRITICAL")
    ]
    assert 0 < medium < high < critical < 1
    p = F.col("p")
    risk = (
        F.when(p >= critical, "CRITICAL")
        .when(p >= high, "HIGH")
        .when(p >= medium, "MEDIUM")
        .otherwise("LOW")
    )
    # Le seuil opérationnel Live est indépendant du seuil de validation test.
    # La clé sert uniquement à la décision après inférence, jamais au vecteur ML.
    threshold = F.when(
        F.col("transaction_id").startswith("live-"), F.lit(0.85)
    ).otherwise(F.lit(float(v.tags["threshold"])))
    return scores(model, features).select(
        "transaction_id",
        (p >= threshold).cast("int").alias("prediction"),
        p.alias("fraud_probability"),
        risk.alias("risk_level"),
        F.lit(v.version).alias("model_version"),
        F.current_timestamp().alias("prediction_timestamp"),
    )
