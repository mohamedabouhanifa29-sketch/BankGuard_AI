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


def test_full_holdout():
    import csv
    import json
    from collections import Counter
    from mlflow import MlflowClient
    from ingestion.cdc import db
    from ml.model import INPUTS

    client = MlflowClient()
    with db() as conn, conn.cursor() as c:
        c.execute(
            "select version,algorithm,split,tp,tn,fp,fn from serving.models where dataset='paysim'"
        )
        records = c.fetchall()
    counts = Counter()
    with open("data/ready/paysim.csv") as f:
        reader = csv.reader(f)
        columns = next(reader)
        step, label = map(columns.index, ("step", "isFraud"))
        for row in reader:
            hour = int(row[step])
            split = "train" if hour <= 323 else "validation" if hour <= 378 else "test"
            counts[split, int(row[label])] += 1
    print(counts)
    assert sum(counts.values()) == 6362620
    validation = set()
    tested = set()
    for version, algo, split, tp, tn, fp, fn in records:
        assert (tp + fn, tn + fp) == (counts[split, 1], counts[split, 0])
        if split == "test":
            tested.add(algo)
            continue
        validation.add(algo)
        rid = version.removeprefix("paysim-")
        run = client.get_run(rid)
        params = run.data.params
        assert (params["train_end"], params["validation_end"]) == ("323", "378")
        assert float(params["negative_fraction"]) == 0.02
        assert int(params["positives"]) == counts["train", 1]
        with open("data/ready/paysim.json") as f:
            assert params["dataset"] == json.load(f)["sha256"]
        stages = client.list_artifacts(rid, "pipeline/stages")
        for stage in stages:
            files = client.list_artifacts(rid, stage.path + "/metadata")
            path = next(x.path for x in files if "/part-" in x.path)
            with open(client.download_artifacts(rid, path)) as f:
                metadata = json.load(f)
            settings = metadata["paramMap"]
            if "VectorAssembler" in metadata["class"]:
                assert settings["inputCols"] == INPUTS
            elif "StringIndexer" in metadata["class"]:
                assert settings["inputCol"] == "type"
            elif "OneHotEncoder" in metadata["class"]:
                assert settings["inputCol"] == "category"
            else:
                assert settings.get("featuresCol", "features") == "features"
        assert len(stages) == 4
        print(algo, len(stages), params["negatives"])
    assert validation == {
        "LogisticRegression",
        "RandomForestClassifier",
        "GBTClassifier",
    }
    assert tested == {"RandomForestClassifier"}
