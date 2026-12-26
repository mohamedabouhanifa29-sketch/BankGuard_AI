import csv
import hashlib
import json
import random
import shutil
import sys
import time
import urllib.request
import zipfile
from collections import Counter
from decimal import Decimal
from pathlib import Path

FIELDS = "step type amount nameOrig oldbalanceOrg newbalanceOrig nameDest oldbalanceDest newbalanceDest isFraud isFlaggedFraud".split()
TYPES = "TRANSFER CASH_OUT PAYMENT CASH_IN DEBIT".split()
URL = "https://www.kaggle.com/api/v1/datasets/download/ealaxi/paysim1"


def sample(path):
    rng = random.Random(42)
    with path.open("w", newline="") as f:
        out = csv.writer(f, lineterminator="\n")
        out.writerow(FIELDS)
        for i in range(1200):
            fraud = int(i % 17 == 0)
            a = rng.randint(1, 900)
            out.writerow(
                [
                    i // 10 + 1,
                    rng.choice(TYPES[:2] if fraud else TYPES),
                    a,
                    "C" + str(i % 91),
                    a if fraud else rng.randint(10, 1500),
                    0,
                    "C" + str(100 + i % 73),
                    10,
                    10 + a,
                    fraud,
                    0,
                ]
            )


def prepare(source, manual=None):
    root = Path("data")
    for d in ["raw", "samples", "ready"]:
        (root / d).mkdir(exist_ok=True, parents=True)
    if source == "test":
        path = root / "samples/test.csv"
        sample(path)
    elif source == "paysim":
        path = Path(manual) if manual else root / "raw/paysim.csv"
        if not manual and not path.exists():
            archive = root / "raw/paysim.zip"
            if not archive.exists():
                urllib.request.urlretrieve(URL, archive.with_suffix(".part"))
                archive.with_suffix(".part").replace(archive)
            with zipfile.ZipFile(archive) as z:
                (name,) = [n for n in z.namelist() if n.endswith(".csv")]
                with z.open(name) as src, path.with_suffix(".tmp").open("wb") as dst:
                    shutil.copyfileobj(src, dst)
                path.with_suffix(".tmp").replace(path)
    else:
        raise ValueError(source)
    with path.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    dest = root / "ready" / source
    hist = Counter()
    total = Decimal(0)
    fraud = flag = 0
    lo, hi = 10**9, 0
    with (
        path.open(newline="", encoding="utf-8-sig") as f,
        dest.with_suffix(".tmp").open("w", newline="") as g,
    ):
        rows = csv.reader(f)
        if next(rows) != FIELDS:
            raise ValueError("schéma CSV incorrect")
        g.write("transaction_id," + ",".join(FIELDS) + "\n")
        for n, r in enumerate(rows, 1):
            line = ",".join(r)
            if (
                len(r) != 11
                or r[9] not in ("0", "1")
                or r[10] not in ("0", "1")
                or line.count(",") != 10
                or any(c in line for c in '\r\n"')
            ):
                raise ValueError(f"ligne {n + 1}")
            step = int(r[0])
            lo = min(lo, step)
            hi = max(hi, step)
            hist[r[1]] += 1
            total += Decimal(r[2])
            fraud += int(r[9])
            flag += int(r[10])
            g.write(f"{source}-{digest}-{n}," + line + "\n")
    if source == "paysim" and (n, fraud) != (6362620, 8213):
        raise ValueError((n, fraud))
    result = dict(
        source=source,
        sha256=digest,
        rows=n,
        frauds=fraud,
        flagged=flag,
        amount=str(total),
        types=hist,
        steps=[lo, hi],
    )
    for retry in range(6):
        try:
            dest.with_suffix(".tmp").replace(dest.with_suffix(".csv"))
            break
        except PermissionError:
            if retry == 5:
                raise
            time.sleep(2)
    if manual:
        original = root / "raw/paysim.csv"
        if path.resolve() != original.resolve():
            snapshot = root / "raw" / (digest + ".csv")
            if not snapshot.exists():
                shutil.copyfile(path, snapshot.with_suffix(".part"))
                snapshot.with_suffix(".part").replace(snapshot)
    dest.with_suffix(".json").write_text(json.dumps(result, indent=2))
    print(json.dumps(result))
    return result


if __name__ == "__main__":
    prepare(*sys.argv[1:])
