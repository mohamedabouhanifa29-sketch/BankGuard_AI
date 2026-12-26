"""Contrôle volontaire sur le poste préparé. Ne réentraîne aucun modèle."""
import subprocess
import sys
from datetime import datetime
from pathlib import Path

from windows import DC, check, sql


def main():
    if not check(False):
        raise RuntimeError("Services indisponibles. Attendre le démarrage complet.")
    log = Path(".local") / datetime.now().strftime("qualification-%Y%m%d-%H%M%S.txt")
    log.parent.mkdir(exist_ok=True)

    def totals():
        return sql("select count(*),count(distinct transaction_id),sum(amount),sum(prediction) from serving.fact_transactions")

    with log.open("w", encoding="utf8") as out:
        def record(line):
            print(line, flush=True)
            print(line, file=out, flush=True)

        before = totals()
        record("Avant (faits, clés, montant, alertes) " + before)
        for action in ["check", "access", "replay", "verify", "dashboard"]:
            record("Contrôle en cours : " + action)
            code = (
                "import os,requests; r=requests.post('http://worker:8081/" + action +
                "', headers={'Authorization':os.environ['WORKER_TOKEN']}, timeout=1800); r.raise_for_status()"
            )
            result = subprocess.run([*DC, "exec", "-T", "worker", "python", "-c", code], timeout=1820)
            if result.returncode:
                record("Échec : " + action + ". Consulter docker compose logs worker.")
                return 1
            record("Validé : " + action)
        after = totals()
        record("Après (faits, clés, montant, alertes) " + after)
        if after != before:
            record("Écart détecté. Vérifier les simulations concurrentes.")
            return 1
        record("Rejeu validé, totaux inchangés. Preuve locale : " + str(log))
        return 0


if __name__ == "__main__":
    sys.exit(main())
