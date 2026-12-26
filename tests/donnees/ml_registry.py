"""Test an isolated release alias against existing artifacts, never mutate active."""

from mlflow import MlflowClient
from uuid import uuid4

c = MlflowClient()
name = "BankGuard-test"
aliases = c.get_registered_model(name).aliases
shadow = "check_" + uuid4().hex
try:
    for version in [aliases["active"], aliases["previous"], aliases["active"]]:
        c.set_registered_model_alias(name, shadow, version)
        v = c.get_model_version_by_alias(name, shadow)
        assert v.version == version and c.list_artifacts(v.run_id, "pipeline")
        run = c.get_run(v.run_id)
        print("shadow", version, run.info.run_name, run.data.metrics["test_f1"])
finally:
    c.delete_registered_model_alias(name, shadow)
assert c.get_registered_model(name).aliases == aliases
for model in (name, "BankGuard-paysim"):
    v = c.get_model_version_by_alias(model, "active")
    run = c.get_run(v.run_id)
    print(model, "active", v.version, run.info.run_name, run.data.params.get("seed"))
    assert run.info.run_name == "RandomForestClassifier"
