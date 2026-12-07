"""MLflow experiment tracking and model registry.

On Databricks every training run logs its parameters, metrics, feature
importances and the five Spark ML models (severity levels >=1..>=4 and
customer-hours), and registers each in Unity Catalog as
<catalog>.<gold schema>.storm_outage_<component> with the alias "champion". Locally the same calls log to ./mlruns when MLflow is installed,
and do nothing when it is not (Glue, minimal installs).

Note: Databricks Model Serving cannot host Spark ML models (its containers
have no JVM), so this model is used for batch scoring, which is also how a
daily county watchlist would be produced.
"""
from __future__ import annotations

import contextlib
import json

from .config import PipelineConfig
from .spark_utils import LOG, on_databricks


def _enabled(cfg: PipelineConfig) -> bool:
    if cfg.mlflow == "off":
        return False
    try:
        import mlflow  # noqa: F401
    except ImportError:
        if cfg.mlflow == "on":
            raise
        return False
    return True


class _NoRun:
    def log_params(self, cfg):  # noqa: D401
        pass

    def log_metrics(self, metrics):
        pass

    def log_dict(self, d, name):
        pass

    def log_models(self, fm, example_df, cfg):
        pass


class _Run(_NoRun):
    def __init__(self, mlflow):
        self.mlflow = mlflow

    def log_params(self, cfg: PipelineConfig) -> None:
        self.mlflow.log_params({
            "start_date": cfg.start_date, "years": f"{min(cfg.years)}-{max(cfg.years)}",
            "train_end_year": cfg.train_end_year,
            "valid_years": ",".join(map(str, cfg.valid_years)),
            "test_years": ",".join(map(str, cfg.test_years)),
            "severity_thresholds": ",".join(map(str, cfg.severity_thresholds)),
            "hrrr_run": f"{cfg.hrrr_cycle:02d}Z f{cfg.hrrr_first_fh}-f{cfg.hrrr_last_fh}",
            "station_radius_km": cfg.station_radius_km, "gbt_max_iter": cfg.gbt_max_iter,
            "gbt_max_depth": cfg.gbt_max_depth, "gbt_step_size": cfg.gbt_step_size,
            "neg_sample_rate": cfg.neg_sample_rate,
        })

    def log_metrics(self, metrics: list[dict]) -> None:
        flat = {f"{m['split']}_{m['model']}_{m['metric']}": float(m["value"]) for m in metrics}
        self.mlflow.log_metrics(flat)

    def log_dict(self, d: dict, name: str) -> None:
        self.mlflow.log_text(json.dumps(d, indent=2, default=str), name)

    def log_models(self, fm, example_df, cfg: PipelineConfig) -> None:
        """Log every component; register each in Unity Catalog with alias 'champion'."""
        import mlflow.spark
        from mlflow.models import infer_signature

        from .model import FEATURES

        example = example_df.select(*FEATURES).toPandas()
        for name, pm in fm.models.items():
            out_col = "log_ch_hat" if name == "ch" else f"pred_{name}"
            preds = pm.transform(example_df).select(out_col).toPandas()
            signature = infer_signature(example, preds)
            reg = f"{cfg.uc_catalog}.{cfg.gold_schema}.{cfg.model_prefix}_{name}" if cfg.uc_catalog else None
            kwargs = dict(signature=signature, registered_model_name=reg)
        if cfg.data_root.startswith("/Volumes/"):
            # Serverless and shared clusters stage Spark ML models through a
            # Unity Catalog volume; use the project's landing volume.
            kwargs["dfs_tmpdir"] = cfg.path("tmp", "mlflow")
            try:  # MLflow 3 names the model with `name`
                info = mlflow.spark.log_model(pm, name=f"model_{name}", **kwargs)
            except TypeError:  # MLflow 2
                info = mlflow.spark.log_model(pm, artifact_path=f"model_{name}", **kwargs)
            if reg:
                version = getattr(info, "registered_model_version", None)
                client = self.mlflow.MlflowClient()
                if version is None:
                    version = max(int(v.version) for v in client.search_model_versions(f"name='{reg}'"))
                client.set_registered_model_alias(reg, "champion", str(version))
                LOG.info("registered %s version %s as champion", reg, version)


@contextlib.contextmanager
def run(cfg: PipelineConfig, run_name: str):
    if not _enabled(cfg):
        yield _NoRun()
        return
    import mlflow

    if on_databricks():
        mlflow.set_registry_uri("databricks-uc")
    if cfg.mlflow_experiment:
        mlflow.set_experiment(cfg.mlflow_experiment)
    with mlflow.start_run(run_name=run_name):
        yield _Run(mlflow)
