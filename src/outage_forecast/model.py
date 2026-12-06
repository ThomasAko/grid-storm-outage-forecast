"""Severity levels and expected customer-hours with Spark ML.

Five gradient-boosted tree models per training run:

  ge1..ge4  ordinal severity, as one binary model per level: P(severity >= k).
            Spark's GBT is binary-only; cumulative binary models are the
            standard way to fit an ordered outcome with it (Frank & Hall).
            Probabilities are made monotone (P(>=k+1) <= P(>=k)) and give the
            probability of every level.
  ch        customer-hours on days that reach at least level 1, fitted on
            log(1 + customer-hours); Duan's smearing factor corrects the
            back-transformation bias so the mean is not underestimated.

Expected customer-hours for a county-day (a "hurdle" model):
    E[CH] = P(>=1) * E[CH | >=1] + (1 - P(>=1)) * county mean CH on level-0 days

Rare events: the classifiers keep every positive and a sample of negatives,
re-weighted by 1 / sample rate so probabilities stay on the original scale.

County history encodings (historical outage rates and climatology) are
computed here, from the training rows only, so that retraining for a case
study can leave the event's year out completely.
"""
from __future__ import annotations

from dataclasses import dataclass, field

from pyspark.ml import Pipeline
from pyspark.ml.classification import GBTClassifier
from pyspark.ml.evaluation import BinaryClassificationEvaluator
from pyspark.ml.feature import VectorAssembler
from pyspark.ml.functions import vector_to_array
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from .config import PipelineConfig
from .features import BASE_FEATURES

ENCODED_FEATURES = ["county_rate_ge1", "county_log_mean_ch", "clim_log_ch"]
FEATURES = BASE_FEATURES + ENCODED_FEATURES
LEVELS = (1, 2, 3, 4)
COMPONENTS = [f"ge{k}" for k in LEVELS] + ["ch"]


@dataclass
class FittedModel:
    models: dict                      # component -> pyspark.ml.PipelineModel
    enc_county: DataFrame             # fips-level encodings
    enc_month: DataFrame              # fips x month climatology
    smear: float
    national: dict = field(default_factory=dict)


# --------------------------------------------------------------------------
# Encodings
# --------------------------------------------------------------------------
def fit_encodings(train: DataFrame, prior_days: float = 365.0):
    nat = train.agg(F.avg((F.col("severity") >= 1).cast("double")).alias("r"),
                    F.avg("customer_hours").alias("ch"),
                    F.avg(F.when(F.col("severity") == 0, F.col("customer_hours"))).alias("ch0")).first()
    r, ch, ch0 = float(nat["r"] or 0), float(nat["ch"] or 0), float(nat["ch0"] or 0)
    enc_county = (train.groupBy("fips").agg(
        F.sum((F.col("severity") >= 1).cast("double")).alias("k"), F.count("*").alias("n"),
        F.avg("customer_hours").alias("mean_ch"),
        F.avg(F.when(F.col("severity") == 0, F.col("customer_hours"))).alias("mean_ch_sev0"))
        .select("fips",
                ((F.col("k") + r * prior_days) / (F.col("n") + prior_days)).alias("county_rate_ge1"),
                F.log1p("mean_ch").alias("county_log_mean_ch"),
                F.coalesce("mean_ch_sev0", F.lit(ch0)).alias("mean_ch_sev0")))
    enc_month = (train.groupBy("fips", "month").agg(F.avg("customer_hours").alias("m"))
                 .select("fips", "month", F.log1p("m").alias("clim_log_ch")))
    return enc_county, enc_month, {"rate_ge1": r, "log_mean_ch": float(_log1p(ch)), "mean_ch_sev0": ch0}


def _log1p(x: float) -> float:
    import math

    return math.log1p(max(x, 0.0))


def add_encodings(df: DataFrame, fm: FittedModel) -> DataFrame:
    nat = fm.national
    return (df.drop(*[c for c in ENCODED_FEATURES + ["mean_ch_sev0"] if c in df.columns])
            .join(F.broadcast(fm.enc_county), "fips", "left")
            .join(F.broadcast(fm.enc_month), ["fips", "month"], "left")
            .fillna({"county_rate_ge1": nat["rate_ge1"], "county_log_mean_ch": nat["log_mean_ch"],
                     "mean_ch_sev0": nat["mean_ch_sev0"], "clim_log_ch": nat["log_mean_ch"]}))


# --------------------------------------------------------------------------
# Training
# --------------------------------------------------------------------------
def _assembler(name: str) -> VectorAssembler:
    return VectorAssembler(inputCols=FEATURES, outputCol=f"features_{name}", handleInvalid="keep")


def _gbt_args(cfg: PipelineConfig) -> dict:
    return dict(maxIter=cfg.gbt_max_iter, maxDepth=cfg.gbt_max_depth, stepSize=cfg.gbt_step_size,
                subsamplingRate=0.8, featureSubsetStrategy="0.8", minInstancesPerNode=20,
                maxBins=64, seed=cfg.seed)


def fit(df: DataFrame, cfg: PipelineConfig, train_filter: F.Column | None = None,
        cache=lambda d: d) -> FittedModel:
    """Fit all components on the training rows (default: split == 'train')."""
    train = df.filter(train_filter if train_filter is not None else F.col("split") == "train")
    train = train.filter("has_forecast")
    enc_county, enc_month, national = fit_encodings(train)
    fm = FittedModel({}, enc_county, enc_month, 1.0, national)
    train = cache(add_encodings(train, fm))

    for k in LEVELS:
        name = f"ge{k}"
        lab = (F.col("severity") >= k).cast("double")
        pos = train.filter(lab == 1).withColumn("label", lab).withColumn("w", F.lit(1.0))
        neg = (train.filter(lab == 0).sample(fraction=cfg.neg_sample_rate, seed=cfg.seed + k)
               .withColumn("label", lab).withColumn("w", F.lit(1.0 / cfg.neg_sample_rate)))
        gbt = GBTClassifier(labelCol="label", featuresCol=f"features_{name}", weightCol="w",
                            predictionCol=f"pred_{name}", **_gbt_args(cfg))
        gbt.setProbabilityCol(f"prob_{name}").setRawPredictionCol(f"raw_{name}")
        fm.models[name] = Pipeline(stages=[_assembler(name), gbt]).fit(pos.unionByName(neg))

    pos = train.filter(F.col("severity") >= 1).withColumn("label", F.log1p("customer_hours"))
    reg = GBTRegressor(labelCol="label", featuresCol="features_ch", predictionCol="log_ch_hat",
                       **_gbt_args(cfg))
    fm.models["ch"] = Pipeline(stages=[_assembler("ch"), reg]).fit(pos)
    resid = fm.models["ch"].transform(pos).select(F.avg(F.exp(F.col("label") - F.col("log_ch_hat")))).first()[0]
    fm.smear = float(resid or 1.0)
    return fm


def predict(fm: FittedModel, df: DataFrame) -> DataFrame:
    """Add severity probabilities, most likely level and expected customer-hours."""
    out = add_encodings(df, fm)
    for k in LEVELS:
        name = f"ge{k}"
        out = (fm.models[name].transform(out)
               .withColumn(f"p_{name}", vector_to_array(f"prob_{name}")[1])
               .drop(f"features_{name}", f"prob_{name}", f"raw_{name}", f"pred_{name}"))
    # Monotone: P(>=k+1) cannot exceed P(>=k).
    for k in LEVELS[1:]:
        out = out.withColumn(f"p_ge{k}", F.least(F.col(f"p_ge{k}"), F.col(f"p_ge{k - 1}")))
    out = out.withColumn("p_sev0", 1 - F.col("p_ge1"))
    for k in LEVELS:
        nxt = F.col(f"p_ge{k + 1}") if k < LEVELS[-1] else F.lit(0.0)
        out = out.withColumn(f"p_sev{k}", F.col(f"p_ge{k}") - nxt)
    probs = [F.col(f"p_sev{k}") for k in (0, *LEVELS)]
    best = F.greatest(*probs)
    sev_pred = F.lit(0)
    for k in reversed((0, *LEVELS)):
        sev_pred = F.when(F.col(f"p_sev{k}") == best, F.lit(k)).otherwise(sev_pred)
    out = out.withColumn("severity_pred", sev_pred)

    out = fm.models["ch"].transform(out).drop("features_ch")
    ch_pos = F.greatest(F.lit(fm.smear) * F.exp("log_ch_hat") - 1, F.lit(0.0))
    out = (out.withColumn("ch_if_event", ch_pos)
           .withColumn("expected_ch", F.col("p_ge1") * ch_pos + (1 - F.col("p_ge1")) * F.col("mean_ch_sev0"))
           .withColumn("clim_ch", F.greatest(F.exp("clim_log_ch") - 1, F.lit(0.0)))
           .drop("log_ch_hat"))
    # Rows without a forecast get no prediction rather than a guess.
    for c in ["expected_ch", "ch_if_event", *[f"p_ge{k}" for k in LEVELS]]:
        out = out.withColumn(c, F.when(F.col("has_forecast"), F.col(c)))
    return out


# --------------------------------------------------------------------------
# Evaluation
# --------------------------------------------------------------------------
def _auc(df: DataFrame, score: str, label: F.Column) -> dict:
    d = df.select(F.col(score).cast("double").alias("s"), label.cast("double").alias("label"))
    out = {}
    for metric in ("areaUnderROC", "areaUnderPR"):
        ev = BinaryClassificationEvaluator(rawPredictionCol="s", labelCol="label", metricName=metric)
        out[metric] = float(ev.evaluate(d))
    return out


def evaluate(pred: DataFrame, cache=lambda d: d) -> tuple[list[dict], list[dict]]:
    """(metric rows, test confusion rows) for the model and the two baselines.

    Baselines: wind rule = forecast peak gust; climatology = the county's
    average customer-hours for that month in the training years.
    """
    rows, confusion = [], []
    pred = pred.filter("has_forecast")
    for split in ("train", "valid", "test"):
        part = cache(pred.filter(F.col("split") == split))
        n = part.count()
        if n == 0:
            continue
        rows.append({"split": split, "model": "data", "metric": "n_rows", "value": float(n)})
        for k in LEVELS:
            lab = F.col("severity") >= k
            n_pos = part.filter(lab).count()
            rows.append({"split": split, "model": "data", "metric": f"rate_ge{k}", "value": n_pos / n})
            if n_pos == 0 or n_pos == n:
                continue
            for model, score in (("gbt", f"p_ge{k}"), ("wind_rule", "fc_gust_max"), ("climatology", "clim_ch")):
                for metric, v in _auc(part, score, lab).items():
                    rows.append({"split": split, "model": model, "metric": f"ge{k}_{metric}", "value": v})
        # Customer-hours: error and how much of the total the top 1% of county-days hold.
        total = part.agg(F.sum("customer_hours")).first()[0] or 0.0
        for model, score in (("gbt", "expected_ch"), ("wind_rule", "fc_gust_max"), ("climatology", "clim_ch")):
            q = part.approxQuantile(score, [0.99], 0.0005)
            cut = q[0] if q else None
            if cut is not None and total > 0:
                top = part.filter(F.col(score) >= cut).agg(F.sum("customer_hours")).first()[0] or 0.0
                rows.append({"split": split, "model": model, "metric": "ch_share_top1pct", "value": top / total})
        for model, score in (("gbt", "expected_ch"), ("climatology", "clim_ch")):
            err = part.agg(F.avg(F.abs(F.col(score) - F.col("customer_hours"))).alias("mae"),
                           F.sqrt(F.avg((F.col(score) - F.col("customer_hours")) ** 2)).alias("rmse"),
                           F.sum(score).alias("pred_total")).first()
            rows += [{"split": split, "model": model, "metric": "ch_mae", "value": float(err["mae"])},
                     {"split": split, "model": model, "metric": "ch_rmse", "value": float(err["rmse"])},
                     {"split": split, "model": model, "metric": "ch_total_ratio",
                      "value": float(err["pred_total"] or 0) / total if total else 0.0}]
        if split == "test":
            for r in part.groupBy("severity", "severity_pred").count().collect():
                confusion.append({"actual": int(r["severity"]), "predicted": int(r["severity_pred"]),
                                  "county_days": int(r["count"])})
    return rows, confusion


def feature_importance(fm: FittedModel) -> list[dict]:
    rows = []
    for name, pm in fm.models.items():
        imp = pm.stages[-1].featureImportances.toArray()
        rows += [{"component": name, "feature": f, "importance": float(v)} for f, v in zip(FEATURES, imp)]
    return rows

