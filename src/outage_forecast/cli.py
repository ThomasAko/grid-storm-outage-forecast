"""Console entry points of the installed package (used by Databricks wheel tasks).

    run_step --step clean_outages --data_root /Volumes/...
    ingest_raw --data_root /Volumes/... --years 2021-2024 --with_ghcn yes
"""


def run_step() -> None:
    from .pipeline import STEPS
    from .spark_utils import get_config, get_spark, parse_job_args

    step = parse_job_args().get("step")
    if step not in STEPS:
        raise SystemExit(f"--step must be one of {sorted(STEPS)}, got {step!r}")
    cfg = get_config()
    spark = get_spark(step)
    STEPS[step](cfg, spark)


def ingest_raw() -> None:
    from .ingest import main

    main()
