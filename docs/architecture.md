# Architecture

The pipeline code is platform-neutral; two deployments are provided.

## Option A: Databricks (Asset Bundle)

```mermaid
flowchart LR
    subgraph Sources["Public sources"]
        A["EAGLE-I outages (Figshare)"]
        B["Census gazetteer + county polygons"]
        C["NOAA GHCN-Daily"]
        H["NOAA HRRR forecasts<br/>s3://noaa-hrrr-bdp-pds<br/>byte-range reads"]
    end
    subgraph DBX["Databricks workspace (serverless)"]
        J["Lakeflow job<br/>storm-outage-pipeline<br/>9 tasks"]
        subgraph UC["Unity Catalog"]
            V[("bronze.landing volume<br/>raw files")]
            BR[("bronze<br/>eaglei_raw")]
            SI[("silver<br/>outages, counties,<br/>observed weather, HRRR county-days")]
            GO[("gold<br/>features, predictions,<br/>crew allocation, storm replays,<br/>v_* views")]
            M["5 registered models<br/>storm_outage_ge1..ge4, _ch<br/>@champion"]
        end
        MF["MLflow experiment"]
        SQL["Databricks SQL<br/>AI/BI dashboard, Genie"]
    end
    A & B & C --> J --> V --> BR --> SI --> GO
    H --> J
    J --> MF --> M
    GO --> SQL
```

Details: [databricks.md](databricks.md).

## Option B: AWS native (Terraform)

```mermaid
flowchart LR
    subgraph Sources["Public sources"]
        A["EAGLE-I outages<br/>(Figshare, CSV)"]
        B["Census gazetteer + county polygons"]
        C["NOAA GHCN-Daily<br/>s3://noaa-ghcn-pds"]
        H["NOAA HRRR forecasts<br/>s3://noaa-hrrr-bdp-pds"]
    end

    subgraph AWS["AWS account (Terraform)"]
        SF["Step Functions<br/>pipeline"]
        G1["Glue Python shell<br/>ingest_raw"]
        subgraph Spark["Glue 5.0 PySpark jobs"]
            G2[clean_outages]
            G3[build_weather]
            G3b[build_forecasts<br/>HRRR GRIB2]
            G4[build_features]
            G5[train_model<br/>5 Spark ML GBTs]
            G6[allocate_crews<br/>optimiser]
            G7[case_studies]
            G8[publish]
        end
        S3[("S3 data lake<br/>raw / curated / models / reports")]
        CAT["Glue Data Catalog"]
        ATH["Athena<br/>workgroup + saved queries"]
        L["Lambda risk API<br/>(function URL)"]
    end

    A --> G1
    B --> G1
    G1 --> S3
    C --> G3
    H --> G3b
    SF --> G1 --> G2 --> G3 --> G3b --> G4 --> G5 --> G6 --> G7 --> G8
    G2 & G3 & G3b & G4 & G5 & G6 & G7 --> S3
    G2 & G3 & G3b & G4 & G5 & G6 & G7 --> CAT
    CAT --> ATH
    S3 --> ATH
    ATH --> L
```

## Tables

See [data_dictionary.md](data_dictionary.md) for every table. On Databricks
they are Delta tables in the bronze / silver / gold schemas; on AWS, parquet
in S3 registered in the Glue catalog and partitioned by `year`. The Athena
workgroup refuses any query that would scan more than 10 GB.

## Scale

- EAGLE-I 2018-2024: about 7 GB of CSV, on the order of 100+ million quarter-hour records.
- HRRR: one 18Z run per day, 25 forecast hours, ~8 fields per hour, read by
  byte range: an estimated 0.3-0.5 TB transferred and ~10 billion grid values
  decoded, reduced to ~7 million county-days.
- Modelling table: ~3,100 counties x ~2,300 days, about 7 million rows.
- Allocation: ~20,000 division-days x 72 cost scenarios x 14 policies.

## Cost (estimates; check current pricing)

The HRRR step dominates. Decoding is roughly 20-30 CPU-hours for 2018-2024
(an estimate from ~150 field reads per day at a fraction of a second each), so
about an hour on 10 Glue G.1X workers. Glue bills per DPU-hour (about $0.44 in
us-east-1 at the time of writing), putting a full AWS run in the tens of
dollars. HRRR and GHCN are read from AWS Open Data buckets in us-east-1 at no
transfer charge to you. On Databricks, the cost depends on the serverless DBU
rate; the `free` target processes 2021-2024 and the HRRR step is incremental,
so it can be spread across days if the Free Edition quota stops it.
`scripts/teardown.sh` removes all AWS resources.
