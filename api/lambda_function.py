"""Outage-risk API: counties ranked by expected impact for a date, with the
severity forecast and the crews the optimiser recommends, served from Athena.

GET <function-url>?date=2024-09-26&state=GA&limit=20

Reads the `predictions` and `allocation_county` tables the pipeline wrote,
so it answers for any scored historical date. In production the same query
would read the scores for tomorrow from the latest HRRR run.
"""
import json
import os
import re
import time

import boto3

ATHENA = boto3.client("athena")
DB = os.environ["GLUE_DATABASE"]
WORKGROUP = os.environ["ATHENA_WORKGROUP"]


def handler(event, context):
    q = (event or {}).get("queryStringParameters") or {}
    day = q.get("date", "")
    state = q.get("state", "").upper()
    limit = q.get("limit", "25")
    # Validate inputs strictly: they are placed into SQL.
    if not re.fullmatch(r"\d{4}-\d{2}-\d{2}", day):
        return _resp(400, {"error": "date must be YYYY-MM-DD"})
    if state and not re.fullmatch(r"[A-Z]{2}", state):
        return _resp(400, {"error": "state must be a 2-letter code"})
    if not limit.isdigit() or not 1 <= int(limit) <= 200:
        return _resp(400, {"error": "limit must be 1-200"})

    where = f"p.local_date = DATE '{day}' AND p.year = {int(day[:4])} AND p.has_forecast"
    if state:
        where += f" AND p.state_abbr = '{state}'"
    sql = f"""
        SELECT p.fips, p.state_abbr, p.county_name, CAST(p.customers AS BIGINT) AS customers,
               CAST(p.expected_ch AS BIGINT) AS expected_customer_hours,
               ROUND(p.p_ge3, 4) AS p_major_or_worse, p.severity_pred AS forecast_level,
               ROUND(p.fc_gust_max, 1) AS forecast_peak_gust_ms,
               COALESCE(a.crews_model, 0) AS recommended_crews,
               p.severity AS actual_level, CAST(p.customer_hours AS BIGINT) AS actual_customer_hours
        FROM predictions p
        LEFT JOIN allocation_county a ON a.fips = p.fips AND a.local_date = p.local_date
        WHERE {where}
        ORDER BY p.expected_ch DESC LIMIT {int(limit)}"""
    qid = ATHENA.start_query_execution(
        QueryString=sql, QueryExecutionContext={"Database": DB}, WorkGroup=WORKGROUP
    )["QueryExecutionId"]

    deadline = time.time() + 25
    while True:
        st = ATHENA.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]
        if st["State"] in ("SUCCEEDED", "FAILED", "CANCELLED"):
            break
        if time.time() > deadline:
            return _resp(504, {"error": "query timed out", "query_id": qid})
        time.sleep(0.5)
    if st["State"] != "SUCCEEDED":
        return _resp(500, {"error": st.get("StateChangeReason", st["State"])})

    rows = ATHENA.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    header = [c["VarCharValue"] for c in rows[0]["Data"]]
    data = [dict(zip(header, [c.get("VarCharValue") for c in r["Data"]])) for r in rows[1:]]
    return _resp(200, {"date": day, "state": state or None, "counties": data})


def _resp(code, body):
    return {"statusCode": code, "headers": {"Content-Type": "application/json"},
            "body": json.dumps(body)}
