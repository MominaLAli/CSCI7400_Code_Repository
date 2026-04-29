import json
import boto3
import urllib.request
import csv
import io

API_KEY  = "5b4hiKwoj7aVhJPEMmehohVEIr2iHdOnyf3e6ShR"
BUCKET   = "energy-load-forecasting-mtsu"
BASE_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"

DATASETS = {
    "1year": ("2023-01-01T00", "2023-12-31T23"),
    "2year": ("2022-01-01T00", "2023-12-31T23"),
    "4year": ("2020-01-01T00", "2023-12-31T23"),
}

def fetch_page(start, end, offset=0):
    params = (
        f"?api_key={API_KEY}"
        f"&frequency=hourly"
        f"&data[0]=value"
        f"&facets[respondent][]=PJM"
        f"&facets[type][]=D"
        f"&start={start}&end={end}"
        f"&sort[0][column]=period"
        f"&sort[0][direction]=asc"
        f"&length=5000&offset={offset}"
    )
    url = BASE_URL + params
    with urllib.request.urlopen(url, timeout=30) as r:
        return json.loads(r.read().decode())

def fetch_all(start, end):
    rows, offset = [], 0
    while True:
        data = fetch_page(start, end, offset)
        batch = data["response"]["data"]
        rows.extend(batch)
        total = int(data["response"]["total"])
        offset += len(batch)
        print(f"  fetched {offset}/{total}")
        if offset >= total or not batch:
            break
    return rows

def rows_to_csv(rows):
    buf = io.StringIO()
    if not rows:
        return ""
    fieldnames = list(rows[0].keys())
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()

def lambda_handler(event, context):
    s3     = boto3.client("s3")
    glue   = boto3.client("glue")
    results = {}

    # Step 1: Fetch and save data
    for name, (start, end) in DATASETS.items():
        print(f"Fetching {name}: {start} to {end}")
        rows = fetch_all(start, end)
        csv_data = rows_to_csv(rows)
        key = f"raw/pjm_{name}/pjm_{name}.csv"
        s3.put_object(
            Bucket=BUCKET,
            Key=key,
            Body=csv_data.encode("utf-8"),
            ContentType="text/csv"
        )
        results[name] = {"rows": len(rows), "s3_key": key}
        print(f"  saved {len(rows)} rows to s3://{BUCKET}/{key}")

    # Step 2: Trigger Glue ETL job
    print("Triggering Glue ETL job...")
    glue.start_job_run(JobName="energy-pipeline-job")
    print("Glue ETL job started!")

    # Step 3: Trigger Glue ML job
    print("Triggering Glue ML job...")
    glue.start_job_run(JobName="energy-ml-job")
    print("Glue ML job started!")

    return {
        "statusCode": 200,
        "body": json.dumps({
            "message": "Full pipeline triggered!",
            "data": results
        })
    }
