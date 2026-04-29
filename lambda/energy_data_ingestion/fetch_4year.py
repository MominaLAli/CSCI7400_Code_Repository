import json
import boto3
import urllib.request
import csv
import io

API_KEY  = "5b4hiKwoj7aVhJPEMmehohVEIr2iHdOnyf3e6ShR"
BUCKET   = "energy-load-forecasting-mtsu"
BASE_URL = "https://api.eia.gov/v2/electricity/rto/region-data/data/"

def fetch_page(start, end, offset=0):
    params = (
        f"?api_key={API_KEY}"
        f"&frequency=hourly&data[0]=value"
        f"&facets[respondent][]=PJM&facets[type][]=D"
        f"&start={start}&end={end}"
        f"&sort[0][column]=period&sort[0][direction]=asc"
        f"&length=5000&offset={offset}"
    )
    with urllib.request.urlopen(BASE_URL + params, timeout=30) as r:
        return json.loads(r.read().decode())

def fetch_all(start, end):
    rows, offset = [], 0
    while True:
        data  = fetch_page(start, end, offset)
        batch = data["response"]["data"]
        rows.extend(batch)
        total  = int(data["response"]["total"])
        offset += len(batch)
        print(f"  fetched {offset}/{total}")
        if offset >= total or not batch:
            break
    return rows

def rows_to_csv(rows):
    buf = io.StringIO()
    if not rows:
        return ""
    writer = csv.DictWriter(buf, fieldnames=list(rows[0].keys()))
    writer.writeheader()
    writer.writerows(rows)
    return buf.getvalue()

def lambda_handler(event, context):
    s3    = boto3.client("s3")
    rows  = fetch_all("2020-01-01T00", "2023-12-31T23")
    key   = "raw/pjm_4year/pjm_4year.csv"
    s3.put_object(Bucket=BUCKET, Key=key,
                  Body=rows_to_csv(rows).encode("utf-8"),
                  ContentType="text/csv")
    print(f"Saved {len(rows)} rows to {key}")
    return {"statusCode": 200, "rows": len(rows), "key": key}
