import boto3
import csv
import io
import json
import urllib.request
import urllib.parse

s3 = boto3.client('s3')

BUCKET  = 'energy-load-forecasting-mtsu'
API_KEY = '5b4hiKwoj7aVhJPEMmehohVEIr2iHdOnyf3e6ShR'
BASE_URL = 'https://api.eia.gov/v2/electricity/rto/region-data/data/'

def fetch_dataset(start, end, filename):
    all_rows = []
    offset   = 0
    length   = 5000

    while True:
        params = {
            'api_key':              API_KEY,
            'frequency':            'hourly',
            'data[0]':              'value',
            'facets[respondent][]': 'PJM',
            'facets[type][]':       'D',
            'start':                start,
            'end':                  end,
            'sort[0][column]':      'period',
            'sort[0][direction]':   'asc',
            'offset':               str(offset),
            'length':               str(length),
        }

        url = BASE_URL + '?' + urllib.parse.urlencode(params)
        req = urllib.request.urlopen(url, timeout=60)
        data = json.loads(req.read().decode('utf-8'))
        rows = data.get('response', {}).get('data', [])

        if not rows:
            break

        all_rows.extend(rows)
        print(f"{filename}: fetched {len(all_rows)} rows so far")

        if len(rows) < length:
            break

        offset += length

    if not all_rows:
        print(f"No data for {filename}")
        return 0

    # Write CSV in memory and upload to S3
    fieldnames = list(all_rows[0].keys())
    output = io.StringIO()
    writer = csv.DictWriter(output, fieldnames=fieldnames)
    writer.writeheader()
    writer.writerows(all_rows)

    s3_key = f'raw/{filename}/{filename}.csv'
    s3.put_object(
        Bucket=BUCKET,
        Key=s3_key,
        Body=output.getvalue().encode('utf-8'),
        ContentType='text/csv'
    )
    print(f"Saved {len(all_rows)} rows to s3://{BUCKET}/{s3_key}")
    return len(all_rows)


def lambda_handler(event, context):
    print("Starting EIA data ingestion...")

    datasets = [
        {'start': '2023-01-01', 'end': '2023-12-31', 'filename': 'pjm_1year'},
        {'start': '2022-01-01', 'end': '2023-12-31', 'filename': 'pjm_2year'},
        {'start': '2020-01-01', 'end': '2023-12-31', 'filename': 'pjm_4year'},
    ]

    results = {}
    for ds in datasets:
        count = fetch_dataset(ds['start'], ds['end'], ds['filename'])
        results[ds['filename']] = count

    print(f"All done: {results}")
    return {'statusCode': 200, 'body': f'Ingestion complete: {results}'}
