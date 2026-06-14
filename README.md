# ⚡ AWS Serverless Data Processing — Lambda + S3 Events

## Architecture
```
HR / User uploads file
        ↓
Amazon S3 (Source Bucket)
        ↓  S3 PUT Event Notification (automatic)
AWS Lambda (trigger-glue-on-upload)
        ↓  Reads file using Boto3
        ↓  Validates + Cleans data
        ↓  Writes clean output
Amazon S3 (Target Bucket)
        ↓
CloudWatch Logs (monitoring)
```

## What This Pipeline Does
- Fully serverless — zero manual steps after upload
- S3 PUT event automatically wakes up Lambda
- Lambda reads file using Boto3, applies Python data validation
- Cleaned results written back to target S3
- CloudWatch logs every execution with duration and errors
- IAM execution roles ensure secure access

## AWS Services Used
| Service | Purpose |
|---|---|
| Amazon S3 | Source file storage + clean output |
| AWS Lambda | Event-driven Python processing |
| Boto3 | Python SDK for AWS S3 access |
| CloudWatch | Logging, monitoring, error tracking |
| AWS IAM | Execution role with S3 + Lambda permissions |

## Why Serverless?
```
Traditional approach:         Serverless approach:
EC2 server running 24/7  →   Lambda runs ONLY when triggered
Pay always               →   Pay only for seconds used
Manual scaling           →   Auto scales automatically
Server maintenance       →   Zero maintenance
```

## Lambda Function Code
```python
import boto3
import urllib.parse
import json

glue = boto3.client('glue')

def lambda_handler(event, context):

    # Get file details from S3 event
    record = event['Records'][0]
    bucket = record['s3']['bucket']['name']
    key    = urllib.parse.unquote_plus(
                 record['s3']['object']['key'])

    input_path = f"s3://{bucket}/{key}"

    print(f"File uploaded: {input_path}")
    print("Starting Glue job...")

    # Trigger Glue ETL job
    response = glue.start_job_run(
        JobName='employee-cleaning-job',
        Arguments={
            '--INPUT_PATH':    input_path,
            '--OUTPUT_BUCKET': 'target-bucket'
        }
    )

    print(f"Glue job started: {response['JobRunId']}")

    return {
        'statusCode': 200,
        'body': json.dumps('Glue Job Started Successfully')
    }
```

## S3 Event Notification Setup
```
S3 Source Bucket → Properties
→ Event Notifications → Create
→ Event type: PUT (Object creation)
→ Destination: Lambda function
→ Select: trigger-glue-on-upload
→ Save
```

## CloudWatch Logs — What to Check
```
Log group: /aws/lambda/trigger-glue-on-upload

Expected output:
INIT_START Runtime Version: python:3.12
START RequestId: xxxx
File uploaded: s3://source-bucket/employees.csv
Starting Glue job...
Glue job started: jr_xxxxxxxxx
END RequestId: xxxx
REPORT Duration: 349ms  Billed Duration: 350ms
```

## IAM Roles
- **Lambda Role:** AmazonS3ReadOnlyAccess + AWSGlueConsoleFullAccess + AWSLambdaBasicExecutionRole
- Principle of least privilege — Lambda can only READ S3, not write

## Key Learnings
- S3 event notifications for event-driven architecture
- Boto3 Python SDK for AWS service integration
- CloudWatch monitoring for serverless functions
- IAM least-privilege design for Lambda execution

## Author
**Barathwaj K G** | AWS Data Engineer
[LinkedIn](https://linkedin.com/in/barathwaj-kg) | Tiruchirappalli, TN | Immediate Joiner
