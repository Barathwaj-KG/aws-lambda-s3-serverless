import boto3
import urllib.parse
import json

glue = boto3.client('glue')

def lambda_handler(event, context):
    """
    Lambda function triggered by S3 PUT event.
    Reads uploaded file info and starts AWS Glue ETL job.

    Author: Barathwaj K G
    Project: Serverless Data Processing Pipeline
    """

    # Extract file details from S3 event
    record     = event['Records'][0]
    bucket     = record['s3']['bucket']['name']
    key        = urllib.parse.unquote_plus(
                     record['s3']['object']['key'])
    file_size  = record['s3']['object']['size']
    input_path = f"s3://{bucket}/{key}"

    print(f"File uploaded : {input_path}")
    print(f"File size     : {file_size} bytes "
          f"({file_size/1024/1024:.2f} MB)")
    print("Starting Glue ETL job...")

    # Start Glue job with dynamic input path
    response = glue.start_job_run(
        JobName='employee-cleaning-job',
        Arguments={
            '--INPUT_PATH':    input_path,
            '--OUTPUT_BUCKET': 'your-target-bucket'
        }
    )

    job_run_id = response['JobRunId']
    print(f"Glue job started successfully!")
    print(f"Job Run ID: {job_run_id}")

    return {
        'statusCode': 200,
        'body': json.dumps({
            'message'  : 'Glue Job triggered successfully',
            'jobRunId' : job_run_id,
            'inputFile': input_path
        })
    }
