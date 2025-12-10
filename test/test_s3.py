import boto3
from botocore.client import Config
import sys
import os
import logging
import uuid

# Enable debug logging (optional, can be noisy)
# boto3.set_stream_logger('botocore', level=logging.DEBUG)

# --- CONFIGURATION ---
# Get values from command-line arguments
if len(sys.argv) < 4:
    print("Usage: python test_s3.py <ACCESS_KEY> <SECRET_KEY> <ENDPOINT_URL>")
    sys.exit(1)

ACCESS_KEY = sys.argv[1]
SECRET_KEY = sys.argv[2]
ENDPOINT_URL = sys.argv[3]

print(f"Connecting to Garage S3 at {ENDPOINT_URL} with key {ACCESS_KEY}...")

s3 = boto3.client('s3',
    endpoint_url=ENDPOINT_URL,
    aws_access_key_id=ACCESS_KEY,
    aws_secret_access_key=SECRET_KEY,
    config=Config(signature_version='s3v4'),
    region_name='garage'
)

# Use a unique bucket name for the create test
new_bucket_name = f"python-test-{uuid.uuid4().hex[:8]}"

try:
    # 1. List Buckets
    print("\n--- Listing Buckets ---")
    response = s3.list_buckets()
    buckets = [b['Name'] for b in response['Buckets']]
    print("Current Buckets:", buckets)

    # 2. Create a new bucket
    print(f"\n--- Creating Bucket '{new_bucket_name}' ---")
    s3.create_bucket(Bucket=new_bucket_name)
    print("Bucket created successfully.")

    # 3. Upload a file
    print(f"\n--- Uploading 'hello.txt' to '{new_bucket_name}' ---")
    s3.put_object(Bucket=new_bucket_name, Key='hello.txt', Body='Hello from Garage S3!')
    print("Upload successful.")

    # 4. List objects in the new bucket
    print(f"\n--- Listing objects in '{new_bucket_name}' ---")
    response = s3.list_objects_v2(Bucket=new_bucket_name)
    if 'Contents' in response:
        for obj in response['Contents']:
            print(f" - {obj['Key']} ({obj['Size']} bytes)")
    else:
        print("No objects found.")

    # 5. Read it back
    print("\n--- Reading 'hello.txt' ---")
    obj = s3.get_object(Bucket=new_bucket_name, Key='hello.txt')
    content = obj['Body'].read().decode('utf-8')
    print(f"Content: {content}")

    print("\nSUCCESS: All S3 tests passed!")

except Exception as e:
    print(f"\nERROR: {e}")
    sys.exit(1)