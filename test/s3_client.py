import boto3
import random
import time
import string
import os
import shutil
import concurrent.futures
from botocore.client import Config
from botocore.exceptions import ClientError

# Configuration
AWS_ACCESS_KEY_ID = os.getenv("AWS_ACCESS_KEY_ID")
AWS_SECRET_ACCESS_KEY = os.getenv("AWS_SECRET_ACCESS_KEY")
S3_ENDPOINT_URL = os.getenv("S3_ENDPOINT_URL")
LOCAL_DATA_DIR = "./temp_load_test_data"

NUM_BUCKETS = 10
FILES_PER_BUCKET = 100
MIN_SIZE_BYTES = 5 * 1024        # 5 KB
MAX_SIZE_BYTES = 50 * 1024 * 1024 # 50 MB
NUM_LIST_OPS = 1000000
NUM_GET_OPS = 1000000

BUCKET_PREFIX = "load-test-bucket"

def get_s3_client():
    return boto3.client(
        "s3",
        aws_access_key_id=AWS_ACCESS_KEY_ID,
        aws_secret_access_key=AWS_SECRET_ACCESS_KEY,
        endpoint_url=S3_ENDPOINT_URL,
        config=Config(signature_version="s3v4", retries={'max_attempts': 3}),
        verify=False
    )

def verify_s3_access(s3):
    print("\n--- Verifying S3 Access ---")
    try:
        s3.list_buckets()
        print("S3 access verified successfully.")
        return True
    except ClientError as e:
        print(f"S3 access verification failed: {e}")
        print("Please check your credentials and endpoint URL.")
        return False

def create_buckets(s3):
    print(f"\n--- Creating {NUM_BUCKETS} Buckets ---")
    bucket_names = []
    for i in range(NUM_BUCKETS):
        bucket_name = f"{BUCKET_PREFIX}-{i}-{int(time.time())}"
        try:
            s3.create_bucket(Bucket=bucket_name)
            bucket_names.append(bucket_name)
            print(f"Created bucket: {bucket_name}")
        except ClientError as e:
            print(f"Failed to create bucket {bucket_name}: {e}")
    return bucket_names

def generate_random_data(size):
    # Efficiently generate a bytes object of 'size'
    return b'A' * size 

def create_local_file_worker(bucket, key, min_size, max_size, base_dir):
    size = random.randint(min_size, max_size)
    data = generate_random_data(size)
    file_path = os.path.join(base_dir, bucket, key)
    with open(file_path, "wb") as f:
        f.write(data)
    return (bucket, key, file_path, size)

def create_local_files(bucket_names, base_dir):
    print(f"\n--- Creating local files for {len(bucket_names)} buckets (Random Distribution) ---")
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)
    os.makedirs(base_dir)

    file_tasks = []
    # Pre-create bucket directories
    for bucket in bucket_names:
        os.makedirs(os.path.join(base_dir, bucket), exist_ok=True)
    
    total_files_count = NUM_BUCKETS * FILES_PER_BUCKET
    print(f"Generating {total_files_count} files distributed randomly across buckets...")

    for i in range(total_files_count):
        bucket = random.choice(bucket_names)
        file_tasks.append((bucket, f"file-{i}.bin"))

    local_files = []
    
    # Create files in parallel
    with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
        futures = [
            executor.submit(create_local_file_worker, b, k, MIN_SIZE_BYTES, MAX_SIZE_BYTES, base_dir)
            for b, k in file_tasks
        ]
        
        completed = 0
        for future in concurrent.futures.as_completed(futures):
            local_files.append(future.result())
            completed += 1
            if completed % 100 == 0:
                print(f"Created {completed}/{total_files_count} local files.")
                
    return local_files

def upload_single_file(s3, bucket, key, file_path):
    try:
        s3.upload_file(file_path, bucket, key)
        return (bucket, key, True)
    except ClientError as e:
        print(f"Failed to upload {key} to {bucket}: {e}")
        return (bucket, key, False)

def upload_files(s3, local_files):
    print(f"\n--- Uploading {len(local_files)} files from local disk to S3 (Parallel) ---")
    created_objects = [] 
    total_files = len(local_files)
    completed_count = 0
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        futures = []
        for bucket, key, file_path, size in local_files:
            futures.append(
                executor.submit(upload_single_file, s3, bucket, key, file_path)
            )
        
        print("All uploads queued. Waiting for completion...")
        
        for future in concurrent.futures.as_completed(futures):
            bucket, key, success = future.result()
            if success:
                created_objects.append((bucket, key))
                completed_count += 1
                if completed_count % 50 == 0:
                    print(f"Progress: {completed_count}/{total_files} files uploaded.")
    
    return created_objects

def cleanup_local_files(base_dir):
    print(f"\n--- Cleaning up local files in {base_dir} ---")
    if os.path.exists(base_dir):
        shutil.rmtree(base_dir)
    print("Local files removed.")

def list_op_worker(s3, bucket):
    try:
        s3.list_objects_v2(Bucket=bucket, MaxKeys=10)
        return True
    except ClientError as e:
        print(f"List command failed on {bucket}: {e}")
        return False

def perform_list_ops(s3, bucket_names):
    print(f"\n--- Performing {NUM_LIST_OPS} List Commands (Parallel) ---")
    
    completed = 0
    # Use a generator to yield random buckets as needed, rather than creating a massive list in memory
    def random_bucket_generator(n):
        for _ in range(n):
            yield random.choice(bucket_names)

    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        # executor.map handles the iterable lazily and manages the futures internally
        # We use a lambda to map the bucket name to the worker function
        results = executor.map(lambda b: list_op_worker(s3, b), random_bucket_generator(NUM_LIST_OPS))
        
        for _ in results:
            completed += 1
            if completed % 1000 == 0:
                 print(f"List op {completed}/{NUM_LIST_OPS}")

def get_op_worker(s3, bucket, key):
    try:
        resp = s3.get_object(Bucket=bucket, Key=key)
        _ = resp['Body'].read() 
        return True
    except ClientError as e:
        print(f"Get command failed for {bucket}/{key}: {e}")
        return False

def perform_get_ops(s3, all_objects):
    print(f"\n--- Performing {NUM_GET_OPS} Get Commands (Parallel) ---")
    if not all_objects:
        print("No objects to get.")
        return

    completed = 0
    
    def random_object_generator(n):
        for _ in range(n):
            yield random.choice(all_objects)

    with concurrent.futures.ThreadPoolExecutor(max_workers=50) as executor:
        # Similar batching approach for GET operations
        results = executor.map(lambda obj: get_op_worker(s3, obj[0], obj[1]), random_object_generator(NUM_GET_OPS))
        
        for _ in results:
            completed += 1
            if completed % 1000 == 0:
                 print(f"Get op {completed}/{NUM_GET_OPS}")

def cleanup_objects(s3, bucket_names):
    print(f"\n--- Cleaning up objects (keeping buckets) ---")
    for bucket in bucket_names:
        print(f"Cleaning bucket {bucket}...")
        try:
            response = s3.list_objects_v2(Bucket=bucket)
            if 'Contents' in response:
                objects_to_delete = [{'Key': obj['Key']} for obj in response['Contents']]
                
                if objects_to_delete:
                    s3.delete_objects(Bucket=bucket, Delete={'Objects': objects_to_delete})
                    print(f"Deleted {len(objects_to_delete)} objects from {bucket}")
            else:
                print(f"Bucket {bucket} is already empty.")

        except ClientError as e:
            print(f"Failed to cleanup bucket {bucket}: {e}")

def delete_buckets(s3, bucket_names):
    print(f"\n--- Deleting {len(bucket_names)} Buckets ---")
    for bucket in bucket_names:
        try:
            s3.delete_bucket(Bucket=bucket)
            print(f"Deleted bucket: {bucket}")
        except ClientError as e:
            print(f"Failed to delete bucket {bucket}: {e}")


def main():
    s3 = get_s3_client()
    if not s3:
        print("Could not initialize S3 client.")
        return

    # 1. Verify S3 Access
    if not verify_s3_access(s3):
        return

    # 2. Create Buckets
    buckets = create_buckets(s3)
    if not buckets:
        print("No buckets created. Exiting.")
        return

    # 3. Create Local Files
    local_files = create_local_files(buckets, LOCAL_DATA_DIR)

    try:
        # 4. Upload Files
        objects = upload_files(s3, local_files)

        # 5. List Commands
        perform_list_ops(s3, buckets)

        # 6. Get Commands
        perform_get_ops(s3, objects)

    finally:
        # 7. Cleanup Objects (Run even if previous steps fail)
        cleanup_objects(s3, buckets)
        # 8. Delete Buckets
        delete_buckets(s3, buckets)
        # 9. Cleanup Local Files
        cleanup_local_files(LOCAL_DATA_DIR)
        print("\n--- Load Test Complete ---")

if __name__ == "__main__":
    main()
