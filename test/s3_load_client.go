package main

import (
	"bytes"
	"crypto/rand"
	"fmt"
	"io"
	"log"
	"math/big"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"time"

	"github.com/aws/aws-sdk-go/aws"
	"github.com/aws/aws-sdk-go/aws/credentials"
	"github.com/aws/aws-sdk-go/aws/session"
	"github.com/aws/aws-sdk-go/service/s3"
)

// Configuration
const (
	localDataDir    = "./temp_load_test_data_go"
	numBuckets      = 10
	filesPerBucket  = 100
	minSizeBytes    = 5 * 1024        // 5 KB
	maxSizeBytes    = 50 * 1024 * 1024 // 50 MB
	numListOps      = 1000000
	numGetOps       = 1000000
	bucketPrefix    = "load-test-bucket-go"
	uploadWorkers   = 50
	listGetWorkers  = 50
)

func main() {
	accessKey := os.Getenv("AWS_ACCESS_KEY_ID")
	secretKey := os.Getenv("AWS_SECRET_ACCESS_KEY")
	endpointURL := os.Getenv("S3_ENDPOINT_URL")

	// Initialize S3 Session
	s3Config := &aws.Config{
		Credentials:      credentials.NewStaticCredentials(accessKey, secretKey, ""),
		Endpoint:         aws.String(endpointURL),
		Region:           aws.String("garage"), // Region is often required but ignored by some S3 clones
		S3ForcePathStyle: aws.Bool(true),
		DisableSSL:       aws.Bool(true),
	}
	sess, err := session.NewSession(s3Config)
	if err != nil {
		log.Fatalf("Failed to create session: %v", err)
	}
	svc := s3.New(sess)

	// 1. Verify Access
	verifyAccess(svc)

	// 2. Create Buckets
	buckets := createBuckets(svc)
	if len(buckets) == 0 {
		return
	}

	// 3. Create Local Files
	localFiles := createLocalFiles(buckets)

	// Ensure cleanup happens
	defer func() {
		// 7. Cleanup Objects
		cleanupObjects(svc, buckets)
		// 8. Delete Buckets
		deleteBuckets(svc, buckets)
		// 9. Cleanup Local Files
		cleanupLocalFiles()
		fmt.Println("\n--- Load Test Complete ---")
	}()

	// 4. Upload Files
	uploadedObjects := uploadFiles(svc, localFiles)

	// 5. List Commands
	performListOps(svc, buckets)

	// 6. Get Commands
	performGetOps(svc, uploadedObjects)
}

func verifyAccess(svc *s3.S3) {
	fmt.Println("\n--- Verifying S3 Access ---")
	_, err := svc.ListBuckets(nil)
	if err != nil {
		log.Fatalf("S3 access verification failed: %v", err)
	}
	fmt.Println("S3 access verified successfully.")
}

func createBuckets(svc *s3.S3) []string {
	fmt.Printf("\n--- Creating %d Buckets ---\n", numBuckets)
	var createdBuckets []string
	for i := 0; i < numBuckets; i++ {
		bucketName := fmt.Sprintf("%s-%d-%d", bucketPrefix, i, time.Now().Unix())
		_, err := svc.CreateBucket(&s3.CreateBucketInput{
			Bucket: aws.String(bucketName),
		})
		if err != nil {
			fmt.Printf("Failed to create bucket %s: %v\n", bucketName, err)
		} else {
			createdBuckets = append(createdBuckets, bucketName)
			fmt.Printf("Created bucket: %s\n", bucketName)
		}
	}
	return createdBuckets
}

type LocalFile struct {
	Bucket   string
	Key      string
	Path     string
	Size     int64
}

func createLocalFiles(buckets []string) []LocalFile {
	fmt.Printf("\n--- Creating local files for %d buckets (Random Distribution) ---\n", len(buckets))
	if _, err := os.Stat(localDataDir); !os.IsNotExist(err) {
		os.RemoveAll(localDataDir)
	}
	os.MkdirAll(localDataDir, 0755)

	totalFiles := numBuckets * filesPerBucket
	files := make([]LocalFile, 0, totalFiles)
	
	// Create buckets directories locally
	for _, b := range buckets {
		os.MkdirAll(filepath.Join(localDataDir, b), 0755)
	}

	var wg sync.WaitGroup
	fileChan := make(chan LocalFile, totalFiles)
	
	// Worker pool for file creation (CPU bound-ish)
	workers := 20
	jobs := make(chan int, totalFiles)

	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range jobs {
				// Random bucket
				bIndex, _ := rand.Int(rand.Reader, big.NewInt(int64(len(buckets))))
				bucket := buckets[bIndex.Int64()]
				
				// Random Size
			sizeRange := int64(maxSizeBytes - minSizeBytes)
			randSize, _ := rand.Int(rand.Reader, big.NewInt(sizeRange))
			size := minSizeBytes + randSize.Int64()

			key := fmt.Sprintf("file-%d-%d.bin", time.Now().UnixNano(), randSize.Int64()) // Uniqueish name
			path := filepath.Join(localDataDir, bucket, key)

			// Create random file
			f, err := os.Create(path)
			if err != nil {
				fmt.Printf("Failed to create local file: %v\n", err)
				continue
			}
			
			// Writing random data is slow, just write 0s or seek for speed if content doesn't matter
			// Or use a small buffer repeated.
			// For true random data:
			// io.CopyN(f, rand.Reader, size) 
			// For speed, let's just write 'A's
			chunk := bytes.Repeat([]byte("A"), 1024*1024) // 1MB chunks
			remaining := size
			for remaining > 0 {
				toWrite := int64(len(chunk))
				if remaining < toWrite {
					toWrite = remaining
				}
				f.Write(chunk[:toWrite])
				remaining -= toWrite
			}
			f.Close()

			fileChan <- LocalFile{Bucket: bucket, Key: key, Path: path, Size: size}
			}
		}()
	}

	fmt.Printf("Generating %d files...\n", totalFiles)
	for i := 0; i < totalFiles; i++ {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	close(fileChan)

	for f := range fileChan {
		files = append(files, f)
	}
	fmt.Printf("Created %d local files.\n", len(files))
	return files
}

func uploadFiles(svc *s3.S3, files []LocalFile) []LocalFile {
	fmt.Printf("\n--- Uploading %d files to S3 (Parallel) ---\n", len(files))
	
	var wg sync.WaitGroup
	jobs := make(chan LocalFile, len(files))
	results := make(chan LocalFile, len(files))
	var completed int64

	for w := 0; w < uploadWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range jobs {
				file, err := os.Open(f.Path)
				if err != nil {
					fmt.Printf("Failed to open %s: %v\n", f.Path, err)
					continue
				}
				
				_, err = svc.PutObject(&s3.PutObjectInput{
					Bucket: aws.String(f.Bucket),
					Key:    aws.String(f.Key),
					Body:   file,
				})
				file.Close()

				if err != nil {
					fmt.Printf("Failed to upload %s: %v\n", f.Key, err)
				} else {
					results <- f
					newCount := atomic.AddInt64(&completed, 1)
					if newCount%50 == 0 {
						fmt.Printf("Progress: %d/%d uploaded\n", newCount, len(files))
					}
				}
			}
		}()
	}

	for _, f := range files {
		jobs <- f
	}
	close(jobs)
	wg.Wait()
	close(results)

	var uploaded []LocalFile
	for f := range results {
		uploaded = append(uploaded, f)
	}
	return uploaded
}

func performListOps(svc *s3.S3, buckets []string) {
	fmt.Printf("\n--- Performing %d List Commands (Parallel) ---\n", numListOps)
	
	var wg sync.WaitGroup
	var completed int64
	jobs := make(chan string, 1000) // Buffer jobs

	for w := 0; w < listGetWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for bucket := range jobs {
				_, err := svc.ListObjectsV2(&s3.ListObjectsV2Input{
					Bucket:  aws.String(bucket),
					MaxKeys: aws.Int64(10),
				})
				if err != nil {
					fmt.Printf("List failed on %s: %v\n", bucket, err)
				}
				newCount := atomic.AddInt64(&completed, 1)
				if newCount%1000 == 0 {
					fmt.Printf("List op %d/%d\n", newCount, numListOps)
				}
			}
		}()
	}

	// Feed jobs
	go func() {
		for i := 0; i < numListOps; i++ {
			// Random bucket
			bIndex, _ := rand.Int(rand.Reader, big.NewInt(int64(len(buckets))))
			jobs <- buckets[bIndex.Int64()]
		}
		close(jobs)
	}()

	wg.Wait()
}

func performGetOps(svc *s3.S3, files []LocalFile) {
	fmt.Printf("\n--- Performing %d Get Commands (Parallel) ---\n", numGetOps)
	if len(files) == 0 {
		return
	}

	var wg sync.WaitGroup
	var completed int64
	jobs := make(chan LocalFile, 1000)

	for w := 0; w < listGetWorkers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for f := range jobs {
				resp, err := svc.GetObject(&s3.GetObjectInput{
					Bucket: aws.String(f.Bucket),
					Key:    aws.String(f.Key),
				})
				if err != nil {
					fmt.Printf("Get failed %s/%s: %v\n", f.Bucket, f.Key, err)
				} else {
					// Read body to force download
					io.Copy(io.Discard, resp.Body)
					resp.Body.Close()
				}

				newCount := atomic.AddInt64(&completed, 1)
				if newCount%1000 == 0 {
					fmt.Printf("Get op %d/%d\n", newCount, numGetOps)
				}
			}
		}()
	}

	go func() {
		for i := 0; i < numGetOps; i++ {
			fIndex, _ := rand.Int(rand.Reader, big.NewInt(int64(len(files))))
			jobs <- files[fIndex.Int64()]
		}
		close(jobs)
	}()

	wg.Wait()
}

func cleanupObjects(svc *s3.S3, buckets []string) {
	fmt.Println("\n--- Cleaning up objects ---")
	for _, bucket := range buckets {
		resp, err := svc.ListObjectsV2(&s3.ListObjectsV2Input{Bucket: aws.String(bucket)})
		if err != nil {
			fmt.Printf("Failed to list bucket %s for cleanup: %v\n", bucket, err)
			continue
		}

		if len(resp.Contents) > 0 {
			var objects []*s3.ObjectIdentifier
			for _, obj := range resp.Contents {
				objects = append(objects, &s3.ObjectIdentifier{Key: obj.Key})
			}
			
			// Batch delete (max 1000)
			// For simplicity assuming < 1000 in test or multiple batches needed for > 1000
			// The original python script logic handles it simply too.
			_, err = svc.DeleteObjects(&s3.DeleteObjectsInput{
				Bucket: aws.String(bucket),
				Delete: &s3.Delete{Objects: objects},
			})
			if err != nil {
				fmt.Printf("Failed to delete objects in %s: %v\n", bucket, err)
			} else {
				fmt.Printf("Deleted %d objects from %s\n", len(objects), bucket)
			}
		} else {
			fmt.Printf("Bucket %s is already empty.\n", bucket)
		}
	}
}

func deleteBuckets(svc *s3.S3, buckets []string) {
	fmt.Printf("\n--- Deleting %d Buckets ---\n", len(buckets))
	for _, bucket := range buckets {
		_, err := svc.DeleteBucket(&s3.DeleteBucketInput{Bucket: aws.String(bucket)})
		if err != nil {
			fmt.Printf("Failed to delete bucket %s: %v\n", bucket, err)
		} else {
			fmt.Printf("Deleted bucket: %s\n", bucket)
		}
	}
}

func cleanupLocalFiles() {
	fmt.Printf("\n--- Cleaning up local files in %s ---\n", localDataDir)
	os.RemoveAll(localDataDir)
	fmt.Println("Local files removed.")
}
