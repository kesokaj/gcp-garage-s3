# Garage S3 on Kubernetes

This example demonstrates how to deploy a resilient, high-availability **Garage S3** cluster on Kubernetes using a **StatefulSet** architecture.

Garage is an open-source, S3-compatible, distributed object storage service. This deployment configures a 2-node cluster with replication (RAID 1 style mirroring) across availability zones.

## Architecture

![Garage S3 Architecture](nanobanana-output/create_a_technical_diagram_for_a.png)

The deployment uses standard Kubernetes primitives to ensure reliability and scalability:

- **StatefulSet (`garage`):** Manages the deployment of 2 Garage pods (`garage-0`, `garage-1`). It ensures stable network identities (hostnames) and stable persistent storage.
- **PersistentVolumeClaims (PVCs):** Each pod requests a 1Gi volume for data persistence. This ensures data survives pod restarts.
- **Pod Anti-Affinity:** The StatefulSet is configured to prefer scheduling pods in different Availability Zones (topology key `topology.kubernetes.io/zone`) to survive a zonal failure.
- **Headless Service (`garage-daemon`):** Facilitates internal peer discovery between Garage nodes.
- **LoadBalancer Service (`garage-s3`):** Exposes the S3-compatible API to the outside world on port `3900`.
- **Pod Disruption Budget (PDB):** Ensures high availability during voluntary disruptions (like cluster upgrades) by mandating that at least 1 replica is always available.

## File Manifest

| File | Description |
|------|-------------|
| `00-namespace.yaml` | Creates the dedicated `garage` namespace. |
| `05-crd.yaml` | Defines the `GarageNode` CustomResourceDefinition (CRD). |
| `10-configmap.yaml` | Contains `garage.toml` (main config) and helper scripts. Configures Kubernetes-based discovery. |
| `15-rbac.yaml` | Creates the ServiceAccount and RBAC roles needed for pods to query the K8s API for peer discovery. |
| `20-services.yaml` | Defines the `garage-s3` (LoadBalancer) and `garage-daemon` (Headless) services. |
| `25-pdb.yaml` | Defines the Pod Disruption Budget to protect against simultaneous voluntary evictions. |
| `30-statefulset.yaml` | The core workload definition. Deploys the Garage binary, mounts config/storage, and handles startup. |
| `35-podmonitoring.yaml` | Configures GKE Managed Prometheus to scrape metrics from the garage pods. |
| `40-dashboard.json` | A Google Cloud Monitoring dashboard definition for visualizing Garage metrics. |
| `deploy.sh` | **Main entry point.** Automates the application of manifests, waits for readiness, and initializes the storage layout. |
| `test/` | Directory containing test scripts (`test_s3.py`, `s3_client.py`) and load testing tools (`s3_load_client.go`). |

## Prerequisites

- A running Kubernetes cluster.
- `kubectl` configured to talk to your cluster.
- Python 3 and `pip` (for the test script).
- `boto3` library: `pip install boto3`

## Quick Start

### 1. Deploy the Cluster
Run the provided deployment script. This will apply all manifests and perform the initial cluster layout configuration (assigning disks and enabling replication).

```bash
chmod +x deploy.sh
./deploy.sh
```

**What the script does:**
1. Applies all YAML manifests.
2. Waits for the LoadBalancer IP to be assigned.
3. Configures the Garage cluster layout (sets replication mode to 2-way mirroring).
4. Creates a default key and bucket for testing.
5. **Outputs the necessary credentials and connection command.**

### 2. Verify Deployment
Check that the pods are running and the services are up:

```bash
kubectl get pods -n garage
kubectl get svc -n garage
```

You should see `garage-0` and `garage-1` in `Running` state.

### 3. Run the Test
The `deploy.sh` script will output a command at the very end that looks like this:

```bash
python3 test/test_s3.py "GK..." "0a..." "http://..."
```

Copy and run that command to verify the installation.

Expected output:
```text
Connecting to Garage S3 at http://...
--- Listing Buckets ---
Current Buckets: ['test-bucket', ...]

--- Creating Bucket 'python-test-...' ---
Bucket created successfully.

--- Uploading 'hello.txt' to 'python-test-...' ---
Upload successful.

--- Listing objects in 'python-test-...' ---
 - hello.txt (21 bytes)

--- Reading 'hello.txt' ---
Content: Hello from Garage S3!

SUCCESS: All S3 tests passed!
```

## Monitoring

This deployment exposes Prometheus metrics on port `3903`.

If you are using **Google Cloud Managed Service for Prometheus**, a `PodMonitoring` resource is provided.

To enable scraping:
```bash
kubectl apply -f 35-podmonitoring.yaml
```
This configures the managed collector to scrape the `/metrics` endpoint every 5 seconds.

### Dashboard

A Google Cloud Monitoring dashboard is provided in `40-dashboard.json`. To deploy it:

```bash
gcloud monitoring dashboards create --config-from-file=40-dashboard.json
```

This dashboard visualizes:
- Cluster Health & Connectivity
- S3 Request Rates & Latency
- Disk Usage & Throughput

## Manual Operations

If you need to interact with the cluster manually:

**View Logs:**
```bash
kubectl logs -f -n garage garage-0
```

**Check Cluster Status (inside a pod):**
```bash
kubectl exec -it -n garage garage-0 -- /garage status
```
