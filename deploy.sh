#!/bin/bash
set -e

echo "=== 1. Deploying Garage to Kubernetes (StatefulSet) ==="
# Delete old pods to ensure clean slate if switching from deployment to sts
kubectl delete deployment -n garage --all --ignore-not-found
kubectl delete pod -n garage --all --ignore-not-found --force --grace-period=0
kubectl delete statefulset -n garage --all --ignore-not-found
# Also delete PVCs to ensure 1TB resize (if they were 500GB)
kubectl delete pvc -n garage --all --ignore-not-found

kubectl apply -f 00-namespace.yaml -f 05-crd.yaml -f 10-configmap.yaml -f 15-rbac.yaml -f 20-services.yaml -f 25-pdb.yaml -f 30-statefulset.yaml -f 35-podmonitoring.yaml

echo ""
echo "=== 2. Waiting for Pods to be Ready ==="
kubectl wait --for=condition=ready pod -l app=garage -n garage --timeout=300s

echo ""
echo "=== 3. Verifying Auto-Discovery ==="
POD_0="garage-0"
echo "Checking status on $POD_0..."

# Wait for peers to show up
for i in {1..30}; do
  STATUS_OUTPUT=$(kubectl exec -n garage $POD_0 -- /garage status 2>/dev/null || true)
  # Check for connected nodes by counting lines with version info
  HEALTHY_COUNT=$(echo "$STATUS_OUTPUT" | grep -c "v2.") || true
  
  if [ "$HEALTHY_COUNT" -ge 2 ]; then
    echo "Found $HEALTHY_COUNT nodes! Auto-discovery worked."
    break
  fi
  echo "Currently visible nodes: $HEALTHY_COUNT. Waiting 5s..."
  sleep 5
done

echo ""
echo "=== 4. Configuring Layout ==="

LAYOUT_STATUS=$(kubectl exec -n garage $POD_0 -- /garage layout show 2>/dev/null || true)

if echo "$LAYOUT_STATUS" | grep -q "No nodes currently have a role"; then
  echo "No layout configured. Configuring 2-node replication..."
  
  # Detect zones
  NODE_0=$(kubectl get pod -n garage garage-0 -o jsonpath='{.spec.nodeName}')
  NODE_1=$(kubectl get pod -n garage garage-1 -o jsonpath='{.spec.nodeName}')
  
  ZONE_0=$(kubectl get node $NODE_0 -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')
  ZONE_1=$(kubectl get node $NODE_1 -o jsonpath='{.metadata.labels.topology\.kubernetes\.io/zone}')
  
  # Fallback
  ZONE_0=${ZONE_0:-z1}
  ZONE_1=${ZONE_1:-z2}
  
  echo "Node 0 ($NODE_0) is in zone $ZONE_0"
  echo "Node 1 ($NODE_1) is in zone $ZONE_1"

  # Get IDs
  ID_0=$(kubectl exec -n garage garage-0 -- /garage node id | grep -oE '[a-f0-9]{64}' | head -n 1)
  ID_1=$(kubectl exec -n garage garage-1 -- /garage node id | grep -oE '[a-f0-9]{64}' | head -n 1)
  
  echo "ID 0: $ID_0"
  echo "ID 1: $ID_1"

  echo "Assigning layout..."
  kubectl exec -n garage $POD_0 -- /garage layout assign -z "$ZONE_0" -c 1T "$ID_0"
  kubectl exec -n garage $POD_0 -- /garage layout assign -z "$ZONE_1" -c 1T "$ID_1"
  
  echo "Applying layout..."
  kubectl exec -n garage $POD_0 -- /garage layout apply --version 1
  
  echo "Cluster initialized!"
else
  echo "Layout already exists."
fi

echo ""
echo "=== 5. Creating Test Bucket ==="
kubectl exec -n garage $POD_0 -- /garage bucket create test-bucket || echo "Bucket exists"

echo ""
echo "=== 6. Creating API Keys ==="
kubectl exec -n garage $POD_0 -- /garage key create test-key || echo "Key exists"

echo "Granting create-bucket permission..."
kubectl exec -n garage $POD_0 -- /garage key allow --create-bucket test-key

KEY_INFO=$(kubectl exec -n garage $POD_0 -- /garage key info --show-secret test-key)
echo "$KEY_INFO"

# Extract keys for the user
ACCESS_KEY=$(echo "$KEY_INFO" | grep "Key ID" | awk '{print $3}')
SECRET_KEY=$(echo "$KEY_INFO" | grep "Secret Key" | awk '{print $3}')

echo ""
echo "=== 7. Verifying Zone Distribution ==="
if [ "$ZONE_0" = "$ZONE_1" ]; then
  echo "WARNING: Both nodes are in the same zone ($ZONE_0)."
  echo "         Multi-zone redundancy is NOT active."
  echo "         (This is expected if the underlying Kubernetes cluster only has nodes in one zone.)"
else
  echo "SUCCESS: Nodes are in different zones ($ZONE_0 and $ZONE_1)."
  echo "         Multi-zone redundancy is active."
fi

echo ""
echo "=== 8. Deployment Complete ==="

echo "Waiting for LoadBalancer IP..."
LB_IP=""
for i in {1..30}; do
  LB_IP=$(kubectl get svc -n garage garage-s3 -o jsonpath='{.status.loadBalancer.ingress[0].ip}')
  if [ -n "$LB_IP" ]; then
    break
  fi
  sleep 5
done

if [ -z "$LB_IP" ]; then
  echo "Error: Could not get LoadBalancer IP for garage-s3 service."
  echo "You can retrieve it later with: kubectl get svc -n garage garage-s3"
else
  ENDPOINT_URL="http://$LB_IP:3900"
  echo "Garage S3 Endpoint: $ENDPOINT_URL"
  
  echo ""
  echo "========================================================================"
  echo "Garage deployed successfully!"
  echo ""
  echo "To run the S3 tests, execute the following command:"
  echo ""
  echo "python3 test/test_s3.py \"$ACCESS_KEY\" \"$SECRET_KEY\" \"$ENDPOINT_URL\""
  echo ""
  echo "========================================================================"
fi