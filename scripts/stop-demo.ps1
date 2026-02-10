Write-Host "Stopping Kafka-Flink-MongoDB stack..." -ForegroundColor Yellow
cd D:\kafka-flink-project

# 1. Зупинити Producer
kubectl scale deployment kafka-producer -n kafka --replicas=0

# 2. Скасувати Flink Job
$jobmanager = kubectl get pods -n kafka -l component=jobmanager -o jsonpath='{.items[0].metadata.name}'
$jobs = kubectl exec -n kafka $jobmanager -- /opt/flink/bin/flink list 2>$null | Select-String "RUNNING"
if ($jobs) {
    $jobid = ($jobs -split " ")[2]
    kubectl exec -n kafka $jobmanager -- /opt/flink/bin/flink cancel $jobid
}

# 3. Зупинити Flink
kubectl scale deployment flink-jobmanager -n kafka --replicas=0
kubectl scale deployment flink-taskmanager -n kafka --replicas=0

# 4. Зупинити UI та MongoDB
kubectl scale deployment kafka-ui -n kafka --replicas=0
kubectl scale deployment my-mongo-mongodb -n kafka --replicas=0

# 5. Зупинити Kafka
kubectl annotate kafka my-cluster -n kafka strimzi.io/pause-reconciliation=true
kubectl scale deployment my-cluster-entity-operator -n kafka --replicas=0
kubectl patch kafkanodepool broker -n kafka --type=merge -p '{\"spec\":{\"replicas\":0}}'
Start-Sleep -Seconds 10
kubectl delete pod my-cluster-broker-0 -n kafka --force --grace-period=0 2>$null

# 6. Зупинити Strimzi Operator
kubectl scale deployment strimzi-cluster-operator -n kafka --replicas=0
Start-Sleep -Seconds 5
kubectl delete pod my-cluster-broker-0 -n kafka --force --grace-period=0 2>$null

Write-Host "`nStack stopped!" -ForegroundColor Green
kubectl get pods -n kafka