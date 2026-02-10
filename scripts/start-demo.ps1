Write-Host "Starting Kafka-Flink-MongoDB stack..." -ForegroundColor Green
cd D:\kafka-flink-project

# 1. Запустити Strimzi Operator
Write-Host "Starting Strimzi Operator..." -ForegroundColor Yellow
kubectl scale deployment strimzi-cluster-operator -n kafka --replicas=1
Start-Sleep -Seconds 30

# 2. Зняти паузу з Kafka
Write-Host "Resuming Kafka..." -ForegroundColor Yellow
kubectl annotate kafka my-cluster -n kafka strimzi.io/pause-reconciliation-

# 3. Відновити KafkaNodePool replicas
Write-Host "Scaling KafkaNodePool..." -ForegroundColor Yellow
kubectl patch kafkanodepool broker -n kafka --type=merge -p '{\"spec\":{\"replicas\":1}}'
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=300s -n kafka

# 4. Запустити MongoDB та Kafka UI
Write-Host "Starting MongoDB and Kafka UI..." -ForegroundColor Yellow
kubectl scale deployment my-mongo-mongodb -n kafka --replicas=1
kubectl scale deployment kafka-ui -n kafka --replicas=1
Start-Sleep -Seconds 30

# 5. Запустити Flink
Write-Host "Starting Flink..." -ForegroundColor Yellow
kubectl scale deployment flink-jobmanager -n kafka --replicas=1
kubectl scale deployment flink-taskmanager -n kafka --replicas=1
kubectl wait --for=condition=Ready pod -l component=jobmanager -n kafka --timeout=120s
kubectl wait --for=condition=Ready pod -l component=taskmanager -n kafka --timeout=120s

# 6. Запустити Flink Job
Write-Host "Starting Flink Job..." -ForegroundColor Yellow
Start-Sleep -Seconds 10
$jobmanager = kubectl get pods -n kafka -l component=jobmanager -o jsonpath='{.items[0].metadata.name}'
kubectl exec -n kafka $jobmanager -- /opt/flink/bin/flink run -d /opt/flink/flink-kafka-mongo-job-1.0-SNAPSHOT.jar

# 7. Запустити Producer
Write-Host "Starting Producer..." -ForegroundColor Yellow
kubectl scale deployment kafka-producer -n kafka --replicas=1

# Перевірка
Write-Host "`nStack started! Checking status..." -ForegroundColor Green
kubectl get pods -n kafka

Write-Host "`nWaiting 15 seconds for data..." -ForegroundColor Yellow
Start-Sleep -Seconds 15

Write-Host "`nRecent logs:" -ForegroundColor Green
kubectl logs -n kafka -l component=taskmanager --tail=20

Write-Host "`nAccess UIs:" -ForegroundColor Cyan
Write-Host "Kafka UI: kubectl port-forward -n kafka svc/kafka-ui 8080:80" -ForegroundColor White
Write-Host "Flink UI: kubectl port-forward -n kafka svc/flink-jobmanager 8081:8081" -ForegroundColor White