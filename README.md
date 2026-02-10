# Kafka-Flink-MongoDB Streaming Pipeline

![Kafka](https://img.shields.io/badge/Kafka-4.1.1-231F20?logo=apache-kafka)
![Flink](https://img.shields.io/badge/Flink-2.1.0-E6526F?logo=apache-flink)
![MongoDB](https://img.shields.io/badge/MongoDB-5.3.0-47A248?logo=mongodb)
![Kubernetes](https://img.shields.io/badge/Kubernetes-1.34.1-326CE5?logo=kubernetes)
![License](https://img.shields.io/badge/license-MIT-blue.svg)

Real-time data streaming pipeline using Apache Kafka, Apache Flink, and MongoDB deployed on Kubernetes. This project demonstrates dual data sources integration, stream processing, and modern cloud-native architecture.

## 🎯 Project Overview

This project implements a complete streaming data pipeline that:
- Generates real-time data using a Python producer
- Streams data through Apache Kafka (KRaft mode)
- Processes streams with Apache Flink 2.1
- Integrates two data sources (Kafka + MongoDB)
- Provides monitoring through web-based UIs
- Runs entirely on Kubernetes using Helm and Strimzi

## 📊 Architecture

\\\
┌─────────────┐      ┌──────────┐      ┌──────────────┐      ┌─────────┐
│   Python    │─────▶│  Kafka   │─────▶│  Flink Job   │─────▶│ Console │
│  Producer   │      │  Broker  │      │ (Processing) │      │ Output  │
└─────────────┘      └──────────┘      └──────┬───────┘      └─────────┘
                                              │
                                              │
                                              ▼
                                        ┌──────────┐
                                        │ MongoDB  │
                                        │ (Source) │
                                        └──────────┘
\\\

## 🚀 Features

- **Kafka 4.1.1 in KRaft mode** - No ZooKeeper dependency
- **Apache Flink 2.1** - Latest streaming processing engine
- **Dual data sources** - Kafka topic + MongoDB collection
- **Kubernetes-native** - Deployed using Helm charts and Strimzi operator
- **Auto-scaling ready** - Configurable replicas for all components
- **Web UIs** - Kafka UI and Flink Dashboard for monitoring
- **Dockerized** - All components containerized

## 🛠️ Technology Stack

| Component | Version | Purpose |
|-----------|---------|---------|
| Apache Kafka | 4.1.1 | Message broker |
| Apache Flink | 2.1.0 | Stream processing |
| MongoDB | 5.3.0 | Database source |
| Kubernetes | 1.34.1 | Container orchestration |
| Strimzi | 0.46.0+ | Kafka operator |
| Helm | 4.1.0 | Package manager |
| Docker Desktop | Latest | Development environment |
| Java | 11 | Flink runtime |
| Maven | 3.9.12 | Build tool |
| Python | 3.x | Data generator |

## 📁 Project Structure

\\\
kafka-flink-project/
├── kafka-cluster.yaml          # Kafka CR definition
├── kafka-nodepool.yaml         # Kafka node pool config
├── kafka-topic.yaml            # Topic definition
├── flink-chart/                # Flink Helm chart
│   ├── Chart.yaml
│   ├── values.yaml
│   └── templates/
│       ├── configmap.yaml
│       ├── jobmanager-deployment.yaml
│       ├── jobmanager-service.yaml
│       └── taskmanager-deployment.yaml
├── flink-job/                  # Flink application
│   ├── pom.xml
│   └── src/main/java/com/example/
│       └── KafkaMongoJob.java
├── python-producer/            # Data generator
│   ├── producer.py
│   ├── Dockerfile
│   └── requirements.txt
├── producer-chart/             # Producer Helm chart
│   ├── Chart.yaml
│   ├── values.yaml
│   └── templates/
│       └── deployment.yaml
├── scripts/
│   ├── start-demo.ps1         # Quick start script
│   └── stop-demo.ps1          # Quick stop script
└── README.md
\\\

## 🎬 Quick Start

### Prerequisites

- Docker Desktop with Kubernetes enabled
- kubectl v1.34.1+
- Helm v4.1.0+
- Java 11+
- Maven 3.9+
- 16 GB RAM (8 GB allocated to Docker)

### Installation

1. **Clone the repository**
\\\ash
git clone https://github.com/YOUR_USERNAME/kafka-flink-mongodb-pipeline.git
cd kafka-flink-mongodb-pipeline
\\\

2. **Create Kubernetes namespace**
\\\ash
kubectl create namespace kafka
\\\

3. **Install Strimzi Operator**
\\\ash
kubectl create -f 'https://strimzi.io/install/latest?namespace=kafka' -n kafka
kubectl wait --for=condition=Ready pod -l name=strimzi-cluster-operator -n kafka --timeout=300s
\\\

4. **Deploy Kafka cluster**
\\\ash
kubectl apply -f kafka-nodepool.yaml -n kafka
kubectl apply -f kafka-cluster.yaml -n kafka
kubectl wait kafka/my-cluster --for=condition=Ready --timeout=300s -n kafka
kubectl apply -f kafka-topic.yaml -n kafka
\\\

5. **Install supporting services**
\\\ash
# Kafka UI
helm repo add kafka-ui https://provectus.github.io/kafka-ui-charts
helm install kafka-ui kafka-ui/kafka-ui -n kafka \\
  --set envs.config.KAFKA_CLUSTERS_0_NAME=my-cluster \\
  --set envs.config.KAFKA_CLUSTERS_0_BOOTSTRAPSERVERS=my-cluster-kafka-bootstrap:9092

# MongoDB
helm repo add bitnami https://charts.bitnami.com/bitnami
helm install my-mongo bitnami/mongodb -n kafka \\
  --set auth.enabled=false \\
  --set resources.requests.memory=512Mi \\
  --set resources.limits.memory=1Gi
\\\

6. **Deploy Flink**
\\\ash
cd flink-chart
helm install my-flink . -n kafka
kubectl wait --for=condition=Ready pod -l component=jobmanager -n kafka --timeout=180s
cd ..
\\\

7. **Build and deploy Flink job**
\\\ash
cd flink-job
mvn clean package
JOBMANAGER=\
kubectl cp target/flink-kafka-mongo-job-1.0-SNAPSHOT.jar kafka/\:/opt/flink/
kubectl exec -n kafka \ -- /opt/flink/bin/flink run -d /opt/flink/flink-kafka-mongo-job-1.0-SNAPSHOT.jar
cd ..
\\\

8. **Deploy data producer**
\\\ash
cd python-producer
docker build -t kafka-producer:latest .
cd ../producer-chart
helm install kafka-producer . -n kafka
cd ..
\\\

### Using Quick Start Scripts (PowerShell)

**Start the pipeline:**
\\\powershell
.\scripts\start-demo.ps1
\\\

**Stop the pipeline:**
\\\powershell
.\scripts\stop-demo.ps1
\\\

## 📊 Monitoring

### Access UIs

**Kafka UI:**
\\\ash
kubectl port-forward -n kafka svc/kafka-ui 8080:80
# Open http://localhost:8080
\\\

**Flink Dashboard:**
\\\ash
kubectl port-forward -n kafka svc/flink-jobmanager 8081:8081
# Open http://localhost:8081
\\\

### View Logs

**Flink processing logs:**
\\\ash
kubectl logs -n kafka -l component=taskmanager --tail=50 -f
\\\

**Producer logs:**
\\\ash
kubectl logs -n kafka -l app=kafka-producer --tail=50 -f
\\\

## 🔧 Configuration

### Modify Kafka settings

Edit \kafka-cluster.yaml\:
\\\yaml
spec:
  kafka:
    version: 4.1.1
    config:
      default.replication.factor: 1
      min.insync.replicas: 1
\\\

### Adjust Flink resources

Edit \link-chart/values.yaml\:
\\\yaml
jobmanager:
  replicas: 1
  flinkMemory: "2g"
  
taskmanager:
  replicas: 1
  flinkMemory: "2g"
  numberOfTaskSlots: 2
\\\

### Scale components

\\\ash
# Scale TaskManagers
kubectl scale deployment flink-taskmanager -n kafka --replicas=3

# Scale Producer
kubectl scale deployment kafka-producer -n kafka --replicas=2
\\\

## 🐛 Troubleshooting

### Kafka broker in CrashLoopBackOff

**Issue:** Invalid cluster.id error  
**Solution:** Delete PVC and recreate:
\\\ash
kubectl delete pvc data-0-my-cluster-broker-0 -n kafka
kubectl delete kafka my-cluster -n kafka
kubectl delete kafkanodepool broker -n kafka
# Redeploy Kafka
\\\

### Flink job not starting

**Check logs:**
\\\ash
kubectl logs -n kafka -l component=jobmanager
\\\

**Common issue:** JAR not found - copy it again

### Producer not generating data

\\\ash
kubectl get pods -n kafka -l app=kafka-producer
kubectl logs -n kafka -l app=kafka-producer --tail=20
\\\

## 🎓 Learning Outcomes

This project demonstrates:
- ✅ Kubernetes deployment and orchestration
- ✅ Streaming data architectures
- ✅ Apache Kafka in KRaft mode (no ZooKeeper)
- ✅ Apache Flink stream processing
- ✅ Dual data source integration
- ✅ Helm chart development
- ✅ Docker containerization
- ✅ Strimzi Kafka operator usage
- ✅ DevOps best practices

## 📈 Future Enhancements

- [ ] Add Kafka Connect for CDC from MongoDB
- [ ] Implement Flink state backends (RocksDB)
- [ ] Add Prometheus + Grafana monitoring
- [ ] Implement exactly-once semantics
- [ ] Add data validation and schema registry
- [ ] Deploy to cloud (EKS/GKE/AKS)
- [ ] Add CI/CD pipeline
- [ ] Implement autoscaling with HPA

## 📝 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 👤 Author

**Oleksandr Golubchyk**
- GitHub: GOS81 (https://github.com/GOS81)
- LinkedIn: Oleksandr Golubchyk (https://www.linkedin.com/in/oleksandrgolubchyk/)

## 🙏 Acknowledgments

- Strimzi community for Kafka operator
- Apache Flink team
- Bitnami for MongoDB Helm charts
- Provectus for Kafka UI

---

⭐ Star this repo if you find it useful!
