package com.example;

import org.apache.flink.api.common.eventtime.WatermarkStrategy;
import org.apache.flink.api.common.serialization.SimpleStringSchema;
import org.apache.flink.connector.kafka.source.KafkaSource;
import org.apache.flink.connector.kafka.source.enumerator.initializer.OffsetsInitializer;
import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.functions.source.legacy.SourceFunction;
import com.mongodb.client.MongoClient;
import com.mongodb.client.MongoClients;
import com.mongodb.client.MongoCollection;
import com.mongodb.client.MongoDatabase;
import org.bson.Document;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.JsonNode;

public class KafkaMongoJob {

    public static void main(String[] args) throws Exception {
        final StreamExecutionEnvironment env = StreamExecutionEnvironment.getExecutionEnvironment();
        env.setParallelism(2);
        
        System.out.println("Starting Flink Job: Kafka and MongoDB Sources");
        
        // Kafka Source
        KafkaSource<String> kafkaSource = KafkaSource.<String>builder()
            .setBootstrapServers("my-cluster-kafka-bootstrap.kafka.svc.cluster.local:9092")
            .setTopics("test-topic")
            .setGroupId("flink-consumer-group")
            .setStartingOffsets(OffsetsInitializer.earliest())
            .setValueOnlyDeserializer(new SimpleStringSchema())
            .build();
        
        DataStream<String> kafkaStream = env.fromSource(
            kafkaSource,
            WatermarkStrategy.noWatermarks(),
            "Kafka Source"
        );
        
        kafkaStream
            .map(message -> {
                ObjectMapper mapper = new ObjectMapper();
                JsonNode json = mapper.readTree(message);
                return String.format("[KAFKA] ID: %s, Value: %.2f, Status: %s, Time: %s",
                    json.get("id").asText(),
                    json.get("value").asDouble(),
                    json.get("status").asText(),
                    json.get("timestamp").asText()
                );
            })
            .print();
        
        // MongoDB Source
        DataStream<String> mongoStream = env.addSource(new MongoDBSource());
        
        mongoStream
            .map(doc -> "[MONGODB] " + doc)
            .print();
        
        env.execute("Kafka and MongoDB Streaming Job");
    }
    
    public static class MongoDBSource implements SourceFunction<String> {
        private volatile boolean isRunning = true;
        private ObjectMapper mapper = new ObjectMapper();
        
        @Override
        public void run(SourceContext<String> ctx) throws Exception {
            String mongoUri = "mongodb://my-mongo-mongodb.kafka.svc.cluster.local:27017";
            
            try (MongoClient mongoClient = MongoClients.create(mongoUri)) {
                MongoDatabase database = mongoClient.getDatabase("testdb");
                MongoCollection<Document> collection = database.getCollection("testcollection");
                
                System.out.println("Connected to MongoDB: " + mongoUri);
                
                while (isRunning) {
                    long count = collection.countDocuments();
                    
                    if (count > 0) {
                        for (Document doc : collection.find()) {
                            String json = mapper.writeValueAsString(doc);
                            ctx.collect(json);
                        }
                    } else {
                        ctx.collect("No documents found in MongoDB collection");
                    }
                    
                    Thread.sleep(5000);
                }
            } catch (Exception e) {
                System.err.println("MongoDB Error: " + e.getMessage());
                e.printStackTrace();
            }
        }
        
        @Override
        public void cancel() {
            isRunning = false;
        }
    }
}