package com.example.demo;

import org.apache.kafka.clients.consumer.*;
import org.apache.kafka.common.errors.WakeupException;

import java.time.Duration;
import java.util.Collections;
import java.util.Properties;

public class SimpleConsumer {
    public static void main(String[] args) {
        // 1. Configure consumer properties
        Properties props = new Properties();
        props.put("bootstrap.servers", "localhost:9092");
        props.put("group.id", "my-group"); // consumer group ID
        props.put("key.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");
        props.put("value.deserializer", "org.apache.kafka.common.serialization.StringDeserializer");

        // --- AUTO OFFSET COMMIT BEHAVIOR ---
        props.put("enable.auto.commit", "true"); // auto commit offsets
        props.put("auto.commit.interval.ms", "1000"); // commit every second

        // --- INCREMENTAL COOPERATIVE REBALANCE ---
        props.put("partition.assignment.strategy",
                  "org.apache.kafka.clients.consumer.CooperativeStickyAssignor");

        // --- STATIC GROUP MEMBERSHIP ---
        // Uncomment if you want static membership (avoids full rebalance when restarting same consumer)
        // props.put("group.instance.id", "consumer-1");

        KafkaConsumer<String, String> consumer = new KafkaConsumer<>(props);

        // 2. Subscribe to topic(s)
        consumer.subscribe(Collections.singletonList("my-topic"));

        // 3. Graceful shutdown hook
        Runtime.getRuntime().addShutdownHook(new Thread(() -> {
            System.out.println("Shutdown triggered, waking up consumer...");
            consumer.wakeup(); // causes WakeupException in poll loop
        }));

        try {
            // 4. Poll loop
            while (true) {
                ConsumerRecords<String, String> records = consumer.poll(Duration.ofMillis(100));
                for (ConsumerRecord<String, String> record : records) {
                    System.out.printf("Consumed message: key=%s, value=%s, partition=%d, offset=%d%n",
                            record.key(), record.value(), record.partition(), record.offset());
                }
            }
        } catch (WakeupException e) {
            // Ignore, triggered by shutdown
            System.out.println("Consumer wakeup received, shutting down...");
        } finally {
            consumer.close(); // ensures offsets are committed and resources released
            System.out.println("Consumer closed gracefully.");
        }
    }
}

