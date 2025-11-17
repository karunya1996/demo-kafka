package com.example.demo;

import org.apache.kafka.clients.producer.*;

import java.util.Properties;

public class SimpleProducer {
	    public static void main(String[] args) {
	        // 1. Configure producer properties
	        Properties props = new Properties();
	        props.put("bootstrap.servers", "localhost:9092");
	        props.put("key.serializer", "org.apache.kafka.common.serialization.StringSerializer");
	        props.put("value.serializer", "org.apache.kafka.common.serialization.StringSerializer");

	        // 2. Create producer
	        Producer<String, String> producer = new KafkaProducer<>(props);

	        // --- BASIC PRODUCER ---
	        ProducerRecord<String, String> basicRecord =
	                new ProducerRecord<>("my-topic", "Hello Kafka Basic!");
	        producer.send(basicRecord);

	        // --- PRODUCER WITH CALLBACK ---
	        ProducerRecord<String, String> callbackRecord =
	                new ProducerRecord<>("my-topic", "Hello Kafka with Callback!");
	        producer.send(callbackRecord, (metadata, exception) -> {
	            if (exception == null) {
	                System.out.printf("Message sent successfully to partition %d with offset %d%n",
	                        metadata.partition(), metadata.offset());
	            } else {
	                exception.printStackTrace();
	            }
	        });

	        // --- PRODUCER WITH KEYS ---
	        ProducerRecord<String, String> keyedRecord =
	                new ProducerRecord<>("my-topic", "myKey", "Hello Kafka with Key!");
	        producer.send(keyedRecord);

	        // 3. Close producer
	        producer.close();
	    }
	}


