package me.medev.springkafka.service;

import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.stereotype.Service;

@Service
public class KafkaConsumerService {

    @KafkaListener(topics = "test-topic", groupId = "my-group-id")
    public void consume(String message) {
        System.out.println("Message reçu : " + message);
    }
}

