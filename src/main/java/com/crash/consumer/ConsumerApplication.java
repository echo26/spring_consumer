package com.crash.consumer;

import java.util.List;

import org.apache.kafka.clients.admin.NewTopic;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.context.annotation.Bean;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.config.TopicBuilder;

@SpringBootApplication
public class ConsumerApplication {

	@Value("${kafka.topic}")
	private String topic;

	public static void main(String[] args) {
		SpringApplication.run(ConsumerApplication.class, args);
	}

	@Bean
	public NewTopic logEventsTopic() {
		return TopicBuilder.name("log-events")
				.partitions(3)
				.replicas(1)
				.build();
	}

	@KafkaListener(id = "consumer_1", topics = "${kafka.topic}")
	public void listen(List<String> records) {
		records.forEach(System.out::println);
	}

}
