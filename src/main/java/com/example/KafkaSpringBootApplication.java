package com.example;

import org.springframework.boot.SpringApplication;
import org.springframework.boot.autoconfigure.SpringBootApplication;
import org.springframework.kafka.annotation.EnableKafka;

/**
 * Spring Boot 애플리케이션 진입점
 * 
 * Kafka와 Spring Boot를 이용한 대용량 데이터 처리 애플리케이션입니다.
 */
@SpringBootApplication
@EnableKafka
public class KafkaSpringBootApplication {
    
    /**
     * 애플리케이션 메인 메서드
     * 
     * @param args 명령어 인자
     */
    public static void main(String[] args) {
        SpringApplication.run(KafkaSpringBootApplication.class, args);
    }
}
