package com.example.config;

import com.example.model.OrderEvent;
import org.apache.kafka.clients.producer.ProducerConfig;
import org.apache.kafka.common.serialization.StringSerializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.core.DefaultKafkaProducerFactory;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.core.ProducerFactory;
import org.springframework.kafka.support.serializer.JsonSerializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka 생산자(Producer) 설정 클래스
 * 
 * 메시지를 Kafka 토픽으로 전송하기 위한 생산자를 설정합니다.
 * - 직렬화 방식: JSON
 * - 배치 크기: 32KB
 * - 전송 간격: 10ms
 * - 압축: snappy
 */
@Configuration
@EnableKafka
public class KafkaProducerConfig {
    
    // Kafka 부트스트랩 서버 주소
    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;
    
    /**
     * Kafka 생산자 팩토리 설정
     * 
     * 메시지 직렬화 및 배치 처리 옵션을 구성합니다.
     * 
     * @return ProducerFactory - Kafka 생산자를 생성하기 위한 팩토리
     */
    @Bean
    public ProducerFactory<String, OrderEvent> producerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // 부트스트랩 서버 설정
        configProps.put(ProducerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // 키 직렬화 - 문자열 사용
        configProps.put(ProducerConfig.KEY_SERIALIZER_CLASS_CONFIG, StringSerializer.class);
        
        // 값 직렬화 - JSON 형식 사용
        configProps.put(ProducerConfig.VALUE_SERIALIZER_CLASS_CONFIG, JsonSerializer.class);
        
        // 배치 크기 설정 (32KB) - 한 번에 전송할 메시지 크기
        configProps.put(ProducerConfig.BATCH_SIZE_CONFIG, 32768);
        
        // 전송 간격 설정 (10ms) - 배치가 완전하지 않아도 10ms 후 전송
        configProps.put(ProducerConfig.LINGER_MS_CONFIG, 10);
        
        // 압축 알고리즘 - 네트워크 트래픽 감소를 위해 snappy 압축 사용
        configProps.put(ProducerConfig.COMPRESSION_TYPE_CONFIG, "snappy");
        
        // 재시도 설정
        configProps.put(ProducerConfig.RETRIES_CONFIG, 3);
        
        // 타임아웃 설정 (30초)
        configProps.put(ProducerConfig.REQUEST_TIMEOUT_MS_CONFIG, 30000);
        
        return new DefaultKafkaProducerFactory<>(configProps);
    }
    
    /**
     * KafkaTemplate 빈 생성
     * 
     * 애플리케이션에서 메시지를 전송하기 위해 사용하는 템플릿입니다.
     * 
     * @param producerFactory 생산자 팩토리
     * @return KafkaTemplate - 메시지 전송 도구
     */
    @Bean
    public KafkaTemplate<String, OrderEvent> kafkaTemplate(ProducerFactory<String, OrderEvent> producerFactory) {
        return new KafkaTemplate<>(producerFactory);
    }
}
