package com.example.config;

import com.example.model.OrderEvent;
import org.apache.kafka.clients.consumer.ConsumerConfig;
import org.apache.kafka.common.serialization.StringDeserializer;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.context.annotation.Bean;
import org.springframework.context.annotation.Configuration;
import org.springframework.kafka.annotation.EnableKafka;
import org.springframework.kafka.config.ConcurrentKafkaListenerContainerFactory;
import org.springframework.kafka.core.ConsumerFactory;
import org.springframework.kafka.core.DefaultKafkaConsumerFactory;
import org.springframework.kafka.listener.ContainerProperties;
import org.springframework.kafka.support.serializer.JsonDeserializer;

import java.util.HashMap;
import java.util.Map;

/**
 * Kafka 소비자(Consumer) 설정 클래스
 * 
 * Kafka 토픽에서 메시지를 받기 위한 소비자를 설정합니다.
 * - 직렬화: JSON
 * - 동시 처리 스레드: 10개
 * - 배치 크기: 500개
 * - 오토 커밋: 비활성화 (수동 커밋 사용)
 */
@Configuration
@EnableKafka
public class KafkaConsumerConfig {
    
    // Kafka 부트스트랩 서버 주소
    @Value("${spring.kafka.bootstrap-servers:localhost:9092}")
    private String bootstrapServers;
    
    // Kafka 컨슈머 그룹 ID
    @Value("${spring.kafka.consumer.group-id:order-consumer-group}")
    private String groupId;
    
    /**
     * Kafka 소비자 팩토리 설정
     * 
     * 메시지 역직렬화 및 병렬 처리 옵션을 구성합니다.
     * 
     * @return ConsumerFactory - Kafka 소비자를 생성하기 위한 팩토리
     */
    @Bean
    public ConsumerFactory<String, OrderEvent> consumerFactory() {
        Map<String, Object> configProps = new HashMap<>();
        
        // 부트스트랩 서버 설정
        configProps.put(ConsumerConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrapServers);
        
        // 컨슈머 그룹 ID 설정
        configProps.put(ConsumerConfig.GROUP_ID_CONFIG, groupId);
        
        // 키 역직렬화 - 문자열 사용
        configProps.put(ConsumerConfig.KEY_DESERIALIZER_CLASS_CONFIG, StringDeserializer.class);
        
        // 값 역직렬화 - JSON 형식 사용
        configProps.put(ConsumerConfig.VALUE_DESERIALIZER_CLASS_CONFIG, JsonDeserializer.class);
        
        // JSON 역직렬화 시 신뢰할 수 있는 패키지 설정
        configProps.put(JsonDeserializer.TRUSTED_PACKAGES, "*");
        
        // 오토 커밋 비활성화 (수동 커밋 사용으로 처리 보장)
        configProps.put(ConsumerConfig.ENABLE_AUTO_COMMIT_CONFIG, false);
        
        // 오토 커밋 간격 (오토 커밋 활성화 시)
        configProps.put(ConsumerConfig.AUTO_COMMIT_INTERVAL_MS_CONFIG, 1000);
        
        // 세션 타임아웃 (30초) - 이 시간 동안 heartbeat가 없으면 리밸런싱 발생
        configProps.put(ConsumerConfig.SESSION_TIMEOUT_MS_CONFIG, 30000);
        
        // 하트비트 간격 (10초)
        configProps.put(ConsumerConfig.HEARTBEAT_INTERVAL_MS_CONFIG, 10000);
        
        // 최대 폴 간격 (300초)
        configProps.put(ConsumerConfig.MAX_POLL_INTERVAL_MS_CONFIG, 300000);
        
        // 한 번에 가져올 최대 레코드 수
        configProps.put(ConsumerConfig.MAX_POLL_RECORDS_CONFIG, 500);
        
        // 최대 파티션 페치 크기 (1MB)
        configProps.put(ConsumerConfig.MAX_PARTITION_FETCH_BYTES_CONFIG, 1048576);
        
        // 오프셋 초기화 정책 - earliest: 가장 처음부터, latest: 가장 최근부터
        configProps.put(ConsumerConfig.AUTO_OFFSET_RESET_CONFIG, "earliest");
        
        return new DefaultKafkaConsumerFactory<>(configProps);
    }
    
    /**
     * ConcurrentKafkaListenerContainerFactory 빈 생성
     * 
     * 다중 스레드로 병렬로 메시지를 처리하기 위한 팩토리입니다.
     * 각 Kafka 리스너에서 @KafkaListener 애노테이션을 통해 메시지를 수신합니다.
     * 
     * @param consumerFactory 소비자 팩토리
     * @return ConcurrentKafkaListenerContainerFactory - 병렬 처리 컨테이너 팩토리
     */
    @Bean
    public ConcurrentKafkaListenerContainerFactory<String, OrderEvent> kafkaListenerContainerFactory(
            ConsumerFactory<String, OrderEvent> consumerFactory) {
        ConcurrentKafkaListenerContainerFactory<String, OrderEvent> factory =
                new ConcurrentKafkaListenerContainerFactory<>();
        
        // 소비자 팩토리 설정
        factory.setConsumerFactory(consumerFactory);
        
        // 동시 처리 스레드 수 - 10개의 스레드로 병렬 처리
        factory.setConcurrency(10);
        
        // 배치 리스너 활성화 - 여러 메시지를 한 번에 처리
        factory.setBatchListener(true);
        
        // 수동 커밋 설정 - 메시지 처리 후 명시적으로 커밋
        factory.getContainerProperties().setAckMode(ContainerProperties.AckMode.MANUAL);
        
        // 에러 핸들러 설정
        factory.setCommonErrorHandler(new org.springframework.kafka.listener.DefaultErrorHandler());
        
        return factory;
    }
}
