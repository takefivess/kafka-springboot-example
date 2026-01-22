package com.example.producer;

import com.example.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.Message;
import org.springframework.messaging.support.MessageBuilder;
import org.springframework.stereotype.Component;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;

/**
 * 주문 이벤트 생산자(Producer) 클래스
 * 
 * 주문 데이터를 생성하여 Kafka 토픽으로 전송합니다.
 * 대용량 데이터 처리를 위한 배치 전송 기능을 제공합니다.
 */
@Slf4j
@Component
public class OrderProducer {
    
    // Kafka 토픽 이름
    private static final String TOPIC_NAME = "order-events";
    
    // Kafka 템플릿 - 메시지 전송 도구
    private final KafkaTemplate<String, OrderEvent> kafkaTemplate;
    
    /**
     * 생성자
     * 
     * @param kafkaTemplate Kafka 템플릿
     */
    public OrderProducer(KafkaTemplate<String, OrderEvent> kafkaTemplate) {
        this.kafkaTemplate = kafkaTemplate;
    }
    
    /**
     * 단일 주문을 Kafka로 전송
     * 
     * @param orderEvent 주문 이벤트
     * @return CompletableFuture - 비동기 전송 결과
     */
    public CompletableFuture<Void> sendOrder(OrderEvent orderEvent) {
        // 전송 시간 기록
        orderEvent.setTimestamp(System.currentTimeMillis());
        
        // 메시지 생성
        Message<OrderEvent> message = MessageBuilder
                .withPayload(orderEvent)
                .setHeader(KafkaHeaders.TOPIC, TOPIC_NAME)
                .setHeader(KafkaHeaders.MESSAGE_KEY, orderEvent.getOrderId())
                .build();
        
        // 비동기로 메시지 전송
        CompletableFuture<Void> future = new CompletableFuture<>();
        
        kafkaTemplate.send(message).whenComplete((result, exception) -> {
            if (exception != null) {
                log.error("주문 전송 실패: {}", orderEvent.getOrderId(), exception);
                future.completeExceptionally(exception);
            } else {
                log.debug("주문 전송 성공: {} (토픽: {}, 파티션: {}, 오프셋: {})", 
                        orderEvent.getOrderId(),
                        result.getRecordMetadata().topic(),
                        result.getRecordMetadata().partition(),
                        result.getRecordMetadata().offset());
                future.complete(null);
            }
        });
        
        return future;
    }
    
    /**
     * 대량의 주문을 배치로 전송
     * 
     * 지정된 개수의 주문을 생성하여 Kafka로 전송합니다.
     * 모든 주문이 전송될 때까지 대기합니다.
     * 
     * @param count 생성할 주문 개수
     * @return 전송된 주문의 개수
     */
    public int sendOrderBatch(int count) {
        log.info("배치 주문 전송 시작: {} 개", count);
        
        long startTime = System.currentTimeMillis();
        
        // 모든 비동기 전송 작업을 수집
        CompletableFuture<?>[] futures = new CompletableFuture[count];
        
        for (int i = 0; i < count; i++) {
            // 주문 이벤트 생성
            OrderEvent orderEvent = createDummyOrder(i);
            
            // 주문 전송 (비동기)
            futures[i] = sendOrder(orderEvent);
        }
        
        // 모든 주문이 전송될 때까지 대기
        try {
            CompletableFuture.allOf(futures).join();
        } catch (Exception e) {
            log.error("배치 전송 중 오류 발생", e);
        }
        
        long endTime = System.currentTimeMillis();
        long duration = endTime - startTime;
        
        log.info("배치 주문 전송 완료: {} 개 (소요 시간: {} ms, 초당 처리량: {} 건/초)", 
                count, duration, (int) ((count * 1000.0) / duration));
        
        return count;
    }
    
    /**
     * 더미 주문 데이터 생성
     * 
     * 테스트 또는 데모 용도의 임의의 주문 데이터를 생성합니다.
     * 
     * @param index 주문 인덱스
     * @return 생성된 주문 이벤트
     */
    private OrderEvent createDummyOrder(int index) {
        // 고객 ID 생성 (1000개의 고객 중 임의로 선택)
        String customerId = "CUST-" + String.format("%04d", (index % 1000) + 1);
        
        // 상품 ID 생성 (100개의 상품 중 임의로 선택)
        String productId = "PROD-" + String.format("%03d", (index % 100) + 1);
        
        // 수량 생성 (1~100 사이의 임의의 수)
        int quantity = (index % 100) + 1;
        
        // 가격 생성 (10,000~100,000 사이의 임의의 가격)
        double price = 10000 + (index % 90) * 1000 + (index % 100) * 100;
        
        // 주문 이벤트 생성 및 반환
        return OrderEvent.builder()
                .orderId("ORD-" + UUID.randomUUID().toString())
                .customerId(customerId)
                .productId(productId)
                .quantity(quantity)
                .price(price)
                .timestamp(System.currentTimeMillis())
                .build();
    }
}
