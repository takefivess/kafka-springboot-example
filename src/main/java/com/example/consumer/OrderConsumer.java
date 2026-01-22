package com.example.consumer;

import com.example.model.OrderEvent;
import com.example.service.OrderService;
import lombok.extern.slf4j.Slf4j;
import org.springframework.kafka.annotation.KafkaListener;
import org.springframework.kafka.rebalance.ConsumerAwareRebalanceListener;
import org.springframework.kafka.support.Acknowledgment;
import org.springframework.kafka.support.KafkaHeaders;
import org.springframework.messaging.handler.annotation.Header;
import org.springframework.messaging.handler.annotation.Payload;
import org.springframework.stereotype.Component;

import java.util.List;

/**
 * 주문 이벤트 소비자(Consumer) 클래스
 * 
 * Kafka 토픽에서 주문 메시지를 받아 처리합니다.
 * 배치 처리로 여러 메시지를 한 번에 처리하여 성능을 최적화합니다.
 */
@Slf4j
@Component
public class OrderConsumer {
    
    // 주문 서비스
    private final OrderService orderService;
    
    /**
     * 생성자
     * 
     * @param orderService 주문 서비스
     */
    public OrderConsumer(OrderService orderService) {
        this.orderService = orderService;
    }
    
    /**
     * 배치로 주문 메시지 수신 및 처리
     * 
     * Kafka 토픽 "order-events"에서 메시지를 받아 배치 단위로 처리합니다.
     * 
     * @param orders 수신한 주문 리스트
     * @param partition 파티션 번호
     * @param acknowledgment 메시지 수신 확인 객체
     */
    @KafkaListener(
            topics = "order-events",
            groupId = "order-consumer-group",
            containerFactory = "kafkaListenerContainerFactory"
    )
    public void listenBatch(
            @Payload List<OrderEvent> orders,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            Acknowledgment acknowledgment) {
        
        long startTime = System.currentTimeMillis();
        
        try {
            log.info("배치 처리 시작: {} 개의 주문 수신 (파티션: {})", orders.size(), partition);
            
            // 각 주문을 순회하며 처리
            for (OrderEvent order : orders) {
                try {
                    // 주문 처리
                    orderService.processOrder(order);
                } catch (Exception e) {
                    log.error("개별 주문 처리 실패: {}", order.getOrderId(), e);
                }
            }
            
            // 모든 주문이 성공적으로 처리되었으므로 메시지를 커밋
            if (acknowledgment != null) {
                acknowledgment.acknowledge();
                log.debug("배치 메시지 커밋 완료 (파티션: {})", partition);
            }
            
            long endTime = System.currentTimeMillis();
            long duration = endTime - startTime;
            
            log.info("배치 처리 완료: {} 개 (소요 시간: {} ms, 처리량: {} 건/초)", 
                    orders.size(), 
                    duration, 
                    (int) ((orders.size() * 1000.0) / duration));
            
        } catch (Exception e) {
            log.error("배치 처리 중 심각한 오류 발생", e);
            // 오류 발생 시 메시지를 커밋하지 않음 (재처리됨)
        }
    }
    
    /**
     * 개별 주문 메시지 수신 및 처리
     * 
     * 배치 처리 미사용 시 개별 메시지 처리 용도로 사용할 수 있습니다.
     * (현재 설정에서는 배치 처리만 사용 중)
     * 
     * @param order 수신한 주문
     * @param partition 파티션 번호
     * @param offset 오프셋
     */
    public void listenSingle(
            @Payload OrderEvent order,
            @Header(KafkaHeaders.RECEIVED_PARTITION_ID) int partition,
            @Header(KafkaHeaders.OFFSET) long offset) {
        
        try {
            log.debug("개별 주문 수신: {} (파티션: {}, 오프셋: {})", 
                    order.getOrderId(), partition, offset);
            
            // 주문 처리
            orderService.processOrder(order);
            
            log.debug("개별 주문 처리 완료: {}", order.getOrderId());
            
        } catch (Exception e) {
            log.error("개별 주문 처리 실패: {}", order.getOrderId(), e);
        }
    }
}
