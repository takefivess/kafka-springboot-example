package com.example.service;

import com.example.model.OrderEvent;
import lombok.extern.slf4j.Slf4j;
import org.springframework.stereotype.Service;

import java.util.concurrent.atomic.AtomicLong;

/**
 * 주문 비즈니스 로직 서비스 클래스
 * 
 * 주문 데이터를 관리하고 처리 통계를 계산하는 비즈니스 로직을 담당합니다.
 */
@Slf4j
@Service
public class OrderService {
    
    // 처리된 총 주문 개수
    private AtomicLong totalProcessedOrders = new AtomicLong(0);
    
    // 처리된 총 주문액
    private AtomicLong totalOrderAmount = new AtomicLong(0);
    
    // 마지막 처리 시간
    private long lastProcessedTime = 0;
    
    // 처리 시작 시간
    private long processingStartTime = System.currentTimeMillis();
    
    /**
     * 주문 처리
     * 
     * 수신된 주문을 비즈니스 로직에 따라 처리합니다.
     * 여기서는 통계 정보를 업데이트합니다.
     * 
     * @param order 처리할 주문
     */
    public void processOrder(OrderEvent order) {
        try {
            // 주문 처리 로직 (여기서는 통계 업데이트)
            totalProcessedOrders.incrementAndGet();
            totalOrderAmount.addAndGet((long) order.getTotalAmount());
            lastProcessedTime = System.currentTimeMillis();
            
            log.debug("주문 처리 완료: {} (총액: {}원)", order.getOrderId(), order.getTotalAmount());
        } catch (Exception e) {
            log.error("주문 처리 중 오류 발생: {}", order.getOrderId(), e);
        }
    }
    
    /**
     * 처리 통계 조회
     * 
     * 누적 처리된 주문 개수, 총액, 평균 주문액 등을 반환합니다.
     * 
     * @return 처리 통계 맵
     */
    public OrderStatistics getStatistics() {
        long totalOrders = totalProcessedOrders.get();
        long totalAmount = totalOrderAmount.get();
        
        double averageAmount = totalOrders > 0 ? (double) totalAmount / totalOrders : 0;
        
        // 처리 속도 계산 (건/초)
        long elapsedTime = (lastProcessedTime > 0 ? lastProcessedTime : System.currentTimeMillis()) - processingStartTime;
        double processingRate = elapsedTime > 0 ? (totalOrders * 1000.0) / elapsedTime : 0;
        
        return OrderStatistics.builder()
                .totalProcessed(totalOrders)
                .totalAmount(totalAmount)
                .averageOrderAmount(averageAmount)
                .processingRate(processingRate)
                .lastUpdated(System.currentTimeMillis())
                .build();
    }
    
    /**
     * 통계 초기화
     */
    public void resetStatistics() {
        totalProcessedOrders.set(0);
        totalOrderAmount.set(0);
        lastProcessedTime = 0;
        processingStartTime = System.currentTimeMillis();
        log.info("처리 통계가 초기화되었습니다.");
    }
    
    /**
     * 처리 통계 DTO 클래스
     */
    @lombok.Data
    @lombok.Builder
    public static class OrderStatistics {
        private long totalProcessed;      // 처리된 총 주문 개수
        private long totalAmount;          // 처리된 총 주문액
        private double averageOrderAmount; // 평균 주문액
        private double processingRate;     // 초당 처리량 (건/초)
        private long lastUpdated;          // 마지막 업데이트 시간
    }
}
