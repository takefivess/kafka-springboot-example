package com.example.controller;

import com.example.model.OrderEvent;
import com.example.producer.OrderProducer;
import com.example.service.OrderService;
import lombok.Data;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.*;

import java.util.HashMap;
import java.util.Map;

/**
 * 주문 관리 REST API 컨트롤러
 * 
 * 주문 생성, 조회, 통계 조회 등의 REST API 엔드포인트를 제공합니다.
 */
@Slf4j
@RestController
@RequestMapping("/api/orders")
public class OrderController {
    
    // 주문 생산자
    private final OrderProducer orderProducer;
    
    // 주문 서비스
    private final OrderService orderService;
    
    /**
     * 생성자
     * 
     * @param orderProducer 주문 생산자
     * @param orderService 주문 서비스
     */
    public OrderController(OrderProducer orderProducer, OrderService orderService) {
        this.orderProducer = orderProducer;
        this.orderService = orderService;
    }
    
    /**
     * 단일 주문 생성
     * 
     * POST /api/orders
     * 
     * @param orderEvent 주문 정보
     * @return 처리 결과
     */
    @PostMapping
    public ResponseEntity<Map<String, Object>> createOrder(@RequestBody OrderEvent orderEvent) {
        try {
            // 생산자를 통해 Kafka로 주문 전송
            orderProducer.sendOrder(orderEvent).join();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "주문이 전송되었습니다.");
            response.put("orderId", orderEvent.getOrderId());
            response.put("timestamp", System.currentTimeMillis());
            
            log.info("단일 주문 생성 성공: {}", orderEvent.getOrderId());
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("단일 주문 생성 실패", e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "주문 생성 중 오류가 발생했습니다.");
            errorResponse.put("error", e.getMessage());
            errorResponse.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * 배치 주문 생성
     * 
     * POST /api/orders/batch?count=1000
     * 
     * 지정된 개수의 주문을 대량으로 생성합니다.
     * 테스트 및 성능 검증 용도로 사용됩니다.
     * 
     * @param count 생성할 주문 개수 (기본값: 1000)
     * @return 처리 결과
     */
    @PostMapping("/batch")
    public ResponseEntity<Map<String, Object>> createOrderBatch(
            @RequestParam(value = "count", defaultValue = "1000") int count) {
        try {
            // count 값 검증 (최대 100,000건)
            if (count <= 0 || count > 100000) {
                Map<String, Object> errorResponse = new HashMap<>();
                errorResponse.put("status", "error");
                errorResponse.put("message", "주문 개수는 1개 이상 100,000개 이하여야 합니다.");
                errorResponse.put("requestedCount", count);
                errorResponse.put("timestamp", System.currentTimeMillis());
                
                return ResponseEntity.status(HttpStatus.BAD_REQUEST).body(errorResponse);
            }
            
            log.info("배치 주문 생성 시작: {} 개", count);
            
            // 생산자를 통해 배치로 Kafka에 주문 전송
            int sentCount = orderProducer.sendOrderBatch(count);
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", String.format("%d개의 주문이 전송되었습니다.", sentCount));
            response.put("count", sentCount);
            response.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("배치 주문 생성 실패", e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "배치 주문 생성 중 오류가 발생했습니다.");
            errorResponse.put("error", e.getMessage());
            errorResponse.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * 처리 통계 조회
     * 
     * GET /api/orders/statistics
     * 
     * 누적 처리된 주문 개수, 총액, 평균액, 처리 속도 등의 통계를 조회합니다.
     * 
     * @return 통계 정보
     */
    @GetMapping("/statistics")
    public ResponseEntity<Map<String, Object>> getStatistics() {
        try {
            // 서비스에서 통계 조회
            OrderService.OrderStatistics stats = orderService.getStatistics();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("totalProcessed", stats.getTotalProcessed());
            response.put("totalAmount", stats.getTotalAmount());
            response.put("averageOrderAmount", String.format("%.2f", stats.getAverageOrderAmount()));
            response.put("processingRate", String.format("%.2f", stats.getProcessingRate()));
            response.put("unit", "건/초");
            response.put("lastUpdated", stats.getLastUpdated());
            response.put("timestamp", System.currentTimeMillis());
            
            log.debug("처리 통계 조회: 총 {}건, 총액 {}원", 
                    stats.getTotalProcessed(), stats.getTotalAmount());
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("통계 조회 실패", e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "통계 조회 중 오류가 발생했습니다.");
            errorResponse.put("error", e.getMessage());
            errorResponse.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * 통계 초기화
     * 
     * POST /api/orders/statistics/reset
     * 
     * 누적된 통계 정보를 초기화합니다.
     * 
     * @return 처리 결과
     */
    @PostMapping("/statistics/reset")
    public ResponseEntity<Map<String, Object>> resetStatistics() {
        try {
            // 서비스에서 통계 초기화
            orderService.resetStatistics();
            
            Map<String, Object> response = new HashMap<>();
            response.put("status", "success");
            response.put("message", "통계가 초기화되었습니다.");
            response.put("timestamp", System.currentTimeMillis());
            
            log.info("처리 통계 초기화");
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            log.error("통계 초기화 실패", e);
            
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "error");
            errorResponse.put("message", "통계 초기화 중 오류가 발생했습니다.");
            errorResponse.put("error", e.getMessage());
            errorResponse.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.status(HttpStatus.INTERNAL_SERVER_ERROR).body(errorResponse);
        }
    }
    
    /**
     * 헬스 체크
     * 
     * GET /api/health
     * 
     * 애플리케이션 상태를 확인합니다.
     * 
     * @return 상태 정보
     */
    @GetMapping("/health")
    public ResponseEntity<Map<String, Object>> healthCheck() {
        try {
            Map<String, Object> response = new HashMap<>();
            response.put("status", "UP");
            response.put("kafka", "CONNECTED");
            response.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.ok(response);
        } catch (Exception e) {
            Map<String, Object> errorResponse = new HashMap<>();
            errorResponse.put("status", "DOWN");
            errorResponse.put("kafka", "DISCONNECTED");
            errorResponse.put("error", e.getMessage());
            errorResponse.put("timestamp", System.currentTimeMillis());
            
            return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE).body(errorResponse);
        }
    }
}
