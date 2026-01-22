package com.example.model;

import lombok.AllArgsConstructor;
import lombok.Builder;
import lombok.Data;
import lombok.NoArgsConstructor;

/**
 * 주문 이벤트 모델 클래스
 * 
 * Kafka를 통해 전송되는 주문 데이터를 표현합니다.
 * 주문번호, 고객정보, 상품정보, 가격 등의 정보를 포함합니다.
 */
@Data
@NoArgsConstructor
@AllArgsConstructor
@Builder
public class OrderEvent {
    
    // 주문번호
    private String orderId;
    
    // 고객ID
    private String customerId;
    
    // 상품ID
    private String productId;
    
    // 주문 수량
    private int quantity;
    
    // 상품 가격
    private double price;
    
    // 주문 생성 시간 (밀리초)
    private long timestamp;
    
    /**
     * 주문 총액 계산
     * 
     * @return 주문 총액 (가격 * 수량)
     */
    public double getTotalAmount() {
        return price * quantity;
    }
}
