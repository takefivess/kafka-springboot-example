# 대용량 데이터 처리를 위한 Kafka + Spring Boot 예제

Spring Boot와 Apache Kafka를 이용하여 대용량 데이터를 효율적으로 처리하는 예제 프로젝트입니다.

## 프로젝트 개요

이 프로젝트는 다음과 같은 기능을 포함합니다:

- **데이터 생산자(Producer)**: 대량의 주문 데이터를 Kafka 토픽으로 전송
- **데이터 소비자(Consumer)**: Kafka 토픽에서 메시지를 받아 배치 처리
- **REST API**: 데이터 생성 및 통계 조회를 위한 엔드포인트
- **배치 처리**: 효율적인 대용량 데이터 처리를 위한 배치 컨슈머

## 기술 스택

- **Java 17**: 최신 Java 버전
- **Spring Boot 3.2.0**: 스프링 부트 프레임워크
- **Spring Kafka**: Kafka 통합 라이브러리
- **Lombok**: 보일러플레이트 코드 감소
- **Maven**: 빌드 및 의존성 관리

## 프로젝트 구조

```
kafka-springboot-example/
├── src/
│   ├── main/
│   │   ├── java/
│   │   │   └── com/example/
│   │   │       ├── config/
│   │   │       │   ├── KafkaProducerConfig.java
│   │   │       │   └── KafkaConsumerConfig.java
│   │   │       ├── model/
│   │   │       │   └── OrderEvent.java
│   │   │       ├── producer/
│   │   │       │   └── OrderProducer.java
│   │   │       ├── consumer/
│   │   │       │   └── OrderConsumer.java
│   │   │       ├── controller/
│   │   │       │   └── OrderController.java
│   │   │       ├── service/
│   │   │       │   └── OrderService.java
│   │   │       └── KafkaSpringBootApplication.java
│   │   └── resources/
│   │       └── application.properties
│   └── test/
│       └── java/...
├── pom.xml
└── README.md
```

## 설치 및 실행

### 사전 요구사항

- Java 17 이상
- Maven 3.6.0 이상
- Kafka 3.0 이상
- Zookeeper (Kafka에 함께 포함)

### Kafka 설치 및 실행

#### Windows에서:

1. **Kafka 다운로드 및 설치**
   ```bash
   # https://kafka.apache.org/downloads에서 최신 버전 다운로드
   # 압축 해제 후 C:\kafka에 위치시킨다고 가정
   ```

2. **Zookeeper 실행**
   ```cmd
   cd C:\kafka
   .\bin\windows\zookeeper-server-start.bat .\config\zookeeper.properties
   ```

3. **Kafka 서버 실행 (새로운 CMD 창에서)**
   ```cmd
   cd C:\kafka
   .\bin\windows\kafka-server-start.bat .\config\server.properties
   ```

4. **토픽 생성**
   ```cmd
   cd C:\kafka
   .\bin\windows\kafka-topics.bat --create --topic order-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
   ```

#### Mac/Linux에서:

```bash
# Kafka 설치
brew install kafka

# Zookeeper 실행
zookeeper-server-start /usr/local/etc/kafka/zookeeper.properties

# Kafka 서버 실행 (새로운 터미널에서)
kafka-server-start /usr/local/etc/kafka/server.properties

# 토픽 생성
kafka-topics --create --topic order-events --bootstrap-server localhost:9092 --partitions 3 --replication-factor 1
```

### 애플리케이션 실행

```bash
# 프로젝트 디렉토리로 이동
cd kafka-springboot-example

# Maven을 통해 빌드
mvn clean package

# 애플리케이션 실행
mvn spring-boot:run
```

애플리케이션은 `http://localhost:8080`에서 실행됩니다.

## API 엔드포인트

### 1. 주문 생성 (배치)
```
POST /api/orders/batch?count=1000
```

요청: 1000개의 주문을 Kafka로 전송합니다.

응답:
```json
{
    "status": "success",
    "message": "1000개의 주문이 전송되었습니다.",
    "count": 1000,
    "timestamp": "2024-01-22T10:30:00"
}
```

### 2. 주문 생성 (단건)
```
POST /api/orders
```

요청 본문:
```json
{
    "orderId": "ORD-12345",
    "customerId": "CUST-001",
    "productId": "PROD-001",
    "quantity": 5,
    "price": 25000.0
}
```

응답:
```json
{
    "status": "success",
    "message": "주문이 전송되었습니다.",
    "orderId": "ORD-12345"
}
```

### 3. 처리 통계 조회
```
GET /api/orders/statistics
```

응답:
```json
{
    "totalProcessed": 5000,
    "totalAmount": 125000000.0,
    "averageOrderAmount": 25000.0,
    "processingRate": 500,
    "lastUpdated": "2024-01-22T10:35:00"
}
```

### 4. 헬스 체크
```
GET /api/health
```

응답:
```json
{
    "status": "UP",
    "kafka": "CONNECTED",
    "timestamp": "2024-01-22T10:30:00"
}
```

## 주요 구성 요소

### OrderEvent 모델
주문 이벤트를 나타내는 데이터 클래스입니다. 주문번호, 고객ID, 상품ID, 수량, 가격 등의 정보를 포함합니다.

### KafkaProducerConfig
메시지 생산자 설정으로, 메시지 직렬화 및 배치 처리 옵션을 정의합니다.
- 배치 크기: 32KB
- 전송 간격: 10ms

### KafkaConsumerConfig
메시지 소비자 설정으로, 메시지 역직렬화 및 병렬 처리 옵션을 정의합니다.
- 동시 처리 스레드: 10개
- 배치 크기: 500개

### OrderProducer
주문 이벤트를 Kafka 토픽으로 전송합니다. 대용량 데이터 생성을 위한 배치 메서드를 제공합니다.

### OrderConsumer
Kafka 토픽에서 주문 메시지를 받아 처리합니다. 비동기 배치 처리로 효율성을 높입니다.

### OrderService
주문 데이터를 관리하고 통계를 계산하는 비즈니스 로직을 담당합니다.

### OrderController
REST API 엔드포인트를 제공합니다.

## 성능 최적화

### 1. 배치 처리
- 생산자: 메시지를 배치로 묶어 전송하여 네트워크 효율성 증가
- 소비자: 여러 메시지를 한 번에 처리하여 처리량 증가

### 2. 병렬 처리
- Kafka 파티션을 활용한 병렬 소비
- 멀티스레드 배치 리스너로 동시 처리

### 3. 버퍼링
- 소비자 버퍼 크기 최적화
- 압축을 통한 네트워크 트래픽 감소

### 4. 모니터링
- 처리 통계 수집
- 처리 속도 및 성능 메트릭 제공

## 사용 예시

### 예제 1: 10,000개 주문 처리

```bash
# 10,000개의 주문을 생성
curl -X POST http://localhost:8080/api/orders/batch?count=10000

# 통계 확인
curl http://localhost:8080/api/orders/statistics
```

### 예제 2: 개별 주문 전송 및 처리

```bash
# 개별 주문 전송
curl -X POST http://localhost:8080/api/orders \
  -H "Content-Type: application/json" \
  -d '{
    "orderId": "ORD-99999",
    "customerId": "CUST-005",
    "productId": "PROD-003",
    "quantity": 2,
    "price": 50000.0
  }'

# 처리 확인
curl http://localhost:8080/api/orders/statistics
```

## 주의사항

1. **Kafka 서버 연결**: 애플리케이션 실행 전에 Kafka 서버가 반드시 실행 중이어야 합니다.
2. **토픽 생성**: `order-events` 토픽이 미리 생성되어 있어야 합니다.
3. **메모리 설정**: 대용량 데이터 처리 시 JVM 힙 메모리를 충분히 할당해야 합니다.
   ```bash
   export JAVA_OPTS="-Xmx2G -Xms1G"
   ```

## 모니터링 및 로깅

애플리케이션은 다음과 같은 로그 정보를 제공합니다:

```
[주문 생산] 1000개의 주문을 전송했습니다. (소요 시간: 234ms)
[주문 소비] 배치 크기: 500, 처리 시간: 125ms
[통계] 누적 처리: 5000건, 총액: 125,000,000원
```

## 확장 가능성

이 프로젝트는 다음과 같이 확장할 수 있습니다:

1. **데이터베이스 연동**: 처리된 주문을 데이터베이스에 저장
2. **트랜잭션 처리**: 분산 트랜잭션 처리 (Saga 패턴)
3. **모니터링 시스템**: Prometheus, Grafana를 활용한 메트릭 수집
4. **메시지 암호화**: Kafka 보안 설정 추가
5. **에러 처리**: Dead Letter Topic을 활용한 에러 처리

## 라이선스

MIT License

## 저자

takefivess (https://github.com/takefivess)

## 기여

버그 리포트나 개선 사항은 언제든지 환영합니다!

---

**마지막 업데이트**: 2024년 1월 22일
