# Kafka 컨슈머 병렬 처리(Concurrency) 성능 분석 및 최적화


**1. 개요 (Overview)**  
  본 문서는 JPetStore 마이크로서비스 아키텍처에서 Saga 패턴의 보상 트랜잭션(Compensation Event) 처리 효율을
  높이기 위해 수행한 Kafka 컨슈머 병렬화 테스트 결과와 그에 따른 기술적 결론을 담고 있습니다.


  주문 실패 시 발생하는 재고 복구(Rollback) 이벤트는 데이터 정합성을 위해 신속하게 처리되어야 하며, 이를
  위해 카프카의 파티셔닝(Partitioning)과 컨슈머 확장(Concurrency) 전략을 검증하였습니다.


**2. 테스트 환경 및 설계 (Test Design)**


  2.1 테스트 시나리오
   * 대상 서비스: CatalogService (재고 복구 리스너)
   * 데이터 규모: 총 30개의 보상 이벤트 발행
   * 지연 시뮬레이션: 각 이벤트 처리 시 100ms의 인위적 지연(Thread.sleep) 추가
       * 이유: 실제 DB Update 작업 및 네트워크 Latency를 시뮬레이션하여 병렬 처리 효과를 극대화하여 관찰하기
         위함


  2.2 변수 설정  

<img width="613" height="128" alt="스크린샷 2026-03-10 오후 5 34 36" src="https://github.com/user-attachments/assets/7be45fe8-d605-42dc-bc63-c6946b1857e6" />



**3. 테스트 결과 (Execution Results)**


  3.1 정량적 지표 비교  
<img width="675" height="126" alt="스크린샷 2026-03-10 오후 5 34 59" src="https://github.com/user-attachments/assets/66726a23-296e-4d69-8bea-76007e37249c" />  


  3.2 정성적 분석 (Log Analysis)
   * Concurrency=1: 단일 스레드(#0-0-C-1)가 모든 메시지를 순차적으로 처리하며 앞선 작업이 끝날 때까지 다음
     작업을 시작하지 못하는 Blocking 현상 확인.
   * Concurrency=3: 세 개의 독립적인 컨슈머 스레드(#0-0-C-1, #0-1-C-1, #0-2-C-1)가 각 파티션을 점유하여
     동시에(Parallel) 작업을 수행함이 확인됨.

  ---

**4. 핵심 기술적 결론 (Key Takeaways)**


  1. 컨슈머 확장의 핵심은 '파티션'과의 1:1 매칭
  Kafka 컨슈머 스레드는 파티션 단위로 할당됩니다. 따라서 concurrency를 늘리기 전, 반드시 토픽의 파티션
  개수를 그 이상으로 확보해야 실제 병렬 처리가 일어납니다.


  2. I/O 바운드 작업에서 성능 향상 => Mockto로 처리했기 때문에 예상일뿐 직접 검증한 내용 아님.   
  재고 업데이트와 같은 DB 작업은 CPU 연산보다 I/O 대기 시간이 깁니다. 컨슈머 스레드를 늘리면 한 스레드가 DB
  응답을 기다리는(Blocking) 동안 다른 스레드가 다음 메시지를 처리할 수 있어, 전체 처리량(Throughput)이
  선형적으로 증가합니다.


  3. 처리 순서 보장을 위한 Partitioning 전략  
  병렬 처리를 도입하더라도 동일한 아이템(itemId)에 대한 이벤트 순서는 보장되어야 합니다.
   * 해결책: 메시지 발행 시 itemId를 Message Key로 사용하여, 동일 아이템은 항상 동일한 파티션(동일한 컨슈머
     스레드)으로 가도록 설계해야 합니다.

  ---

  5. 향후 운영 가이드 (Operation Best Practices)


   1. 무분별한 확장 지양: 컨슈머 스레드 수는 [서버 CPU 코어 수], [DB Connection Pool 크기], [Topic 파티션
      수] 이 세 가지 요소의 최소값 근처에서 최적화해야 합니다.
   2. 모니터링 포인트: 운영 중 Consumer Lag이 지속적으로 발생한다면, 단순히 서버 사양을 높이기보다 파티션과
      concurrency 설정을 먼저 검토하십시오.
   3. 멱등성(Idempotency) 확보: 병렬 환경에서는 네트워크 재시도 등으로 인해 동일 이벤트가 중복 전달될
      가능성이 미세하게 증가하므로, 서비스 레이어에서의 멱등성 처리가 병행되어야 합니다.