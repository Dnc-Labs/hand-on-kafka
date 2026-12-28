# Lộ trình học Kafka & Microservices (Banking/Wallet)

> Mục tiêu: từ Java developer 3 năm → senior, nắm vững **Kafka** và **event-driven microservices**
> qua một hệ thống Banking/Wallet production-grade.

Ký hiệu trạng thái: ⬜ chưa học · 🟡 đang học · ✅ xong

---

## MODULE 0 — Nền tảng Microservices (lý thuyết)
- ✅ 0.1 Monolith vs Microservices: định nghĩa, động cơ, trade-offs
- ✅ 0.2 Giao tiếp giữa service: synchronous (REST/gRPC) vs asynchronous (messaging)
- ✅ 0.3 Vì sao cần message broker — Kafka đứng ở đâu trong bức tranh
- ✅ 0.4 Bài toán nhất quán dữ liệu phân tán: distributed transaction, CAP, eventual consistency
- ✅ 0.5 Thiết kế domain Banking/Wallet: bounded context, các service & event chính

## MODULE 1 — Kafka Core Concepts (lý thuyết sâu)
- ✅ 1.1 Kiến trúc tổng quan: broker, controller (KRaft), topic, partition, offset, segment
  - Hỏi đáp: số partition nên đặt bao nhiêu? · cần thứ tự tuyệt đối toàn topic thì làm thế nào?
- ✅ 1.2 Replication: leader/follower, ISR, `acks`, `min.insync.replicas`, độ bền dữ liệu
  - Hỏi đáp: RF=3 có tốn gấp 3 đĩa? · so với DB tự replicate khác gì?
- ✅ 1.3 Producer internals: partitioner, batching, `linger.ms`, compression, idempotent producer
  - Hỏi đáp: PID có sống sót khi producer restart không?
- ✅ 1.4 Consumer internals: consumer group, rebalance, offset commit, assignment strategy
  - Hỏi đáp: replay từ thời điểm quá khứ làm thế nào? · quan sát offset/lag bằng tool nào (Kafka UI + Prometheus/Grafana)?
- ✅ 1.5 Delivery semantics: at-most-once / at-least-once / exactly-once, transactions
  - Hỏi đáp: Outbox vs Kafka transactions khác nhau thế nào, sao không dùng transactions cho DB?
- ✅ 1.6 Log retention & compaction, tiered storage (stream–table duality)

## MODULE 2 — Dựng hạ tầng (thực hành đầu tiên)
- ✅ 2.1 Docker Compose: cluster 3 broker KRaft + Schema Registry + Kafka UI (đã verify: quorum [1,2,3] healthy)
- ✅ 2.2 Kafka CLI: tạo topic, produce/consume, mô tả cluster (demo key→partition & consumer lag)
- ✅ 2.3 Khởi tạo project: multi-module Maven + Spring Boot skeleton (build + boot verified, port 8090)

## MODULE 3 — Schema & Serialization
- ✅ 3.1 Avro & Schema Registry: subject, schema id, wire format
  - Hỏi đáp: Schema Registry chết thì producer/consumer còn chạy không? · vì sao subject mặc định theo topic, khi nào đổi strategy? · subject scope thuộc Kafka hay Avro? · sao không dùng DTO chung thay Schema Registry? · Avro có bắt buộc cần Schema Registry không?
- ✅ 3.2 Compatibility & schema evolution: backward / forward / full / transitive
  - Hỏi đáp: banking chọn mode nào (BACKWARD_TRANSITIVE mặc định, FULL_TRANSITIVE cho public contract) + governance 3 lớp · (còn 2 câu gợi mở tùy chọn: topic versioning cho breaking change; default áp writer hay reader)
- ✅ 3.3 Sinh code từ Avro schema (avro-maven-plugin), 2 contract đầu (MoneyDebited/MoneyCredited), đăng ký Registry + set BACKWARD_TRANSITIVE, demo chặn breaking change, kafka-schema-registry-maven-plugin cho CI/CD

## MODULE 4 — Producer thực hành (production-grade)
- ✅ 4.1 Spring Kafka producer: cấu hình prod-grade (idempotence, `acks=all`) — học viên tự code lại (hands-on), verify BUILD SUCCESS
- ✅ 4.2 Gửi message, key strategy, partition theo aggregate id — học viên tự code lại (hands-on): verify cùng key→cùng partition (thứ tự) + key khác→partition khác (phân tán)
- ✅ 4.3 Xử lý lỗi gửi, callback, retry, timeout — học viên tự code (async `whenComplete`, 202 Accepted); verify async ERROR path thật (delivery.timeout → TimeoutException)

## MODULE 5 — Consumer thực hành (production-grade)
- ✅ 5.1 Spring Kafka consumer: listener container, manual ack, concurrency — học viên tự dựng module `ledger-service` (port 8091, group `ledger-service`), tự sửa 2 bug config (deserializer vs serializer, listener đặt nhầm chỗ); verify concurrency=3 chia 6 partition (2/consumer), Avro deserialize ra `MoneyDebited` thật, offset thuộc group không thuộc member
- ✅ 5.2 Error handling: `DefaultErrorHandler`, retry/backoff — học viên tự code (`LedgerWrite` mô phỏng 3 loại lỗi, classifier permanent/transient, recoverer, `ErrorHandlingDeserializer`); tự sửa 5 bug (`@Configurable` vs `@Configuration`, NPE `ConcurrentHashMap`, dùng sai `compute`, đăng ký exception cha, test nhầm field); verify thật 4 kịch bản qua log (`Seeking to offset` = cơ chế retry, backoff đo được 2.08s, ranh giới retry→recover)
  - Hỏi đáp: heartbeat vs `max.poll.interval.ms` · tính tổng thời gian exponential backoff → vòng lặp tử thần · một `poll()` lấy bao nhiêu record, xử lý tuần tự hay song song · lỗi giữa batch thì record còn lại ra sao
  - ⏳ Còn 1 quan sát chờ verify (đã suy luận, ghi trong docs 5.2): retry blocking chặn theo **thread** — partition anh em cùng thread cũng tắc. Chưa verify trong 5.3 (vòng lặp recover-fail ở 5.3 đi qua seek giữa các lần poll, không phải backoff ngủ trong thread, nên không dùng làm bằng chứng được) — đo khi học non-blocking retry
- ✅ 5.3 Dead Letter Topic (DLT) & `DeadLetterPublishingRecoverer` — học viên tự code Phần 0–3 (publish fail → tắc partition; DLT as code; hai `KafkaTemplate` giữ bytes gốc poison pill, subject DLT đăng ký qua pom; recoverer composition `ConsumerAwareRecordRecoverer` + log `[DLT]` / `[DLT-PUBLISH-FAILED]` + `throw` lại — vòng 3 mentor sửa theo yêu cầu); verify thật V1–V4 qua log file + header DLT (`original-offset` khớp, 3 `cause-fqcn` khác nhau, V1 chặn 50 vòng → đăng ký lại subject → tự lành); 3 câu nộp bài: đáp án mẫu của mentor
  - Hỏi đáp: offset gốc commit khi nào (thứ tự publish→ack→commit) · not-retryable vào DLT sau 1 lần · phạm vi thật của `enable.idempotence` (DLT là at-least-once) · DLT có tự tạo không & ràng buộc số partition · poison pill xảy ra khi nào · Avro làm gì & vì sao DLT cần subject riêng (subject name strategy) · Spring commit offset ở đâu & recoverer lỗi thì sao · DLPR chọn topic/partition thế nào, lấy offset DLT ở đâu · serializer cache latest schema vĩnh viễn (`latest.cache.ttl.sec=-1`) · replay là gì & poison pill có replay được không
- 🟡 5.4 Idempotent consumer (chống xử lý trùng) — xong lý thuyết + hỏi đáp + docs (câu hỏi tự kiểm tra 30/40); đang thực hành: ✅ Phần 0 (PostgreSQL 16 + Flyway V1) · ✅ Phần 1 (`ledger_entry` + INSERT auto-commit, nhánh `CRASHAFTER`, hook `eventId`; D1 đã có bằng chứng) · ✅ Phần 2 (D1–D3 đều ra bản trùng; offset bỏ sót D2) · ✅ Phần 3 (`UNIQUE(event_id)` + transaction, bản trùng bỏ qua, khác nội dung vào DLT) · ✅ Phần 4 (I1–I5 đạt trên Kafka/PostgreSQL thật) · ⬜ 3 câu hỏi nộp bài
  - Hỏi đáp: producer có cần idempotent không — 3 tầng (`enable.idempotence` / bản chất at-least-once / `eventId` ổn định + `Idempotency-Key`); nợ: `UUID.randomUUID()` ở account-service → 6.1 Outbox

## MODULE 6 — Patterns nhất quán dữ liệu (trái tim của khóa học)
- ⬜ 6.1 Transactional Outbox pattern (atomic DB + event)
- ⬜ 6.2 Saga pattern — Choreography vs Orchestration
- ⬜ 6.3 Triển khai Saga cho luồng chuyển tiền (transfer money)
- ⬜ 6.4 CQRS & materialized view cho Ledger / số dư
- ⬜ 6.5 Exactly-once semantics thực chiến: read-process-write transactions

## MODULE 7 — Stream processing (Kafka Streams)
- ⬜ 7.1 Khái niệm: KStream, KTable, state store, windowing
- ⬜ 7.2 Fraud detection real-time trên luồng giao dịch
- ⬜ 7.3 Tổng hợp Ledger / số dư bằng Kafka Streams

## MODULE 8 — Production concerns
- ⬜ 8.1 Observability: metrics (Micrometer), distributed tracing, lag monitoring
- ⬜ 8.2 Performance tuning: throughput vs latency, partition sizing
- ⬜ 8.3 Security: TLS, SASL, ACL
- ⬜ 8.4 Vận hành: rolling restart, reassignment, disaster recovery, multi-DC

---

## Nguyên tắc xuyên suốt
- Mỗi bài: **lý thuyết từng mục nhỏ → hỏi đáp → docs → thực hành**.
- Mọi cấu hình hướng **production**; tiện ích dev/local sẽ được chỉ rõ và hỏi ý kiến.
- Docs mỗi buổi giữ **nguyên văn** lý thuyết + câu hỏi + câu trả lời.
