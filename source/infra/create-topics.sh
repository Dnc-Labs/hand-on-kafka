#!/usr/bin/env bash
# =============================================================================
#  TẠO TOPIC cho hệ Banking/Wallet — "Topics as Code"
# =============================================================================
#  Chạy:  bash source/infra/create-topics.sh
#  (Yêu cầu cluster đang chạy: docker compose up -d)
#
#  Số partition & RF theo thiết kế ở Bài 1.1 (Q&A "số partition nên đặt bao nhiêu").
#  RF=3 + min.insync.replicas=2 = khẩu quyết độ bền Bài 1.2.
#  cleanup.policy=delete + retention dài = event/facts (Bài 1.6).
#  Dead Letter Topic: Bài 5.3.
# =============================================================================
set -euo pipefail

BROKER="localhost:9092"          # listener INTERNAL bên trong container kafka1
TOPICS="docker exec kafka1 kafka-topics --bootstrap-server ${BROKER}"
CONFIGS="docker exec kafka1 kafka-configs --bootstrap-server ${BROKER}"

# Tạo 1 topic, rồi ÉP config về đúng giá trị khai báo.
#
# Vì sao phải có bước 2: `--if-not-exists` chỉ an toàn cho LẦN TẠO ĐẦU. Topic đã tồn tại
# thì nó im lặng bỏ qua toàn bộ --config -> sửa retention trong file này rồi chạy lại
# sẽ KHÔNG có tác dụng gì (bài 5.3 đã dính). `kafka-configs --alter` đưa config của topic
# đang có về đúng như file -> chạy bao nhiêu lần cũng hội tụ về cùng một trạng thái.
#
# Giới hạn: partition KHÔNG hội tụ được bằng cách này — Kafka chỉ cho tăng, không cho giảm,
# và tăng partition làm lệch key->partition (vỡ thứ tự per-key). Đổi partition = việc tay, có chủ đích.
create() {
  local name=$1 partitions=$2 retention_ms=$3 cleanup_policy=${4:-delete}
  echo "→ ${name} (partitions=${partitions}, RF=3, retention=${retention_ms}ms, cleanup=${cleanup_policy})"

  $TOPICS --create --if-not-exists \
    --topic "${name}" \
    --partitions "${partitions}" \
    --replication-factor 3 \
    --config min.insync.replicas=2 \
    --config cleanup.policy="${cleanup_policy}" \
    --config retention.ms="${retention_ms}"

  $CONFIGS --alter --entity-type topics --entity-name "${name}" \
    --add-config "min.insync.replicas=2,cleanup.policy=${cleanup_policy},retention.ms=${retention_ms}"
}

# retention 7 ngày = 604800000 ms (mặc định học tập; topic audit/ledger thật sẽ để dài hơn nhiều)
R7D=604800000

# retention 90 ngày = 7776000000 ms — dành cho DLT.
# Record chết phải sống lâu hơn toàn bộ vòng đời một sự cố tài chính:
#   phát hiện -> điều tra -> sửa -> replay -> đối soát cuối tháng xác nhận khớp sổ.
# 7 ngày: record có thể bốc hơi trước khi ai kịp nhìn (bài 5.3 đã thấy topic gốc rỗng sạch).
# 90 ngày: phủ trọn một quý, qua ít nhất 2 kỳ đối soát tháng.
# Không để vô hạn (-1): một bug làm hỏng hàng loạt record sẽ nhồi DLT không đáy, đầy đĩa broker.
# Lưu trữ pháp lý nhiều năm là việc của DB/archive, không phải của Kafka.
R90D=7776000000

# --- Topic theo luồng Transfer Money (Bài 0.5) ---
create "banking.transfer.requested"  6 "$R7D"   # hot path đầu vào; key = transferId
create "banking.account.debited"     6 "$R7D"   # hot path; key = accountId (giữ thứ tự per-ví)
create "banking.account.credited"    6 "$R7D"   # hot path; key = accountId
create "banking.fraud.checked"       3 "$R7D"   # tải vừa
create "banking.transfer.completed"  3 "$R7D"   # chỉ Notification nghe, tải thấp

# --- Dead Letter Topics (Bài 5.3) ---
# Tên PHẢI khớp destination resolver của DeadLetterPublishingRecoverer (mặc định: <topic gốc>-dlt).
#
# partitions = BẰNG topic gốc: resolver mặc định giữ nguyên số partition của record gốc
#   -> ánh xạ 1:1, record chết cùng accountId vẫn nằm cùng partition, đúng thứ tự.
#   Ít hơn topic gốc thì DLPR tự lùi về để producer chọn partition (log WARN) -> mất ánh xạ 1:1.
#
# cleanup.policy = delete, KHÔNG compact: key = accountId, compaction chỉ giữ record MỚI NHẤT
#   mỗi key -> một tài khoản có 3 giao dịch chết thì 2 cái cũ bị xoá âm thầm = mất bằng chứng.
create "banking.account.debited-dlt" 6 "$R90D" delete   # dead letter của ledger-service; key = accountId

echo ""
echo "✅ Hoàn tất. Danh sách topic:"
$TOPICS --list | grep '^banking'
