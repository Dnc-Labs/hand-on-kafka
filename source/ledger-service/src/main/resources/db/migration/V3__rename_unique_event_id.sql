-- V2 đã chạy nên không sửa V2 (Flyway kiểm checksum). Chỉ đổi tên constraint, không đụng dữ liệu.
-- Rollback: ALTER TABLE ledger_entry RENAME CONSTRAINT uq_ledger_entry_event_id TO constraint_name;
ALTER TABLE ledger_entry
    RENAME CONSTRAINT constraint_name TO uq_ledger_entry_event_id;
