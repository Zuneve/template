-- +goose Up
-- Inbox: идентификаторы команд из trip.commands.v1, которые сервис уже
-- обработал. Consumer работает at-least-once, поэтому одна и та же команда
-- может прийти дважды; по строке в этой таблице повтор отличают от конфликта
-- (новая команда, но водитель занят).
--
-- trip_id — DEFERRABLE INITIALLY DEFERRED, как в idempotency_keys: обработчик
-- сначала вставляет command_id и по результату вставки решает, повтор это или
-- нет, и только потом создаёт поездку. Обычная FK упала бы на первой же
-- вставке, ведь строки в trips ещё нет; отложенная проверка выполняется на
-- COMMIT, когда обе строки уже на месте.
CREATE TABLE IF NOT EXISTS processed_commands (
    command_id   UUID PRIMARY KEY,
    trip_id      UUID NOT NULL REFERENCES trips (id) ON DELETE CASCADE DEFERRABLE INITIALLY DEFERRED,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS processed_commands_processed_at_idx
    ON processed_commands (processed_at);

-- +goose Down
DROP TABLE IF EXISTS processed_commands;
