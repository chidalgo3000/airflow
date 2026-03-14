CREATE SCHEMA IF NOT EXISTS drp;

CREATE TABLE IF NOT EXISTS drp.audit (
  id              BIGSERIAL PRIMARY KEY,
  event_ts        TIMESTAMPTZ NOT NULL DEFAULT now(),
  component       TEXT NOT NULL,
  check_name      TEXT NOT NULL,
  status          TEXT NOT NULL,      -- OK | WARN | FAIL
  details         TEXT,
  extra           JSONB
);
