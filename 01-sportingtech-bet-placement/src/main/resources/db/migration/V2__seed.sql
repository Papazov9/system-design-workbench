-- Sample event + selections so you can place bets immediately after `mvn spring-boot:run`.

INSERT INTO event (id, name, starts_at, status) VALUES
  (1001, 'Arsenal vs Chelsea',     now() + interval '2 hours', 'OPEN'),
  (1002, 'Bayern vs Dortmund',     now() + interval '1 day',   'OPEN'),
  (1003, 'Old, already-suspended', now() - interval '5 minutes', 'SUSPENDED');

-- 1X2 market for event 1001
INSERT INTO selection (id, event_id, market_id, label, current_price, current_version, suspended) VALUES
  (10011, 1001, 1, 'HOME', 2.10, 1, false),
  (10012, 1001, 1, 'DRAW', 3.40, 1, false),
  (10013, 1001, 1, 'AWAY', 3.10, 1, false);

-- Over/Under 2.5 market for event 1001
INSERT INTO selection (id, event_id, market_id, label, current_price, current_version, suspended) VALUES
  (10021, 1001, 2, 'OVER',  1.85, 1, false),
  (10022, 1001, 2, 'UNDER', 1.95, 1, false);

-- 1X2 for event 1002
INSERT INTO selection (id, event_id, market_id, label, current_price, current_version, suspended) VALUES
  (10031, 1002, 1, 'HOME', 1.60, 1, false),
  (10032, 1002, 1, 'DRAW', 4.20, 1, false),
  (10033, 1002, 1, 'AWAY', 5.00, 1, false);
