-- Runs once, when the database volume is created.
--
-- `stored_at` has a default and no NOT NULL. The stream stages its rows in a copy of the
-- table that has the constraints without the defaults, where NOT NULL would refuse them.
--
-- `event_time` and `reported_at` are simulated time. `stored_at` and `decided_at` come from
-- the clock on the wall.

-- One row per payment and detector. The stream skips an alert_id it already stored.
CREATE TABLE alerts (
    alert_id          text PRIMARY KEY,
    detector          text NOT NULL CHECK (detector IN ('model', 'card_testing')),
    payment_id        text NOT NULL,
    event_time        timestamptz NOT NULL,
    card_id           text NOT NULL,
    amount            numeric(12, 2) NOT NULL,
    merchant_id       text NOT NULL,
    category          text NOT NULL,
    channel           text NOT NULL,
    device_id         text,
    city              text NOT NULL,
    country           text NOT NULL,
    fraud_probability double precision NOT NULL,
    expected_loss     double precision NOT NULL,
    reasons           text NOT NULL,
    evidence          jsonb NOT NULL,
    model_version     text NOT NULL,
    stored_at         timestamptz DEFAULT now()
);
CREATE INDEX alerts_by_time ON alerts (event_time DESC);
CREATE INDEX alerts_by_payment ON alerts (payment_id);

-- Payments that a cardholder reported as fraud.
CREATE TABLE fraud_reports (
    payment_id  text PRIMARY KEY,
    card_id     text NOT NULL,
    amount      numeric(12, 2) NOT NULL,
    reported_at timestamptz NOT NULL,
    stored_at   timestamptz DEFAULT now()
);
CREATE INDEX fraud_reports_by_time ON fraud_reports (reported_at DESC);

-- Decisions of the analysts. Rows are only added, so a changed mind stays on record.
CREATE TABLE reviews (
    review_id  bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    payment_id text NOT NULL,
    decision   text NOT NULL CHECK (decision IN ('fraud', 'genuine')),
    analyst    text NOT NULL CHECK (analyst <> ''),
    note       text NOT NULL DEFAULT '',
    decided_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX reviews_by_payment ON reviews (payment_id, decided_at DESC);

-- What the dashboard lists: one row per flagged payment.
--
-- A case is open until an analyst decides or the cardholder reports the payment. It closes by
-- itself a week after the payment. By then 88% of the reports have arrived.
CREATE VIEW review_queue AS
SELECT
    a.payment_id,
    min(a.event_time)                                             AS event_time,
    min(a.card_id)                                                AS card_id,
    min(a.amount)::double precision                               AS amount,
    min(a.merchant_id)                                            AS merchant_id,
    min(a.category)                                               AS category,
    min(a.channel)                                                AS channel,
    min(a.device_id)                                              AS device_id,
    min(a.city)                                                   AS city,
    min(a.country)                                                AS country,
    max(a.fraud_probability)                                      AS fraud_probability,
    max(a.expected_loss)                                          AS expected_loss,
    string_agg(a.detector, ' + ' ORDER BY a.detector DESC)        AS detectors,
    string_agg(a.reasons, '; ' ORDER BY a.detector)               AS reasons,
    jsonb_object_agg(a.detector, a.evidence)                      AS evidence,
    latest.decision,
    latest.analyst,
    latest.decided_at,
    f.reported_at,
    latest.decision IS NULL
        AND f.reported_at IS NULL
        AND min(a.event_time) > (SELECT max(event_time) FROM alerts) - interval '7 days'
                                                                  AS is_open
FROM alerts AS a
LEFT JOIN fraud_reports AS f USING (payment_id)
LEFT JOIN LATERAL (
    SELECT r.decision, r.analyst, r.decided_at
    FROM reviews AS r
    WHERE r.payment_id = a.payment_id
    ORDER BY r.decided_at DESC, r.review_id DESC
    LIMIT 1
) AS latest ON true
GROUP BY a.payment_id, latest.decision, latest.analyst, latest.decided_at, f.reported_at;
