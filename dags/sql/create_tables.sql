CREATE TABLE IF NOT EXISTS qcdh.production_quality_fact (
    batch_id TEXT NOT NULL,
    product_id TEXT NOT NULL,
    event_timestamp TIMESTAMPTZ NOT NULL,
    measure_1 NUMERIC,
    measure_2 NUMERIC,
    measure_3 NUMERIC,
    defect_flag BOOLEAN,
    defect_reason TEXT,
    batch_defect_rate NUMERIC,
    outlier_flag BOOLEAN,
    created_at TIMESTAMPTZ DEFAULT NOW(),
    updated_at TIMESTAMPTZ DEFAULT NOW(),
    PRIMARY KEY (batch_id, product_id, event_timestamp)
);

-- Optional supporting index (example)
CREATE INDEX IF NOT EXISTS idx_qcdh_pqf_product ON qcdh.production_quality_fact(product_id);
