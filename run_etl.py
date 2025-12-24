# run_etl.py
from etl_meta import start_run, finish_run
from load_raw import load_all
from load_dwh import (
    ensure_dim_date, upsert_reference_dims, dq_checks,
    load_fact_trade, load_fact_market_quote, load_fact_position_eod, load_fact_risk_result, load_fact_alert
)

def main():
    run_id = start_run()
    try:
        batch_id = run_id  # удобно: batch_id = run_id
        load_all(batch_id=batch_id)

        ensure_dim_date()
        upsert_reference_dims()
        dq_checks()

        load_fact_trade()
        load_fact_market_quote()
        load_fact_position_eod()
        load_fact_risk_result()
        load_fact_alert()

        finish_run(run_id, "SUCCESS", "ETL completed")
    except Exception as e:
        finish_run(run_id, "FAILED", str(e))
        raise

if __name__ == "__main__":
    main()
