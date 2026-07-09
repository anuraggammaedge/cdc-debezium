# Steps after docker compose down -v

Start Docker containers.
Create the database/table.
Set REPLICA IDENTITY FULL.
Create the publication (dbz_publication).
Register the Debezium connector.
Insert data.

# Run Pipelines:
1. Bronze : python3 spark/bronze_pipeline.py 
2. Silver : python3 spark/silver_pipeline.py 
3. Gold - customers_current : python3 spark/gold/customers_current.py
    1. test customers_current : python3 spark/gold/test/check_gold.py
4. Gold - customers_history : python3 spark/gold/customers_history.py
5. gold - customers_scd3 : python3 spark/gold/customers_scd3.py



## map
✅ SCD Type 1
✅ SCD Type 2
✅ SCD Type 3
⬜ Generic SCD framework (config-driven)
⬜ SCD Type 4
⬜ SCD Type 6 (Hybrid)
⬜ Multi-table CDC pipeline
⬜ Generic metadata-driven pipeline
