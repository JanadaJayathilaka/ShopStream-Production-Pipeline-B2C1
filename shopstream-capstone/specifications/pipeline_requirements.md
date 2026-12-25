# Pipeline requirements and acceptance criteria

1. Choose and justify an ETL/orchestration tool. Demonstrate dependency-aware stage execution, not a manual sequence of ad hoc SQL commands.
2. Load `batch_01` CSV files into PostgreSQL with the supplied scripts, validate the source, then use the chosen ETL workflow to extract all five PostgreSQL tables into HDFS landing paths. Execute supplied Hive schemas and transformations in order.
3. Run SQL quality checks. Record stage timings and row counts.
4. Load `batch_02` into PostgreSQL as additional transactions, then rerun the PostgreSQL-to-HDFS extraction and downstream workflow. Verify updated expected metrics.
5. Rerun the PostgreSQL load scripts and orchestration. Verify counts and totals remain unchanged (idempotent full refresh; no duplicate landing files).
6. Demonstrate a failed transformation stage and a safe retry; downstream publication must not proceed if an upstream stage fails.
7. HBase must be populated from mart datasets using generated HFiles and a supported bulk-load tool, not row-by-row interactive `put` commands. HBase APIs must not execute Hive queries.
8. Include explicit response to stale data and partial HBase publication risk. A proposed generation/version pointer and publish-after-validate mechanism is acceptable.
9. Submit diagram, selected tool rationale, workflow/export code, APIs, run logs, validation evidence, and limitations.

### Scope caveats
The supplied queries perform **full refreshes**; no CDC, updates/deletes, historical customer changes, dynamic partition management or true SCD Type 2 are implemented. Students explain production alternatives in their defence. SQL syntax may need minor engine-specific configuration (Hive version and execution engine) and teams must state their version.
