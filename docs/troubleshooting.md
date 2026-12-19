# Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| `ModuleNotFoundError: No module named 'lakehouse'` | The notebook is not next to `src/`. Each notebook adds `../../src` to the path. | Keep the folder layout (deploy with the bundle or clone the whole repo into a Git folder). Do not copy single notebooks out. |
| `PERMISSION_DENIED` or cannot create catalog in `00_setup_unity_catalog` | No `CREATE CATALOG` privilege | Ask an admin, or run the bundle with `--var catalog=<a catalog you own>`. |
| Bronze task finishes but the table is empty | No file in the volume folder | Upload the file to `/Volumes/<catalog>/bronze/raw/<source>/` (folder name = source name). |
| Uploaded the same file again and nothing happened | Auto Loader remembers processed files | Upload a file with a **new name**, or delete `_checkpoints/<source>` and `_schemas/<source>_batch` in the raw volume to reload everything (the Bronze table then holds those rows twice; the Silver MERGE removes the duplicates by key, but Bronze counts will be doubled). |
| `processingTime` trigger fails | Free Edition does not run long streaming queries | Use `availableNow` (the default in `configs/sources.yml`). |
| Silver task reads 0 rows | Its checkpoint says everything was already processed | Only new Bronze data is processed. To reprocess, delete `/Volumes/<catalog>/silver/checkpoints/streaming_silver_<entity>_batch` and run the task again. The MERGE makes this safe. |
| Silver checkpoint path not found | The `silver.checkpoints` volume does not exist | Run `setup_job` (it creates it). |
| After changing a Silver rule, old rows keep the old values | Silver only processes new Bronze rows | Reset the checkpoint (see above) so all Bronze rows pass through the new rule. |
| Many `is_orphaned_*` flags are true | Silver tasks ran before their parent table was filled | Run the pipeline job (it orders tasks), or run customers -> accounts -> transactions/loans by hand. |
| Many fact rows have key -1 | Dimensions were built before Silver finished, or the source references really are missing | Rebuild in order (dimensions -> facts -> marts). Then look at the `is_orphaned_*` flags in Silver. |
| `quality_checks` fails with "% unknown (limit ..)" | More facts than expected point to the Unknown member | Inspect the orphan flags in Silver; raise the limit in `configs/quality.yml` only if the business accepts it. |
| `quality_checks` fails with "duplicate values" | A key is repeated | Check the Silver MERGE key and the source for repeated IDs. |
| `Cannot write to table ... schema mismatch` in Gold | A column was added or removed | Gold writes use `overwriteSchema`; if you see this, the write did not go through `write_gold_table`. |
| `bundle deploy` asks for authentication | No CLI profile | `databricks auth login --host https://<workspace>` or set `DATABRICKS_HOST` and `DATABRICKS_TOKEN`. |
| Job e-mails go to a wrong address | `alert_email` still has the placeholder | Set it in `databricks.yml` or `--var alert_email=...`. |
| Scheduled jobs do not run in dev | Development mode pauses schedules | Intended. Run jobs by hand with `databricks bundle run`, or deploy to `prod`. |
| `OPTIMIZE ... ZORDER` fails on a table | The table does not exist yet or the column name is wrong | Run the pipeline once first; check the names in `configs/maintenance.yml`. |
| Stage or prod pipeline fails at the first Bronze task | The environment was never set up, or its raw volume is empty | `databricks bundle run setup_job -t <target>`, then upload the 5 files to that catalog's raw volume. |
| Two environments fail with quota or "too many tasks" errors | They ran at the same time; Free Edition shares quota and 5 concurrent tasks across the account | Run one environment at a time. |
| `bundle deploy -t prod` complains about `run_as` or `mode` | Production mode needs a service principal | Prod here deliberately does not use `mode: production` (see README). |
