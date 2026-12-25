# %%
# Creates the four warehouses and copies the files. Safe to run again.
ws, lh = setup()
control, damaged, cloned, repaired = [Warehouse(ws, name) for name in (CONTROL, RESTORE, CLONE, REPAIR)]
# %%
# The history, the bad file and three more days, in all four warehouses at once
state = timed("history, bad day and three more days", incident, ws)
notebookutils.fs.put(f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files/state.json", json.dumps(state), True)
print(json.dumps(state, indent=1))
# %%
# What the load looks like from the outside, and what is really wrong
display(spark.createDataFrame(damaged.rows("SELECT folder, status, staged_orders, fact_rows_added, fact_rows_updated FROM meta.etl_run_log ORDER BY started_at")))
damage = compare(damaged, control)
