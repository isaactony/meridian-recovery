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
# %%
# The clues: which days changed, and since when the margin is off. "Then" is read with FOR TIMESTAMP AS OF.
import pandas as pd
clues, before = script("find_damage"), state[RESTORE]["before"]
hint = f" OPTION (FOR TIMESTAMP AS OF '{before}')"
def by_day(sql):
    return pd.DataFrame(damaged.rows(sql)).set_index("order_date").astype(float)
then, now = by_day(clues["sales_by_day"].strip().rstrip(";") + hint), by_day(clues["sales_by_day"])
days = then.join(now, lsuffix="_then", rsuffix="_now", how="left").fillna(0)
changed = days[(days.lines_then - days.lines_now > 5)][["orders_then", "orders_now", "net_sales_then", "net_sales_now"]]
print(changed.to_string(), "\n")
print(pd.DataFrame(damaged.rows(clues["margin_by_day"])).to_string(index=False), "\n")
print(pd.DataFrame(damaged.rows(clues["product_versions"])).to_string(index=False))
# %%
# Way 1: restore the whole warehouse, then load the later days again
timed("restore in place", restore_in_place, damaged, state[RESTORE]["restore_point"])
after_restore = compare(damaged, control)
print(damaged.rows("SELECT COUNT(*) AS runs_in_the_log, MAX(folder) AS last_folder FROM meta.etl_run_log"))
timed("load four days again", load_again, damaged)
way_1 = compare(damaged, control)
# %%
# Way 2, the tempting version: bring back only the two tables that are wrong
timed("clone two tables back", clone_back, cloned, state[CLONE]["before"], ["dim_product", "fact_sales"])
timed("load four days again", load_again, cloned)
two_tables = compare(cloned, control)
print(cloned.rows("SELECT customer_id, city, valid_from, valid_to FROM dw.dim_customer WHERE customer_id = 'C00042' ORDER BY valid_from, valid_to"))
# %%
# Way 2: bring back every table the load writes. The damaged state is in before_incident, so the clones can be reused.
timed("clone six tables back", clone_back, cloned, state[CLONE]["before"], LOADED_TABLES)
timed("load four days again", load_again, cloned)
way_2 = compare(cloned, control)
# %%
# Way 3: repair the rows while the warehouse stays in use
counts = timed("repair", repair, repaired, state[REPAIR]["before"])
print(counts)
way_3 = compare(repaired, control)
