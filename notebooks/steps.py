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
# Restore it in the portal first: wh_restore > Settings > Restore points > after 4 January > Restore.
# A notebook may create a restore point, but its sign-in is refused when it asks for the restore itself.
damaged.reconnect()
after_restore = compare(damaged, control)
print(damaged.rows("SELECT COUNT(*) AS runs_in_the_log FROM meta.etl_run_log"))
timed("load four days again", load_again, damaged)
way_1 = compare(damaged, control)
# %%
# Way 2, the tempting version: bring back only the two tables that are wrong
timed("clone two tables back", clone_back, cloned, state[CLONE]["before"], ["dim_product", "fact_sales"])
timed("load four days again", load_again, cloned)
two_tables = compare(cloned, control)
print(cloned.rows("SELECT customer_id, city, valid_from, valid_to FROM dw.dim_customer WHERE customer_id = 'C00042' ORDER BY valid_from, valid_to"))
# %%
# A swapped table starts a new history, so it can no longer be cloned from before the swap
try:
    cloned.run(f"CREATE TABLE before_incident.second_try AS CLONE OF dw.dim_product AT '{state[CLONE]['before']}'")
    print("the clone worked")
except Exception as error:
    print(error)
# %%
# Way 2: bring back every table the load writes. The first two clones are still in before_incident and are used again.
timed("clone six tables back", clone_back, cloned, state[CLONE]["before"], LOADED_TABLES)
timed("load four days again", load_again, cloned)
way_2 = compare(cloned, control)
# %%
# Way 3: repair the rows while the warehouse stays in use
counts = timed("repair", repair, repaired, state[REPAIR]["before"])
print(counts)
way_3 = compare(repaired, control)

# %%
# Way 4: the same star in the lakehouse. Write the version numbers down, restore every table, load again.
star_code = requests.get(f"https://raw.githubusercontent.com/{REPO}/{REF}/lakehouse/star.py", timeout=60)
star_code.raise_for_status()
exec(star_code.text)
spark.conf.set("spark.sql.shuffle.partitions", "8")       # small tables, 200 pieces per shuffle only cost time
for schema in ("recovered", "correct"):
    spark.sql(f"DROP SCHEMA IF EXISTS {schema} CASCADE")
files = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files"
star, right = Star(spark, files, "recovered"), Star(spark, files, "correct")
def day_of(folder):
    return ALWAYS if folder == "raw" else folder[-10:]
def play(target, folders):
    for folder in folders:
        target.load_day(folder, day_of(folder), any(f.name.startswith("products") for f in notebookutils.fs.ls(f"{files}/{folder}")))
def rows_off(mine, correct):
    for table in TABLES:
        a, b = mine.table(table), correct.table(table)
        print(f"  {table:<18}{a.count():>8,} rows  {b.exceptAll(a).count():>6,} missing  {a.exceptAll(b).count():>6,} extra")
with ThreadPoolExecutor(2) as pool:
    correct = pool.submit(play, right, HISTORY + [CORRECTED] + AFTER)
    timed("history", play, star, HISTORY)
    correct.result()
versions = star.versions()
timed("bad day and three more days", play, star, [BAD] + AFTER)
print("versions before the bad load", versions, "and now", star.versions())
rows_off(star, right)
# %%
timed("restore three tables", star.restore, versions)
timed("load four days again", play, star, [CORRECTED] + AFTER)
rows_off(star, right)
display(spark.sql("DESCRIBE HISTORY recovered.fact_sales").select("version", "timestamp", "operation", "operationParameters"))
# %%
# What VACUUM takes away. A copy of one table, cleaned with no retention at all, which nobody should do to a real table.
spark.sql("DROP TABLE IF EXISTS recovered.vacuumed")
star.table("dim_product").write.format("delta").saveAsTable("recovered.vacuumed")
spark.sql("UPDATE recovered.vacuumed SET unit_cost = unit_cost * 1.2")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "false")
spark.sql("VACUUM recovered.vacuumed RETAIN 0 HOURS")
spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
print(spark.sql("DESCRIBE HISTORY recovered.vacuumed").select("version", "operation").toPandas().to_string(index=False))
try:
    spark.sql("RESTORE TABLE recovered.vacuumed TO VERSION AS OF 0")
    print("the restore worked")
except Exception as error:
    print(str(error)[:600])
# %%
# The next normal day, in all four warehouses and in the lakehouse
NEXT = "incoming/2026-01-09"
with ThreadPoolExecutor(4) as pool:
    list(pool.map(lambda w: w.load(NEXT), (control, damaged, cloned, repaired)))
for w in (damaged, cloned, repaired):
    compare(w, control)
play(star, [NEXT]), play(right, [NEXT])
rows_off(star, right)
print(control.rows("SELECT COUNT(*) AS lines, COUNT(DISTINCT order_id) AS orders, SUM(net_sales) AS net_sales, SUM(gross_profit) AS profit FROM dw.fact_sales"))
