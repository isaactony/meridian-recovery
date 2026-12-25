"""
Everything the notebook does to the warehouses. The load itself is not in here: it is the unchanged code of
https://github.com/isaactony/meridian-warehouse-tsql, downloaded at a fixed commit.

Four warehouses get the same files. wh_control gets the correct file for 5 January and shows what the others
should look like at the end. The other three get the bad file and are recovered in three different ways.
"""
import json
import re
import time
from concurrent.futures import ThreadPoolExecutor

import requests

REPO, REF = "isaactony/meridian-recovery", globals().get("REF", "main")
BASE_REPO, BASE_REF = "isaactony/meridian-warehouse-tsql", "36d7c5c"
WORKSPACE, LAKEHOUSE = "Meridian Recovery", "lh_recovery"
CONTROL, RESTORE, CLONE, REPAIR = "wh_control", "wh_restore", "wh_clone", "wh_repair"

HISTORY = ["raw"] + [f"incoming/2026-01-0{n}" for n in (1, 2, 3, 4)]
BAD_DAY, BAD, CORRECTED = "2026-01-05", "incoming/2026-01-05", "corrected/2026-01-05"
AFTER = [f"incoming/2026-01-0{n}" for n in (6, 7, 8)]
LOADED_TABLES = ["dim_date", "dim_store", "dim_product", "dim_customer", "fact_sales", "fact_returns"]

base = {"notebookutils": notebookutils}  # noqa: F821 (exists inside Fabric)
exec(requests.get(f"https://raw.githubusercontent.com/{BASE_REPO}/{BASE_REF}/deploy/deploy.py", timeout=60).text, base)
base["WORKSPACE_NAME"] = WORKSPACE
fabric, client = base["_client"]()
query = base["query"]


# ------------------------------------------------------------------ setting up
def download(repo, ref, prefix, root):
    """Copy the CSV files under data/ of a GitHub repository into the lakehouse."""
    tree = requests.get(f"https://api.github.com/repos/{repo}/git/trees/{ref}?recursive=1", timeout=60).json()["tree"]
    paths = [t["path"] for t in tree if t["path"].startswith(prefix) and t["path"].endswith(".csv")]

    def copy(path):
        text = requests.get(f"https://raw.githubusercontent.com/{repo}/{ref}/{path}", timeout=120)
        text.raise_for_status()
        notebookutils.fs.put(f"{root}/{path[len(prefix):]}", text.content.decode("utf-8"), True)  # noqa: F821
    with ThreadPoolExecutor(8) as pool:
        list(pool.map(copy, paths))
    return len(paths)


class Warehouse:
    def __init__(self, ws, name):
        self.ws, self.name = ws, name
        self.id = base["ensure_item"](client, ws, "Warehouse", name)
        self.url = f"/v1/workspaces/{ws}/warehouses/{self.id}"
        self.server = client.get(self.url).json()["properties"]["connectionString"]
        self.conn = base["connect"](self.server, name)

    def reconnect(self):
        self.conn = base["connect"](self.server, self.name)

    def run(self, sql):
        cur = self.conn.cursor()
        cur.execute(sql)
        while cur.nextset():
            pass

    def rows(self, sql):
        return query(self.conn, sql)

    def value(self, sql):
        return list(self.rows(sql)[0].values())[0]

    def now(self):
        """The warehouse clock, as text that FOR TIMESTAMP AS OF and CLONE ... AT accept."""
        return self.value("SELECT CONVERT(varchar(23), SYSUTCDATETIME(), 126) AS now")

    def load(self, folder):
        day = re.search(r"\d{4}-\d{2}-\d{2}", folder)
        self.run(f"EXEC dw.usp_run_load @folder = '{folder}'" + (f", @load_date = '{day[0]}'" if day else ""))


def script(name):
    """The statements of one SQL file in this repository, by the name in the '-- name:' line above each."""
    text = requests.get(f"https://raw.githubusercontent.com/{REPO}/{REF}/sql/{name}.sql", timeout=60)
    text.raise_for_status()
    parts = re.split(r"^-- name: (\w+)\n", text.text, flags=re.M)
    return dict(zip(parts[1::2], parts[2::2]))


def setup():
    ws = base["ensure_workspace"](client, fabric)
    lh = base["ensure_item"](client, ws, "Lakehouse", LAKEHOUSE)
    root = f"abfss://{ws}@onelake.dfs.fabric.microsoft.com/{lh}/Files"
    print(download(BASE_REPO, BASE_REF, "data/", root) + download(REPO, REF, "data/", root), "files in the lakehouse")
    sql = base["sql_files"](BASE_REF)

    def build(name):
        w = Warehouse(ws, name)
        for file, text in sql:
            for batch in base["split_batches"](text):
                w.run(batch)
        base["set_config"](w.conn, {"landing_root": f"https://onelake.dfs.fabric.microsoft.com/{ws}/{lh}/Files",
                                    "max_orphan_pct": "5"})
        return name
    with ThreadPoolExecutor(4) as pool:
        print("ready:", *pool.map(build, (CONTROL, RESTORE, CLONE, REPAIR)))
    return ws, lh


# ------------------------------------------------------------------ the incident
def restore_point(w, name):
    response = client.post(f"{w.url}/restorePoints", json={"displayName": name})
    base["_wait"](client, response)
    points = client.get(f"{w.url}/restorePoints").json()["value"]
    return next(p["id"] for p in points if p["displayName"] == name)


def type_in_targets(w):
    """January's targets are typed into the warehouse by hand on 7 January. They are in no file."""
    w.run("""INSERT INTO dw.fact_sales_target (store_sk, date_key, month_start, target_amount)
             SELECT store_sk, 20260101, '2026-01-01', target_amount * 1.05 FROM dw.fact_sales_target
             WHERE month_start = '2025-12-01'""")


def incident(ws):
    """Load the history, the fifth of January and three more days in every warehouse."""
    def play(name):
        w, point = Warehouse(ws, name), None
        for folder in HISTORY:
            w.load(folder)
        time.sleep(5)
        before = w.now()
        if name == RESTORE:
            point = restore_point(w, "after 4 January")
        time.sleep(5)
        w.load(CORRECTED if name == CONTROL else BAD)
        w.load(AFTER[0])
        type_in_targets(w)
        for folder in AFTER[1:]:
            w.load(folder)
        return {"before": before, "restore_point": point, "damaged": w.now()}
    names = (CONTROL, RESTORE, CLONE, REPAIR)
    with ThreadPoolExecutor(4) as pool:
        return dict(zip(names, pool.map(play, names)))


# ------------------------------------------------------------------ comparing with the correct warehouse
FACT = """SELECT f.order_id, f.line_number, f.order_date, c.customer_id, c.valid_from AS customer_from, p.product_id,
    p.valid_from AS product_from, s.store_id, f.channel, f.payment_method, f.order_status, f.quantity, f.unit_price,
    f.discount_pct, f.net_sales, f.cost_amount, f.gross_profit, f.is_returned
    FROM dw.fact_sales AS f LEFT JOIN dw.dim_customer AS c ON c.customer_sk = f.customer_sk
    LEFT JOIN dw.dim_product AS p ON p.product_sk = f.product_sk LEFT JOIN dw.dim_store AS s ON s.store_sk = f.store_sk"""
CHECKS = {
    "fact_sales": FACT,
    "dim_product": "SELECT product_id, product_name, category, subcategory, unit_cost, list_price, valid_from, valid_to, is_current FROM dw.dim_product",
    "dim_customer": "SELECT customer_id, full_name, city, region, segment, valid_from, valid_to, is_current FROM dw.dim_customer",
    "fact_returns": """SELECT r.return_id, r.order_id, r.return_date, c.customer_id, p.product_id, r.refund_amount FROM dw.fact_returns AS r
        LEFT JOIN dw.dim_customer AS c ON c.customer_sk = r.customer_sk LEFT JOIN dw.dim_product AS p ON p.product_sk = r.product_sk""",
    "fact_sales_target": "SELECT s.store_id, t.month_start, t.target_amount FROM dw.fact_sales_target AS t JOIN dw.dim_store AS s ON s.store_sk = t.store_sk",
}


def compare(w, control, show=True):
    """Whole rows, business keys instead of generated keys. A changed row counts once as missing and once as extra."""
    from collections import Counter
    result = {}
    for table, sql in CHECKS.items():
        with ThreadPoolExecutor(2) as pool:
            mine, right = pool.map(lambda x: Counter(tuple(map(str, r.values())) for r in x.rows(sql)), (w, control))
        result[table] = {"rows": sum(mine.values()), "missing": sum((right - mine).values()), "extra": sum((mine - right).values())}
    if show:
        print(f"{w.name} compared with {control.name}")
        for table, r in result.items():
            print(f"  {table:<18}{r['rows']:>8,} rows  {r['missing']:>6,} missing  {r['extra']:>6,} extra")
    return result


def timed(label, action, *args):
    start = time.time()
    result = action(*args)
    print(f"{label:<44}{time.time() - start:>6.1f} s")
    return result


# ------------------------------------------------------------------ way 1: restore the whole warehouse
def restore_in_place(w, point):
    response = client.post(f"{w.url}/restorePoints/{point}/restore")
    base["_wait"](client, response)
    for _ in range(40):                      # the endpoint needs a moment before it accepts logins again
        try:
            w.reconnect()
            return w.value("SELECT COUNT(*) AS n FROM dw.fact_sales")
        except Exception as error:
            last = error
            time.sleep(3)
    raise last


def load_again(w):
    for folder in [CORRECTED] + AFTER:
        w.load(folder)


# ------------------------------------------------------------------ way 2: clone the loaded tables back
def clone_back(w, before, tables):
    sql = script("clone_back")
    w.run("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'before_incident') EXEC ('CREATE SCHEMA before_incident')")
    for table in tables:
        if w.value(f"SELECT OBJECT_ID('before_incident.{table}') AS id") is None:
            w.run(sql["clone"].format(table=table, before=before))
    for table in tables:
        w.run("BEGIN TRANSACTION;\n" + sql["swap"].format(table=table) + "\nCOMMIT TRANSACTION;")
    w.run(sql["forget_loads"].format(bad_day=BAD_DAY))


# ------------------------------------------------------------------ way 3: repair the rows
def repair(w, before):
    clone, steps = script("clone_back")["clone"], script("repair")
    w.run("IF NOT EXISTS (SELECT 1 FROM sys.schemas WHERE name = 'before_incident') EXEC ('CREATE SCHEMA before_incident')")
    w.run(clone.format(table="fact_sales", before=before))
    w.run(f"EXEC stg.usp_load_folder '{CORRECTED}'")
    cur, counts = w.conn.cursor(), {}
    cur.execute("BEGIN TRANSACTION")
    try:
        for name, sql in steps.items():
            cur.execute(sql.format(bad_day=BAD_DAY))
            counts[name] = cur.rowcount
        cur.execute("COMMIT TRANSACTION")
    except Exception:
        cur.execute("IF @@TRANCOUNT > 0 ROLLBACK TRANSACTION")
        raise
    for folder in [CORRECTED] + AFTER:       # the later status changes, on top of the orders that came back
        w.run(f"EXEC stg.usp_load_folder '{folder}'")
        w.run(f"EXEC dw.usp_load_fact_sales @folder = '{folder}'")
    w.run(f"UPDATE meta.load_history SET folder = '{CORRECTED}' WHERE folder = '{BAD}'")
    return counts
