"""
The same star schema in a lakehouse: Spark reads the CSV files and MERGE writes the Delta tables.

A version of a customer or product is identified by its id and valid_from, so no generated keys are needed.
load_day() can be repeated for a folder. Every table is written separately, which is why a recovery has to
bring back more than one of them.
"""
from delta.tables import DeltaTable
from pyspark.sql import Window
from pyspark.sql import functions as F

TABLES = ("dim_customer", "dim_product", "fact_sales")
FOREVER, ALWAYS = "9999-12-31", "1900-01-01"
REGIONS = {"north": "North", "n.": "North", "south": "South", "sth": "South", "east": "East", "e.": "East",
           "west": "West", "central": "Central", "centre": "Central", "midlands": "Central"}


def parse_date(col):
    c = F.trim(col)
    formats = ((r"^\d{4}-\d{2}-\d{2}$", "yyyy-MM-dd"), (r"^\d{2}/\d{2}/\d{4}$", "dd/MM/yyyy"),
               (r"^\d{4}/\d{2}/\d{2}$", "yyyy/MM/dd"), (r"^\d{2}-[A-Za-z]{3}-\d{4}$", "dd-MMM-yyyy"))
    return F.coalesce(*[F.when(c.rlike(p), F.try_to_timestamp(c, F.lit(f)).cast("date")) for p, f in formats])


def money(col):
    return F.regexp_replace(col, "[£$, ]", "").cast("decimal(10,2)")


def first(df, keys, order):
    w = Window.partitionBy(*keys).orderBy(*order)
    return df.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")


class Star:
    def __init__(self, spark, files, schema="dbo"):
        self.spark, self.files, self.schema = spark, files.rstrip("/"), schema
        spark.sql(f"create schema if not exists {schema}")

    def name(self, table):
        return f"{self.schema}.{table}"

    def table(self, table):
        return self.spark.table(self.name(table))

    def read(self, folder, pattern):
        df = self.spark.read.csv(f"{self.files}/{folder}/{pattern}", header=True)
        return df.select(*[F.trim(c).alias(c) for c in df.columns])

    def has(self, table):
        return self.spark.catalog.tableExists(self.name(table))

    def load_history_table(self, table, new, key, tracked, day):
        """Close the versions that changed and open new ones, in one MERGE."""
        new = new.withColumn("valid_from", F.lit(day).cast("date")).withColumn("valid_to", F.lit(FOREVER).cast("date"))
        if not self.has(table):
            new.write.format("delta").saveAsTable(self.name(table))
            return
        current = self.table(table).where(F.col("valid_to") == FOREVER)
        same = F.lit(True)
        for c in tracked:
            same = same & F.col(f"n.{c}").eqNullSafe(F.col(f"c.{c}"))
        changed = new.alias("n").join(current.alias("c"), (F.col(f"n.{key}") == F.col(f"c.{key}")) & same, "left_anti")
        changed = changed.localCheckpoint()
        # one row to close the old version (matched on the key) and one to insert the new version (no match)
        source = changed.withColumn("match", F.col(key)).unionByName(changed.withColumn("match", F.lit(None).cast("string")))
        (DeltaTable.forName(self.spark, self.name(table)).alias("t")
         .merge(source.alias("s"), f"t.{key} = s.match and t.valid_to = date'{FOREVER}'")
         .whenMatchedUpdate(set={"valid_to": "s.valid_from"})
         .whenNotMatchedInsert(condition="s.match is null", values={c: f"s.{c}" for c in new.columns})
         .execute())

    def load_day(self, folder, day=ALWAYS, has_products=True):
        region = F.create_map(*[F.lit(x) for kv in REGIONS.items() for x in kv])
        customers = first(self.read(folder, "customers*.csv").where("customer_id <> ''"), ["customer_id"],
                          [F.coalesce("email", F.lit("")) == "", "signup_date"])
        self.load_history_table("dim_customer", customers.select(
            "customer_id", F.concat_ws(" ", "first_name", "last_name").alias("full_name"), "city",
            F.coalesce(region[F.lower("region")], F.lit("Unknown")).alias("region"), "segment"),
            "customer_id", ["city", "region", "segment"], day)

        if has_products:
            products = self.read(folder, "products*.csv").withColumn("category", F.expr("nullif(category, '')"))
            known = products.select("subcategory", "category")
            if self.has("dim_product"):
                known = known.unionByName(self.table("dim_product").where(F.col("valid_to") == FOREVER)
                                          .select("subcategory", "category"))
            known = known.groupBy("subcategory").agg(F.max("category").alias("known"))
            products = products.join(known, "subcategory", "left").select(
                "product_id", "product_name", F.coalesce("category", "known").alias("category"), "subcategory",
                money("unit_cost").alias("unit_cost"), money("list_price").alias("list_price"))
            self.load_history_table("dim_product", products, "product_id",
                                    ["unit_cost", "list_price", "category", "subcategory"], day)
        self.load_sales(folder)

    def load_sales(self, folder):
        orders = first(self.read(folder, "orders*.csv"), ["order_id"], ["order_date"]).select(
            "order_id", parse_date("order_date").alias("order_date"), "customer_id", "store_id", "order_status")
        lines = first(self.read(folder, "order_lines*.csv").withColumn("line_number", F.col("line_number").cast("int")),
                      ["order_id", "line_number"], ["product_id"])
        c, p = self.table("dim_customer").alias("c"), self.table("dim_product").alias("p")
        gross = F.col("quantity") * F.col("unit_price")
        new = (lines.select("order_id", "line_number", "product_id", F.col("quantity").cast("int").alias("quantity"),
                            money("unit_price").alias("unit_price"),
                            F.coalesce(F.col("discount_pct").cast("decimal(4,2)"), F.lit(0)).alias("discount_pct"))
               .where("quantity > 0")
               .join(orders.where("order_date is not null and order_status <> 'Cancelled'"), "order_id").alias("o")
               .join(c, F.expr("c.customer_id = o.customer_id and o.order_date >= c.valid_from and o.order_date < c.valid_to"), "left")
               .join(p, F.expr("p.product_id = o.product_id and o.order_date >= p.valid_from and o.order_date < p.valid_to"), "left")
               .withColumn("net", (gross - F.round(gross * F.col("discount_pct"), 2)).cast("decimal(14,2)"))
               .withColumn("cost", (F.col("quantity") * F.col("p.unit_cost")).cast("decimal(14,2)"))
               .select("o.order_id", "line_number", "order_date", "store_id", "order_status",
                       F.coalesce("c.customer_id", F.lit("UNKNOWN")).alias("customer_id"),
                       F.coalesce("c.valid_from", F.lit(ALWAYS).cast("date")).alias("customer_from"),
                       "o.product_id", F.col("p.valid_from").alias("product_from"), "quantity",
                       F.col("net").alias("net_sales"), F.col("cost").alias("cost_amount"),
                       (F.col("net") - F.col("cost")).cast("decimal(14,2)").alias("gross_profit")))
        if not self.has("fact_sales"):
            new.write.format("delta").saveAsTable(self.name("fact_sales"))
            return
        fact = DeltaTable.forName(self.spark, self.name("fact_sales"))
        (fact.alias("t").merge(orders.alias("s"), "t.order_id = s.order_id")
         .whenMatchedDelete(condition="s.order_status = 'Cancelled'")
         .whenMatchedUpdate(condition="s.order_status <> t.order_status", set={"order_status": "s.order_status"})
         .execute())
        (fact.alias("t").merge(new.alias("s"), "t.order_id = s.order_id and t.line_number = s.line_number")
         .whenNotMatchedInsertAll().execute())

    # ------------------------------------------------------------------ recovery
    def versions(self):
        """The current version number of each table. Written down before every load, it is the way back."""
        return {t: self.spark.sql(f"describe history {self.name(t)} limit 1").first()["version"] for t in TABLES}

    def restore(self, versions):
        for table, version in versions.items():
            self.spark.sql(f"restore table {self.name(table)} to version as of {version}")
