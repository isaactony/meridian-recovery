# Meridian Retail: recovering from a bad load in Microsoft Fabric

A wrong file is loaded into a sales warehouse on purpose, three more days are loaded on top of it, and then the tables are brought back in four different ways. Every result is compared, row by row, with a warehouse that got the correct file. Meridian Retail Co is made up, and so is the data.

![What was loaded, the four ways back and the warehouse they are compared with](images/architecture.png)

## The wrong file

The file of 5 January 2026 has two mistakes, and every load that reads it reports `Succeeded`.

| Mistake | What it does |
| --- | --- |
| All 336 unit costs include 20% VAT | 334 products get a new version that never happened, and sales from 5 January on show too little profit |
| The 585 orders of 15 to 21 December are marked Cancelled | the load deletes their 1,163 sales lines, £354,619.35 |

On 6, 7 and 8 January correct files are loaded on top. They hold changes that a recovery must not lose, such as customers who moved, two real price changes and two of the wrongly cancelled orders coming back as returned. The January targets of the 16 stores are typed straight into the warehouse and exist in no file.

## Four ways back

| | Way back | Time | Difference from the correct tables | What it costs |
| --- | --- | --- | --- | --- |
| 1 | Restore the warehouse in place, load four days again | under 30 s + 40 s | 16 targets missing | everything after the restore point is gone, in every table |
| 2 | Clone the six loaded tables back, load four days again | 3 s + 46 s | none | the tables start a new history |
| 3 | Repair the wrong rows with SQL | 33 s | none | six statements that fit this one mistake |
| 4 | `RESTORE` three Delta tables in the lakehouse, load four days again | 14 s + 82 s | none | only works while the old files are there |

The times are single runs on a small amount of data. They show that none of the ways is slow here, and not which one is fastest.

**Bringing back only the two tables that look wrong is a trap.** `dim_product` and `fact_sales` are the only damaged tables, but the later days also changed `dim_customer`. Loading those days again over customers from the future left 4 customer versions too many and counted 5 sales lines twice. Restore every table that the load writes.

After the recovery, 9 January was loaded everywhere as a normal day. Every warehouse and the lakehouse still equal the correct tables, apart from the 16 targets that way 1 lost. The correct warehouse then holds 101,218 lines, 51,189 orders and £28,926,341.66 of net sales.

![The three recovered warehouses and the lakehouse after 9 January](images/next_day.png)

## What is in here

| Folder | Contents |
| --- | --- |
| `data/incoming` | the daily files from 4 January, with the wrong one on the 5th |
| `data/corrected` | the correct file for 5 January |
| `sql/find_damage.sql` | the queries that show what the load changed |
| `sql/clone_back.sql`, `sql/repair.sql` | ways 2 and 3 |
| `lakehouse/star.py` | the same star schema in Spark and Delta, with `versions()` and `restore()` |
| `notebooks/` | the code and the steps of the Fabric notebook |
| `tests/` | the expected tables worked out in plain Python, and the lakehouse recovery on local Spark |

The warehouse is loaded by the unchanged code of [meridian-warehouse-tsql](https://github.com/isaactony/meridian-warehouse-tsql), downloaded at a fixed commit.

## Run it

**In Fabric.** Run this in any notebook on a capacity. It creates the workspace `Meridian Recovery`, a lakehouse and the notebook `nb_recovery`.

```python
import requests
exec(requests.get("https://raw.githubusercontent.com/isaactony/meridian-recovery/main/deploy/deploy.py").text)
deploy()
```

Then run the cells of `nb_recovery` from the top. Before the cell of way 1, restore `wh_restore` in the portal, under Settings, Restore points. The notebook can create a restore point, but its sign-in was refused with `InsufficientScopes` when it asked for the restore.

**On your own machine.** The tests need Java 17 and a checkout of the warehouse project.

```bash
git clone https://github.com/isaactony/meridian-warehouse-tsql base
pip install -r requirements-dev.txt
pytest tests
```

GitHub Actions runs the same tests on every pull request. The T-SQL of ways 1 to 3 needs a Fabric Warehouse, so there it is only checked for its form.

## Good to know

- **Write down the time before a load.** Cloning needs a moment just before the bad load, in UTC. `RESTORE` in Delta needs the version number of each table.
- **A swapped table can't go back again.** After the clone took the name of `dim_product`, Fabric refused to clone it from before the swap with error 12515. The scripts keep the first clones in the schema `before_incident` for that reason.
- **Retention is the limit.** A warehouse keeps its history for 30 days unless you [set it to anything from 1 to 120](https://learn.microsoft.com/fabric/data-warehouse/data-retention). In a lakehouse, `VACUUM` removes the files an old version needs. The notebook shows it on a copy of one table, where `RESTORE` then fails with "Not all files from version 0 are available in file system".
- **Only a workspace admin can restore in place.** Members and contributors can create restore points. [The documentation](https://learn.microsoft.com/fabric/data-warehouse/restore-in-place) lists what goes back with the warehouse.
