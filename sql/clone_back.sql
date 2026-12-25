-- Way 2: bring back the tables that the daily load writes, and leave everything else alone.
-- {before} is a moment just before the bad load, in UTC. {tables} is filled in by Python, one block per table.

-- name: clone
-- The table as it was, next to the damaged one. No data is copied. Python skips this when the clone is already
-- there, because a table that has been swapped starts a new history and can't be cloned from before the swap.
CREATE TABLE before_incident.{table} AS CLONE OF dw.{table} AT '{before}';

-- name: swap
-- The clone takes the name of the damaged table. Both statements commit together.
DROP TABLE dw.{table};
CREATE TABLE dw.{table} AS CLONE OF before_incident.{table};

-- name: forget_loads
-- Lets dw.usp_run_load accept the later folders again. The run log keeps what really happened.
DELETE FROM meta.load_history WHERE load_date >= '{bad_day}';
