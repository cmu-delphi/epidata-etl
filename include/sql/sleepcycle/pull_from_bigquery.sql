-- Source is partitioned on `date` (DAY), so this WHERE prunes partitions rather
-- than scanning the full table. Rolling lookback keeps the pull volume bounded.
SELECT * FROM {{ params.table }}
WHERE `{{ params.date_col }}` >= DATE_SUB(CURRENT_DATE(), INTERVAL {{ params.lookback_months }} MONTH);
