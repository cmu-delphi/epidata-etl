-- This script detects uncompressed data in the wake of a patch and compresses it.

-- Overall approach
/*
1. Select candidates (data that looks like it contains uncompressed data)
2. Select actual candidate set members (with full data)
3. Narrow down to set members for which exists
    a. a member in the "identical" (key-based) set with a closing date matching our opening date
    WRONG? DEPRECATED. b. a member in the "identical" (key-based) set with an opening date matching our closing date
4. Loop through the set in 3
    a. Adjust the closing date of the prior version
    b. delete self

NOTES: In production, we are likely to want optimizations at some point depending on when we want to run
this process.

It MAY be possible to do this without a for loop, but it was much easier to get it up and running using one.
*/

DO $$

DECLARE
    record_to_crunch RECORD;

BEGIN
    DROP TABLE IF EXISTS CrunchMe;

    -- 1. Select candidates
    CREATE TABLE CrunchMe AS
    WITH crunching_candidates AS
    (
        SELECT
            IpKey,
            --opening_date,
            Val,
            count(*)
            /* ,
            pipeline_run_id,
            Comments  */
        FROM
            ip_test_versions
        GROUP BY
            --opening_date,
            IpKey,
            Val
        HAVING
            count(*) > 1
    ),
    -- 2. Select actual set members (with full data)
    candidate_data AS
    (
        SELECT
            ip_test_versions.IpKey,
            ip_test_versions.opening_date,
            ip_test_versions.closing_date,
            ip_test_versions.Val,
            ip_test_versions.pipeline_run_id
        FROM
            ip_test_versions
            INNER JOIN crunching_candidates
            ON ip_test_versions.ipKey = crunching_candidates.ipKey
                AND ip_test_versions.Val = crunching_candidates.Val
    ),
    /*
    3. Narrow down to set members for which exists
        a. a member in the "identical" (key-based) set with a closing date matching our opening date
        WRONG? DEPRECATED. b. a member in the "identical" (key-based) set with an opening date matching our closing date
    */
    crunchable AS
    (
        SELECT
            IpKey,
            opening_date,
            closing_date,
            Val,
            pipeline_run_id
        FROM
            candidate_data
        WHERE
            -- a. a member in the "identical" (key-based) set with a closing date matching our opening date
            EXISTS
            (
                SELECT
                    IpKey
                FROM
                    candidate_data cd2
                WHERE
                    candidate_data.IpKey = cd2.IpKey
                    AND candidate_data.opening_date = cd2.closing_date
            )
            -- b. a member in the "identical" (key-based) set with an opening date matching our closing date
            /* AND EXISTS
            (
                SELECT
                    IpKey
                FROM
                    candidate_data cd2
                WHERE
                    candidate_data.IpKey = cd2.IpKey
                    AND candidate_data.closing_date = cd2.opening_date
            ) */
    )
    SELECT
        IpKey,
        opening_date,
        closing_date,
        Val,
        pipeline_run_id
    FROM
        crunchable
    ;
