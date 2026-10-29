-- Calculate number of total tests run for a given virus (RSV, COVID, and influenza), and number of positive test results.
--
-- We chose LOINCs to include based on an analysis of the lab tests table. For each virus (RSV, flu, covid), we queried the lab results table and counted the number of times distinct LOINCs were used when the lab description included the virus name. That is, we did a regex string search on the lab description and lab name fields, looking for terms like "RSV", "syncytial", "covid", "Sars-COV-2", "coronavirus", etc.
--
-- We kept each of the common (frequency > ~10 within some date range) LOINCs if another source agreed the test was for a virus of interest.
-- We excluded antibody tests (IgG, etc) since these can indicate current or previous (within the last x months) infection.
--
-- Sometimes we split flu panel tests (if subtests have different LOINCs), sometimes we collapse them (if subtests have the same LOINC and we can't differentiate virus).
-- All other panel tests (flu + covid, flu + rsv) were dropped because either they generate subtests with their own LOINCs (which will thus show up anyway) or results by virus were indistinguishable.
-- So a lot of the complex logic is handling panels.
--
-- This runs on the vendor's side and FAILS AS WRITTEN: find and replace patient_id with the vendor's patient identifier column before you run it.
WITH cyclo_loincs AS (
    SELECT '41436-7' AS loinc UNION ALL
    SELECT '10659-1' UNION ALL
    SELECT '38403-2' UNION ALL
    SELECT '50313-6'
),
covid_loincs AS (
    SELECT '94500-6' AS loinc UNION ALL
    SELECT '94759-8' UNION ALL
    SELECT '94559-2' UNION ALL
    SELECT '95209-3' UNION ALL
    SELECT '94531-1' UNION ALL
    SELECT '94306-8' UNION ALL
    SELECT '94558-4' UNION ALL
    SELECT '96119-3' UNION ALL
    SELECT '94760-6' UNION ALL
    SELECT '94534-5' UNION ALL
    SELECT '94565-9' UNION ALL
    SELECT '94309-2' UNION ALL
    SELECT '60275-5' UNION ALL
    SELECT '95409-9' UNION ALL
    SELECT '94533-7' UNION ALL
    SELECT '94316-7' UNION ALL
    SELECT '94308-4' UNION ALL
    SELECT '96603-6' UNION ALL
    SELECT '95608-6' UNION ALL
    SELECT '94845-5' UNION ALL
    SELECT '97097-0' UNION ALL
    SELECT '94756-4'
),
rsv_loincs AS (
    SELECT '40987-0' AS loinc UNION ALL
    SELECT '82176-9' UNION ALL
    SELECT '76089-2' UNION ALL
    SELECT '40988-8' UNION ALL
    SELECT '31950-9' UNION ALL
    SELECT '92131-2' UNION ALL
    SELECT '72885-7' UNION ALL
    SELECT '80597-8' UNION ALL
    SELECT '80598-6' UNION ALL
    SELECT '5876-8' UNION ALL
    SELECT '77022-2' UNION ALL
    SELECT '30075-6' UNION ALL
    SELECT '85479-4' UNION ALL
    SELECT '30076-4' UNION ALL
    SELECT '68966-1' UNION ALL
    SELECT '91795-5' UNION ALL
    SELECT '92957-0' UNION ALL
    SELECT '77023-0' UNION ALL
    SELECT '5877-6' UNION ALL
    SELECT '14129-1' UNION ALL
    SELECT '33045-6' UNION ALL
    SELECT '77390-3' UNION ALL
    SELECT '5874-3' UNION ALL
    SELECT '55100-2'
),
flu_loincs AS (
    SELECT '34487-9' AS loinc UNION ALL
    SELECT '40982-1' UNION ALL
    SELECT '43874-7' UNION ALL
    SELECT '43895-2' UNION ALL
    SELECT '82170-2' UNION ALL
    SELECT '82166-0' UNION ALL
    SELECT '92141-1' UNION ALL
    SELECT '92142-9' UNION ALL
    SELECT '76080-1' UNION ALL
    SELECT '76078-5' UNION ALL
    SELECT '31859-2' UNION ALL
    SELECT '31864-2' UNION ALL
    SELECT '82169-4' UNION ALL
    SELECT '82167-8' UNION ALL
    SELECT '80382-5' UNION ALL
    SELECT '80383-3' UNION ALL
    SELECT '82168-6' UNION ALL
    SELECT '44577-5' UNION ALL
    SELECT '46082-4' UNION ALL
    SELECT '46083-2' UNION ALL
    SELECT '55465-9' UNION ALL
    SELECT '85478-6' UNION ALL
    SELECT '77026-3' UNION ALL
    SELECT '77027-1' UNION ALL
    SELECT '77028-9' UNION ALL
    SELECT '92977-8' UNION ALL
    SELECT '55466-7' UNION ALL
    SELECT '5867-7' UNION ALL
    SELECT '49524-2' UNION all
    SELECT '22827-0' UNION ALL
    SELECT '49521-8' UNION ALL
    SELECT '85477-8' UNION ALL
    SELECT '5866-9' UNION ALL
    SELECT '5862-8' UNION ALL
    SELECT '92976-0' UNION ALL
    SELECT '40981-3' UNION ALL
    SELECT '48310-7' UNION ALL
    SELECT '44558-5' UNION ALL
    SELECT '44575-9' UNION ALL
    SELECT '44564-3' UNION ALL
    SELECT '5863-6' UNION ALL
    SELECT '6604-3' UNION ALL
    SELECT '38382-8' UNION ALL
    SELECT '44571-8' UNION ALL
    SELECT '76079-3' UNION ALL
    SELECT '38381-0' UNION ALL
    SELECT '53251-5' UNION ALL
    SELECT '49534-1'
),
--  The labs on the `flupanel_loincs` list are panels and test for both flu a
--  and flu b. These particular panels report each subtest as a different obs,
--  but with the same LOINC. We deduplicate later.
flupanel_loincs AS (
    SELECT '62462-7' AS loinc UNION ALL
    SELECT '72366-8' UNION ALL
    SELECT '48509-4' UNION ALL
    SELECT '24015-0' UNION ALL
    SELECT '72365-0' UNION ALL
    SELECT '44567-6' UNION ALL
    SELECT '33535-6' UNION ALL
    SELECT '61102-0' UNION ALL
    SELECT '72367-6' UNION ALL
    SELECT '72356-9' UNION ALL
    SELECT '6437-8'
),
flupanel_raw AS (
    SELECT
    	specimendate,
        COALESCE(addr.state, pnt.state) as state,
        COALESCE(addr.zip, pnt.zipcode) as zip,
        lab.patient_id,
        labloinc,
        resultqual
    FROM rwd_production.emr_lion.labresults lab
    -- TODO: any other NPI columns in the lab table that we can use as secondary
    -- sources of location? No, but we could join encounters table on for more
    -- NPI info.
    LEFT JOIN rwd_production.claims.dim_npi_hcp_address addr
        ON lab.provider_npi = addr.npi
    LEFT JOIN rwd_production.emr_lion.patient pnt
        ON lab.patient_id = pnt.patient_id
    WHERE
        labloinc IN (SELECT loinc FROM flupanel_loincs)
),
--  The labs on the `flupanel_loincs` list are panels and test for both flu a
--  and flu b. These particular panels report each subtest as a different obs,
--  but with the same LOINC. Collapse duplicate LOINCs within a
--  `patient_id`-`specimendatetime` combo. If any of the duplicate
--  obs has a positive, count the panel as positive.
flupanel_deduplicated AS (
    SELECT
    	specimendate,
        state,
        zip,
        patient_id,
        labloinc,
        CASE WHEN SUM(CASE WHEN resultqual IN ('DETECTED', 'POSITIVE') THEN 1 ELSE 0 END) >= 1
            THEN 'POSITIVE'
            ELSE 'NEGATIVE'
        END AS resultqual
    FROM flupanel_raw
    GROUP BY
        labloinc,
        patient_id,
        specimendate,
        state,
        zip
),
flupanel_counts_pnt AS (
    SELECT
    	patient_id,
        specimendate,
        state,
        zip,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM flupanel_loincs)
                and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
            END
        ) AS flupanel_pos,
        sum(
                CASE WHEN labloinc IN (SELECT loinc FROM flupanel_loincs)
                THEN 1
                ELSE 0
            END
        ) AS flupanel_denom
    FROM flupanel_deduplicated lab
    GROUP by
    	patient_id,
        specimendate,
        state,
        zip
    ORDER BY specimendate
),
-- Deduping the positives so we only count one positive lab per pnt per day
flupanel_counts AS (
    select
        specimendate,
        state,
        zip,
        sum(
            CASE WHEN flupanel_pos > 0
                THEN 1
                ELSE 0
            END
        ) AS flupanel_pos,
        sum(
                CASE WHEN flupanel_denom > 0
                THEN 1
                ELSE 0
            END
        ) AS flupanel_denom
    FROM flupanel_counts_pnt lab
    GROUP BY
        specimendate,
        state,
        zip
    ORDER BY specimendate
),
othervirus_raw AS (
    SELECT
    	lab.patient_id,
        lab.specimendate,
        COALESCE(addr.state, pat.state) as state,
        COALESCE(addr.zip, pat.zipcode) as zip,
        labloinc,
        lab.resultqual
    FROM rwd_production.emr_lion.labresults lab
    LEFT JOIN rwd_production.claims.dim_npi_hcp_address addr
        ON lab.provider_npi = addr.npi
    LEFT JOIN rwd_production.emr_lion.patient pat
        ON lab.patient_id = pat.patient_id
    WHERE
        labloinc IN (SELECT loinc FROM covid_loincs)
        OR labloinc IN (SELECT loinc FROM flu_loincs)
        OR labloinc IN (SELECT loinc FROM rsv_loincs)
        OR labloinc IN (SELECT loinc FROM cyclo_loincs) 
),
othervirus_counts_pnt AS (
    SELECT
    	patient_id,
        specimendate,
        state,
        zip,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM covid_loincs)
                and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
            END
        ) AS covid_pos,
        -- TODO: Many tests have a "NI" (no information) result IN resultqual. These
        -- are not the same as a negative/not detected result. Right now, our
        -- denominator counts all tests with that LOINC (including those with a "NI"
        -- result). Should we be excluding these?
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM covid_loincs)
                THEN 1
                ELSE 0
            END
        ) AS covid_denom,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM flu_loincs)
             and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
        END
        ) AS flu_pos,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM flu_loincs)
                THEN 1
                ELSE 0
            END
        ) AS flu_denom,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM rsv_loincs)
                and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
            END
        ) AS rsv_pos,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM rsv_loincs)
                THEN 1
                ELSE 0
            END
        ) AS rsv_denom,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM cyclo_loincs)
                and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
            END
        ) AS cyclo_pos,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM cyclo_loincs)
                THEN 1
                ELSE 0
            END
        ) AS cyclo_denom
    FROM othervirus_raw
    GROUP BY
    	patient_id,
        specimendate,
        state,
        zip
    ORDER BY specimendate
),
othervirus_counts AS (
	select
        specimendate,
        state,
        zip,
        sum(
            CASE WHEN covid_pos > 0
                THEN 1
                ELSE 0
            END
        ) AS covid_pos,
        sum(
            CASE WHEN covid_denom > 0
                THEN 1
                ELSE 0
            END
        ) AS covid_denom,
        sum(
            CASE WHEN flu_pos > 0
                THEN 1
                ELSE 0
        END
        ) AS flu_pos,
        sum(
            CASE WHEN flu_denom > 0
                THEN 1
                ELSE 0
            END
        ) AS flu_denom,
        sum(
            CASE WHEN rsv_pos > 0
                THEN 1
                ELSE 0
            END
        ) AS rsv_pos,
        sum(
            CASE WHEN rsv_denom > 0
                THEN 1
                ELSE 0
            END
        ) AS rsv_denom,
        sum(
            CASE WHEN cyclo_pos > 0
                THEN 1
                ELSE 0
            END
        ) AS cyclo_pos,
        sum(
            CASE WHEN cyclo_denom > 0
                THEN 1
                ELSE 0
            END
        ) AS cyclo_denom
    FROM othervirus_counts_pnt
    GROUP by
        specimendate,
        state,
        zip
    ORDER BY specimendate
)
SELECT
    COALESCE(fc.specimendate, oc.specimendate) as specimendate,
    COALESCE(fc.state, oc.state) as state,
    COALESCE(fc.zip, oc.zip) as zip,
    oc.covid_pos,
    oc.covid_denom,
    COALESCE(oc.flu_pos, 0) + COALESCE(fc.flupanel_pos, 0) AS flu_pos,
    COALESCE(oc.flu_denom, 0) + COALESCE(fc.flupanel_denom, 0) AS flu_denom,
    oc.rsv_pos,
    oc.rsv_denom,
    oc.cyclo_pos,
    oc.cyclo_denom
FROM othervirus_counts oc
-- Use full join in case panel tests include dates that other tests don't.
FULL JOIN flupanel_counts fc
    ON oc.specimendate = fc.specimendate
    and oc.state = fc.state
    and oc.zip = fc.zip
;