-- Calculate number of total medical encounters (due to all causes), and number of medical encounters due to RSV, COVID, and influenza.
-- For each virus, we calculate encounters directly attributed to that virus, and directly-attributable encounters + presumed encounters (when cough and fever are present)
-- We also include positive lab tests for the viruses of interest.
WITH covid_loincs AS (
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
        lab.specimendate,
        lab.nickel_patient_id,
        specimendatetime,
        labloinc,
        resultqual
    FROM rwd_production.emr_lion.labresults lab
    WHERE
        labloinc IN (SELECT loinc FROM flupanel_loincs)
),
--  The labs on the `flupanel_loincs` list are panels and test for both flu a
--  and flu b. These particular panels report each subtest as a different obs,
--  but with the same LOINC. Collapse duplicate LOINCs within a
--  `nickel_patient_id`-`specimendatetime` combo. If any of the duplicate
--  obs has a positive, count the panel as positive.
flupanel_deduplicated AS (
    SELECT
        specimendate,
        nickel_patient_id,
        specimendatetime,
        labloinc,
        CASE WHEN COUNT(resultqual IN ('DETECTED', 'POSITIVE')) >= 1
            THEN 'POSITIVE'
            ELSE 'NEGATIVE'
        END AS resultqual
    FROM flupanel_raw
    GROUP BY
        labloinc,
        nickel_patient_id,
        specimendatetime,
        specimendate
),
flupanel_counts AS (
    SELECT
        specimendate,
        nickel_patient_id,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM flupanel_loincs)
                and resultqual = 'POSITIVE'
                THEN 1
                ELSE 0
            END
        ) AS flupanel_pos
    FROM flupanel_deduplicated lab
    GROUP BY
        specimendate,
        nickel_patient_id
    ORDER BY specimendate
),
othervirus_raw AS (
    SELECT
        lab.specimendate,
        lab.nickel_patient_id,
        labloinc,
        lab.resultqual
    FROM rwd_production.emr_lion.labresults lab
    WHERE
        labloinc IN (SELECT loinc FROM covid_loincs)
        OR labloinc IN (SELECT loinc FROM flu_loincs)
        OR labloinc IN (SELECT loinc FROM rsv_loincs)
),
othervirus_counts AS (
    SELECT
        specimendate,
        nickel_patient_id,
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
        -- result). Should we be excluding these?,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM flu_loincs)
             and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
        END
        ) AS flu_pos,
        sum(
            CASE WHEN labloinc IN (SELECT loinc FROM rsv_loincs)
                and resultqual IN ('DETECTED', 'POSITIVE')
                THEN 1
                ELSE 0
            END
        ) AS rsv_pos
    FROM othervirus_raw
    GROUP BY
        specimendate,
        nickel_patient_id
    ORDER BY specimendate
),
labresults_by_patient as (
    SELECT
        COALESCE(fc.specimendate, oc.specimendate) as specimendate,
        COALESCE(fc.nickel_patient_id, oc.nickel_patient_id) as nickel_patient_id,
        oc.covid_pos,
        COALESCE(oc.flu_pos, 0) + COALESCE(fc.flupanel_pos, 0) AS flu_pos,
        oc.rsv_pos
    FROM othervirus_counts oc
    -- Use full join in case panel tests include dates that other tests don't.
    FULL JOIN flupanel_counts fc
        ON oc.specimendate = fc.specimendate
        and oc.nickel_patient_id = fc.nickel_patient_id
    -- TODO: Performance nit. Could filter out bad data here
),
filtered_enc as (
    (select
        -- Fill reference_date as best we can
        case
            -- Prefer admitdate for inpatient visits, but fill with encounterdate
            -- if not available
            when enc.encountertype = 'IP' then coalesce(enc.admitdate, enc.encounterdate)
            -- And do the opposite for all other encounter types, since it's
            -- not clear exactly what admitdate means in a non-inpatient
            -- setting.
            else coalesce(enc.encounterdate, enc.admitdate)
        end as reference_date,
        enc.encountertype,
        enc.nickel_patient_id,
        enc.encounterid,
        addr.state,
        addr.zip
    from rwd_production.emr_lion.encounter enc
    -- Join on NPI info to get location of care. Treat primary_npi as main
    -- source of location info, but if unavailable, try all of the other NPI
    -- columns.
    join rwd_production.claims.dim_npi_hcp_address addr
        on COALESCE(enc.primary_npi, enc.attending_npi, enc.admitting_npi, enc.performing_npi) = addr.npi
    )
   	union
   	(select
        -- Fill reference_date as best we can
        case
            -- Prefer admitdate for inpatient visits, but fill with admitdate
            -- if not available
            when enc.encountertype = 'IP' then coalesce(enc.admitdate, enc.encounterdate)
            -- And do the opposite for all other encounter types, since it's
            -- not clear exactly what admitdate means in a non-inpatient
            -- setting.
            else coalesce(enc.encounterdate, enc.admitdate)
        end as reference_date,
        -- Grouping together encountertypes
        -- Note: add encountertype to the where clause at the bottom if adding here as well
        case
        	when enc.encountertype in ('IP') then 'delphi_IP'
        	when enc.encountertype in ('TH', 'AV', 'OA') then 'delphi_OP'
        	when enc.encountertype in ('ED', 'OS') then 'delphi_ED'
        end as encountertype,
        enc.nickel_patient_id,
        enc.encounterid,
        addr.state,
        addr.zip
    from rwd_production.emr_lion.encounter enc
    -- Join on NPI info to get location of care. Treat primary_npi as main
    -- source of location info, but if unavailable, try all of the other NPI
    -- columns.
    join rwd_production.claims.dim_npi_hcp_address addr
        on COALESCE(enc.primary_npi, enc.attending_npi, enc.admitting_npi, enc.performing_npi) = addr.npi
    where
    	enc.encountertype in ('IP', 'TH', 'AV', 'OA', 'ED', 'OS')
    )
),
patient_dx as (
    select
        filtered_enc.*,
        case
            when dxcode like '%J09%' or dxcode like '%J10%' or dxcode like '%J11%' then 1
            else 0
        end as flu1,
        case
            when dxcode like '%J06.9%' then 1
            else 0
        end as uri,
        case
            when dxcode like '%R50.9%' then 1
            else 0
        end as fever,
        case
            when dxcode like '%J00%' or dxcode like '%J01.9%' or dxcode like '%J02.8%'
                or dxcode like '%J02.9%' or dxcode like '%J05.1%' or dxcode like '%J20.9%'
                or dxcode like '%R05.1%' then 1
            else 0
        end as cough,
        case
            when dxcode like '%B97.4%' or dxcode like '%J12.1%' or dxcode like '%J20.5%' 
                or dxcode like '%J21.0%' then 1
            else 0
        end as rsv,
        case
            when dxcode like '%U07.1%' or dxcode like '%J12.82%' then 1
            else 0
        end as covid,
        case
        	when dxcode like '%A00%' or dxcode like '%A01%' or dxcode like '%A02%'
        		or dxcode like '%A03%' or dxcode like '%A04%' or dxcode like '%A05%'
        		or dxcode like '%A06%' or dxcode like '%A07%' or dxcode like '%A08%'
        		or dxcode like '%A09%' or dxcode like '%R19.7%' then 1
        end as diarrhea,
        -- <0, 0-4, 5-17, 18-49, 50-64, 65+
        case
	        when DATEDIFF(year, pnt.birthdate, getdate()) < 1 then '<0'
        	when DATEDIFF(year, pnt.birthdate, getdate()) < 5 then '0-4'
        	when DATEDIFF(year, pnt.birthdate, getdate()) < 18 then '5-17'
        	when DATEDIFF(year, pnt.birthdate, getdate()) < 50 then '18-49'
        	when DATEDIFF(year, pnt.birthdate, getdate()) < 65 then '50-64'
        	when DATEDIFF(year, pnt.birthdate, getdate()) >= 65 then '65+'
        	else NULL
        end as age_group,
        case when sum(covid_pos) > 0 then 1 else 0 end as covid_lab_pos,
        case when sum(flu_pos) > 0 then 1 else 0 end as flu_lab_pos,
        case when sum(rsv_pos) > 0 then 1 else 0 end as rsv_lab_pos
    from filtered_enc
    -- Duplicates each encounter obs for every diagnosis for that patient
    -- within a 28 day window (14 days on either side), _even if the diagnosis
    -- was in a different setting (inpatient, ambulatory, etc) or associated
    -- with a different encounter for that patient_. We use 14 days because
    -- respiratory infections last about that long.
    -- Diarrhea dxcodes are the exception: they're only matched to the same
    -- encounter (via encounterid), not via the 28 day window, since we want
    -- diarrhea diagnoses tied specifically to the encounter they occurred in.
    left join
        -- Ignore diagnoses with NULL dxcode.
        -- We don't know if those belong in the numerator or denominator.
        -- This removes ~1% of diagnose
        (select * from rwd_production.emr_lion.diagnosis where dxcode is not NULL) as dx
        on filtered_enc.nickel_patient_id = dx.nickel_patient_id
            and (
                (
                    not (dx.dxcode like '%A00%' or dx.dxcode like '%A01%' or dx.dxcode like '%A02%'
                        or dx.dxcode like '%A03%' or dx.dxcode like '%A04%' or dx.dxcode like '%A05%'
                        or dx.dxcode like '%A06%' or dx.dxcode like '%A07%' or dx.dxcode like '%A08%'
                        or dx.dxcode like '%A09%' or dx.dxcode like '%R19.7%')
                    and dx.dxdate between DATEADD(day, -14, filtered_enc.reference_date) and DATEADD(day, 14, filtered_enc.reference_date)
                )
                or
                (
                    (dx.dxcode like '%A00%' or dx.dxcode like '%A01%' or dx.dxcode like '%A02%'
                        or dx.dxcode like '%A03%' or dx.dxcode like '%A04%' or dx.dxcode like '%A05%'
                        or dx.dxcode like '%A06%' or dx.dxcode like '%A07%' or dx.dxcode like '%A08%'
                        or dx.dxcode like '%A09%' or dx.dxcode like '%R19.7%')
                    and dx.encounterid = filtered_enc.encounterid
                )
            )
    left join
        labresults_by_patient as labs
        on filtered_enc.nickel_patient_id = labs.nickel_patient_id
            and labs.specimendate between DATEADD(day, -14, filtered_enc.reference_date) and DATEADD(day, 14, filtered_enc.reference_date)
    left join
    	rwd_production.emr_lion.patient as pnt
    	on filtered_enc.nickel_patient_id = pnt.nickel_patient_id
    where
        filtered_enc.reference_date is not null
    group by
    	filtered_enc.reference_date,
    	filtered_enc.encountertype,
        filtered_enc.nickel_patient_id,
        filtered_enc.encounterid,
        filtered_enc.state,
        filtered_enc.zip,
        pnt.birthdate,
        dx.dxcode
),
patient_symptoms_by_day as (
    select
        reference_date,
        state,
        zip,
        encountertype,
        nickel_patient_id,
        age_group,
        -- Find _any_ positive result within the 28-day window around a
        -- encounter + reference date
        case when sum(flu1) > 0 then 1 else 0 end as flu1,
        case when sum(uri) > 0 then 1 else 0 end as uri,
        case when sum(fever) > 0 then 1 else 0 end as fever,
        case when sum(cough) > 0 then 1 else 0 end as cough,
        case when sum(rsv) > 0 then 1 else 0 end as rsv,
        case when sum(covid) > 0 then 1 else 0 end as covid,
        case when sum(covid_lab_pos) > 0 then 1 else 0 end as covid_lab_pos,
        case when sum(flu_lab_pos) > 0 then 1 else 0 end as flu_lab_pos,
        case when sum(rsv_lab_pos) > 0 then 1 else 0 end as rsv_lab_pos,
        case when sum(diarrhea) > 0 then 1 else 0 end as diarrhea
    from patient_dx
    group by
        -- We only care about nickel_patient_id + reference_date +
        -- encountertype combo, but we need to track the other descriptive
        -- fields, so include them here.
        -- Group by nickel_patient_id, not encounterid, so that each patient is only included once per day + encountertype, no matter how many times they went to the doctor.
        -- We see something like 1% of patients have duplicate encounters (up to ~100 per day).
        -- This prevents those all from being counted.
        reference_date,
        state,
        zip,
        encountertype,
        nickel_patient_id,
        age_group
)
select
    state,
    zip,
    age_group,
    encountertype,
    reference_date,
    count(distinct nickel_patient_id) as total_encounters,
    sum(case when flu1 > 0 or flu_lab_pos > 0 then 1 else 0 end) as flu1,
    sum(case
	    	when uri > 0 then 1
            when cough > 0 and fever > 0 then 1
            else 0
        end) as resp_synd,
    sum(case when rsv > 0 or rsv_lab_pos > 0 then 1 else 0 end) as rsv,
    sum(case when covid > 0 or covid_lab_pos > 0 then 1 else 0 end) as covid,
    sum(case when diarrhea > 0 then 1 else 0 end) as diarrhea
from
    patient_symptoms_by_day
----------------------------------------------------------------------------------
-- DEVELOPMENT ONLY -- DEVELOPMENT ONLY -- DEVELOPMENT ONLY -- DEVELOPMENT ONLY --
----- DO NOT USE THIS WHERE CLAUSE IN PRODUCTION UNLESS RONI WANTS LESS DATA -----
----------------------------------------------------------------------------------
where
    reference_date between DATEADD(day, -60, getdate()) and DATEADD(day, -30, getdate())
group by
    state,
    zip,
    age_group,
    encountertype,
    reference_date
order by
    reference_date desc
;
