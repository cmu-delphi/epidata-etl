-- Test case for the ICD-10 diagnosis-code classification logic in
-- encounters_pos_lab_in_numer_age_groups_NPI_addr.sql, specifically the
-- `dx_classified` CTE (lines 318-339) and the eight code-list CTEs it joins
-- against (flu1_dxcode_prefixes, uri_dxcodes, fever_dxcodes, cough_dxcodes,
-- rsv_dxcodes, covid_dxcodes, diarrhea_dxcode_prefixes, diarrhea_dxcodes).
--
-- Only creates a TEMP TABLE (dropped at the end) -- safe to run standalone,
-- does not touch any production table.
--
-- What we're checking:
--   1. Every code from the source table matches its own category (positive
--      cases), including subcodes under a Prefix root (e.g. J09.1, J09.10).
--   2. Prefix matching doesn't require a separator -- "J090" matches the
--      J09 prefix even without a dot, which is expected LIKE behavior, just
--      worth confirming explicitly.
--   3. Exact-match codes do NOT catch sibling subcodes that aren't
--      themselves in the list (e.g. R05 is Exact, so R05.2 must NOT match
--      cough even though it shares the "R05" root -- this is the main way
--      an Exact code could accidentally behave like a Prefix code if the
--      join were written wrong).
--   4. Prefix lists don't match codes just outside their range (A10 vs
--      A00-A09) or codes that are too short to satisfy the prefix (J1 vs
--      J10/J11).
--   5. An unrelated code (Z99.9) matches nothing.
--   6. Case sensitivity: Redshift string comparison (both `=` and `LIKE`)
--      is case-sensitive, so a lowercased code (e.g. "j09.1") will NOT
--      match. This isn't a bug in the query, but it means upstream data
--      quality matters -- included so you can see whether your data ever
--      has lowercased dxcodes (if this test's lowercase row unexpectedly
--      matches something in real data, something upstream is normalizing
--      case in a way this synthetic test doesn't capture).
--
-- This harness reproduces the eight code-list CTEs and the classification
-- CASE/JOIN logic verbatim from the production query. If the production
-- query's code lists or join conditions ever change, update both here to
-- keep this test meaningful.

CREATE TEMP TABLE test_dxcodes (
    test_label varchar(64),
    dxcode varchar(16),
    expected_flu1 int,
    expected_uri int,
    expected_fever int,
    expected_cough int,
    expected_rsv int,
    expected_covid int,
    expected_diarrhea int
);

INSERT INTO test_dxcodes VALUES
    -- flu1 prefixes: J09, J10, J11 -- root and subcode positive cases
    ('flu1_J09_root',        'J09',    1,0,0,0,0,0,0),
    ('flu1_J09_subcode',     'J09.1',  1,0,0,0,0,0,0),
    ('flu1_J09_subsubcode',  'J09.10', 1,0,0,0,0,0,0),
    ('flu1_J10_root',        'J10',    1,0,0,0,0,0,0),
    ('flu1_J10_subcode',     'J10.81', 1,0,0,0,0,0,0),
    ('flu1_J11_root',        'J11',    1,0,0,0,0,0,0),
    ('flu1_J11_subcode',     'J11.00', 1,0,0,0,0,0,0),
    ('flu1_no_separator',    'J090',   1,0,0,0,0,0,0),  -- LIKE 'J09%' matches even without a dot; documents behavior, not asserting it's "correct" ICD, just what the query does
    ('flu1_too_short',       'J1',     0,0,0,0,0,0,0),  -- must NOT match J10 or J11 -- too short to satisfy either prefix
    ('flu1_adjacent_code',   'J12',    0,0,0,0,0,0,0),  -- neighboring category, not in any prefix list

    -- uri exact: J06.9
    ('uri_exact',            'J06.9',  0,1,0,0,0,0,0),
    ('uri_parent_near_miss', 'J06',    0,0,0,0,0,0,0),  -- shorter parent code must NOT match an Exact entry
    ('uri_child_near_miss',  'J06.90', 0,0,0,0,0,0,0),  -- longer/different subcode must NOT match an Exact entry

    -- fever exact: R50.9
    ('fever_exact',          'R50.9',  0,0,1,0,0,0,0),
    ('fever_near_miss',      'R50',    0,0,0,0,0,0,0),

    -- cough exact: J00, J01.9, J02.8, J02.9, J05.1, J20.9, R05, R05.1
    ('cough_J00',            'J00',    0,0,0,1,0,0,0),
    ('cough_J01_9',          'J01.9',  0,0,0,1,0,0,0),
    ('cough_J02_8',          'J02.8',  0,0,0,1,0,0,0),
    ('cough_J02_9',          'J02.9',  0,0,0,1,0,0,0),
    ('cough_J05_1',          'J05.1',  0,0,0,1,0,0,0),
    ('cough_J20_9',          'J20.9',  0,0,0,1,0,0,0),
    ('cough_R05',            'R05',    0,0,0,1,0,0,0),
    ('cough_R05_1',          'R05.1',  0,0,0,1,0,0,0),
    -- The two cases below are the key regression check: R05 and J20.9 are
    -- Exact entries, so their un-listed siblings must NOT be swept in.
    ('cough_R05_2_near_miss','R05.2',  0,0,0,0,0,0,0),
    ('cough_J20_1_near_miss','J20.1',  0,0,0,0,0,0,0),

    -- rsv exact: B97.4, J12.1, J20.5, J21.0
    ('rsv_B97_4',            'B97.4',  0,0,0,0,1,0,0),
    ('rsv_J12_1',            'J12.1',  0,0,0,0,1,0,0),
    ('rsv_J20_5',            'J20.5',  0,0,0,0,1,0,0),
    ('rsv_J21_0',            'J21.0',  0,0,0,0,1,0,0),
    ('rsv_J21_near_miss',    'J21',    0,0,0,0,0,0,0),
    ('rsv_B97_40_near_miss', 'B97.40', 0,0,0,0,0,0,0),

    -- covid exact: U07.1, J12.82
    ('covid_U07_1',          'U07.1',  0,0,0,0,0,1,0),
    ('covid_J12_82',         'J12.82', 0,0,0,0,0,1,0),
    ('covid_J12_8_near_miss','J12.8',  0,0,0,0,0,0,0),

    -- diarrhea prefixes: A00-A09 -- root, subcode, and boundary near-misses
    ('diarrhea_A00_root',    'A00',    0,0,0,0,0,0,1),
    ('diarrhea_A00_subcode', 'A00.1',  0,0,0,0,0,0,1),
    ('diarrhea_A05_subcode', 'A05.9',  0,0,0,0,0,0,1),
    ('diarrhea_A09_root',    'A09',    0,0,0,0,0,0,1),
    ('diarrhea_A09_nosep',   'A090',   0,0,0,0,0,0,1),
    ('diarrhea_A10_near_miss','A10',   0,0,0,0,0,0,0),  -- just outside A00-A09
    ('diarrhea_too_short',   'A1',     0,0,0,0,0,0,0),  -- too short for any A0x prefix

    -- diarrhea exact: R19.7
    ('diarrhea_R19_7',       'R19.7',  0,0,0,0,0,0,1),
    ('diarrhea_R19_near_miss','R19',   0,0,0,0,0,0,0),

    -- totally unrelated code
    ('unrelated_code',       'Z99.9',  0,0,0,0,0,0,0),

    -- case sensitivity check (see header note #6) -- expect no match
    ('lowercase_no_match',   'j09.1',  0,0,0,0,0,0,0);

WITH
-- Verbatim copies of the eight code-list CTEs from the production query.
flu1_dxcode_prefixes AS (
    SELECT 'J09' AS dxcode_prefix UNION ALL
    SELECT 'J10' UNION ALL
    SELECT 'J11'
),
uri_dxcodes AS (
    SELECT 'J06.9' AS dxcode
),
fever_dxcodes AS (
    SELECT 'R50.9' AS dxcode
),
cough_dxcodes AS (
    SELECT 'J00' AS dxcode UNION ALL
    SELECT 'J01.9' UNION ALL
    SELECT 'J02.8' UNION ALL
    SELECT 'J02.9' UNION ALL
    SELECT 'J05.1' UNION ALL
    SELECT 'J20.9' UNION ALL
    SELECT 'R05' UNION ALL
    SELECT 'R05.1'
),
rsv_dxcodes AS (
    SELECT 'B97.4' AS dxcode UNION ALL
    SELECT 'J12.1' UNION ALL
    SELECT 'J20.5' UNION ALL
    SELECT 'J21.0'
),
covid_dxcodes AS (
    SELECT 'U07.1' AS dxcode UNION ALL
    SELECT 'J12.82'
),
diarrhea_dxcode_prefixes AS (
    SELECT 'A00' AS dxcode_prefix UNION ALL
    SELECT 'A01' UNION ALL
    SELECT 'A02' UNION ALL
    SELECT 'A03' UNION ALL
    SELECT 'A04' UNION ALL
    SELECT 'A05' UNION ALL
    SELECT 'A06' UNION ALL
    SELECT 'A07' UNION ALL
    SELECT 'A08' UNION ALL
    SELECT 'A09'
),
diarrhea_dxcodes AS (
    SELECT 'R19.7' AS dxcode
),
-- Verbatim copy of dx_classified's join logic (lines 318-339), applied to
-- our synthetic test codes instead of the real dx_exploded output.
dx_test_classified AS (
    SELECT
        t.test_label,
        t.dxcode,
        case when flu1p.dxcode_prefix is not null then 1 else 0 end as actual_flu1,
        case when uric.dxcode is not null then 1 else 0 end as actual_uri,
        case when feverc.dxcode is not null then 1 else 0 end as actual_fever,
        case when coughc.dxcode is not null then 1 else 0 end as actual_cough,
        case when rsvc.dxcode is not null then 1 else 0 end as actual_rsv,
        case when covidc.dxcode is not null then 1 else 0 end as actual_covid,
        case when diap.dxcode_prefix is not null or diac.dxcode is not null then 1 else 0 end as actual_diarrhea,
        t.expected_flu1, t.expected_uri, t.expected_fever, t.expected_cough,
        t.expected_rsv, t.expected_covid, t.expected_diarrhea
    FROM test_dxcodes t
    LEFT JOIN flu1_dxcode_prefixes flu1p ON t.dxcode LIKE flu1p.dxcode_prefix || '%'
    LEFT JOIN uri_dxcodes uric ON t.dxcode = uric.dxcode
    LEFT JOIN fever_dxcodes feverc ON t.dxcode = feverc.dxcode
    LEFT JOIN cough_dxcodes coughc ON t.dxcode = coughc.dxcode
    LEFT JOIN rsv_dxcodes rsvc ON t.dxcode = rsvc.dxcode
    LEFT JOIN covid_dxcodes covidc ON t.dxcode = covidc.dxcode
    LEFT JOIN diarrhea_dxcode_prefixes diap ON t.dxcode LIKE diap.dxcode_prefix || '%'
    LEFT JOIN diarrhea_dxcodes diac ON t.dxcode = diac.dxcode
),
results AS (
    SELECT
        test_label,
        dxcode,
        CASE WHEN actual_flu1 = expected_flu1
              AND actual_uri = expected_uri
              AND actual_fever = expected_fever
              AND actual_cough = expected_cough
              AND actual_rsv = expected_rsv
              AND actual_covid = expected_covid
              AND actual_diarrhea = expected_diarrhea
             THEN 'PASS' ELSE 'FAIL' END AS test_result,
        actual_flu1, expected_flu1,
        actual_uri, expected_uri,
        actual_fever, expected_fever,
        actual_cough, expected_cough,
        actual_rsv, expected_rsv,
        actual_covid, expected_covid,
        actual_diarrhea, expected_diarrhea
    FROM dx_test_classified
)
SELECT * FROM results
ORDER BY test_result, test_label;
-- Every row (except lowercase_no_match, which is informational -- see
-- header note #6) should read PASS. Any FAIL is either a bug in
-- dx_classified's join logic or a wrong expectation in this test itself --
-- check the offending code against the source-of-truth Exact/Prefix table
-- before changing either. Sorting FAIL first means any failures surface at
-- the top of the result set.

DROP TABLE test_dxcodes;
