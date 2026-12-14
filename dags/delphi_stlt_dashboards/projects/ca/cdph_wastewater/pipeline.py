"""California — CDPH wastewater surveillance (Cal-SuWers), per sampling site and day of sample.

Source: "CDPH-Wastewater Surveillance Data, California" on the CHHS open-data portal (CKAN), package
wastewater-surveillance-data-california, resource 2742b824-3736-4292-90a9-7fad98e94c06. One row per sample
and PCR target, in the CDC NWSS data dictionary's columns, from every program in the Cal-SuWers network
(WastewaterSCAN, Verily under the CDC contract, the CDPH Drinking Water and Radiation Lab, …).

The CSV download is 458 MB (440,000 rows, about 100 columns), so the pipeline never fetches it. It reads
the portal's datastore API instead: the respiratory targets only, eleven columns, in pages of 50,000 rows
(the portal's maximum), plus one small request listing every target, gene target and program so an
unknown one fails the run, and one listing every site's name, counties and programs (archived for Canary's
site-to-county table; not loaded). Eight to nine requests, about 8 MB over the wire (gzip).

Loaded: PCR target concentration divided by the PMMoV concentration of the same sample (both in the
sample's own units), as `<pathogen>_wastewater_ratio`, per site, program and day. The ratio is computed
here; the file publishes the two concentrations. Details and decisions: README.md next to this file.
"""

from __future__ import annotations

import io
import json
import logging
from dataclasses import dataclass
from datetime import date
from typing import ClassVar
from urllib.parse import urlencode

import polars as pl

from fiftystate.common.change import ckan_resource_token
from fiftystate.common.http import fetch_bytes
from fiftystate.common.pipeline import Pipeline
from fiftystate.common.raw import RawArtifact
from fiftystate.common.schema import finalize_canonical, long_to_canonical, stratum_expr

logger = logging.getLogger("fiftystate.ca.cdph_wastewater")

_PORTAL = "https://data.chhs.ca.gov"
_PACKAGE_ID = "a6ca879a-6014-4b72-9ea6-07ef8b87ae83"
_RESOURCE_ID = "2742b824-3736-4292-90a9-7fad98e94c06"
_SEARCH = f"{_PORTAL}/api/3/action/datastore_search"

#: The portal caps a datastore page at 50,000 rows whatever `limit` asks for.
PAGE_ROWS = 50_000
_PAGE_PART = "page_{:03d}.json"
_TARGETS_PART = "targets.json"
_SITES_PART = "sites.json"

#: The columns read. `hum_frac_mic_*` is PMMoV (`hum_frac_target_mic` is "pepper mild mottle virus" on every
#: respiratory row with a value).
FIELDS: tuple[str, ...] = (
    "site_id",
    "sample_collect_date",
    "data_source",
    "pcr_target",
    "pcr_gene_target",
    "pcr_target_units",
    "pcr_target_avg_conc",
    "pcr_target_below_lod",
    "hum_frac_mic_conc",
    "hum_frac_mic_unit",
    "quality_flag",
)

#: The site table: one row per distinct combination, read from the loaded targets' rows only, so it lists the
#: sites that have a `geo` here. `county_names` is the space-separated 5-digit FIPS of every county the site
#: serves (blank for a few old sites). `population_served` is per program and can change over time, so a site
#: can have several rows. Archived as a raw part for Canary (epidata_canary's `WastewaterSites`); the canonical
#: schema has no place for site metadata, so nothing here is loaded.
SITE_FIELDS: tuple[str, ...] = (
    "site_id",
    "label_name",
    "county_names",
    "county_treatmentplant",
    "data_source",
    "population_served",
)

#: Loaded PCR target -> measure. `fluav h1`/`h3`/`h5` are the H1, H3 and H5 haemagglutinin assays; the file
#: does not say H1N1 or H3N2, so neither do the names.
MEASURES: dict[str, str] = {
    "sars-cov-2": "covid_wastewater_ratio",
    "fluav": "flu_a_wastewater_ratio",
    "flubv": "flu_b_wastewater_ratio",
    "rsv": "rsv_wastewater_ratio",
    "fluav h1": "flu_a_h1_wastewater_ratio",
    "fluav h3": "flu_a_h3_wastewater_ratio",
    "fluav h5": "flu_a_h5_wastewater_ratio",
}

#: Targets in the file that are not loaded (README): norovirus GII, mpox (clade II, all clades, and `nvo`,
#: non-variola orthopoxvirus), Candida auris, and the 2022-23 Omicron deletion markers. A target in neither
#: list fails the run.
NOT_LOADED: frozenset[str] = frozenset({"nov gii", "hmpxv", "hmpxv clade ii", "nvo", "caur", "omicron"})

#: Gene targets per loaded PCR target -> whether that gene's rows are loaded. SARS-CoV-2 is loaded from the
#: N gene only (`n`, or `n1` where a lab reports N1/N2): the S gene (to 2023) and N2 are second assays of the
#: same sample, and averaging them with N would mix assays. Every other gene listed is the target's only assay
#: on a given day (a lab's assay changed over time: `infa1` to `infa1 and infa2 combined`, …).
GENES: dict[str, dict[str, bool]] = {
    "sars-cov-2": {"n": True, "n1": True, "n2": False, "s": False},
    "fluav": {"infa1": True, "infa1 and infa2 combined": True},
    "flubv": {"infb": True},
    "rsv": {"rsv-a and rsv-b combined": True},
    "fluav h1": {"infa1_h1": True, "fluav a h1_cv2": True, "fluav a h1_cv3": True},
    "fluav h3": {"infa1_h3": True, "fluav a h3_cv2": True, "infa_h3 (cdc)": True},
    "fluav h5": {"infa1_h5": True, "infa_h5 (cdc)": True},
}

#: `data_source` (the program that produced the sample) -> its `stratum` value. Several programs have sampled
#: the same site, sometimes on the same day, in different matrices and units, so each program is its own series.
PROGRAMS: dict[str, str] = {
    "WastewaterSCAN": "wastewaterscan",
    "Sewage Coronavirus Alert Network (SCAN)": "scan",
    "CDC NWSS Commercial Contract (Verily)": "cdc_verily",
    "CDPH NWSS analyzed by Verily": "cdph_verily",
    "CDPH Drinking Water and Radiation Lab": "cdph_dwrl",
    "Healthy Central Valley Together (HCVT)": "hcvt",
    "CDPH NWSS analyzed by UCB/Covid-WEB": "ucb_covid_web",
    "CDPH NWSS - Pilot Project/Labs": "cdph_pilot",
    "County sponsored: Biobot": "county_biobot",
    "County sponsored: GT Molecular": "county_gt_molecular",
}

#: Units seen on loaded rows, lowercased. `log10 copies/l wastewater` (UCB/Covid-WEB, 2020-22) is converted to
#: copies before dividing.
UNITS: frozenset[str] = frozenset({"copies/l wastewater", "copies/g dry sludge", "log10 copies/l wastewater"})
_LOG10 = "log10 copies/l wastewater"


def _page_url(offset: int) -> str:
    params = {
        "resource_id": _RESOURCE_ID,
        "records_format": "csv",
        "fields": ",".join(FIELDS),
        "filters": json.dumps({"pcr_target": sorted(MEASURES)}),
        "sort": "_id",
        "limit": PAGE_ROWS,
        "offset": offset,
    }
    return f"{_SEARCH}?{urlencode(params)}"


def _targets_url() -> str:
    params = {
        "resource_id": _RESOURCE_ID,
        "records_format": "csv",
        "distinct": "true",
        "fields": "pcr_target,pcr_gene_target,data_source",
        "sort": "pcr_target,pcr_gene_target,data_source",
        "limit": 1000,
    }
    return f"{_SEARCH}?{urlencode(params)}"


def _sites_url() -> str:
    params = {
        "resource_id": _RESOURCE_ID,
        "records_format": "csv",
        "distinct": "true",
        "fields": ",".join(SITE_FIELDS),
        "filters": json.dumps({"pcr_target": sorted(MEASURES)}),
        "sort": ",".join(SITE_FIELDS),
        "limit": 5000,
    }
    return f"{_SEARCH}?{urlencode(params)}"


def _result(content: bytes, what: str) -> dict:
    # During portal outages CKAN URLs can answer 200 with an HTML status page.
    if content.lstrip()[:15].lower().startswith((b"<!doctype html", b"<html")):
        raise RuntimeError(f"ca/cdph_wastewater: the portal served an HTML page instead of JSON for {what}")
    body = json.loads(content)
    if not body.get("success"):
        raise RuntimeError(f"ca/cdph_wastewater: datastore error for {what}: {str(body.get('error'))[:300]}")
    return body["result"]


def decode_records(content: bytes, what: str) -> pl.DataFrame:
    """One datastore response (`records_format=csv`: a header-less CSV string plus `fields`) as a String frame."""
    result = _result(content, what)
    columns = [field["id"] for field in result["fields"]]
    records = result["records"]
    if not records:
        return pl.DataFrame(schema={column: pl.String for column in columns})
    return pl.read_csv(
        io.StringIO(records), has_header=False, new_columns=columns, infer_schema_length=0, quote_char='"'
    )


def decode_pages(parts: dict[str, bytes]) -> pl.DataFrame:
    """Every data page, in order, after checking they add up to the one `total` they all report."""
    names = sorted(name for name in parts if name.startswith("page_"))
    if not names:
        raise RuntimeError("ca/cdph_wastewater: no data pages in the raw artifact")
    totals = {_result(parts[name], name)["total"] for name in names}
    if len(totals) != 1:
        raise RuntimeError(f"ca/cdph_wastewater: pages report different totals {sorted(totals)} (updated mid-pull?)")
    frames = [decode_records(parts[name], name) for name in names]
    out = pl.concat(frames)
    (total,) = totals
    if out.height != total:
        raise RuntimeError(f"ca/cdph_wastewater: read {out.height} rows, the datastore reports {total}")
    if tuple(out.columns) != FIELDS:
        raise RuntimeError(f"ca/cdph_wastewater: columns are {out.columns}, expected {list(FIELDS)}")
    return out


def decode_sites(content: bytes) -> pl.DataFrame:
    """The archived site table, checked: every `SITE_FIELDS` column, a site_id on every row, and every
    `county_names` entry a 5-digit FIPS code."""
    sites = decode_records(content, _SITES_PART)
    missing = set(SITE_FIELDS) - set(sites.columns)
    if missing:
        raise RuntimeError(f"ca/cdph_wastewater: the site table lacks columns {sorted(missing)}")
    if sites["site_id"].is_null().any():
        raise RuntimeError("ca/cdph_wastewater: the site table has a row without site_id")
    codes = sites["county_names"].drop_nulls().str.split(" ").explode().drop_nulls()
    bad = sorted({code for code in codes.to_list() if code and not (len(code) == 5 and code.isdigit())})
    if bad:
        raise RuntimeError(f"ca/cdph_wastewater: county_names holds codes that are not FIPS: {bad[:10]}")
    return sites


def check_known(targets: pl.DataFrame, data: pl.DataFrame) -> None:
    """Fail on any target, gene target, program or unit the pipeline has no rule for."""
    problems: list[str] = []
    unknown_targets = set(targets["pcr_target"].to_list()) - set(MEASURES) - NOT_LOADED
    if unknown_targets:
        problems.append(f"PCR targets {sorted(unknown_targets)}")
    loaded = targets.filter(pl.col("pcr_target").is_in(list(MEASURES)))
    pairs = {(t, g) for t, g in loaded.select("pcr_target", "pcr_gene_target").iter_rows()}
    unknown_genes = sorted((t, g) for t, g in pairs if g not in GENES[t])
    if unknown_genes:
        problems.append(f"gene targets {unknown_genes}")
    unknown_programs = set(targets["data_source"].to_list()) - set(PROGRAMS)
    if unknown_programs:
        problems.append(f"programs (data_source) {sorted(unknown_programs)}")
    units = set(data["pcr_target_units"].str.to_lowercase().drop_nulls().to_list())
    if units - UNITS:
        problems.append(f"units {sorted(units - UNITS)}")
    if problems:
        raise RuntimeError("ca/cdph_wastewater: no mapping for " + "; ".join(problems))


def sample_ratios(df: pl.DataFrame, *, as_of: date) -> pl.DataFrame:
    """Rows of the data pages -> one PMMoV-normalised ratio per site, program, target and day.

    Per row: drop the rows flagged for quality and the second SARS-CoV-2 assays (`GENES`); convert log10 units
    to copies; ratio = target concentration / PMMoV concentration, which must be in the same units. A row below
    the limit of detection has concentration 0 in the file, so its ratio is 0. Rows with no PMMoV value (or 0)
    have no ratio and are dropped. Several samples of one site, program and target on one day (a lab's repeat
    samples) are averaged. Collection dates after `as_of` are dropped.
    """
    loaded_genes = [f"{target}|{gene}" for target, genes in GENES.items() for gene, keep in genes.items() if keep]
    gene_ok = pl.concat_str("pcr_target", "pcr_gene_target", separator="|").is_in(loaded_genes)
    rows = df.with_columns(
        unit=pl.col("pcr_target_units").str.to_lowercase(),
        pmmov_unit=pl.col("hum_frac_mic_unit").str.to_lowercase(),
        conc=pl.col("pcr_target_avg_conc").cast(pl.Float64),
        pmmov=pl.col("hum_frac_mic_conc").cast(pl.Float64, strict=False),
        below=pl.col("pcr_target_below_lod").str.to_lowercase() == "yes",
        day=pl.col("sample_collect_date").str.slice(0, 10).str.to_date("%Y-%m-%d"),
    )
    n0 = rows.height
    rows = rows.filter(pl.col("quality_flag").fill_null("").str.to_lowercase() != "yes")
    flagged = n0 - rows.height
    rows = rows.filter(gene_ok)
    n_gene = n0 - flagged - rows.height
    rows = rows.with_columns(
        conc=pl.when(pl.col("below"))
        .then(0.0)
        .when(pl.col("unit") == _LOG10)
        .then(pl.lit(10.0).pow(pl.col("conc")))
        .otherwise(pl.col("conc")),
        pmmov=pl.when(pl.col("pmmov_unit") == _LOG10).then(pl.lit(10.0).pow(pl.col("pmmov"))).otherwise(pl.col("pmmov")),
    )
    has_pmmov = pl.col("pmmov").is_not_null() & (pl.col("pmmov") > 0)
    mismatched = rows.filter(has_pmmov & (pl.col("unit") != pl.col("pmmov_unit")))
    if mismatched.height:
        pairs = mismatched.select("unit", "pmmov_unit").unique().rows()
        raise RuntimeError(f"ca/cdph_wastewater: target and PMMoV in different units on {mismatched.height} rows: {pairs}")
    no_pmmov = rows.filter(~has_pmmov).height
    rows = rows.filter(has_pmmov & pl.col("site_id").is_not_null() & pl.col("day").is_not_null())
    future = rows.filter(pl.col("day") > as_of).height
    rows = rows.filter(pl.col("day") <= as_of)
    out = (
        rows.with_columns(ratio=pl.col("conc") / pl.col("pmmov"))
        .group_by("site_id", "data_source", "pcr_target", "day")
        .agg(pl.col("ratio").mean(), pl.len().alias("samples"), pl.col("unit").n_unique().alias("units"))
    )
    mixed = out.filter(pl.col("units") > 1).height
    if mixed:
        raise RuntimeError(f"ca/cdph_wastewater: {mixed} site-program-target-days mix sample units")
    averaged = out.filter(pl.col("samples") > 1).height
    logger.info(
        "ca/cdph_wastewater: %d rows; dropped %d quality-flagged, %d second SARS-CoV-2 assays, %d without PMMoV, "
        "%d dated after %s; %d site-days averaged over repeat samples",
        n0, flagged, n_gene, no_pmmov, future, as_of, averaged,
    )
    return out.drop("units")


@dataclass
class CaCdphWastewaterPipeline(Pipeline):
    state: str = "ca"
    source: str = "cdph_wastewater"
    schedule: str | None = "change_check"
    output_name: str = "samples"
    cadence_days: int = 7
    report_time_is_pull_time: bool = True
    dashboard_urls: ClassVar[dict[str, str]] = {
        "Wastewater Surveillance Data, California (CHHS)": f"{_PORTAL}/dataset/wastewater-surveillance-data-california",
        "Datastore resource (CHHS)": f"{_PORTAL}/dataset/{_PACKAGE_ID}/resource/{_RESOURCE_ID}",
        "Cal-SuWers (CDPH)": "https://www.cdph.ca.gov/Programs/CID/DCDC/Pages/COVID-19/Wastewater-Surveillance.aspx",
    }

    def change_token(self) -> str | None:
        return ckan_resource_token(_PORTAL, _RESOURCE_ID)

    def pull_raw(self, as_of: date | None = None) -> RawArtifact:
        parts = {_TARGETS_PART: fetch_bytes(_targets_url()), _SITES_PART: fetch_bytes(_sites_url())}
        offset, total = 0, None
        while total is None or offset < total:
            content = fetch_bytes(_page_url(offset))
            parts[_PAGE_PART.format(offset // PAGE_ROWS)] = content
            total = _result(content, f"offset {offset}")["total"]
            offset += PAGE_ROWS
        return RawArtifact(parts=parts)

    def parse(self, raw: RawArtifact, as_of: date | None = None) -> pl.DataFrame:
        data = decode_pages(raw.parts)
        check_known(decode_records(raw.parts[_TARGETS_PART], _TARGETS_PART), data)
        if _SITES_PART in raw.parts:  # archives before 2026-12-14's site table have none
            decode_sites(raw.parts[_SITES_PART])
        return data

    def transform(self, raw: pl.DataFrame, as_of: date | None = None) -> pl.DataFrame:
        return raw

    def to_canonical(self, frames: dict[str, pl.DataFrame], as_of: date | None = None) -> pl.DataFrame:
        report_time = as_of or date.today()
        ratios = sample_ratios(frames[self.output_name], as_of=report_time)
        out = long_to_canonical(
            ratios,
            state=self.state,
            source=self.source,
            measure=pl.col("pcr_target").replace_strict(MEASURES),
            value="ratio",
            reference_time="day",
            report_time=report_time,
            geo="site_id",
            geo_level="wastewater_site",
            time_type="day",
            stratum=stratum_expr(program=pl.col("data_source").replace_strict(PROGRAMS)),
        )
        return finalize_canonical(out)


pipeline = CaCdphWastewaterPipeline()
