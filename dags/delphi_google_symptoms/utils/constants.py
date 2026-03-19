"""module used to hold constants used by google symptoms."""

from dags.common.utils.constants import get_sql_to_pandas_type_dict

SYMPTOM_SETS = {
    "s01": ["Cough", "Phlegm", "Sputum", "Upper respiratory tract infection"],
    "s02": ["Nasal congestion", "Post nasal drip", "Rhinorrhea", "Sinusitis", "Rhinitis", "Common cold"],
    "s03": ["Fever", "Hyperthermia", "Chills", "Shivering", "Low grade fever"],
    # "s04": ["Fatigue", "Weakness", "Muscle weakness", "Myalgia", "Pain"],
    "s04": [
        "Shortness of breath",
        "Wheeze",
        "Croup",
        "Pneumonia",
        "Asthma",
        "Crackles",
        "Acute bronchitis",
        "Bronchitis",
    ],
    "s05": ["Anosmia", "Dysgeusia", "Ageusia"],
    # "s07": ["Nausea", "Vomiting", "Diarrhea", "Indigestion", "Abdominal pain"],
    "s06": ["Laryngitis", "Sore throat", "Throat irritation"],
    # "s09": ["Headache", "Migraine", "Cluster headache", "Dizziness", "Lightheadedness"],
    # "s10": ["Night sweats","Perspiration", "hyperhidrosis"],
    "scontrol": ["Type 2 diabetes", "Urinary tract infection", "Hair loss", "Candidiasis", "Weight gain"],
}

# A map from short symptom set name (e.g. s04) to list of component symptom columns, as provided from the source
# e.g. {..., "s04": ["symptom_Shortness_of_breath", "symptom_Wheeze", ...], ...}
SYMPTOM_SETS_LONG = {
    set_name: [f"symptom_{symptom.replace(' ', '_')}" for symptom in symptoms]
    for set_name, symptoms in SYMPTOM_SETS.items()
}


# Set storage types for raw source data.
SOURCE_META_COLTYPES = {
    # "country_region": "varchar(54)",
    # "country_region_code": "varchar(54)",
    # "sub_region": "varchar(54)",
    # "sub_region_1": "varchar(54)",
    # "sub_region_1_code": "varchar(54)",
    # "sub_region_2": "varchar(200)",
    # "sub_region_2_code": "varchar(200)",
    "open_covid_region_code": "varchar(200)",
    "date": "date",
}

# Map descriptive-column names as provided by source to Delphi-preferred names
SOURCE_TO_DB_META_NAMES = {
    "open_covid_region_code": "geo_value",
    "date": "time_value",
}

# {... , "s06": "numeric", ...}
SYMPTOM_SET_COLTYPES = {signal: "numeric" for signal in SYMPTOM_SETS.keys()}
# {"geo_value": "varchar(200)", ... , "s06": "numeric", ...}
DB_META_SSET_COLTYPES = {
    SOURCE_TO_DB_META_NAMES[colname]: coltype for colname, coltype in SOURCE_META_COLTYPES.items()
} | SYMPTOM_SET_COLTYPES

# {"symptom_Shortness_of_breath" : "numeric", "symptom_Wheeze" : "numeric", ...}
SYMPTOM_COLTYPES = {
    symptom_col: "numeric" for symptom_list in SYMPTOM_SETS_LONG.values() for symptom_col in symptom_list
}


SOURCE_META_SYMPTOM_COLTYPES = SOURCE_META_COLTYPES | SYMPTOM_COLTYPES


def get_source_meta_symptom_coltypes_pandas() -> dict[str, str]:
    """Get pandas column types for source meta symptom columns."""
    sql_to_pandas_type_dict = get_sql_to_pandas_type_dict()
    return {
        colname: sql_to_pandas_type_dict["varchar"] if "varchar" in coltype else sql_to_pandas_type_dict[coltype]
        for colname, coltype in SOURCE_META_SYMPTOM_COLTYPES.items()
    }


PAD_DAYS = 7
NUM_EXPORT_DAYS = 14
