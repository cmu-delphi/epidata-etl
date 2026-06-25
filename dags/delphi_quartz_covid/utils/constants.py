ALL_SOURCE_COLUMNS = {
    "DeviceSerNum": "text",  # Serial number, text-based
    "TestDate": "text",  # Date of the test TODO: should be converted to date
    "Facility": "text",  # Facility name, text-based
    "City": "text",  # City name, text-based
    "State": "text",  # State name, text-based
    "Zip": "text",  # Zip code, text-based
    "PatientAge": "text",  # Age of the patient, text-based, as it can be '<1', etc.
    "Result1": "text",  # Test result, text-based
    "Result2": "text",  # Test result, text-based
    "Result3": "text",  # Test result, text-based
    "OverallResult": "text",  # Overall test result, text-based
    "County": "text",  # County name, text-based
    "FacilityType": "text",  # Type of facility, text-based
    "Assay": "text",  # Assay type, text-based
    "SCO1": "float8",  # Numeric score with decimals
    "SCO2": "float8",  # Numeric score with decimals
    "SCO3": "float8",  # Numeric score with decimals
    "CLN": "text",  # Clinical information, text-based
    "CSN": "text",  # Clinical serial number, text-based
    "InstrType": "text",  # Instrument type, text-based
    "StorageDate": "text",  # Date of storage TODO: should be converted to date
    "ResultId": "text",  # Result ID, text-based
    "TestNumber": "integer",  # Test number, numeric
}
