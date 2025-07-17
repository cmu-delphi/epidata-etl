ALL_SOURCE_COLUMNS = {
    "DeviceSerNum": "varchar",  # Serial number, text-based
    "TestDate": "varchar",  # Date of the test TODO: should be converted to date
    "Facility": "varchar",  # Facility name, text-based
    "City": "varchar",  # City name, text-based
    "State": "varchar",  # State name, text-based
    "Zip": "varchar",  # Zip code, text-based
    "PatientAge": "varchar",  # Age of the patient, text-based, as it can be '<1', etc.
    "Result1": "varchar",  # Test result, text-based
    "Result2": "varchar",  # Test result, text-based
    "Result3": "varchar",  # Test result, text-based
    "OverallResult": "varchar",  # Overall test result, text-based
    "County": "varchar",  # County name, text-based
    "FacilityType": "varchar",  # Type of facility, text-based
    "Assay": "varchar",  # Assay type, text-based
    "SCO1": "float8",  # Numeric score with decimals
    "SCO2": "float8",  # Numeric score with decimals
    "SCO3": "float8",  # Numeric score with decimals
    "CLN": "varchar",  # Clinical information, text-based
    "CSN": "varchar",  # Clinical serial number, text-based
    "InstrType": "varchar",  # Instrument type, text-based
    "StorageDate": "varchar",  # Date of storage TODO: should be converted to date
    "ResultId": "varchar",  # Result ID, text-based
    "TestNumber": "integer",  # Test number, numeric
}
