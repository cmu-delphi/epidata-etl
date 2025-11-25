"""
Script to generate DAGs from template files
"""

import fileinput
import json
import os
import shutil
from pathlib import Path
from typing import Dict

from dotenv import load_dotenv

load_dotenv()

# Required constants, commonly used in most dags
AIRFLOW_HOME = os.environ.get("AIRFLOW_HOME", ".")
includes_filepath = f"{AIRFLOW_HOME}/include"
config_filepath = f"{includes_filepath}/dag_configs/"
templates_filepath = f"{includes_filepath}/templates/"


def replace_if_exists(line: str, keyword_to_replace: str, config: Dict, field: str):
    if config.get(field) and keyword_to_replace.islower():
        return line.replace(keyword_to_replace, f"{config[field]}")
    elif config.get(field) and keyword_to_replace.isupper():
        return line.replace(keyword_to_replace, f"{config[field].upper()}")
    else:
        return line


def generate_dag():
    for config_file in Path(config_filepath).glob("*.json"):
        print(f"Processing config file: {config_file}")
        f = open(config_file)
        dag_id = config_file.stem
        config = json.load(f)
        for template_dag in Path(templates_filepath).glob("*.py"):
            dag_file = template_dag.stem
            new_filename = f"{AIRFLOW_HOME}/dags/delphi_{config['dag_prefix']}/{dag_id}_{dag_file}.py"
            shutil.copyfile(template_dag, new_filename)
            print(f"Copied {template_dag} to {new_filename}")
            for line in fileinput.input(new_filename, inplace=True):
                line = replace_if_exists(line, "dag_id_to_replace", config, "dag_id")
                print(line, end="")


if __name__ == "__main__":
    generate_dag()
