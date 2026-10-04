# include/dbt/cosmos_config.py

from cosmos.config import ProfileConfig, ProjectConfig, ExecutionConfig
from pathlib import Path
import os
import shutil

dbt_venv_executable = Path('/usr/local/airflow/dbt_venv/bin/dbt')
dbt_path = str(dbt_venv_executable) if dbt_venv_executable.exists() else (shutil.which('dbt') or 'dbt')

DBT_CONFIG = ProfileConfig(
    profile_name='retail',
    target_name='dev',
    profiles_yml_filepath=Path('/usr/local/airflow/include/dbt/profiles.yml')
)

DBT_PROJECT_CONFIG = ProjectConfig(
    dbt_project_path='/usr/local/airflow/include/dbt/',
)

DBT_EXECUTION_CONFIG = ExecutionConfig(
    dbt_executable_path=dbt_path,
)