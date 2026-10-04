# include/soda/check_function.py
import os
from pathlib import Path

def check(scan_name, checks_subpath=None, data_source='retail', project_root=None):
    from soda.scan import Scan

    if not project_root:
        if os.path.exists('/usr/local/airflow/include'):
            project_root = '/usr/local/airflow/include'
        else:
            project_root = str(Path(__file__).resolve().parent.parent)

    print(f'Running Soda Scan for "{scan_name}" ...')
    config_file = os.path.join(project_root, 'soda', 'configuration.yml')
    
    checks_base = os.path.join(project_root, 'soda', 'checks')
    if checks_subpath:
        candidate_1 = os.path.join(checks_base, checks_subpath)
        candidate_2 = os.path.join(project_root, 'soda', checks_subpath)
        checks_path = candidate_1 if os.path.exists(candidate_1) else candidate_2
    else:
        checks_path = checks_base

    scan = Scan()
    scan.set_verbose()
    scan.add_configuration_yaml_file(config_file)
    scan.set_data_source_name(data_source)
    scan.add_sodacl_yaml_files(checks_path)
    scan.set_scan_definition_name(scan_name)

    result = scan.execute()
    print(scan.get_logs_text())

    if result != 0:
        raise ValueError(f'Soda Scan failed for {scan_name}')

    return result