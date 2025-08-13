import json
import yaml

def load_json_config(path):
    with open(path) as f:
        return json.load(f)

def load_yaml_config(path):
    with open(path) as f:
        return yaml.safe_load(f)