import json
import pickle

class SerializationService:
    @staticmethod
    def to_json(data):
        return json.dumps(data)
    
    @staticmethod
    def from_json(json_str):
        return json.loads(json_str)
    
    @staticmethod
    def to_pickle(data):
        return pickle.dumps(data)
    
    @staticmethod
    def from_pickle(pickle_bytes):
        return pickle.loads(pickle_bytes)