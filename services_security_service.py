import hashlib
import os

class SecurityService:
    @staticmethod
    def hash_password(password: str, salt: str = None) -> tuple:
        salt = salt or os.urandom(32).hex()
        hashed = hashlib.pbkdf2_hmac(
            'sha256',
            password.encode('utf-8'),
            salt.encode('utf-8'),
            100000
        ).hex()
        return hashed, salt
    
    @staticmethod
    def verify_password(stored_hash, salt, input_password):
        input_hash, _ = SecurityService.hash_password(input_password, salt)
        return input_hash == stored_hash