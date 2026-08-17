import base64
import hashlib
import hmac

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerifyMismatchError
from cryptography.fernet import Fernet


_password_hasher = PasswordHasher(time_cost=2, memory_cost=19456, parallelism=1)


class SecretBox:
    def __init__(self, master_key: str) -> None:
        self._fernet = Fernet(master_key.encode())
        master_key_bytes = base64.urlsafe_b64decode(master_key.encode())
        self._blind_index_key = hmac.digest(
            master_key_bytes,
            b"gate-quant-console\x00blind-index-subkey-v1",
            hashlib.sha256,
        )

    def encrypt(self, plaintext: str) -> str:
        return self._fernet.encrypt(plaintext.encode()).decode()

    def decrypt(self, ciphertext: str) -> str:
        return self._fernet.decrypt(ciphertext.encode()).decode()

    def blind_index(self, domain: str, canonical_value: str) -> str:
        if (
            not isinstance(domain, str)
            or not domain
            or len(domain) > 80
            or not domain.isascii()
            or "\x00" in domain
        ):
            raise ValueError("blind index domain is invalid")
        if (
            not isinstance(canonical_value, str)
            or not canonical_value
            or len(canonical_value) > 256
            or "\x00" in canonical_value
        ):
            raise ValueError("blind index value is invalid")
        payload = (
            b"gate-quant-console\x00"
            + domain.encode("ascii")
            + b"\x00"
            + canonical_value.encode("utf-8", "strict")
        )
        return hmac.new(self._blind_index_key, payload, hashlib.sha256).hexdigest()


def hash_password(password: str) -> str:
    return _password_hasher.hash(password)


def verify_password(password_hash: str, password: str) -> bool:
    try:
        return _password_hasher.verify(password_hash, password)
    except (VerifyMismatchError, InvalidHashError):
        return False
