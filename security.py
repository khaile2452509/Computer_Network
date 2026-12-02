from __future__ import annotations

import hashlib
import hmac
import os

from cryptography.hazmat.primitives.ciphers.aead import AESGCM

NONCE_SIZE = 12
TAG_SIZE = 16
DEV_KEY = hashlib.sha256(b"computer-network-assignment-1-dev-key").digest()

DEMO_ACCOUNTS = {"alice": "alice123", "bob": "bob123", "carol": "carol123"}
DEMO_ACCOUNTS.update({f"user{i}": f"pass{i}" for i in range(1, 21)})


def load_key() -> bytes:
    key_hex = os.environ.get("RUDP_KEY")
    return bytes.fromhex(key_hex) if key_hex else DEV_KEY


class PayloadCipher:
    def __init__(self, key: bytes) -> None:
        self.aead = AESGCM(key)

    def encrypted_size(self, plaintext_size: int) -> int:
        return NONCE_SIZE + plaintext_size + TAG_SIZE

    def encrypt(self, plaintext: bytes, associated_data: bytes) -> bytes:
        nonce = os.urandom(NONCE_SIZE)
        return nonce + self.aead.encrypt(nonce, plaintext, associated_data)

    def decrypt(self, ciphertext: bytes, associated_data: bytes) -> bytes:
        nonce, body = ciphertext[:NONCE_SIZE], ciphertext[NONCE_SIZE:]
        return self.aead.decrypt(nonce, body, associated_data)


def verify_token(username: str, token: str) -> bool:
    expected = DEMO_ACCOUNTS.get(username)
    return expected == token
