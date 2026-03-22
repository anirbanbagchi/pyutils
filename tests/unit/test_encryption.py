"""
Unit tests for ColumnEncryptor.
"""

import pytest

from pyutils.etl.encryption import ColumnEncryptor


@pytest.fixture
def key():
    return ColumnEncryptor.generate_key()


@pytest.fixture
def encryptor(key):
    return ColumnEncryptor(key)


class TestGenerateKey:
    def test_generate_key_returns_bytes(self):
        k = ColumnEncryptor.generate_key()
        assert isinstance(k, bytes)
        assert len(k) == 44  # Fernet keys are 44 base64 chars

    def test_different_keys_each_time(self):
        k1 = ColumnEncryptor.generate_key()
        k2 = ColumnEncryptor.generate_key()
        assert k1 != k2

    def test_key_from_secret_string(self):
        k = ColumnEncryptor.generate_key()
        k_str = k.decode()
        k_back = ColumnEncryptor.key_from_secret(k_str)
        assert k_back == k


class TestEncryptDecryptValue:
    def test_encrypt_returns_string(self, encryptor):
        token = encryptor.encrypt_value("hello@example.com")
        assert isinstance(token, str)
        assert token != "hello@example.com"

    def test_decrypt_restores_original(self, encryptor):
        original = "alice@example.com"
        token = encryptor.encrypt_value(original)
        result = encryptor.decrypt_value(token)
        assert result == original

    def test_null_passthrough_encrypt(self, encryptor):
        assert encryptor.encrypt_value(None) is None

    def test_null_passthrough_decrypt(self, encryptor):
        assert encryptor.decrypt_value(None) is None

    def test_null_raises_when_passthrough_false(self, key):
        encryptor = ColumnEncryptor(key, null_passthrough=False)
        with pytest.raises(ValueError, match="None"):
            encryptor.encrypt_value(None)

    def test_wrong_key_raises(self):
        k1 = ColumnEncryptor.generate_key()
        k2 = ColumnEncryptor.generate_key()
        enc = ColumnEncryptor(k1)
        dec = ColumnEncryptor(k2)
        token = enc.encrypt_value("secret")
        with pytest.raises(Exception):  # InvalidToken
            dec.decrypt_value(token)

    def test_numeric_value_encrypted_as_string(self, encryptor):
        token = encryptor.encrypt_value(12345)
        result = encryptor.decrypt_value(token)
        assert result == "12345"


class TestEncryptDecryptRows:
    ROWS = [
        {"id": 1, "email": "alice@example.com", "phone": "555-1234", "score": 95},
        {"id": 2, "email": "bob@example.com",   "phone": None,        "score": 87},
    ]

    def test_encrypt_rows_encrypts_specified_columns(self, encryptor):
        encrypted = encryptor.encrypt_rows(self.ROWS, ["email", "phone"])
        assert encrypted[0]["email"] != "alice@example.com"
        assert encrypted[0]["score"] == 95   # untouched
        assert encrypted[1]["phone"] is None  # null passthrough

    def test_decrypt_rows_restores_values(self, encryptor):
        encrypted = encryptor.encrypt_rows(self.ROWS, ["email"])
        decrypted = encryptor.decrypt_rows(encrypted, ["email"])
        assert decrypted[0]["email"] == "alice@example.com"
        assert decrypted[1]["email"] == "bob@example.com"

    def test_encrypt_rows_does_not_mutate_original(self, encryptor):
        original = [{"email": "x@y.com"}]
        encryptor.encrypt_rows(original, ["email"])
        assert original[0]["email"] == "x@y.com"

    def test_encrypt_rows_ignores_missing_column(self, encryptor):
        rows = [{"id": 1}]
        encrypted = encryptor.encrypt_rows(rows, ["email"])
        assert encrypted[0] == {"id": 1}

    def test_encrypt_decrypt_roundtrip_all_columns(self, encryptor):
        rows = [{"name": "Alice", "ssn": "123-45-6789", "email": "a@b.com"}]
        cols = ["name", "ssn", "email"]
        encrypted = encryptor.encrypt_rows(rows, cols)
        decrypted = encryptor.decrypt_rows(encrypted, cols)
        assert decrypted == rows


class TestEncryptDataframe:
    def test_encrypt_decrypt_pandas_dataframe(self, encryptor):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame([
            {"id": 1, "email": "a@b.com", "score": 99},
            {"id": 2, "email": "c@d.com", "score": 88},
        ])
        encrypted_df = encryptor.encrypt_dataframe(df, ["email"])
        assert encrypted_df["email"][0] != "a@b.com"
        assert encrypted_df["score"][0] == 99  # untouched

        decrypted_df = encryptor.decrypt_dataframe(encrypted_df, ["email"])
        assert decrypted_df["email"][0] == "a@b.com"

    def test_encrypt_dataframe_does_not_mutate_original(self, encryptor):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame([{"email": "x@y.com"}])
        encryptor.encrypt_dataframe(df, ["email"])
        assert df["email"][0] == "x@y.com"

    def test_encrypt_dataframe_null_passthrough(self, encryptor):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame([{"email": None}])
        encrypted_df = encryptor.encrypt_dataframe(df, ["email"])
        assert encrypted_df["email"][0] is None

    def test_decrypt_dataframe_null_passthrough(self, encryptor):
        pd = pytest.importorskip("pandas")
        df = pd.DataFrame([{"email": None}])
        decrypted_df = encryptor.decrypt_dataframe(df, ["email"])
        assert decrypted_df["email"][0] is None


class TestRotateKey:
    def test_rotate_key_decrypts_and_re_encrypts(self, encryptor, key):
        rows = [{"id": 1, "email": "alice@example.com", "score": 42}]
        encrypted = encryptor.encrypt_rows(rows, ["email"])

        new_key = ColumnEncryptor.generate_key()
        rotated = encryptor.rotate_key(new_key, encrypted, ["email"])

        # Rotated value must differ from original encrypted value (different nonce)
        assert rotated[0]["email"] != encrypted[0]["email"]
        # Non-encrypted column must be untouched
        assert rotated[0]["score"] == 42

        # New encryptor with new key must decrypt rotated rows correctly
        new_encryptor = ColumnEncryptor(new_key)
        decrypted = new_encryptor.decrypt_rows(rotated, ["email"])
        assert decrypted[0]["email"] == "alice@example.com"

    def test_rotate_key_null_passthrough(self, encryptor):
        rows = [{"email": None}]
        encrypted = encryptor.encrypt_rows(rows, ["email"])
        new_key = ColumnEncryptor.generate_key()
        rotated = encryptor.rotate_key(new_key, encrypted, ["email"])
        assert rotated[0]["email"] is None

    def test_rotate_key_wrong_old_key_raises(self, key):
        wrong_key = ColumnEncryptor.generate_key()
        encryptor = ColumnEncryptor(key)
        wrong_encryptor = ColumnEncryptor(wrong_key)
        encrypted = encryptor.encrypt_rows([{"email": "x@y.com"}], ["email"])
        new_key = ColumnEncryptor.generate_key()
        with pytest.raises(Exception):
            wrong_encryptor.rotate_key(new_key, encrypted, ["email"])

    def test_rotate_key_missing_column_is_skipped(self, encryptor):
        rows = [{"id": 1}]
        new_key = ColumnEncryptor.generate_key()
        # Should not raise even though "email" is missing
        rotated = encryptor.rotate_key(new_key, rows, ["email"])
        assert rotated[0] == {"id": 1}
