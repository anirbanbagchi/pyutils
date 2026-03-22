"""
ColumnEncryptor: symmetric column-level encryption for PII data.

Encrypts and decrypts specific columns in row dicts (connector output) or
pandas/Spark DataFrames using Fernet symmetric encryption from the
``cryptography`` package.

Typical ETL use case:
  1. Read sensitive rows from source DB
  2. Encrypt PII columns (name, email, SSN, etc.) before writing to the lake
  3. Decrypt on read-back for authorized notebooks only

The same encryption key must be available at both write time and read time.
Use Databricks Secrets to store the key securely.

Install:
    pip install pyutils-de[encryption]
    # or: pip install cryptography>=41

Example:
    from pyutils.etl import ColumnEncryptor

    # Generate a new key (do this ONCE; store securely in Databricks Secrets)
    key = ColumnEncryptor.generate_key()
    print(key)  # b'...' — store as Databricks secret

    # Encrypt
    encryptor = ColumnEncryptor(key)
    rows = conn.select("dbo.customers")
    encrypted_rows = encryptor.encrypt_rows(rows, columns=["email", "phone", "ssn"])

    # Write encrypted rows to the lake
    result = ResultSet(encrypted_rows)
    result.to_spark_dataframe(spark).write.format("delta").saveAsTable("bronze.customers")

    # Decrypt (authorized notebooks only)
    decrypted = encryptor.decrypt_rows(encrypted_rows, columns=["email", "phone", "ssn"])
"""

from __future__ import annotations

import base64
import logging
from typing import Any, Dict, List, Optional

logger = logging.getLogger(__name__)


def _get_fernet(key: bytes) -> Any:
    """Import and return a Fernet instance. Raises ImportError if cryptography not installed."""
    try:
        from cryptography.fernet import Fernet  # type: ignore[import]
    except ImportError as exc:
        raise ImportError(
            "The 'cryptography' package is required for ColumnEncryptor. "
            "Install it with: pip install pyutils-de[encryption]"
        ) from exc
    return Fernet(key)


class ColumnEncryptor:
    """
    Encrypt and decrypt specific columns in row dicts or DataFrames.

    Uses Fernet symmetric encryption (AES-128-CBC + HMAC-SHA256), which
    provides authenticated encryption — an attacker who modifies ciphertext
    will get an ``InvalidToken`` error on decryption.

    Args:
        key: Fernet encryption key (32 URL-safe base64-encoded bytes).
             Generate with ``ColumnEncryptor.generate_key()``.
        null_passthrough: If True (default), null/None values are left as-is
                          instead of raising an error.

    Example:
        key = ColumnEncryptor.generate_key()
        encryptor = ColumnEncryptor(key)

        rows = [{"id": 1, "email": "alice@example.com", "score": 95}]
        encrypted = encryptor.encrypt_rows(rows, ["email"])
        # [{"id": 1, "email": "gAAAAAB...", "score": 95}]

        decrypted = encryptor.decrypt_rows(encrypted, ["email"])
        # [{"id": 1, "email": "alice@example.com", "score": 95}]
    """

    def __init__(
        self,
        key: bytes,
        null_passthrough: bool = True,
    ) -> None:
        self._key = key
        self._null_passthrough = null_passthrough
        # Validate the key eagerly
        self._fernet = _get_fernet(key)
        # Cached Spark UDFs (created lazily on first use)
        self._enc_udf: Optional[Any] = None
        self._dec_udf: Optional[Any] = None

    @staticmethod
    def generate_key() -> bytes:
        """
        Generate a new random Fernet key.

        Returns:
            URL-safe base64-encoded 32-byte key (44 bytes total).

        Example:
            key = ColumnEncryptor.generate_key()
            print(key.decode())  # Store this in Databricks Secrets!
        """
        try:
            from cryptography.fernet import Fernet  # type: ignore[import]
        except ImportError as exc:
            raise ImportError(
                "The 'cryptography' package is required. "
                "Install it with: pip install pyutils-de[encryption]"
            ) from exc
        return Fernet.generate_key()

    @staticmethod
    def key_from_secret(secret_value: str) -> bytes:
        """
        Convert a Databricks Secret string to a Fernet key bytes object.

        Args:
            secret_value: The raw string value returned by
                          ``dbutils.secrets.get(scope, key)``.

        Returns:
            bytes suitable for ``ColumnEncryptor(key=...)``.

        Example:
            raw = dbutils.secrets.get("myapp-scope", "encryption-key")
            key = ColumnEncryptor.key_from_secret(raw)
            encryptor = ColumnEncryptor(key)
        """
        return secret_value.encode() if isinstance(secret_value, str) else secret_value

    # ------------------------------------------------------------------
    # Row-dict operations
    # ------------------------------------------------------------------

    def encrypt_value(self, value: Any) -> str:
        """
        Encrypt a single value. Returns the encrypted string (base64 token).

        Args:
            value: Value to encrypt. Must be a string or bytes-coercible type.

        Returns:
            Fernet-encrypted base64 string.
        """
        if value is None:
            if self._null_passthrough:
                return None  # type: ignore[return-value]
            raise ValueError("Cannot encrypt None when null_passthrough=False")
        raw = str(value).encode("utf-8")
        return self._fernet.encrypt(raw).decode("utf-8")

    def decrypt_value(self, token: Any) -> str:
        """
        Decrypt a single encrypted token. Returns the original string.

        Args:
            token: Fernet token string as returned by ``encrypt_value()``.

        Returns:
            Original plaintext string.

        Raises:
            cryptography.fernet.InvalidToken: If the token is invalid or was
                tampered with.
        """
        if token is None:
            if self._null_passthrough:
                return None  # type: ignore[return-value]
            raise ValueError("Cannot decrypt None when null_passthrough=False")
        raw_bytes = token.encode("utf-8") if isinstance(token, str) else token
        return self._fernet.decrypt(raw_bytes).decode("utf-8")

    def encrypt_rows(
        self,
        rows: List[Dict[str, Any]],
        columns: List[str],
    ) -> List[Dict[str, Any]]:
        """
        Encrypt specified columns in a list of row dicts.

        Args:
            rows: List of column-keyed dicts (connector output or ResultSet.to_dicts()).
            columns: Column names to encrypt. Other columns are left unchanged.

        Returns:
            New list of dicts with the specified columns encrypted.

        Example:
            encrypted = encryptor.encrypt_rows(
                rows, columns=["email", "phone", "ssn"]
            )
        """
        result = []
        for row in rows:
            new_row = dict(row)
            for col in columns:
                if col in new_row:
                    new_row[col] = self.encrypt_value(new_row[col])
            result.append(new_row)
        return result

    def decrypt_rows(
        self,
        rows: List[Dict[str, Any]],
        columns: List[str],
    ) -> List[Dict[str, Any]]:
        """
        Decrypt specified columns in a list of row dicts.

        Args:
            rows: List of dicts with encrypted column values.
            columns: Column names to decrypt. Other columns are left unchanged.

        Returns:
            New list of dicts with the specified columns decrypted.

        Example:
            decrypted = encryptor.decrypt_rows(encrypted, columns=["email", "phone"])
        """
        result = []
        for row in rows:
            new_row = dict(row)
            for col in columns:
                if col in new_row:
                    new_row[col] = self.decrypt_value(new_row[col])
            result.append(new_row)
        return result

    # ------------------------------------------------------------------
    # Pandas DataFrame operations
    # ------------------------------------------------------------------

    def encrypt_dataframe(self, df: Any, columns: List[str]) -> Any:
        """
        Encrypt specified columns in a pandas DataFrame (in-place on a copy).

        Args:
            df: pandas DataFrame.
            columns: Column names to encrypt.

        Returns:
            New pandas DataFrame with specified columns encrypted.

        Raises:
            ImportError: If pandas is not installed.

        Example:
            encrypted_df = encryptor.encrypt_dataframe(df, ["email", "ssn"])
        """
        df = df.copy()
        for col in columns:
            if col in df.columns:
                df[col] = df[col].apply(self.encrypt_value)
        return df

    def decrypt_dataframe(self, df: Any, columns: List[str]) -> Any:
        """
        Decrypt specified columns in a pandas DataFrame (in-place on a copy).

        Args:
            df: pandas DataFrame with encrypted column values.
            columns: Column names to decrypt.

        Returns:
            New pandas DataFrame with specified columns decrypted.
        """
        df = df.copy()
        for col in columns:
            if col in df.columns:
                df[col] = df[col].apply(self.decrypt_value)
        return df

    # ------------------------------------------------------------------
    # Spark UDF helpers
    # ------------------------------------------------------------------

    def register_spark_udfs(self, spark: Any, prefix: str = "pii_") -> None:
        """
        Register Spark UDFs for column-level encryption in Spark SQL.

        Registers two UDFs:
          - ``{prefix}encrypt(value)`` → encrypted string
          - ``{prefix}decrypt(token)`` → decrypted string

        Args:
            spark: Active SparkSession.
            prefix: Prefix for UDF names (default ``"pii_"``).

        Example:
            encryptor.register_spark_udfs(spark)
            spark.sql("SELECT id, pii_encrypt(email) AS email FROM staging.customers")
        """
        fernet = self._fernet
        null_pt = self._null_passthrough

        def _encrypt_udf(value: Optional[str]) -> Optional[str]:
            if value is None:
                return None if null_pt else ""
            return fernet.encrypt(value.encode("utf-8")).decode("utf-8")

        def _decrypt_udf(token: Optional[str]) -> Optional[str]:
            if token is None:
                return None if null_pt else ""
            return fernet.decrypt(token.encode("utf-8")).decode("utf-8")

        from pyspark.sql.types import StringType  # type: ignore[import]

        spark.udf.register(f"{prefix}encrypt", _encrypt_udf, StringType())
        spark.udf.register(f"{prefix}decrypt", _decrypt_udf, StringType())
        logger.info(
            "Registered Spark UDFs: %sencrypt, %sdecrypt", prefix, prefix
        )

    def encrypt_spark_columns(
        self,
        df: Any,
        columns: List[str],
    ) -> Any:
        """
        Encrypt specified columns in a Spark DataFrame using a Spark UDF.

        Args:
            df: Spark DataFrame.
            columns: Column names to encrypt.

        Returns:
            New Spark DataFrame with the specified columns encrypted.

        Example:
            encrypted_sdf = encryptor.encrypt_spark_columns(df, ["email", "ssn"])
            encrypted_sdf.write.format("delta").saveAsTable("bronze.customers_pii")
        """
        from pyspark.sql import functions as F  # type: ignore[import]
        from pyspark.sql.types import StringType  # type: ignore[import]

        if self._enc_udf is None:
            fernet = self._fernet
            null_pt = self._null_passthrough

            def _enc(value: Optional[str]) -> Optional[str]:
                if value is None:
                    return None if null_pt else ""
                return fernet.encrypt(value.encode()).decode()

            self._enc_udf = F.udf(_enc, StringType())

        enc_udf = self._enc_udf
        for col in columns:
            if col in [f.name for f in df.schema.fields]:
                df = df.withColumn(col, enc_udf(F.col(col).cast("string")))
        return df

    def decrypt_spark_columns(
        self,
        df: Any,
        columns: List[str],
    ) -> Any:
        """
        Decrypt specified columns in a Spark DataFrame using a Spark UDF.

        Args:
            df: Spark DataFrame with encrypted column values.
            columns: Column names to decrypt.

        Returns:
            New Spark DataFrame with the specified columns decrypted.
        """
        from pyspark.sql import functions as F  # type: ignore[import]
        from pyspark.sql.types import StringType  # type: ignore[import]

        if self._dec_udf is None:
            fernet = self._fernet
            null_pt = self._null_passthrough

            def _dec(token: Optional[str]) -> Optional[str]:
                if token is None:
                    return None if null_pt else ""
                return fernet.decrypt(token.encode()).decode()

            self._dec_udf = F.udf(_dec, StringType())

        dec_udf = self._dec_udf
        for col in columns:
            if col in [f.name for f in df.schema.fields]:
                df = df.withColumn(col, dec_udf(F.col(col)))
        return df

    # ------------------------------------------------------------------
    # Key rotation
    # ------------------------------------------------------------------

    def rotate_key(
        self,
        new_key: bytes,
        rows: List[Dict[str, Any]],
        columns: List[str],
    ) -> List[Dict[str, Any]]:
        """
        Re-encrypt row dicts from the current key to a new key.

        Decrypts each column value with the current key and immediately
        re-encrypts it with ``new_key`` — no plaintext is persisted between
        the two steps.

        Args:
            new_key: New Fernet key to encrypt with.
            rows: List of row dicts with values encrypted under the current key.
            columns: Column names to rotate. Other columns are left unchanged.

        Returns:
            New list of dicts with the specified columns re-encrypted under
            ``new_key``.

        Example:
            old_encryptor = ColumnEncryptor(old_key)
            new_key = ColumnEncryptor.generate_key()
            rotated_rows = old_encryptor.rotate_key(new_key, encrypted_rows, ["email", "ssn"])
            # Store new_key securely; old_key can now be retired.
        """
        new_fernet = _get_fernet(new_key)
        result = []
        for row in rows:
            new_row = dict(row)
            for col in columns:
                if col not in new_row:
                    continue
                value = new_row[col]
                if value is None:
                    continue
                # Decrypt with current key, re-encrypt with new key
                raw_bytes = value.encode("utf-8") if isinstance(value, str) else value
                plaintext = self._fernet.decrypt(raw_bytes)
                new_row[col] = new_fernet.encrypt(plaintext).decode("utf-8")
            result.append(new_row)
        return result
