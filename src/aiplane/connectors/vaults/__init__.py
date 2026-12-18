"""SecretStore adapters for Azure Key Vault, AWS Secrets Manager and HashiCorp Vault.

Importing this package needs no SDK; each adapter imports its SDK on first use. Install the
SDKs with the `vaults` extra.
"""
from .aws_secrets_manager import AwsSecretsManagerSecretStore
from .azure_keyvault import AzureKeyVaultSecretStore
from .hashicorp_vault import HashicorpVaultSecretStore

__all__ = ["AwsSecretsManagerSecretStore", "AzureKeyVaultSecretStore", "HashicorpVaultSecretStore"]
