# ============================================================
# Sdílená konfigurace – KOMITOVANÁ do gitu
# Pouze veřejné identifikátory, žádná hesla ani tokeny.
# ============================================================

# ──────────────────────────────────────────────────────────────
# Fabric SQL DB – centrální metadata registr (def.* schéma)
# ──────────────────────────────────────────────────────────────
FABRIC_SQL_ENDPOINT = "rdtlpqrjbtvexhmk4sv32b4glq-qysahmaffdsedi4uui6rtdz3y4.database.fabric.microsoft.com"
FABRIC_SQL_DATABASE = "DB_Config-830a99cc-608b-4790-8a61-1768534b2b83"

# ──────────────────────────────────────────────────────────────
# Azure Key Vault – centrální vault pro všechny secrets
# ──────────────────────────────────────────────────────────────
KEY_VAULT_URL = "https://prd-fabric-kfqj-kv-1.vault.azure.net/"

# ──────────────────────────────────────────────────────────────
# Azure tenant – pro fallback InteractiveBrowserCredential.
# AzureCliCredential to nevyžaduje (vezme z az login).
# ──────────────────────────────────────────────────────────────
AZURE_TENANT_ID = "c2b7e688-0c29-4bea-9d8a-e4abbd07865c"

# ──────────────────────────────────────────────────────────────
# dbt cílové repozitáře – multi-target.
# Klíč = jméno targetu. Target si určuje každý dbt generátor sám
# class atributem `target` (BaseDbtGenerator.target, default
# "bronze"); žádný CLI flag. --git volitelně omezuje, které
# targety se pushují. Bronze a silver mohou existovat paralelně.
# ──────────────────────────────────────────────────────────────
DBT_TARGETS = {
    "bronze": {
        "repo_url":    "https://dev.azure.com/1873mattoni/fabric-dwh/_git/fabric-dbt-bronze",
        "base_branch": "main",
    },
    # "silver": {
    #     "repo_url":    "https://dev.azure.com/1873mattoni/fabric-dwh/_git/fabric-dbt-silver",
    #     "base_branch": "main",
    # },
}
