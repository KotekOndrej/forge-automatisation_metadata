# ============================================================
# Git / Azure DevOps konfigurace
# ============================================================


# URL repozitáře – formát s PAT tokenem pro autentizaci
# Příklad: https://dev.azure.com/myorg/myproject/_git/dbt_project
REPO_URL = "https://dev.azure.com/1873mattoni/fabric-dwh/_git/fabric-dbt-bronze"

# Lokální cesta kde bude repozitář naklonován
LOCAL_REPO_PATH = r"D:\DBT\mikulenkat\fabric-dbt-bronze"

# Branch do které se pushuje
GIT_BRANCH = "main"