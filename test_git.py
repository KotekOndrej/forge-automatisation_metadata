# test_git.py
from git.devops_client import pull_or_clone

print("[ GIT ] Připravuji repozitář...")
path = pull_or_clone()
print(f"\n✓ Repozitář připraven: {path}")