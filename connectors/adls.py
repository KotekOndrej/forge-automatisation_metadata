import json

import pandas as pd

from connectors.base import BaseConnector


# ======================================================================
# Format handlery – layout složek + parsování metadat pro konkrétní typ
# dat v ADLS2. Připojení řeší AdlsConnector; tohle je "co je uvnitř".
# Přidání dalšího ADLS zdroje = nový handler + zápis do AdlsConnector._FORMATS.
# ======================================================================
class DatasphereJsonFormat:
    """
    metadata_format='datasphere_json' – SAP Datasphere export do ADLS2.

    Layout: {system}/{folder}/{table}/[initial|delta/<date>]/*.parquet + JSON
    sidecar `.sap.partfile.metadata`, který popisuje sloupce, HANA typy a PK.

    scope je metadata-driven (jako DW/API): `database`=SAP systém (qs4),
    `schema`=klient (c_300). ADLS složka systému = '{database}_{client}' (qs4_300);
    `folders` z connection_json (default fact_tables/code_lists); `objects` =
    zdrojové názvy tabulek (3LT_*), CASE-SENSITIVE (blob cesty se nelowercasují).
    """

    DEFAULT_FOLDERS   = ["fact_tables", "code_lists"]
    DEFAULT_META_FILE = ".sap.partfile.metadata"

    # -- helpers -------------------------------------------------------
    @staticmethod
    def _adls_system(database: str, schema: str) -> str:
        """
        ADLS root systému z Forge scope: database='qs4', schema='c_300' → 'qs4_300'.
        Bronze schéma nese klienta jako 'c_300'; ADLS složka je '{system}_{client}'
        bez 'c_' prefixu (storage: sap/qs4_300/fact_tables/…).
        """
        client = schema[2:] if schema.lower().startswith("c_") else schema
        return f"{database}_{client}"

    def _folders(self, creds: dict) -> list:
        return creds.get("folders") or self.DEFAULT_FOLDERS

    def _meta_file(self, creds: dict) -> str:
        return creds.get("metadata_filename") or self.DEFAULT_META_FILE

    def _find_metadata_blob(self, cc, system, folder, table, meta_file):
        """Sidecar na úrovni tabulky, jinak první nalezený mimo /done/."""
        table_level = f"{system}/{folder}/{table}/{meta_file}"
        if cc.get_blob_client(table_level).exists():
            return table_level
        for b in cc.list_blobs(name_starts_with=f"{system}/{folder}/{table}/"):
            if b.name.endswith(meta_file) and "/done/" not in b.name:
                return b.name
        return None

    @staticmethod
    def _primary_keys(meta: dict) -> set:
        pk = {c["name"] for c in meta.get("columns", []) if c.get("primaryKey")}
        if not pk:
            for key in ("primaryKeys", "primary_keys", "keyColumns"):
                if meta.get(key):
                    pk = set(meta[key])
                    break
        return pk

    # -- discovery -----------------------------------------------------
    def discover(self, cc, database, schema, objects, creds) -> pd.DataFrame:
        """
        Složky tabulek pod {system}/{folder}/. Vrací (schema_name, object_name,
        object_type, folder). `folder` je navíc oproti SQL konektorům – S4
        ObjectGenerator ho potřebuje k Bronze naming (_c suffix u code_lists).
        """
        system  = self._adls_system(database, schema)
        folders = self._folders(creds)
        want    = set(objects) if objects else None

        rows, seen = [], set()
        for folder in folders:
            prefix = f"{system}/{folder}/"
            for b in cc.list_blobs(name_starts_with=prefix):
                parts = b.name[len(prefix):].split("/")
                table = parts[0] if parts and parts[0] else None
                if not table or "/done/" in b.name:
                    continue
                if want is not None and table not in want:
                    continue
                if (folder, table) in seen:
                    continue
                seen.add((folder, table))
                rows.append({
                    "schema_name": schema,
                    "object_name": table,           # 3LT_* – původní case zdroje
                    "object_type": "BASE TABLE",
                    "folder":      folder,
                })
        return pd.DataFrame(rows, columns=["schema_name", "object_name", "object_type", "folder"])

    # -- sloupce z JSON ------------------------------------------------
    def parse_columns(self, cc, database, schema, objects, creds) -> pd.DataFrame:
        """
        Pro každý objekt najde a naparsuje sidecar → řádky s 12 aliasy shodnými
        se SqlServerConnector.get_column_query. `is_primary_key` z JSON (žádný
        enrich). Objekty bez sidecaru se přeskočí.
        """
        system    = self._adls_system(database, schema)
        folders   = self._folders(creds)
        meta_file = self._meta_file(creds)

        rows = []
        for table in objects:
            blob = None
            for folder in folders:
                blob = self._find_metadata_blob(cc, system, folder, table, meta_file)
                if blob:
                    break
            if not blob:
                print(f"  ⚠  {table}: nenalezen {meta_file} v {folders} – přeskakuji.")
                continue

            meta = json.loads(cc.download_blob(blob).readall())
            pk   = self._primary_keys(meta)

            # Technické Datasphere sloupce (__operation_type/__sequence_number/
            # __timestamp) jsou CDC metadata, ne business data → na KONEC (business
            # pořadí z JSON zůstává). Audit log_pipeline_id přidává až dbt šablona za ně.
            cols     = meta.get("columns", [])
            business = [c for c in cols if not c["name"].startswith("__")]
            technical= [c for c in cols if c["name"].startswith("__")]

            for i, col in enumerate(business + technical, start=1):
                name     = col["name"]
                is_pk    = name in pk
                nullable = col.get("nullable")
                if nullable is None:
                    nullable = not is_pk        # PK ⇒ NOT NULL, jinak default NULL
                rows.append({
                    "schema_name":        schema,
                    "object_name":        table,
                    "column_name":        name,
                    "ordinal_position":   i,
                    "data_type":          col.get("dataType"),
                    "max_length":         col.get("length"),
                    "precision":          col.get("precision"),
                    "scale":              col.get("scale"),
                    "is_nullable":        "YES" if nullable else "NO",
                    "default_value":      None,
                    "is_primary_key":     1 if is_pk else 0,
                    "column_description": None,
                })

        return pd.DataFrame(rows, columns=[
            "schema_name", "object_name", "column_name", "ordinal_position",
            "data_type", "max_length", "precision", "scale",
            "is_nullable", "default_value", "is_primary_key", "column_description",
        ])


# ======================================================================
# Obecný ADLS2 konektor
# ======================================================================
class AdlsConnector(BaseConnector):
    """
    Obecný konektor pro data v Azure ADLS2 (`format_type='ADLS2'`).

    Připojení je nezávislé na obsahu: SPN → ClientSecretCredential → BlobServiceClient.
    SPN secrety resolvuje get_credentials z Key Vaultu (key_vault_secrets_json +
    key_vault_url, stejně jako SQL zdroj) a předá je pod credentials['spn'].
    (SPN místo az login: celý tým má KV přístup, ale ne nutně Storage Blob RBAC.)

    Co je ve složkách a jak se to parsuje řeší **format handler** zvolený podle
    connection_json.metadata_format (dnes 'datasphere_json' pro SAP S4). Jiný
    ADLS zdroj = nový handler v `_FORMATS`, beze změny připojení.

    Metadata nejsou v SQL, takže get_object_query/get_column_query nedávají smysl
    a konektor je nahrazuje `list_objects` + `fetch_columns` (vrací přímo df).

    credentials (= get_credentials výstup):
      connection_json (public): { metadata_format, storage_account, container,
        folders?, metadata_filename? }
      + spn: { tenant_id, client_id, client_secret }  (resolvnuto z KV)
    """

    _FORMATS = {
        "datasphere_json": DatasphereJsonFormat,
    }

    def __init__(self):
        self._credentials = None
        self._container   = None   # cached ContainerClient
        self._format      = None   # cached format handler
        self._database    = None   # scope --database (SAP systém, pro ADLS root)

    # -- BaseConnector kontrakt ---------------------------------------
    def build_connection_string(self, credentials: dict, database_name: str) -> str:
        """ADLS nemá SQL conn string. Volá se v generátoru jako první – uložíme
        credentials + database (scope) a předpřipravíme blob klienta + format
        handler. Vrací account URL (jen pro log)."""
        self._database = database_name
        self._prepare(credentials)
        return f"https://{credentials['storage_account']}.blob.core.windows.net"

    def get_object_query(self, schema, objects, is_lowercase) -> str:
        raise NotImplementedError("ADLS zdroj nepoužívá SQL dotazy – použij list_objects().")

    def get_column_query(self, schema, objects, is_lowercase) -> str:
        raise NotImplementedError("ADLS zdroj nepoužívá SQL dotazy – použij fetch_columns().")

    # -- delegace na format handler -----------------------------------
    def list_objects(self, conn_str, schema, objects, is_lowercase) -> pd.DataFrame:
        self._prepare(self._credentials)
        return self._format.discover(self._container, self._database, schema, objects, self._credentials)

    def fetch_columns(self, credentials, database_name, schema, objects, is_lowercase) -> pd.DataFrame:
        # database (SAP systém, qs4) + schema (klient, c_300) drží ADLS root; objects = 3LT_ názvy.
        self._database = database_name
        self._prepare(credentials)
        return self._format.parse_columns(self._container, database_name, schema, objects, self._credentials)

    # -- interní ------------------------------------------------------
    def _prepare(self, credentials: dict):
        """Postaví (a cachuje) blob klienta + format handler. Idempotentní."""
        if credentials is None:
            raise ValueError("AdlsConnector: chybí credentials (connection_json).")
        if self._container is None or credentials is not self._credentials:
            self._credentials = credentials
            self._container   = self._build_container_client(credentials)
            self._format      = self._pick_format(credentials)

    def _pick_format(self, credentials: dict):
        fmt = (credentials.get("metadata_format") or "datasphere_json").lower()
        handler = self._FORMATS.get(fmt)
        if handler is None:
            raise ValueError(
                f"Neznámý ADLS metadata_format '{fmt}'. Dostupné: {list(self._FORMATS)}"
            )
        return handler()

    def _build_container_client(self, credentials: dict):
        from azure.identity import ClientSecretCredential
        from azure.storage.blob import BlobServiceClient

        # SPN už resolvnul get_credentials z Key Vaultu (key_vault_secrets_json +
        # key_vault_url) → credentials["spn"] = {tenant_id, client_id, client_secret}.
        spn = credentials.get("spn")
        if not spn:
            raise ValueError(
                "AdlsConnector: chybí resolvnutý SPN (credentials['spn']). "
                "get_credentials musí naplnit tenant_id/client_id/client_secret "
                "z key_vault_secrets_json."
            )
        cred = ClientSecretCredential(spn["tenant_id"], spn["client_id"], spn["client_secret"])
        bsc  = BlobServiceClient(
            f"https://{credentials['storage_account']}.blob.core.windows.net",
            credential=cred,
        )
        return bsc.get_container_client(credentials["container"])


# ======================================================================
# Smoke test:  .venv\Scripts\python.exe -m connectors.adls
# ======================================================================
if __name__ == "__main__":
    from vault import get_secret
    # SPN resolvuje normálně get_credentials; ve smoke testu ho poskládáme ručně.
    creds = {
        "storage_account":   "prdfabrickfqjynest01",
        "container":         "sap",
        "metadata_format":   "datasphere_json",
        "metadata_filename": ".sap.partfile.metadata",
        "folders":           ["fact_tables", "code_lists"],
        "spn": {
            "tenant_id":     get_secret("tenant-id"),
            "client_id":     get_secret("storage-account-spn-object-id"),
            "client_secret": get_secret("storage-account-spn-secret"),
        },
    }
    conn = AdlsConnector()
    conn.build_connection_string(creds, "qs4")   # database=SAP systém

    print("=== list_objects(qs4 / c_100) – filtr na 2 tabulky ===")
    objs = conn.list_objects(None, "c_100",
                             ["3LT_BUSINESS_PARTNER", "3LT_ADDRESS"], True)
    print(objs.to_string(index=False))

    print("\n=== fetch_columns(3LT_BUSINESS_PARTNER) – prvních 10 sloupců ===")
    cols = conn.fetch_columns(creds, "qs4", "c_100", ["3LT_BUSINESS_PARTNER"], True)
    print(f"celkem sloupců: {len(cols)}")
    print(cols.head(10).to_string(index=False))
    print(f"PK: {cols[cols['is_primary_key'] == 1]['column_name'].tolist()}")
