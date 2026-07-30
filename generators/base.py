from abc import ABC, abstractmethod

import pandas as pd

from fabric.connection import get_fabric_connection


def effective_is_primary_key(custom_val, default_val) -> bool:
    """
    Efektivní PK = COALESCE(custom_is_primary_key, default_is_primary_key).

    custom_is_primary_key vlastní uživatel/enrich (NULL = zdědit server-truth,
    1 = přidat PK, 0 = explicitně odebrat server PK). default_is_primary_key
    je server-truth z INFORMATION_SCHEMA, refreshovaná každým metadata runem.

    pd.isna pokrývá None i NaN (pandas BIT NULL sloupce vrací NaN).
    """
    v = default_val if (custom_val is None or pd.isna(custom_val)) else custom_val
    if v is None or pd.isna(v):
        return False
    return bool(int(v))


class BaseGenerator(ABC):
    """
    Abstraktní základní třída pro všechny generátory.
    Definuje společný životní cyklus: validate → pre_generate → generate → post_generate.
    """

    def __init__(self, source_def: dict):
        self.source_def = source_def
        self.name       = self.__class__.__name__
        self.result     = None

    def run(self) -> bool:
        """
        Orchestruje životní cyklus generátoru.
        Vrací True při úspěchu, False při chybě.
        """
        try:
            print(f"\n[ {self.name} ] Spouštím...")
            self.validate()
            self.pre_generate()
            self.result = self.generate()
            self.post_generate(self.result)
            return True
        except Exception as e:
            self.on_error(e)
            return False
        finally:
            self.cleanup()

    @abstractmethod
    def generate(self):
        """Hlavní logika generátoru. Musí být implementována."""
        ...

    @abstractmethod
    def validate(self):
        """Ověří vstupní data před generováním. Musí být implementována."""
        ...

    def pre_generate(self):
        """Příprava před generováním. Volitelné přepsání."""
        pass

    def post_generate(self, result):
        """Report po generování. Volitelné přepsání."""
        pass

    def cleanup(self):
        """Úklid po běhu – volá se vždy, i po chybě. Volitelné přepsání."""
        pass

    def on_error(self, error: Exception):
        """Zpracování chyby. Volitelné přepsání."""
        print(f"  ✗ [{self.name}] Chyba: {error}")


class BaseMetadataGenerator(BaseGenerator):
    """
    Základní třída pro metadata generátory.
    Čtou ze zdrojové DB a píší do Fabric SQL DB.
    """

    def __init__(
        self,
        source_def:    dict,
        connector,
        credentials:   dict,
        database_name: str,
        schema_name:   str,
        object_list:   list,
        type_mappings: dict,
        is_lowercase:  bool,
    ):
        super().__init__(source_def)
        self.connector     = connector
        self.credentials   = credentials
        self.database_name = database_name
        self.schema_name   = schema_name
        self.object_list   = object_list
        self.type_mappings = type_mappings
        self.is_lowercase  = is_lowercase

    def validate(self):
        if not self.object_list:
            raise ValueError("object_list nesmí být prázdný.")
        if not self.database_name:
            raise ValueError("database_name nesmí být prázdný.")
        if not self.schema_name:
            raise ValueError("schema_name nesmí být prázdný.")


class BaseDbtGenerator(BaseGenerator):
    """
    Základní třída pro dbt generátory.
    Čtou metadata z Fabric SQL DB a generují soubory.

    Třídní atribut `target` určuje, do kterého dbt projektu generátor
    zapisuje (klíč v config.shared.DBT_TARGETS). Podtřídy přepisují
    při potřebě jiného targetu (např. DbtSilverModelGenerator.target = "silver").
    """

    target: str = "bronze"

    def __init__(
        self,
        source_def:    dict,
        object_list:   list,
        database_name: str,
        schema_name:   str,
        output_path:   str,
        type_mappings: dict = None,
    ):
        super().__init__(source_def)
        self.object_list   = object_list
        self.database_name = database_name
        self.schema_name   = schema_name
        self.output_path   = output_path
        self.type_mappings = type_mappings or {}
        self._meta_conn    = None

    def validate(self):
        if not self.object_list:
            raise ValueError("object_list nesmí být prázdný.")

    def cleanup(self):
        if self._meta_conn is not None:
            self._meta_conn.close()
            self._meta_conn = None

    def _load_metadata(self, object_name: str) -> tuple:
        """
        Načte ObjectDefinition + ColumnDefinitions z Fabric SQL DB.
        Vrací (object_row, columns_df).

        Spojení se otevře při prvním volání a sdílí se pro celý běh
        generátoru (N objektů = 1 spojení). Zavírá ho cleanup() v run().
        """
        if self._meta_conn is None:
            self._meta_conn = get_fabric_connection()
        cursor = self._meta_conn.cursor()

        # ObjectDefinition
        cursor.execute("""
            SELECT od.*
            FROM [def].[ObjectDefinitions] od
            JOIN [def].[SourceDefinitions] sd ON sd.source_definitions_id = od.source_definitions_id
            WHERE od.source_definitions_id = ?
              AND od.source_db_name        = ?
              AND od.source_schema_name    = ?
              AND LOWER(od.source_table_name) = LOWER(?)
        """,
            self.source_def["source_definitions_id"],
            self.database_name.lower(),
            self.schema_name.lower(),
            object_name,
        )
        obj_row = cursor.fetchone()
        if obj_row is None:
            raise ValueError(
                f"Objekt '{object_name}' nenalezen v ObjectDefinitions. "
                f"Spusť nejdřív metadata generátor."
            )
        obj_columns  = [col[0] for col in cursor.description]
        obj_dict     = dict(zip(obj_columns, obj_row))

        # ColumnDefinitions
        cursor.execute("""
            SELECT column_id, source_column_name, ordinal_position,
                source_data_type, formatted_data_type,
                default_column_name, default_data_type,
                custom_column_name, custom_data_type,
                max_length, precision, scale,
                is_nullable, default_is_primary_key, custom_is_primary_key,
                default_value, column_description
            FROM [def].[ColumnDefinitions]
            WHERE object_id = ?
              AND is_active  = 1
              AND is_deleted = 0
            ORDER BY ordinal_position
        """, obj_dict["object_id"])

        col_rows    = cursor.fetchall()
        col_columns = [col[0] for col in cursor.description]
        cols_df     = pd.DataFrame([dict(zip(col_columns, r)) for r in col_rows])

        return obj_dict, cols_df


def raw_source_table_name(obj_dict: dict, is_adls: bool) -> str:
    """
    Fyzická tabulka v LH_Raw, ze které dbt model/source čte.
    ADLS/S4: as-on-source (source_table_name, 3LT_…). Jinak target == source.
    """
    return obj_dict["source_table_name"] if is_adls else obj_dict["target_table_name"]