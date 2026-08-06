from pathlib import Path
from jinja2 import Environment, FileSystemLoader

from generators.base import BaseDbtGenerator, effective_is_primary_key
from generators.dbt.model_generator import adjust_pk_for_write_mode
from utils.naming import bronze_model_name, staging_bronze_dir

TEMPLATES_DIR = Path(__file__).parent.parent.parent / "templates"


class DbtContractGenerator(BaseDbtGenerator):
    """
    Generuje dbt contract soubory (schema.yml) pro každý objekt.

    Struktura výstupu:
        {output_path}/models/staging_bronze/{source_short_name}/{database}/{schema}/
            stg_{table}_{database}_{schema}.yml

    Logika názvů a typů:
        effective_column_name = COALESCE(custom_column_name, default_column_name)
        effective_data_type   = COALESCE(custom_data_type,   default_data_type)
    """

    def generate(self) -> dict:
        env      = Environment(loader=FileSystemLoader(str(TEMPLATES_DIR)), trim_blocks=True, lstrip_blocks=True)
        template = env.get_template("dbt_contract.yml.j2")
        results  = {}

        for obj_name in self.object_list:
            try:
                obj_dict, cols_df = self._load_metadata(obj_name)
            except ValueError as e:
                print(f"  ⚠  {e}")
                results[obj_name] = {"status": "skipped", "reason": str(e)}
                continue

            # active_flag=0 → objekt je v metadatech, ale do dbt nepočítá (model ani
            # contract negenerovat, selektory ho ignorují). Záznam v def. zůstává.
            if not int(obj_dict.get("active_flag") or 0):
                msg = "active_flag=0 v ObjectDefinitions"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            # Objekt existuje v def, ale nemá žádné sloupce – nemá smysl generovat contract
            # (typicky stale řádek v ObjectDefinitions po smazaném/přejmenovaném zdroji,
            # nebo objekt nenalezený v source DB v aktuálním běhu)
            if cols_df.empty:
                msg = "žádné sloupce v ColumnDefinitions – contract se negeneruje"
                print(f"  ⚠  {obj_name}: {msg}")
                results[obj_name] = {"status": "skipped", "reason": msg}
                continue

            source_short = self.source_def["short_name"].lower()
            db           = self.database_name.lower()
            schema       = self.schema_name.lower()
            model_name   = bronze_model_name(obj_dict["target_table_name"], db, schema)

            # Připrav sloupce – COALESCE(custom, default)
            columns = []
            for _, col in cols_df.iterrows():
                effective_name = col["custom_column_name"] or col["default_column_name"]
                effective_type = col["custom_data_type"]   or col["default_data_type"]

                is_pk = effective_is_primary_key(col.get("custom_is_primary_key"),
                                                 col.get("default_is_primary_key"))

                constraints = []
                # PK implikuje NOT NULL – custom PK na view sloupci má typicky
                # is_nullable=1 (INFORMATION_SCHEMA u views), ale MERGE unique_key
                # NULLy nesmí mít. Pro server PK behavior-neutrální (už je NOT NULL).
                if col.get("is_nullable") == 0 or is_pk:
                    constraints.append("not_null")
                if is_pk:
                    constraints.append("primary_key")

                columns.append({
                    "name":        effective_name,
                    "data_type":   effective_type,
                    "constraints": constraints,
                    "description": col.get("column_description") or "",
                })

            # SCD2 přidává do modelu tři sloupce navíc (is_deleted, valid_from, valid_to).
            # Contract má `enforced: true`, takže je MUSÍ deklarovat – jinak dbt model
            # odmítne na neshodě se smlouvou.
            #
            # Podmínka zrcadlí downgrade v model generátoru: bez efektivního PK spadne
            # objekt na `full` šablonu, která SCD2 sloupce neemituje. Kdyby se tady
            # downgrade neřešil, contract by je deklaroval a model ne → tvrdý pád.
            write_mode = obj_dict.get("write_mode") or "full"
            pk_cols    = [
                col["custom_column_name"] or col["default_column_name"]
                for _, col in cols_df.iterrows()
                if effective_is_primary_key(col.get("custom_is_primary_key"),
                                            col.get("default_is_primary_key"))
            ]
            scd2 = write_mode == "increment_scd2" and bool(
                adjust_pk_for_write_mode(pk_cols, write_mode, cols_df))

            # Renderuj šablonu
            content = template.render(
                model_name = model_name,
                columns    = columns,
                scd2       = scd2,
            )

            # Cílová složka
            output_dir = staging_bronze_dir(self.output_path, source_short, db, schema)
            output_dir.mkdir(parents=True, exist_ok=True)

            output_file = output_dir / f"{model_name}.yml"
            output_file.write_text(content, encoding="utf-8")

            results[obj_name] = {
                "status":     "generated",
                "model_name": model_name,
                "path":       str(output_file),
                "columns":    len(columns),
            }

        return results

    def post_generate(self, results: dict):
        for obj_name, info in results.items():
            if info["status"] == "skipped":
                print(f"  ⚠  {obj_name} přeskočen: {info['reason']}")
            else:
                print(f"  ✓ {info['model_name']}")
                print(f"     → {info['path']}")
                print(f"     → {info['columns']} sloupců")
