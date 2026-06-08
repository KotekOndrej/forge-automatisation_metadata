import math


def is_empty(val) -> bool:
    """Vrací True pokud je hodnota None nebo NaN."""
    return val is None or (isinstance(val, float) and math.isnan(val))


def format_data_type(data_type: str, max_length, precision, scale) -> str:
    """
    Sestaví datový typ včetně délky/přesnosti.
    Příklady:
        nvarchar + 255      → nvarchar(255)
        nvarchar + -1       → nvarchar(max)
        decimal + 19, 2     → decimal(19,2)
        int                 → int
    """
    dt = data_type.lower()

    if not is_empty(max_length):
        length = "max" if int(max_length) == -1 else str(int(max_length))
        return f"{dt}({length})"

    if not is_empty(precision) and not is_empty(scale):
        return f"{dt}({int(precision)},{int(scale)})"

    if not is_empty(precision):
        return f"{dt}({int(precision)})"

    return dt


def apply_type_mapping(formatted_type: str, raw_type: str, type_mappings: dict) -> str:
    """
    Aplikuje mapování datových typů z DataTypeMapping.

    type_mappings hodnota může být:
      - dict {"target": str, "use_precision": int}  (nový formát z load_type_mappings)
      - str  (zpětná kompatibilita, use_precision se bere jako 1)

    use_precision=0 → vrátí jen cílový typ bez přesnosti (int(10,0) → bigint)
    use_precision=1 → zachová délku/přesnost z formatted_type (nvarchar(250) → varchar(250))

    Příklady:
        formatted='nvarchar(250)',  mapping nvarchar → varchar,       use_precision=1 → 'varchar(250)'
        formatted='decimal(19,2)',  mapping decimal  → numeric,       use_precision=1 → 'numeric(19,2)'
        formatted='int(10,0)',      mapping int      → bigint,        use_precision=0 → 'bigint'
        formatted='text',           mapping text     → varchar(max),  use_precision=1 → 'varchar(max)'
    """
    entry = type_mappings.get(raw_type.lower())
    if entry is None:
        return formatted_type

    if isinstance(entry, dict):
        target        = entry["target"]
        use_precision = entry.get("use_precision", 1)
    else:
        target        = entry
        use_precision = 1

    if use_precision == 0:
        return target

    if "(" in target:
        return target  # full override — target already carries its own params
    raw_lower = raw_type.lower()
    if formatted_type.lower().startswith(raw_lower):
        return target + formatted_type[len(raw_lower):]
    return target


def normalize_name(name: str, is_lowercase: bool) -> str:
    """Normalizuje název objektu/sloupce podle příznaku is_lowercase."""
    return name.lower() if is_lowercase else name


def normalize_object_type(obj_type: str) -> str:
    """
    Normalizuje hodnotu z INFORMATION_SCHEMA.TABLES.TABLE_TYPE na snake_case.
    Konvence v rámci frameworku: 'base_table', 'view' (ne 'BASE TABLE' / 'VIEW').
    """
    if not obj_type:
        return obj_type
    return obj_type.strip().lower().replace(" ", "_")