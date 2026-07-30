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


def apply_type_mapping(formatted_type: str, raw_type: str, type_mappings: dict,
                       max_length=None) -> str:
    """
    Aplikuje mapování datových typů z DataTypeMapping.

    type_mappings hodnota může být:
      - dict {"target", "use_precision", "length_multiplier", "length_offset",
              "max_length_cap", "default_length"}  (formát z load_type_mappings)
      - str  (zpětná kompatibilita, use_precision se bere jako 1)

    use_precision=0 → vrátí jen cílový typ bez přesnosti (int(10,0) → bigint)
    use_precision=1 → zachová délku/přesnost z formatted_type (nvarchar(250) → varchar(250))

    Transformace jednotek délky (length_*): pro zdroje, kde se délka nepřenáší 1:1
    (SAP HANA znaky → Fabric VARCHAR byty). Vzorec:
        n = MIN(max_length * length_multiplier + length_offset, max_length_cap)
    když zdroj délku nemá (max_length=None) → default_length. Aplikuje se JEN když je
    aspoň jeden z length_* vyplněný; jinak platí původní chování (zachovat délku).
    POZOR: volat max jednou (v ColumnGeneratoru) – model generátor už přemapovaný
    default_data_type znovu NEmapuje, jinak by se délka vynásobila podruhé.

    Příklady:
        'nvarchar(250)', nvarchar→varchar, up=1, bez mult          → 'varchar(250)'
        'nvarchar(10)',  nvarchar→varchar, up=1, mult=4 cap=8000   → 'varchar(40)'   (SAP)
        'varbinary(16)', varbinary→varchar, mult=2 off=4 def=16    → 'varchar(36)'   (SAP)
        'int(10,0)',     int→bigint,       up=0                    → 'bigint'
        'timestamp',     timestamp→datetime2(6) (full override)    → 'datetime2(6)'
    """
    entry = type_mappings.get(raw_type.lower())
    if entry is None:
        return formatted_type

    if isinstance(entry, dict):
        target        = entry["target"]
        use_precision = entry.get("use_precision", 1)
        multiplier    = entry.get("length_multiplier")
        offset        = entry.get("length_offset")
        cap           = entry.get("max_length_cap")
        default_len   = entry.get("default_length")
    else:
        target        = entry
        use_precision = 1
        multiplier = offset = cap = default_len = None

    # full override — target už nese vlastní parametry (např. 'datetime2(6)')
    if "(" in target:
        return target

    # typ bez délky/přesnosti (int → bigint, tinyint → smallint)
    if use_precision == 0:
        return target

    # transformace jednotek délky – jen když je nějaký length_* nastavený
    if (multiplier not in (None, 1)) or offset or (cap is not None) or (default_len is not None):
        length = max_length if max_length is not None else default_len
        if length is None:
            return target                      # nemáme délku → cílový typ bez ní
        length = int(length)
        if length < 0:                         # nvarchar(max)/-1 → strop, jinak bez délky
            return f"{target}({cap})" if cap is not None else target
        n = length * (multiplier or 1) + (offset or 0)
        if cap is not None:
            n = min(n, cap)
        return f"{target}({n})"

    # beze změny jednotek: zachovat délku/přesnost z formatted_type (původní chování)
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