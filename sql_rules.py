"""
Rule-based natural language -> SQL translator.

Stateless: every request carries the table schema, so concurrent requests
cannot interfere with each other. Generated INSERT/UPDATE/DELETE statements
use bare <placeholders> where information is missing, so they fail loudly
instead of silently modifying data if run unedited.
"""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Tuple

NUMERIC_TYPES = {
    "int", "integer", "bigint", "smallint", "tinyint", "mediumint", "decimal",
    "numeric", "float", "double", "real", "serial", "bigserial", "smallserial",
    "money", "int2", "int4", "int8", "float4", "float8", "double precision", "year",
}
BOOLEAN_TYPES = {"bool", "boolean", "bit"}
DATE_HINTS = ("date", "time", "created", "updated", "modified", "_at", "timestamp")

INTENT_WORDS = {
    "select": ["show", "select", "get", "find", "display", "list", "fetch", "give",
               "retrieve", "view", "see", "what", "which", "who", "how many", "count",
               "return", "search", "lookup", "look up"],
    "insert": ["insert", "add", "create", "new record", "new row"],
    "update": ["update", "modify", "change", "set", "edit", "rename", "increase", "decrease"],
    "delete": ["delete", "remove", "erase", "purge"],
}

VALUE_BODY = (
    r"'(?:[^']|'')*'|\"[^\"]*\"|\d{4}-\d{2}-\d{2}(?:[ t]\d{2}:\d{2}(?::\d{2})?)?"
    r"|-?\d+(?:\.\d+)?|[\w@.+\-]+(?:'\w+)*"
)
VALUE = rf"(?P<val>{VALUE_BODY})"

# (regex for the operator text, SQL operator, takes a value?)
OPERATORS: List[Tuple[str, str, bool]] = [
    (r"is\s+not\s+(?:null|empty|blank|missing)|is\s+(?:present|set|filled)|exists", "IS NOT NULL", False),
    (r"is\s+(?:null|empty|blank|missing|unset)|has\s+no\s+value", "IS NULL", False),
    (r"between", "BETWEEN", True),
    (r">=|=>|greater\s+than\s+or\s+equal\s+to|at\s+least|no\s+less\s+than|minimum(?:\s+of)?", ">=", True),
    (r"<=|=<|less\s+than\s+or\s+equal\s+to|at\s+most|no\s+more\s+than|maximum(?:\s+of)?|up\s+to", "<=", True),
    (r"!=|<>|is\s+not|isn't|not\s+equal(?:s)?(?:\s+to)?|other\s+than|except", "!=", True),
    (r">|(?:is\s+)?(?:greater|more|bigger|larger|higher)\s+than|above|over|after|exceeds|exceeding|older\s+than", ">", True),
    (r"<|(?:is\s+)?(?:less|fewer|smaller|lower)\s+than|below|under|before|younger\s+than", "<", True),
    (r"starts?\s+with|starting\s+with|begins?\s+with|beginning\s+with", "STARTS", True),
    (r"ends?\s+with|ending\s+with", "ENDS", True),
    (r"contains?|containing|includes?|including|like|matching|matches|has", "CONTAINS", True),
    (r"==|=|is|equals?(?:\s+to)?|equal\s+to|of|as|:|in", "=", True),
]

STOP_VALUES = {"and", "or", "the", "a", "an", "where", "with", "order", "sorted", "by", "limit", "than"}


@dataclass
class Condition:
    column: str
    op: str
    values: List[str]
    connector: str = "AND"


@dataclass
class ParseState:
    text: str  # lowercased text used for matching
    original: str = ""  # same text with the user's casing, used for values
    consumed: List[Tuple[int, int]] = field(default_factory=list)

    def value(self, start: int, end: int) -> str:
        """Value text at [start, end) with the user's original casing."""
        if len(self.original) == len(self.text):
            return self.original[start:end]
        return self.text[start:end]

    def consume(self, start: int, end: int) -> None:
        self.consumed.append((start, end))

    def is_consumed(self, start: int, end: int) -> bool:
        return any(s <= start < e or s < end <= e for s, e in self.consumed)


class RuleBasedSQLGenerator:
    def __init__(self, table: str, columns: Dict[str, str], dialect: str = "mysql",
                 schema: Optional[str] = None):
        if not columns:
            raise ValueError("The table has no columns")
        self.table = table
        self.columns = columns
        self.dialect = dialect
        self.schema = schema
        self._column_patterns = self._build_column_patterns()

    # ---------- identifiers & literals ----------
    def quote_ident(self, name: str) -> str:
        if self.dialect == "postgresql":
            return '"' + name.replace('"', '""') + '"'
        return "`" + name.replace("`", "``") + "`"

    @property
    def qualified_table(self) -> str:
        table = self.quote_ident(self.table)
        return f"{self.quote_ident(self.schema)}.{table}" if self.schema else table

    def _base_type(self, column: str) -> str:
        return re.split(r"[\s(]", (self.columns.get(column) or "").lower().strip(), maxsplit=1)[0]

    def is_numeric(self, column: str) -> bool:
        t = (self.columns.get(column) or "").lower()
        return self._base_type(column) in NUMERIC_TYPES or t.startswith("double")

    def literal(self, column: Optional[str], raw: str, like: Optional[str] = None) -> str:
        value = raw.strip()
        if len(value) >= 2 and value[0] == value[-1] and value[0] in "'\"":
            value = value[1:-1].replace("''", "'")
            quoted_input = True
        else:
            quoted_input = False

        if like == "STARTS":
            value = f"{value}%"
        elif like == "ENDS":
            value = f"%{value}"
        elif like == "CONTAINS":
            value = f"%{value}%"
        elif column and not quoted_input:
            base = self._base_type(column)
            if self.is_numeric(column) and re.fullmatch(r"-?\d+(?:\.\d+)?", value):
                return value
            if base in BOOLEAN_TYPES or base == "tinyint" and value.lower() in ("true", "false"):
                lowered = value.lower()
                if lowered in ("true", "yes", "1", "active", "enabled"):
                    return "TRUE"
                if lowered in ("false", "no", "0", "inactive", "disabled"):
                    return "FALSE"
            if value.lower() == "null":
                return "NULL"

        escaped = value.replace("'", "''")
        if self.dialect == "mysql":
            escaped = escaped.replace("\\", "\\\\")
        return f"'{escaped}'"

    # ---------- column detection ----------
    def _build_column_patterns(self) -> List[Tuple[str, re.Pattern]]:
        patterns = []
        for col in self.columns:
            lowered = col.lower()
            variants = {lowered, lowered.replace("_", " ")}
            # camelCase -> "camel case"
            variants.add(re.sub(r"(?<!^)(?=[A-Z])", " ", col).lower())
            for v in list(variants):
                variants.add(v + "s")
                variants.add(v + "es")
            alternation = "|".join(re.escape(v) for v in sorted(variants, key=len, reverse=True))
            patterns.append((col, re.compile(rf"(?<![\w]){'(?:' + alternation + ')'}(?![\w])")))
        # Longest names first so "first_name" wins over "name".
        patterns.sort(key=lambda p: len(p[0]), reverse=True)
        return patterns

    def find_columns(self, state: ParseState, region: Optional[Tuple[int, int]] = None):
        found = []
        start, end = region or (0, len(state.text))
        for col, pattern in self._column_patterns:
            for m in pattern.finditer(state.text, start, end):
                if not state.is_consumed(m.start(), m.end()) and not any(
                    m.start() < f_end and f_start < m.end() for _, f_start, f_end in found
                ):
                    found.append((col, m.start(), m.end()))
        return sorted(found, key=lambda x: x[1])

    def date_column(self) -> Optional[str]:
        for col, typ in self.columns.items():
            if any(h in (typ or "").lower() for h in ("date", "time")):
                return col
        for col in self.columns:
            if any(h in col.lower() for h in DATE_HINTS):
                return col
        return None

    # ---------- intent ----------
    @staticmethod
    def detect_intent(text: str) -> str:
        best, best_pos = "select", len(text) + 1
        for intent, words in INTENT_WORDS.items():
            for w in words:
                m = re.search(rf"(?<!\w){re.escape(w)}(?!\w)", text)
                if m and m.start() < best_pos:
                    best, best_pos = intent, m.start()
        return best

    # ---------- clause parsers ----------
    def parse_conditions(self, state: ParseState) -> List[Condition]:
        conditions: List[Condition] = []
        for col, start, end in self.find_columns(state):
            rest = state.text[end:]
            for op_regex, op, takes_value in OPERATORS:
                if takes_value and op == "BETWEEN":
                    m = re.match(rf"\s+(?:{op_regex})\s+{VALUE}\s+and\s+(?P<val2>{VALUE_BODY})", rest)
                elif takes_value:
                    m = re.match(rf"\s*(?:{op_regex})\s*{VALUE}", rest)
                else:
                    m = re.match(rf"\s+(?:{op_regex})(?!\w)", rest)
                if not m:
                    continue
                values: List[str] = []
                if takes_value:
                    val = m.group("val")
                    original_val = state.value(end + m.start("val"), end + m.end("val"))
                    if val.lower() in STOP_VALUES or re.fullmatch(r"[a-z]+", val) and \
                            any(p.fullmatch(val) for _, p in self._column_patterns):
                        continue
                    values.append(original_val)
                    if op == "BETWEEN":
                        values.append(state.value(end + m.start("val2"), end + m.end("val2")))
                # Words like "of"/"as" after a column are often not comparisons
                # ("count of orders", "name as alias"): only accept them with a literal.
                if op == "=" and re.match(r"\s*(?:of|as|in)\b", rest) and not re.match(
                        r"\s*(?:of|as|in)\s+('|\"|-?\d)", rest):
                    continue
                prefix = state.text[max(0, start - 6):start]
                connector = "OR" if re.search(r"\bor\s*$", prefix) else "AND"
                conditions.append(Condition(col, op, values, connector))
                state.consume(start, end + m.end())
                break
        return conditions

    def render_conditions(self, conditions: List[Condition]) -> str:
        parts = []
        for i, c in enumerate(conditions):
            col = self.quote_ident(c.column)
            if c.op in ("IS NULL", "IS NOT NULL"):
                expr = f"{col} {c.op}"
            elif c.op == "BETWEEN":
                expr = f"{col} BETWEEN {self.literal(c.column, c.values[0])} AND {self.literal(c.column, c.values[1])}"
            elif c.op in ("STARTS", "ENDS", "CONTAINS"):
                like = "ILIKE" if self.dialect == "postgresql" else "LIKE"
                expr = f"{col} {like} {self.literal(c.column, c.values[0], like=c.op)}"
            else:
                expr = f"{col} {c.op} {self.literal(c.column, c.values[0])}"
            parts.append(expr if i == 0 else f"{c.connector} {expr}")
        return " ".join(parts)

    def parse_limit(self, state: ParseState) -> Optional[int]:
        m = re.search(r"\b(?:top|first|limit|last|latest|only)\s+(\d+)\b|\b(\d+)\s+(?:rows?|records?|entries|results?|items?)\b",
                      state.text)
        if m:
            state.consume(m.start(), m.end())
            return int(m.group(1) or m.group(2))
        return None

    def parse_order(self, state: ParseState) -> List[str]:
        orders = []
        m = re.search(r"\b(?:order(?:ed)?|sort(?:ed)?|arrange(?:d)?)\s+(?:by\s+)?(?P<rest>.+)", state.text)
        if m:
            region = (m.start("rest"), len(state.text))
            cols = self.find_columns(state, region)
            for col, s, e in cols[:3]:
                after = state.text[e:e + 20]
                direction = "DESC" if re.match(r"\s*(?:desc|descending|high(?:est)?\s+to|largest|newest|z\s*-?\s*a|reverse)", after) else "ASC"
                orders.append(f"{self.quote_ident(col)} {direction}")
                state.consume(s, e)
            state.consume(m.start(), m.start("rest"))

        superlatives = [
            (r"\b(?:highest|largest|biggest|greatest|most\s+expensive|maximum|max)\b", "DESC"),
            (r"\b(?:lowest|smallest|least|cheapest|minimum|min)\b", "ASC"),
        ]
        for pattern, direction in superlatives:
            sm = re.search(pattern + r"\s+(?P<rest>.{0,40})", state.text)
            if sm and not orders:
                cols = self.find_columns(state, (sm.start("rest"), sm.end("rest")))
                if cols:
                    col, s, e = cols[0]
                    orders.append(f"{self.quote_ident(col)} {direction}")
                    state.consume(sm.start(), e)

        if not orders:
            date_col = self.date_column()
            if re.search(r"\b(?:newest|latest|most\s+recent|recent|last)\b", state.text) and date_col:
                orders.append(f"{self.quote_ident(date_col)} DESC")
            elif re.search(r"\b(?:oldest|earliest)\b", state.text) and date_col:
                orders.append(f"{self.quote_ident(date_col)} ASC")
        return orders

    def parse_aggregate(self, state: ParseState) -> Tuple[Optional[str], Optional[str]]:
        """Returns (SQL aggregate expression, column it applies to)."""
        aggs = [
            (r"\b(?:average|avg|mean)\b", "AVG"),
            (r"\b(?:sum|total)\b", "SUM"),
            (r"\b(?:maximum|max)\b", "MAX"),
            (r"\b(?:minimum|min)\b", "MIN"),
        ]
        for pattern, fn in aggs:
            m = re.search(pattern + r"(?:\s+(?:of|the))*\s+(?P<rest>.{0,40})", state.text)
            if m:
                cols = self.find_columns(state, (m.start("rest"), m.end("rest")))
                if cols:
                    col, s, e = cols[0]
                    state.consume(m.start(), e)
                    alias = f"{fn.lower()}_{col}"
                    return f"{fn}({self.quote_ident(col)}) AS {self.quote_ident(alias)}", col
        m = re.search(r"\b(?:how\s+many|count|number\s+of|total\s+number)\b", state.text)
        if m:
            state.consume(m.start(), m.end())
            return f"COUNT(*) AS {self.quote_ident('count')}", None
        return None, None

    def parse_group_by(self, state: ParseState) -> Optional[str]:
        pattern = r"\b(?:group(?:ed)?\s+by|per|for\s+each|by\s+each|each|by)\s+(?P<rest>.{0,40})"
        for m in re.finditer(pattern, state.text):
            if re.search(r"\b(?:order(?:ed)?|sort(?:ed)?|arrange(?:d)?)\s*$", state.text[:m.start()]):
                continue
            cols = self.find_columns(state, (m.start("rest"), m.end("rest")))
            if cols and cols[0][1] - m.start("rest") <= 1:
                col, s, e = cols[0]
                state.consume(m.start(), e)
                return col
        return None

    def parse_assignments(self, state: ParseState) -> List[Tuple[str, str]]:
        """`set price to 10`, `change name to 'Bob'`, `price = 10` (UPDATE)."""
        assignments = []
        # Assignments come before the row filter ("... where id = 7", "... for users whose ...").
        boundary = re.search(r"\b(?:where|whose|for|if|when|which|that)\b", state.text)
        region = (0, boundary.start()) if boundary else None
        last_end = None
        for col, start, end in self.find_columns(state, region):
            before = state.text[max(0, start - 30):start]
            rest = state.text[end:]
            m = re.match(rf"\s*(?:to|=|as|:|into)\s*{VALUE}", rest)
            follows_previous = last_end is not None and re.fullmatch(
                r"\s*(?:,|and)\s*", state.text[last_end:start])
            if m and (re.search(r"\b(?:set|change|update|modify|make|rename|edit)\b[\w\s]*$", before)
                      or re.match(r"\s*to\b", rest) or follows_previous):
                assignments.append((col, state.value(end + m.start("val"), end + m.end("val"))))
                state.consume(start, end + m.end())
                last_end = end + m.end()
        return assignments

    def parse_insert_values(self, state: ParseState) -> List[Tuple[str, str]]:
        pairs = []
        for col, start, end in self.find_columns(state):
            m = re.match(rf"\s*(?:is|=|as|of|:|being)?\s*{VALUE}", state.text[end:])
            if m and m.group("val").lower() not in STOP_VALUES:
                pairs.append((col, state.value(end + m.start("val"), end + m.end("val"))))
                state.consume(start, end + m.end())
        return pairs

    # ---------- generators ----------
    def generate(self, natural_query: str) -> Tuple[str, str]:
        original = re.sub(r"\s+", " ", natural_query.strip().rstrip(";?.!"))
        # Match on lowercase text but keep quoted literals as typed.
        text = re.sub(r"'(?:[^']|'')*'|\"[^\"]*\"|[^'\"]+",
                      lambda m: m.group(0) if m.group(0)[0] in "'\"" else m.group(0).lower(),
                      original)
        intent = self.detect_intent(text)
        return getattr(self, f"_generate_{intent}")(ParseState(text, original))

    def _generate_select(self, state: ParseState) -> Tuple[str, str]:
        notes = []
        limit = self.parse_limit(state)
        aggregate, _ = self.parse_aggregate(state)
        group_col = self.parse_group_by(state) if aggregate else None
        order = self.parse_order(state)
        conditions = self.parse_conditions(state)
        distinct = bool(re.search(r"\b(?:distinct|unique|different)\b", state.text))

        if aggregate:
            select_list = ([self.quote_ident(group_col)] if group_col else []) + [aggregate]
        else:
            # Columns still unconsumed before the filter part are the projection.
            boundary = re.search(r"\b(?:where|with|whose|having|that|which|who|when|if)\b", state.text)
            region = (0, boundary.start()) if boundary else None
            cols = [c for c, _, _ in self.find_columns(state, region)]
            cols = list(dict.fromkeys(cols))
            select_list = [self.quote_ident(c) for c in cols] or ["*"]
            if distinct and select_list == ["*"]:
                distinct = False

        sql = f"SELECT {'DISTINCT ' if distinct else ''}{', '.join(select_list)} FROM {self.qualified_table}"
        if conditions:
            sql += f" WHERE {self.render_conditions(conditions)}"
            notes.append(f"filtered on {', '.join(dict.fromkeys(c.column for c in conditions))}")
        if group_col:
            sql += f" GROUP BY {self.quote_ident(group_col)}"
            notes.append(f"grouped by {group_col}")
            # "highest first", "most first", "descending" -> sort groups by the aggregate.
            if not order:
                alias = aggregate.rsplit(" AS ", 1)[1]
                if re.search(r"\b(?:highest|largest|biggest|most|desc(?:ending)?|top)\b", state.text):
                    order = [f"{alias} DESC"]
                elif re.search(r"\b(?:lowest|smallest|least|fewest|asc(?:ending)?)\b", state.text):
                    order = [f"{alias} ASC"]
        if order:
            sql += f" ORDER BY {', '.join(order)}"
        if limit is None and order and not group_col and re.search(r"\b(?:highest|lowest|largest|smallest|biggest|cheapest|most|least|newest|oldest|latest|earliest)\b", state.text) \
                and not re.search(r"\b(?:all|every|list)\b", state.text):
            limit = 1
        if limit is not None:
            sql += f" LIMIT {limit}"
        elif not aggregate and not conditions:
            sql += " LIMIT 100"
            notes.append("limited to 100 rows")
        return sql + ";", "Selects " + (", ".join(notes) if notes else "rows from the table")

    def _generate_insert(self, state: ParseState) -> Tuple[str, str]:
        pairs = self.parse_insert_values(state)
        if pairs:
            cols = [self.quote_ident(c) for c, _ in pairs]
            vals = [self.literal(c, v) for c, v in pairs]
            note = "Inserts a row with the values found in your request"
        else:
            cols = [self.quote_ident(c) for c in self.columns]
            vals = [f"<{c}>" for c in self.columns]
            note = "Insert template: replace each <placeholder> with a value (omit auto-generated columns)"
        return f"INSERT INTO {self.qualified_table} ({', '.join(cols)}) VALUES ({', '.join(vals)});", note

    def _generate_update(self, state: ParseState) -> Tuple[str, str]:
        assignments = self.parse_assignments(state)
        conditions = self.parse_conditions(state)
        if assignments:
            set_clause = ", ".join(f"{self.quote_ident(c)} = {self.literal(c, v)}" for c, v in assignments)
        else:
            set_clause = ", ".join(f"{self.quote_ident(c)} = <{c}>" for c in self.columns)
        where = self.render_conditions(conditions) if conditions else "<condition>"
        note = "Updates rows" + ("" if conditions else " — add a WHERE condition, otherwise every row changes")
        return f"UPDATE {self.qualified_table} SET {set_clause} WHERE {where};", note

    def _generate_delete(self, state: ParseState) -> Tuple[str, str]:
        conditions = self.parse_conditions(state)
        where = self.render_conditions(conditions) if conditions else "<condition>"
        note = "Deletes matching rows" + ("" if conditions else " — replace <condition>, otherwise every row is deleted")
        return f"DELETE FROM {self.qualified_table} WHERE {where};", note
