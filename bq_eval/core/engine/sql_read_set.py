"""Stdlib BigQuery SQL read/write-set extractor shared by manifest validation."""

from __future__ import annotations

from collections.abc import Sequence
from dataclasses import dataclass, field

from bq_eval.core.engine.sql_text import extract_execute_immediate_bodies, tokenize_sql

_FROM_FUNC_KEYWORDS: frozenset[str] = frozenset(
    {"EXTRACT", "TRIM", "LTRIM", "RTRIM", "SUBSTRING", "SUBSTR"}
)
_BUILTIN_SCHEMAS: frozenset[str] = frozenset(
    {"AI", "ML", "SAFE", "NET", "KEYS", "AEAD", "HLL_COUNT", "KLL_QUANTILES", "INFORMATION_SCHEMA"}
)
_NON_ALIAS_KEYWORDS: frozenset[str] = frozenset(
    {
        "WHERE",
        "ON",
        "USING",
        "INNER",
        "LEFT",
        "RIGHT",
        "FULL",
        "CROSS",
        "JOIN",
        "GROUP",
        "ORDER",
        "HAVING",
        "QUALIFY",
        "LIMIT",
        "UNION",
        "EXCEPT",
        "INTERSECT",
        "WINDOW",
        "SET",
        "VALUES",
        "WHEN",
        "THEN",
        "ELSE",
        "END",
        "FOR",
        "PIVOT",
        "UNPIVOT",
        "TABLESAMPLE",
    }
)
_BODY_READ_KEYWORDS: frozenset[str] = frozenset(
    {"WITH", "ON", "FROM", "JOIN", "TABLE", "MODEL", "CALL"}
)


@dataclass(frozen=True)
class StatementReadWrite:
    """Created object, fully qualified read-set, and write-set extracted from one rendered statement."""

    kind: str | None
    created_object: str | None
    reads: frozenset[str]
    writes: frozenset[str]


@dataclass(frozen=True)
class _LocalScopes:
    ctes: frozenset[str]
    temp_tables: frozenset[str]
    connections: frozenset[str]


@dataclass
class _ParseState:
    tokens: Sequence[tuple[str, str]]
    project_id: str
    default_dataset: str
    scopes: _LocalScopes
    created_kind: str | None
    created_object: str | None
    reads: set[str]
    writes: set[str]
    paren_func_stack: list[str] = field(default_factory=list)
    from_alias_scopes: list[set[str]] = field(default_factory=lambda: [set()])


def _is_word(tokens: Sequence[tuple[str, str]], idx: int, *words: str) -> bool:
    return idx < len(tokens) and tokens[idx][0] == "word" and tokens[idx][1].upper() in words


def _read_ident_chain(
    tokens: Sequence[tuple[str, str]],
    idx: int,
) -> tuple[tuple[str, ...], int] | None:
    n = len(tokens)
    if idx >= n or tokens[idx][0] not in {"word", "bt"}:
        return None
    parts: list[str] = []
    while idx < n:
        kind, val = tokens[idx]
        if kind == "bt":
            parts.extend(p for p in val[1:-1].split(".") if p)
        elif kind == "word":
            parts.append(val)
        else:
            break
        idx += 1
        if idx + 1 < n and tokens[idx] == ("punct", ".") and tokens[idx + 1][0] in {"word", "bt"}:
            idx += 1
            continue
        break
    return (tuple(parts), idx) if parts else None


def _qualify_parts(parts: tuple[str, ...], project_id: str, default_dataset: str) -> str:
    if len(parts) >= 3:
        return ".".join(parts).lower()
    if len(parts) == 2:
        return f"{project_id}.{parts[0]}.{parts[1]}".lower()
    return f"{project_id}.{default_dataset}.{parts[0]}".lower()


def _skip_parens(tokens: Sequence[tuple[str, str]], open_idx: int) -> int:
    n = len(tokens)
    if open_idx >= n or tokens[open_idx] != ("punct", "("):
        return open_idx
    depth = 1
    idx = open_idx + 1
    while idx < n and depth > 0:
        if tokens[idx] == ("punct", "("):
            depth += 1
        elif tokens[idx] == ("punct", ")"):
            depth -= 1
        idx += 1
    return idx


def _consume_optional_alias(
    tokens: Sequence[tuple[str, str]],
    idx: int,
    from_aliases: set[str],
) -> int:
    n = len(tokens)
    if idx + 1 < n and _is_word(tokens, idx, "AS") and tokens[idx + 1][0] in {"word", "bt"}:
        from_aliases.add(tokens[idx + 1][1].strip("`").lower())
        return idx + 2
    if idx < n and tokens[idx][0] == "word" and tokens[idx][1].upper() not in _NON_ALIAS_KEYWORDS:
        from_aliases.add(tokens[idx][1].lower())
        return idx + 1
    return idx


def _parse_create_header(
    tokens: Sequence[tuple[str, str]],
    project_id: str,
    default_dataset: str,
) -> tuple[str | None, str | None, int]:
    idx = 3 if _is_word(tokens, 1, "OR") and _is_word(tokens, 2, "REPLACE") else 1
    is_external = _is_word(tokens, idx, "EXTERNAL")
    if is_external or _is_word(tokens, idx, "TEMP", "TEMPORARY"):
        idx += 1
    kind: str | None = None
    if _is_word(tokens, idx, "TABLE") and _is_word(tokens, idx + 1, "FUNCTION"):
        kind = "TABLE FUNCTION"
        idx += 2
    elif (
        _is_word(tokens, idx, "ROW")
        and _is_word(tokens, idx + 1, "ACCESS")
        and _is_word(tokens, idx + 2, "POLICY")
    ):
        kind = "ROW ACCESS POLICY"
        idx += 3
    elif _is_word(tokens, idx, "SCHEMA", "TABLE", "VIEW", "PROCEDURE", "FUNCTION", "MODEL"):
        raw_kind = tokens[idx][1].upper()
        kind = "EXTERNAL TABLE" if is_external and raw_kind == "TABLE" else raw_kind
        idx += 1
    if (
        _is_word(tokens, idx, "IF")
        and _is_word(tokens, idx + 1, "NOT")
        and _is_word(tokens, idx + 2, "EXISTS")
    ):
        idx += 3
    chain = _read_ident_chain(tokens, idx)
    if chain is None:
        return kind, None, idx
    parts, end = chain
    if kind == "SCHEMA":
        return kind, ".".join(parts).lower(), end
    if kind == "ROW ACCESS POLICY":
        return kind, parts[-1].lower(), end
    return kind, _qualify_parts(parts, project_id, default_dataset), end


def _drop_target_pos(tokens: Sequence[tuple[str, str]], idx: int) -> int | None:
    cand = idx + 1
    if _is_word(tokens, cand, "TEMP", "TEMPORARY", "EXTERNAL"):
        cand += 1
    if _is_word(tokens, cand, "TABLE") and _is_word(tokens, cand + 1, "FUNCTION"):
        cand += 2
    elif _is_word(tokens, cand, "TABLE", "VIEW", "PROCEDURE", "FUNCTION", "SCHEMA", "MODEL"):
        cand += 1
    else:
        return None
    if _is_word(tokens, cand, "IF") and _is_word(tokens, cand + 1, "EXISTS"):
        cand += 2
    return cand


def _header_write_target_pos(tokens: Sequence[tuple[str, str]]) -> int | None:
    if _is_word(tokens, 0, "ALTER") and _is_word(tokens, 1, "TABLE"):
        return 4 if _is_word(tokens, 2, "IF") and _is_word(tokens, 3, "EXISTS") else 2
    if _is_word(tokens, 0, "TRUNCATE"):
        return 2 if _is_word(tokens, 1, "TABLE") else 1
    if _is_word(tokens, 0, "DROP"):
        return _drop_target_pos(tokens, 0)
    if _is_word(tokens, 0, "MERGE"):
        return 2 if _is_word(tokens, 1, "INTO") else 1
    return None


def _parse_statement_header(
    tokens: Sequence[tuple[str, str]],
    project_id: str,
    default_dataset: str,
    reads: set[str],
    writes: set[str],
) -> tuple[str | None, str | None, int]:
    if _is_word(tokens, 0, "CREATE"):
        return _parse_create_header(tokens, project_id, default_dataset)
    target_pos = _header_write_target_pos(tokens)
    chain = _read_ident_chain(tokens, target_pos) if target_pos is not None else None
    if chain is None:
        return None, None, 0
    writes.add(_qualify_parts(chain[0], project_id, default_dataset))
    if not _is_word(tokens, 0, "MERGE"):
        return None, None, chain[1]
    end = _consume_optional_alias(tokens, chain[1], set())
    if (
        _is_word(tokens, end, "USING")
        and end + 1 < len(tokens)
        and tokens[end + 1] != ("punct", "(")
    ):
        src = _read_ident_chain(tokens, end + 1)
        if src is not None:
            reads.add(_qualify_parts(src[0], project_id, default_dataset))
            return None, None, src[1]
    return None, None, end


def _scan_with_scope(
    tokens: Sequence[tuple[str, str]],
    idx: int,
    ctes: set[str],
    connections: set[str],
) -> int:
    if _is_word(tokens, idx + 1, "CONNECTION"):
        conn_chain = _read_ident_chain(tokens, idx + 2)
        if conn_chain is not None:
            connections.add(".".join(conn_chain[0]).lower())
            return conn_chain[1]
        return idx + 2
    n = len(tokens)
    pos = idx + 2 if _is_word(tokens, idx + 1, "RECURSIVE") else idx + 1
    while (
        pos + 2 < n
        and tokens[pos][0] in {"word", "bt"}
        and _is_word(tokens, pos + 1, "AS")
        and tokens[pos + 2] == ("punct", "(")
    ):
        ctes.add(tokens[pos][1].strip("`").lower())
        pos = _skip_parens(tokens, pos + 2)
        if pos < n and tokens[pos] == ("punct", ","):
            pos += 1
            continue
        break
    return idx + 1


def _scan_temp_table_name(tokens: Sequence[tuple[str, str]], idx: int) -> str | None:
    pos = (
        idx + 3
        if _is_word(tokens, idx + 1, "OR") and _is_word(tokens, idx + 2, "REPLACE")
        else idx + 1
    )
    if not (_is_word(tokens, pos, "TEMP", "TEMPORARY") and _is_word(tokens, pos + 1, "TABLE")):
        return None
    pos += 2
    if (
        _is_word(tokens, pos, "IF")
        and _is_word(tokens, pos + 1, "NOT")
        and _is_word(tokens, pos + 2, "EXISTS")
    ):
        pos += 3
    if pos < len(tokens) and tokens[pos][0] in {"word", "bt"}:
        return tokens[pos][1].strip("`").lower()
    return None


def _prescan_local_scopes(tokens: Sequence[tuple[str, str]], start: int) -> _LocalScopes:
    ctes: set[str] = set()
    temp_tables: set[str] = set()
    connections: set[str] = set()
    n = len(tokens)
    idx = start
    while idx < n:
        kind, val = tokens[idx]
        if kind == "word":
            upper = val.upper()
            if upper == "WITH":
                idx = _scan_with_scope(tokens, idx, ctes, connections)
                continue
            if upper == "CREATE":
                temp_name = _scan_temp_table_name(tokens, idx)
                if temp_name is not None:
                    temp_tables.add(temp_name)
        idx += 1
    return _LocalScopes(
        ctes=frozenset(ctes),
        temp_tables=frozenset(temp_tables),
        connections=frozenset(connections),
    )


def _record_table_read(state: _ParseState, parts: tuple[str, ...]) -> None:
    if parts[0].upper() in _BUILTIN_SCHEMAS:
        return
    if len(parts) == 1:
        low = parts[0].lower()
        if low in state.scopes.ctes or low in state.scopes.temp_tables:
            return
        if parts[0].upper() in {"SELECT", "VALUES", "UNNEST"}:
            return
    elif len(parts) == 2 and any(parts[0].lower() in scope for scope in state.from_alias_scopes):
        # BigQuery allows implicit array unnest `FROM spans AS s, s.events AS e`; not a dataset ref.
        return
    state.reads.add(_qualify_parts(parts, state.project_id, state.default_dataset))


def _consume_from_item(state: _ParseState, idx: int) -> tuple[int, bool]:
    tokens = state.tokens
    active_aliases = state.from_alias_scopes[-1]
    if _is_word(tokens, idx, "UNNEST"):
        after_unnest = _skip_parens(tokens, idx + 1)
        after_alias = _consume_optional_alias(tokens, after_unnest, active_aliases)
        if _is_word(tokens, after_alias, "WITH") and _is_word(tokens, after_alias + 1, "OFFSET"):
            after_alias = _consume_optional_alias(tokens, after_alias + 2, active_aliases)
        return after_alias, True
    chain = _read_ident_chain(tokens, idx)
    if chain is None:
        return idx, False
    parts, end = chain
    _record_table_read(state, parts)
    if end < len(tokens) and tokens[end] == ("punct", "("):
        end = _skip_parens(tokens, end)
    end = _consume_optional_alias(tokens, end, active_aliases)
    return end, True


def _dml_target_pos(tokens: Sequence[tuple[str, str]], idx: int, kw: str) -> int | None:
    if kw == "DROP":
        return _drop_target_pos(tokens, idx)
    if kw in {"MERGE", "TRUNCATE"}:
        opt_kw = "INTO" if kw == "MERGE" else "TABLE"
        return idx + 2 if _is_word(tokens, idx + 1, opt_kw) else idx + 1
    if kw == "UPDATE":
        return None if _is_word(tokens, idx + 1, "SET") else idx + 1
    if kw == "INSERT":
        cand = idx + 2 if _is_word(tokens, idx + 1, "INTO") else idx + 1
        blocked = (
            cand >= len(tokens)
            or tokens[cand] == ("punct", "(")
            or _is_word(tokens, cand, "VALUES", "ROW", "SELECT")
        )
        return None if blocked else cand
    if kw == "DELETE":
        cand = idx + 2 if _is_word(tokens, idx + 1, "FROM") else idx + 1
        blocked = (
            cand >= len(tokens)
            or tokens[cand] == ("punct", ";")
            or _is_word(tokens, cand, "WHEN", "END", "WHERE")
        )
        return None if blocked else cand
    return None


def _consume_dml_write(state: _ParseState, idx: int) -> int | None:
    tokens = state.tokens
    kw = tokens[idx][1].upper()
    pos = _dml_target_pos(tokens, idx, kw)
    if pos is None:
        return None
    chain = _read_ident_chain(tokens, pos)
    if chain is None:
        return None
    parts, end = chain
    if not (len(parts) == 1 and parts[0].lower() in state.scopes.temp_tables):
        state.writes.add(_qualify_parts(parts, state.project_id, state.default_dataset))
    if kw != "MERGE":
        return end
    after_alias = _consume_optional_alias(tokens, end, set())
    if (
        _is_word(tokens, after_alias, "USING")
        and after_alias + 1 < len(tokens)
        and tokens[after_alias + 1] != ("punct", "(")
    ):
        src = _read_ident_chain(tokens, after_alias + 1)
        if src is not None:
            _record_table_read(state, src[0])
            return src[1]
    return after_alias


def _consume_from_or_join(state: _ParseState, idx: int) -> int | None:
    tokens = state.tokens
    is_from = _is_word(tokens, idx, "FROM")
    if is_from:
        if idx > 0 and _is_word(tokens, idx - 1, "DISTINCT"):
            return idx + 1
        if state.paren_func_stack and state.paren_func_stack[-1] in _FROM_FUNC_KEYWORDS:
            return idx + 1
    end, consumed = _consume_from_item(state, idx + 1)
    if not consumed:
        return None
    if is_from:
        while end < len(tokens) and tokens[end] == ("punct", ","):
            next_end, next_ok = _consume_from_item(state, end + 1)
            if not next_ok:
                break
            end = next_end
    return end


def _consume_qualified_ref(state: _ParseState, idx: int) -> int | None:
    tokens = state.tokens
    if tokens[idx][0] == "bt" and tokens[idx][1].count(".") >= 2:
        raw_ref = tokens[idx][1][1:-1].lower()
        if raw_ref not in state.scopes.connections and raw_ref != state.created_object:
            state.reads.add(raw_ref)
        return idx + 1
    if tokens[idx][0] in {"word", "bt"}:
        chain = _read_ident_chain(tokens, idx)
        if (
            chain is not None
            and len(chain[0]) >= 2
            and chain[1] < len(tokens)
            and tokens[chain[1]] == ("punct", "(")
            and chain[0][0].upper() not in _BUILTIN_SCHEMAS
        ):
            state.reads.add(_qualify_parts(chain[0], state.project_id, state.default_dataset))
            return chain[1]
    return None


def _consume_body_read_token(state: _ParseState, idx: int) -> int | None:
    tokens = state.tokens
    if _is_word(tokens, idx, "WITH") and _is_word(tokens, idx + 1, "CONNECTION"):
        conn_chain = _read_ident_chain(tokens, idx + 2)
        return conn_chain[1] if conn_chain is not None else idx + 2
    if (
        state.created_kind == "ROW ACCESS POLICY"
        and _is_word(tokens, idx, "ON")
        and not state.paren_func_stack
    ):
        chain = _read_ident_chain(tokens, idx + 1)
        if chain is not None and len(chain[0]) >= 2:
            state.writes.add(_qualify_parts(chain[0], state.project_id, state.default_dataset))
            return chain[1]
    if _is_word(tokens, idx, "FROM", "JOIN"):
        return _consume_from_or_join(state, idx)
    if _is_word(tokens, idx, "TABLE", "MODEL") and state.paren_func_stack:
        chain = _read_ident_chain(tokens, idx + 1)
        if chain is not None and len(chain[0]) >= 2:
            _record_table_read(state, chain[0])
            return chain[1]
    if _is_word(tokens, idx, "CALL"):
        chain = _read_ident_chain(tokens, idx + 1)
        if chain is not None:
            state.reads.add(_qualify_parts(chain[0], state.project_id, state.default_dataset))
            return chain[1]
    return _consume_qualified_ref(state, idx)


def _update_paren_scope(state: _ParseState, idx: int, tok_val: str) -> None:
    if tok_val == "(":
        tokens = state.tokens
        prev = tokens[idx - 1][1].upper() if idx > 0 and tokens[idx - 1][0] == "word" else ""
        state.paren_func_stack.append(prev)
        state.from_alias_scopes.append(set())
    elif tok_val == ")":
        if state.paren_func_stack:
            state.paren_func_stack.pop()
        if len(state.from_alias_scopes) > 1:
            state.from_alias_scopes.pop()


def _scan_body_tokens(state: _ParseState, body_start: int) -> None:
    tokens = state.tokens
    idx = body_start
    n = len(tokens)
    while idx < n:
        tok_kind, tok_val = tokens[idx]
        if tok_kind == "punct":
            _update_paren_scope(state, idx, tok_val)
            idx += 1
            continue
        if tok_kind == "word":
            upper = tok_val.upper()
            if upper in {"INSERT", "DELETE", "UPDATE", "MERGE", "TRUNCATE", "DROP"}:
                dml_end = _consume_dml_write(state, idx)
                if dml_end is not None:
                    idx = dml_end
                    continue
            if upper not in _BODY_READ_KEYWORDS and not (
                idx + 1 < n and tokens[idx + 1] == ("punct", ".")
            ):
                idx += 1
                continue
        elif tok_kind != "bt":
            idx += 1
            continue
        consumed_end = _consume_body_read_token(state, idx)
        idx = consumed_end if consumed_end is not None else idx + 1


def extract_statement_read_write(
    stmt: str,
    *,
    project_id: str,
    default_dataset: str = "agent_eval",
    inherited_temp_tables: frozenset[str] = frozenset(),
) -> StatementReadWrite:
    """Extract the created object, fully qualified reads, and fully qualified writes of one statement.

    Takes one rendered BigQuery statement, `project_id`, and `default_dataset` used to qualify
    1-part and 2-part references. Comments are dropped and ordinary string literals are masked
    during tokenization, while string payloads passed to `EXECUTE IMMEDIATE` are recursively
    inspected. Never raises.
    """
    tokens = tokenize_sql(stmt, mask_literals=True)
    reads: set[str] = set()
    writes: set[str] = set()
    kind, created_object, body_start = _parse_statement_header(
        tokens, project_id, default_dataset, reads, writes
    )
    local_scopes = _prescan_local_scopes(tokens, body_start)
    if inherited_temp_tables:
        local_scopes = _LocalScopes(
            ctes=local_scopes.ctes,
            temp_tables=local_scopes.temp_tables | inherited_temp_tables,
            connections=local_scopes.connections,
        )
    state = _ParseState(
        tokens=tokens,
        project_id=project_id,
        default_dataset=default_dataset,
        scopes=local_scopes,
        created_kind=kind,
        created_object=created_object,
        reads=reads,
        writes=writes,
    )
    _scan_body_tokens(state, body_start)

    # Inspect dynamic SQL passed to `EXECUTE IMMEDIATE` while inheriting procedure temp tables.
    if "EXECUTE" in stmt.upper():
        raw_tokens = tokenize_sql(stmt, mask_literals=False)
        for dyn_sql in extract_execute_immediate_bodies(raw_tokens):
            sub_rw = extract_statement_read_write(
                dyn_sql,
                project_id=project_id,
                default_dataset=default_dataset,
                inherited_temp_tables=local_scopes.temp_tables,
            )
            reads.update(sub_rw.reads)
            writes.update(sub_rw.writes)

    return StatementReadWrite(
        kind=kind,
        created_object=created_object,
        reads=frozenset(reads),
        writes=frozenset(writes),
    )
