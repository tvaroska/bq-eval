"""BigQuery SQL text helpers shared by deploy, the offline runner and the scripts."""

from __future__ import annotations


def strip_leading_sql_comments(sql: str) -> str:
    """Return `sql` without leading whitespace, `--`/`#` line comments and `/* ... */` block comments.

    The rest is returned stripped. An unclosed block comment yields `""`. Never raises.
    """
    i, n = 0, len(sql)
    while i < n:
        if sql[i].isspace():
            i += 1
        elif sql.startswith(("--", "#"), i):
            nl = sql.find("\n", i)
            i = n if nl == -1 else nl + 1
        elif sql.startswith("/*", i):
            end = sql.find("*/", i + 2)
            if end == -1:
                return ""
            i = end + 2
        else:
            break
    return sql[i:].strip()


def _skip_quoted_literal(sql: str, i: int) -> int:
    n = len(sql)
    offset = 1 if sql[i] in "rRbB" else 0
    triple = sql.startswith(('"""', "'''"), i + offset)
    delim = sql[i + offset : i + offset + 3] if triple else sql[i]
    j = i + offset + 3 if triple else i + 1
    while j < n:
        # BigQuery reads a backslash and the character after it as one pair in every string form,
        # raw and triple-quoted included, so an escaped quote never closes a literal.
        if sql[j] == "\\":
            j += 2
        elif sql.startswith(delim, j):
            return j + len(delim)
        else:
            j += 1
    return -1


def skip_sql_token_or_comment(sql: str, i: int) -> int | None:
    """Skip the comment, string literal or backtick name that starts at `sql[i]`.

    Returns the index after it, `-1` when it never closes, or `None` when `sql[i]` starts none of
    these. A one-letter `r`/`b` prefix is skipped together with a triple-quoted string. Never raises.
    """
    n = len(sql)
    if sql.startswith(("--", "#"), i):
        nl = sql.find("\n", i)
        return n if nl == -1 else nl + 1
    if sql.startswith("/*", i):
        end = sql.find("*/", i + 2)
        return -1 if end == -1 else end + 2
    if sql[i] in "'\"" or (sql[i] in "rRbB" and sql.startswith(('"""', "'''"), i + 1)):
        return _skip_quoted_literal(sql, i)
    if sql[i] == "`":
        end_bt = sql.find("`", i + 1)
        return -1 if end_bt == -1 else end_bt + 1
    return None


def _read_word(sql: str, i: int) -> tuple[str, int]:
    n = len(sql)
    j = i + 1
    while j < n and (sql[j].isalnum() or sql[j] == "_"):
        j += 1
    return sql[i:j].upper(), j


def _next_word(sql: str, i: int) -> str:
    n = len(sql)
    while i < n and sql[i].isspace():
        i += 1
    return _read_word(sql, i)[0] if i < n and (sql[i].isalpha() or sql[i] == "_") else ""


def _word_depth(sql: str, i: int, block_depth: int, case_depth: int) -> tuple[int, int, int]:
    word, j = _read_word(sql, i)
    if word == "CASE":
        case_depth += 1
    elif word == "BEGIN":
        if _next_word(sql, j) != "TRANSACTION":
            block_depth += 1
    elif word == "END" and _next_word(sql, j) not in {"IF", "LOOP", "WHILE", "FOR"}:
        if case_depth > 0:
            case_depth -= 1
        else:
            block_depth = max(0, block_depth - 1)
    return j, block_depth, case_depth


def split_sql_statements(sql: str) -> list[str]:
    """Split a BigQuery script into its top-level statements.

    Returns the statements in order, each without its closing `;` and without leading comments;
    empty pieces are dropped. A `BEGIN ... END` block (a procedure body) and a `CASE ... END`
    stay inside one statement; `BEGIN TRANSACTION` opens no block, and `END IF`, `END LOOP`,
    `END WHILE`, `END FOR` close none. Never raises: an unclosed literal or comment runs to the
    end of the text.
    """
    stmts: list[str] = []
    n = len(sql)
    i = chunk_start = block_depth = case_depth = 0
    while i < n:
        skipped = skip_sql_token_or_comment(sql, i)
        if skipped is not None:
            i = n if skipped == -1 else skipped
        elif sql[i] == ";" and block_depth == 0:
            stmt = strip_leading_sql_comments(sql[chunk_start:i])
            if stmt:
                stmts.append(stmt)
            chunk_start = i = i + 1
        elif sql[i].isalpha() or sql[i] == "_":
            i, block_depth, case_depth = _word_depth(sql, i, block_depth, case_depth)
        else:
            i += 1
    tail = strip_leading_sql_comments(sql[chunk_start:])
    if tail:
        stmts.append(tail)
    return stmts


def split_top_level_commas(text: str) -> list[str]:
    """Split a column, parameter or binding list on its top-level commas.

    Returns the stripped pieces in order, empty ones dropped. Commas inside comments, string
    literals, backtick names, parentheses, or the angle brackets of a type such as
    `STRUCT<a INT64, b STRING>` do not split. Never raises: an unclosed quote or bracket keeps
    the rest in one piece.
    """
    parts: list[str] = []
    n = len(text)
    i = start = depth = 0
    while i < n:
        skipped = skip_sql_token_or_comment(text, i)
        if skipped is not None:
            i = n if skipped == -1 else skipped
            continue
        if text[i] in "(<":
            depth += 1
        elif text[i] in ")>":
            depth = max(0, depth - 1)
        elif text[i] == "," and depth == 0:
            piece = text[start:i].strip()
            if piece:
                parts.append(piece)
            start = i + 1
        i += 1
    tail = text[start:].strip()
    if tail:
        parts.append(tail)
    return parts
