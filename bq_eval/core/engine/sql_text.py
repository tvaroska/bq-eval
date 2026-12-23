"""BigQuery SQL text helpers shared by deploy, the offline runner and the scripts."""

from __future__ import annotations

import re
from collections.abc import Sequence

_STRIP_RE = re.compile(
    r"""
    (?P<bt>`[^`]*`)
    |(?P<line>(?:--|\#)[^\n]*)
    |(?P<block>/\*[\s\S]*?(?:\*/|\Z))
    |(?P<lit>(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?(?:
        \"\"\"(?:\\[\s\S]|[^\\])*?(?:\"\"\"|\Z)
        |'''(?:\\[\s\S]|[^\\])*?(?:'''|\Z)
        |"(?:\\[\s\S]|[^"\\])*(?:"|\Z)
        |'(?:\\[\s\S]|[^'\\])*(?:'|\Z)
    ))
    """,
    re.VERBOSE,
)

_SPLIT_SCAN_RE = re.compile(
    r"""
    `[^`]*`
    |(?:--|\#)[^\n]*
    |/\*[\s\S]*?(?:\*/|\Z)
    |(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?(?:
        \"\"\"(?:\\[\s\S]|[^\\])*?(?:\"\"\"|\Z)
        |'''(?:\\[\s\S]|[^\\])*?(?:'''|\Z)
        |"(?:\\[\s\S]|[^"\\])*(?:"|\Z)
        |'(?:\\[\s\S]|[^'\\])*(?:'|\Z)
    )
    |(?P<semi>;)
    |(?P<kw>\b(?:CASE|BEGIN|END)\b)
    """,
    re.VERBOSE | re.IGNORECASE,
)

_TOKEN_RE = re.compile(
    r"""
    (?P<comment_line>(?:--|\#)[^\n]*)
    |(?P<comment_block>/\*[\s\S]*?(?:\*/|\Z))
    |(?P<triple_dq>(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?\"\"\"(?:\\[\s\S]|[^\\])*?(?:\"\"\"|\Z))
    |(?P<triple_sq>(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?'''(?:\\[\s\S]|[^\\])*?(?:'''|\Z))
    |(?P<sq>(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?'(?:\\[\s\S]|[^'\\])*(?:'|\Z))
    |(?P<dq>(?<![A-Za-z0-9_])(?:[rRbB]{1,2})?"(?:\\[\s\S]|[^"\\])*(?:"|\Z))
    |(?P<bt>`[^`]*`)
    |(?P<word>[A-Za-z_][A-Za-z0-9_]*)
    |(?P<punct>[(),.;=])
    |(?P<other>\S)
    """,
    re.VERBOSE,
)
_LITERAL_KINDS: frozenset[str] = frozenset({"triple_dq", "triple_sq", "sq", "dq"})
_SKIP_STARTERS: frozenset[str] = frozenset("-#/'\"`rRbB")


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


def _string_literal_prefix_len(sql: str, i: int) -> int | None:
    n = len(sql)
    if sql[i] in "'\"":
        return 0
    if i > 0 and (sql[i - 1].isalnum() or sql[i - 1] == "_"):
        return None
    if i + 2 < n and sql[i : i + 2].lower() in {"rb", "br"} and sql[i + 2] in "'\"":
        return 2
    if i + 1 < n and sql[i].lower() in {"r", "b"} and sql[i + 1] in "'\"":
        return 1
    return None


def _skip_quoted_literal(sql: str, i: int, prefix_len: int) -> int:
    n = len(sql)
    quote_pos = i + prefix_len
    triple = sql.startswith(('"""', "'''"), quote_pos)
    delim = sql[quote_pos : quote_pos + 3] if triple else sql[quote_pos]
    j = quote_pos + len(delim)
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
    these. Raw/bytes prefixes (`r`, `b`, `rb`, `br`) are skipped together with their quoted string.
    Never raises.
    """
    ch = sql[i]
    if ch not in _SKIP_STARTERS:
        return None
    n = len(sql)
    if ch == "#" or (ch == "-" and i + 1 < n and sql[i + 1] == "-"):
        nl = sql.find("\n", i)
        return n if nl == -1 else nl + 1
    if ch == "/" and i + 1 < n and sql[i + 1] == "*":
        end = sql.find("*/", i + 2)
        return -1 if end == -1 else end + 2
    if ch == "`":
        end_bt = sql.find("`", i + 1)
        return -1 if end_bt == -1 else end_bt + 1
    prefix_len = _string_literal_prefix_len(sql, i)
    if prefix_len is not None:
        return _skip_quoted_literal(sql, i, prefix_len)
    return None


def _replace_strip_match(match: re.Match[str]) -> str:
    kind = match.lastgroup
    if kind == "bt":
        return match.group(0)
    if kind == "lit":
        return "''"
    return " "


def strip_sql_comments_and_literals(sql: str) -> str:
    """Replace BigQuery comments with whitespace and string literals with `''` in one pass.

    Handles `--` and `#` line comments, `/* ... */` block comments, single-, double-, and
    triple-quoted literals (with optional `r`/`b`/`rb`/`br` prefixes), and preserves backtick
    identifiers verbatim. Line breaks terminating line comments are preserved. Never raises: an
    unclosed comment or literal runs to end-of-text.
    """
    return _STRIP_RE.sub(_replace_strip_match, sql)


def tokenize_sql(sql: str, *, mask_literals: bool = False) -> list[tuple[str, str]]:
    """Tokenize BigQuery SQL into `(kind, text)` pairs, dropping line and block comments.

    Takes raw or rendered SQL text. Returns non-comment tokens (`word`, `bt`, `punct`, string
    literal kinds, `other`) in order. When `mask_literals=True`, string literals are emitted as
    `("lit", "''")` so their contents never appear in token values. Never raises.
    """
    tokens: list[tuple[str, str]] = []
    for match in _TOKEN_RE.finditer(sql):
        kind = match.lastgroup
        if kind in (None, "comment_line", "comment_block"):
            continue
        if mask_literals and kind in _LITERAL_KINDS:
            tokens.append(("lit", "''"))
        else:
            tokens.append((kind, match.group(0)))
    return tokens


def unquote_sql_literal(token_text: str) -> str:
    """Decode one BigQuery string/bytes literal token (`'...'`, `\"...\"`, triple-quoted, optional `r`/`b`)."""
    s = token_text
    raw = False
    while len(s) > 1 and s[0] in "rRbB" and s[1] in "'\"rRbB":
        if s[0] in "rR":
            raw = True
        s = s[1:]
    for delim in ('"""', "'''", '"', "'"):
        if s.startswith(delim) and s.endswith(delim) and len(s) >= 2 * len(delim):
            body = s[len(delim) : -len(delim)]
            if not raw:
                body = body.replace('\\"', '"').replace("\\'", "'")
            return body
    return s


def extract_execute_immediate_bodies(tokens: Sequence[tuple[str, str]]) -> list[str]:
    """Return reconstructed SQL text fragments passed to `EXECUTE IMMEDIATE` in `tokens` (unmasked)."""
    bodies: list[str] = []
    n = len(tokens)
    idx = 0
    while idx + 1 < n:
        if (
            tokens[idx][0] == "word"
            and tokens[idx][1].upper() == "EXECUTE"
            and tokens[idx + 1][0] == "word"
            and tokens[idx + 1][1].upper() == "IMMEDIATE"
        ):
            pos = idx + 2
            depth = 0
            chunks: list[str] = []
            while pos < n:
                kind, val = tokens[pos]
                if kind == "punct" and val == "(":
                    depth += 1
                elif kind == "punct" and val == ")":
                    depth = max(0, depth - 1)
                elif depth == 0 and (
                    (kind == "punct" and val == ";")
                    or (kind == "word" and val.upper() in {"USING", "INTO"})
                ):
                    break
                elif kind in _LITERAL_KINDS:
                    chunks.append(unquote_sql_literal(val))
                pos += 1
            if chunks:
                bodies.append(" _dyn_ ".join(chunks))
            idx = pos
            continue
        idx += 1
    return bodies


def _skip_cte_block(tokens: Sequence[tuple[str, str]], start: int) -> int:
    idx = start + 1
    n = len(tokens)
    while idx < n:
        if idx < n and tokens[idx][0] == "word" and tokens[idx][1].upper() == "RECURSIVE":
            idx += 1
        if idx < n and tokens[idx][0] in {"word", "bt"}:
            idx += 1
        if idx < n and tokens[idx][0] == "word" and tokens[idx][1].upper() == "AS":
            idx += 1
        if idx < n and tokens[idx] == ("punct", "("):
            depth = 1
            idx += 1
            while idx < n and depth > 0:
                if tokens[idx] == ("punct", "("):
                    depth += 1
                elif tokens[idx] == ("punct", ")"):
                    depth -= 1
                idx += 1
        if idx < n and tokens[idx] == ("punct", ","):
            idx += 1
            continue
        break
    return idx


def _extract_item_alias(item_tokens: Sequence[tuple[str, str]]) -> str | None:
    if not item_tokens:
        return None
    depth = 0
    last_as_idx = -1
    for idx, tok in enumerate(item_tokens):
        if tok == ("punct", "("):
            depth += 1
        elif tok == ("punct", ")"):
            depth -= 1
        elif depth == 0 and tok[0] == "word" and tok[1].upper() == "AS":
            last_as_idx = idx
    if last_as_idx != -1 and last_as_idx + 1 < len(item_tokens):
        alias_tok = item_tokens[last_as_idx + 1]
        if alias_tok[0] in {"word", "bt"}:
            return alias_tok[1].strip("`")
    last = item_tokens[-1]
    if last[0] in {"word", "bt"}:
        cand = last[1].strip("`")
        if cand.upper() not in {"END", "NULL", "TRUE", "FALSE"}:
            return cand
    return None


def _advance_to_outer_select(tokens: Sequence[tuple[str, str]]) -> int:
    n = len(tokens)
    idx = 0
    if n >= 2 and tokens[0][0] == "word" and tokens[0][1].upper() == "CREATE":
        depth = 0
        while idx < n:
            if tokens[idx] == ("punct", "("):
                depth += 1
            elif tokens[idx] == ("punct", ")"):
                depth = max(0, depth - 1)
            elif depth == 0 and tokens[idx][0] == "word" and tokens[idx][1].upper() == "AS":
                idx += 1
                break
            idx += 1
        if idx < n and tokens[idx] == ("punct", "("):
            idx += 1
    if idx < n and tokens[idx][0] == "word" and tokens[idx][1].upper() == "WITH":
        idx = _skip_cte_block(tokens, idx)
    return idx


def _split_select_items(
    tokens: Sequence[tuple[str, str]],
    start: int,
) -> list[list[tuple[str, str]]]:
    items: list[list[tuple[str, str]]] = []
    cur: list[tuple[str, str]] = []
    depth = 0
    stop_keywords = {"FROM", "WHERE", "GROUP", "ORDER", "LIMIT", "UNION", "EXCEPT", "INTERSECT"}
    for tok in tokens[start:]:
        if tok == ("punct", "("):
            depth += 1
            cur.append(tok)
        elif tok == ("punct", ")"):
            if depth == 0:
                break
            depth -= 1
            cur.append(tok)
        elif depth == 0 and tok == ("punct", ","):
            items.append(cur)
            cur = []
        elif depth == 0 and (
            tok == ("punct", ";") or (tok[0] == "word" and tok[1].upper() in stop_keywords)
        ):
            break
        else:
            cur.append(tok)
    if cur:
        items.append(cur)
    return items


def extract_top_level_select_aliases(sql: str) -> list[str]:
    """Return ordered output column names projected by the outermost SELECT of a view or query.

    Takes a single SQL view, table-function, or SELECT statement. Returns the projected alias list
    in column order, or `[]` when no outer `SELECT` is found. Never raises.
    """
    tokens = tokenize_sql(sql)
    idx = _advance_to_outer_select(tokens)
    if idx >= len(tokens) or tokens[idx][0] != "word" or tokens[idx][1].upper() != "SELECT":
        return []
    idx += 1
    if (
        idx < len(tokens)
        and tokens[idx][0] == "word"
        and tokens[idx][1].upper() in {"DISTINCT", "ALL"}
    ):
        idx += 1
    aliases: list[str] = []
    for item in _split_select_items(tokens, idx):
        alias = _extract_item_alias(item)
        if alias is not None:
            aliases.append(alias)
    return aliases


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


def _update_block_depth(
    word: str,
    next_word: str,
    block_depth: int,
    case_depth: int,
) -> tuple[int, int]:
    if word == "CASE":
        return block_depth, case_depth + 1
    if word == "BEGIN":
        return (block_depth + 1 if next_word != "TRANSACTION" else block_depth), case_depth
    if next_word in {"IF", "LOOP", "WHILE", "FOR"}:
        return block_depth, case_depth
    if case_depth > 0:
        return block_depth, case_depth - 1
    return max(0, block_depth - 1), case_depth


def split_sql_statements(sql: str) -> list[str]:
    """Split a BigQuery script into its top-level statements.

    Returns the statements in order, each without its closing `;` and without leading comments;
    empty pieces are dropped. A `BEGIN ... END` block (a procedure body) and a `CASE ... END`
    stay inside one statement; `BEGIN TRANSACTION` opens no block, and `END IF`, `END LOOP`,
    `END WHILE`, `END FOR` close none. Never raises: an unclosed literal or comment runs to the
    end of the text.
    """
    stmts: list[str] = []
    chunk_start = block_depth = case_depth = 0
    for match in _SPLIT_SCAN_RE.finditer(sql):
        kind = match.lastgroup
        if kind == "semi" and block_depth == 0:
            stmt = strip_leading_sql_comments(sql[chunk_start : match.start()])
            if stmt:
                stmts.append(stmt)
            chunk_start = match.end()
        elif kind == "kw":
            block_depth, case_depth = _update_block_depth(
                match.group(0).upper(),
                _next_word(sql, match.end()),
                block_depth,
                case_depth,
            )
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


def extract_balanced_parens(text: str, open_idx: int) -> str | None:
    """Return the substring inside balanced parentheses starting at `text[open_idx] == '('`.

    Skips BigQuery comments, string literals, and backtick identifiers via
    `skip_sql_token_or_comment`. Returns `None` if `open_idx` is out of bounds, does not point to
    `'('`, or the opening parenthesis is never closed. Never raises.
    """
    n = len(text)
    if open_idx < 0 or open_idx >= n or text[open_idx] != "(":
        return None
    depth = 0
    i = open_idx
    while i < n:
        skipped = skip_sql_token_or_comment(text, i)
        if skipped is not None:
            if skipped == -1:
                return None
            i = skipped
            continue
        ch = text[i]
        if ch == "(":
            depth += 1
        elif ch == ")":
            depth -= 1
            if depth == 0:
                return text[open_idx + 1 : i]
        i += 1
    return None
