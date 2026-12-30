from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from typing import Iterable

from indexer.events.mch import ast_
from indexer.events.mch.diagnostics import CompileError, DiagnosticBag, Span
from indexer.events.mch.tokens import Token, TokenKind


# Build/expression keywords accepted as plain identifiers in name
# positions (capture names, let/parse targets). Some existing specs use these as
# capture names, so
# so name positions stay permissive. Structural keywords (op/btype/maybe/…) are
# deliberately NOT softened.
_SOFT_KEYWORDS: frozenset[TokenKind] = frozenset({
    TokenKind.KW_PARSE, TokenKind.KW_AS, TokenKind.KW_LET, TokenKind.KW_OUT,
    TokenKind.KW_REJECT, TokenKind.KW_FAILED,
    TokenKind.KW_WHEN, TokenKind.KW_LOOKUP, TokenKind.KW_NOT,
    TokenKind.KW_AND, TokenKind.KW_OR, TokenKind.KW_NULL,
    TokenKind.KW_IF, TokenKind.KW_ELSE,
    TokenKind.KW_SHAPE,
})

_CMP_OPS: dict[TokenKind, str] = {
    TokenKind.EQEQ: "==",
    TokenKind.NEQ: "!=",
    TokenKind.LT: "<",
    TokenKind.LE: "<=",
    TokenKind.GT: ">",
    TokenKind.GE: ">=",
}

_SUFFIX_KEYWORDS: frozenset[TokenKind] = frozenset({
    TokenKind.KW_PARSE_NULLABLE, TokenKind.KW_PARSE_STRICT, TokenKind.KW_AS_NULLABLE,
})

_BUILD_STMT_HEADS: frozenset[TokenKind] = frozenset({
    TokenKind.KW_PARSE, TokenKind.KW_LET, TokenKind.KW_REJECT,
    TokenKind.KW_FAILED, TokenKind.KW_OUT,
    TokenKind.KW_PRODUCES,
    TokenKind.KW_REQUIRE, TokenKind.KW_PARSE_NULLABLE,
})


class _ParserState:
    def __init__(self, tokens: list[Token], path: str, bag: DiagnosticBag):
        self.tokens = tokens
        self.path = path
        self.bag = bag
        self.i = 0
        self.opcode_sets: dict[int, tuple[ast_.OpHead, ...]] = {}

    def peek(self, offset: int = 0) -> Token:
        j = self.i + offset
        return self.tokens[j] if j < len(self.tokens) else self.tokens[-1]

    def at(self, kind: TokenKind) -> bool:
        return self.peek().kind is kind

    def eat(self, kind: TokenKind) -> Token:
        t = self.peek()
        if t.kind is not kind:
            self.bag.error(
                "P001_UNEXPECTED_TOKEN",
                f"expected {kind.name}, found {t.kind.name} ({t.text!r})",
                t.span,
            )
            raise CompileError(self.bag)
        self.i += 1
        return t

    def try_eat(self, kind: TokenKind) -> Token | None:
        if self.at(kind):
            t = self.peek()
            self.i += 1
            return t
        return None

    def skip_newlines(self) -> None:
        while self.at(TokenKind.NEWLINE):
            self.i += 1

    def eat_name(self) -> Token:
        """Eat an identifier, accepting soft keywords as plain names."""
        t = self.peek()
        if t.kind is TokenKind.IDENT or t.kind in _SOFT_KEYWORDS:
            self.i += 1
            return t
        self.bag.error(
            "P001_UNEXPECTED_TOKEN",
            f"expected identifier, found {t.kind.name} ({t.text!r})",
            t.span,
        )
        raise CompileError(self.bag)

    def eat_field_name(self) -> Token:
        """Eat a field name after '.'. The position is unambiguous, so ANY
        keyword is acceptable here (e.g. `x.btype`, `x.failed`)."""
        t = self.peek()
        if t.kind is TokenKind.IDENT or (
            t.kind.name.startswith("KW_") and t.kind not in _SUFFIX_KEYWORDS
        ):
            self.i += 1
            return t
        self.bag.error(
            "P001_UNEXPECTED_TOKEN",
            f"expected field name, found {t.kind.name} ({t.text!r})",
            t.span,
        )
        raise CompileError(self.bag)


def parse(tokens: Iterable[Token], path: str) -> ast_.File:
    tokens = list(tokens)
    bag = DiagnosticBag()
    s = _ParserState(tokens, path, bag)

    opcodes:    list[ast_.OpcodeDecl] = []
    predicates: list[ast_.PredicateDecl] = []
    rules:      list[ast_.RuleDecl] = []
    matchers:   list[ast_.MatcherDecl] = []
    fns:        list[ast_.FnDecl] = []
    imports:    list[ast_.ImportDecl] = []

    s.skip_newlines()
    while not s.at(TokenKind.EOF):
        t = s.peek()
        if t.kind is TokenKind.IDENT and t.text == "import":
            s.i += 1
            path_tok = s.eat(TokenKind.STRING)
            imports.append(ast_.ImportDecl(_decode_string(path_tok.text),
                                           _join(t.span, path_tok.span)))
            s.skip_newlines()
            continue
        exported = t.kind is TokenKind.IDENT and t.text == "export"
        if exported:
            s.i += 1
            t = s.peek()
        if t.kind is TokenKind.KW_OPCODE:
            opcodes.append(replace(_parse_opcode_decl(s), exported=exported))
        elif t.kind is TokenKind.KW_PREDICATE:
            predicates.append(replace(_parse_predicate_decl(s), exported=exported))
        elif t.kind is TokenKind.KW_RULE:
            rules.append(replace(_parse_rule_decl(s), exported=exported))
        elif t.kind is TokenKind.KW_MATCHER:
            matchers.append(_parse_matcher_decl(s))
        elif t.kind is TokenKind.IDENT and t.text == "fn":
            fns.append(replace(_parse_fn_decl(s), exported=exported))
        else:
            s.bag.error(
                "P001_UNEXPECTED_TOKEN",
                f"expected top-level declaration, found {t.kind.name} ({t.text!r})",
                t.span,
            )
            raise CompileError(bag)
        s.skip_newlines()

    if bag.items:
        raise CompileError(bag)

    return ast_.File(
        path=path,
        opcodes=tuple(opcodes),
        predicates=tuple(predicates),
        rules=tuple(rules),
        matchers=tuple(matchers),
        fns=tuple(fns),
        imports=tuple(imports),
    )


def _parse_opcode_decl(s: _ParserState) -> ast_.OpcodeDecl:
    start = s.eat(TokenKind.KW_OPCODE).span
    name_tok = s.eat(TokenKind.IDENT)
    s.eat(TokenKind.EQ)
    value_tok = s.peek()
    if value_tok.kind is TokenKind.HEX:
        s.i += 1
        value = int(value_tok.text, 16)
    elif value_tok.kind is TokenKind.DEC:
        s.i += 1
        value = int(value_tok.text, 10)
    else:
        s.bag.error(
            "P001_UNEXPECTED_TOKEN",
            f"expected numeric literal, found {value_tok.kind.name}",
            value_tok.span,
        )
        raise CompileError(s.bag)
    if value < 0 or value > 0xFFFFFFFF:
        s.bag.error(
            "P002_OPCODE_OUT_OF_RANGE",
            f"opcode literal {value_tok.text!r} does not fit in uint32",
            value_tok.span,
        )
        raise CompileError(s.bag)
    return ast_.OpcodeDecl(name=name_tok.text, value=value, span=_join(start, value_tok.span))


def _parse_predicate_decl(s: _ParserState) -> ast_.PredicateDecl:
    start = s.eat(TokenKind.KW_PREDICATE).span
    name_tok = s.eat(TokenKind.IDENT)
    return ast_.PredicateDecl(name=name_tok.text, span=_join(start, name_tok.span))


def _parse_fn_decl(s: _ParserState) -> ast_.FnDecl:
    start = s.eat(TokenKind.IDENT).span
    name = s.eat(TokenKind.IDENT)
    s.eat(TokenKind.LPAREN)
    params: list[str] = []
    if not s.at(TokenKind.RPAREN):
        params.append(s.eat(TokenKind.IDENT).text)
        while s.try_eat(TokenKind.COMMA):
            params.append(s.eat(TokenKind.IDENT).text)
    s.eat(TokenKind.RPAREN)
    s.eat(TokenKind.EQ)
    body = _parse_expr(s)
    return ast_.FnDecl(name=name.text, params=tuple(params), body=body,
                       span=_join(start, body.span))


def _parse_rule_decl(s: _ParserState) -> ast_.RuleDecl:
    start = s.eat(TokenKind.KW_RULE).span
    name_tok = s.eat(TokenKind.IDENT)
    # Contextual modifier (not a reserved word): `rule NAME cyclic = …` selects
    # the cyclic-descent recursion strategy.
    strategy = "frontier"
    if s.at(TokenKind.IDENT) and s.peek().text == "cyclic":
        s.eat(TokenKind.IDENT)
        strategy = "cyclic"
    s.eat(TokenKind.EQ)
    s.skip_newlines()
    pattern = _parse_pattern_expr(s)
    return ast_.RuleDecl(name=name_tok.text, pattern=pattern,
                         span=_join(start, pattern.span), strategy=strategy)


def _parse_matcher_decl(s: _ParserState) -> ast_.MatcherDecl:
    start = s.eat(TokenKind.KW_MATCHER).span
    name_tok = s.eat(TokenKind.IDENT)
    s.eat(TokenKind.LBRACE)
    s.skip_newlines()

    produces: tuple[str, ...] | None = None
    shape:    str | None = None
    include_excess  = True
    include_bounces = True

    while not s.at(TokenKind.EOF):
        s.skip_newlines()
        t = s.peek()
        if t.kind is TokenKind.KW_PRODUCES:
            s.i += 1
            names = [s.eat(TokenKind.IDENT).text]
            while s.at(TokenKind.PIPE):
                s.i += 1
                names.append(s.eat(TokenKind.IDENT).text)
            produces = tuple(names)
        elif t.kind is TokenKind.KW_SHAPE:
            s.i += 1
            shape = s.eat(TokenKind.IDENT).text
        elif t.kind is TokenKind.KW_INCLUDE_EXCESS:
            s.i += 1
            include_excess = _parse_bool_literal(s)
        elif t.kind is TokenKind.KW_INCLUDE_BOUNCES:
            s.i += 1
            include_bounces = _parse_bool_literal(s)
        else:
            break
        s.skip_newlines()

    pattern = _parse_pattern_expr(s, entry_position=True)
    build_stmts = _parse_build_stmts(s)
    s.skip_newlines()
    end = s.eat(TokenKind.RBRACE).span

    if produces is None:
        s.bag.error(
            "P001_UNEXPECTED_TOKEN",
            f"matcher {name_tok.text!r} missing required directive `produces`",
            _join(start, end),
        )
        raise CompileError(s.bag)

    return ast_.MatcherDecl(
        name=name_tok.text,
        produces=produces,
        include_excess=include_excess,
        include_bounces=include_bounces,
        pattern=pattern,
        span=_join(start, end),
        build_stmts=build_stmts,
        shape=shape,
    )


def _parse_bool_literal(s: _ParserState) -> bool:
    t = s.peek()
    if t.kind is TokenKind.KW_TRUE:
        s.i += 1
        return True
    if t.kind is TokenKind.KW_FALSE:
        s.i += 1
        return False
    s.bag.error("P001_UNEXPECTED_TOKEN", f"expected 'true' or 'false', found {t.text!r}", t.span)
    raise CompileError(s.bag)


def _parse_pattern_expr(s: _ParserState, entry_position: bool = False,
                        relation_item: bool = False) -> ast_.PatternExpr:
    """pattern_expr := sequence"""
    s.skip_newlines()
    sequence = _parse_sequence(s, entry_position=entry_position, relation_item=relation_item)
    return sequence


def _parse_sequence(s: _ParserState, entry_position: bool = False,
                    relation_item: bool = False) -> ast_.PatternExpr:
    """sequence := atom ( edge atom )*"""
    head = _parse_atom(s)
    tail: list[tuple[ast_.Edge, ast_.PatternExpr]] = []
    while True:
        # Newlines separate relation items; nested groups parse their own sequences.
        if relation_item and s.at(TokenKind.NEWLINE):
            break
        save_i = s.i
        s.skip_newlines()
        t = s.peek()
        if t.kind in (TokenKind.ARROW_R, TokenKind.ARROW_L):
            left = tail[-1][1] if tail else head
            if _ends_in_relations(left):
                s.bag.error(
                    "P019_ARROW_AFTER_RELATION_BLOCK",
                    "relations of this node are declared in its block",
                    t.span,
                )
                raise CompileError(s.bag)
        if t.kind is TokenKind.ARROW_R:
            s.i += 1
            s.skip_newlines()
            tail.append((ast_.Edge.CHILD, _parse_atom(s)))
        elif t.kind is TokenKind.ARROW_L:
            s.i += 1
            s.skip_newlines()
            tail.append((ast_.Edge.PARENT, _parse_atom(s)))
        else:
            s.i = save_i
            break
    # Fold from the right so distributed tails already contain expanded sets.
    for i in range(len(tail), -1, -1):
        atom = head if i == 0 else tail[i - 1][1]
        modifiers = []
        node = atom
        while isinstance(node, (ast_.Maybe, ast_.Peek, ast_.Many)):
            modifiers.append(node)
            node = node.inner
        members = s.opcode_sets.pop(id(node), ())
        if not members:
            continue
        branch_tail = () if entry_position and i == 0 else tuple(tail[i:])
        span = _join(node.span, branch_tail[-1][1].span) if branch_tail else node.span
        branches = []
        for member in members:
            branch = replace(node, head=member, relations=deepcopy(node.relations))
            if branch_tail:
                branch = ast_.Sequence(head=branch, tail=deepcopy(branch_tail), span=span)
            branches.append(branch)
        atom = ast_.Alternative(branches=tuple(branches), span=span,
                                exclusive=True, opcode_set=True)
        for modifier in reversed(modifiers):
            atom = replace(modifier, inner=atom, span=_join(modifier.span, atom.span))
        if i == 0:
            head = atom
        else:
            tail[i - 1] = (tail[i - 1][0], atom)
        if branch_tail:
            del tail[i:]
    if not tail:
        return head
    last_span = tail[-1][1].span
    modifiers = []
    inner = head
    while isinstance(inner, (ast_.Maybe, ast_.Peek)):
        modifiers.append(inner)
        inner = inner.inner
    if isinstance(inner, ast_.Many):
        inner = replace(inner, inner=ast_.Sequence(inner.inner, tuple(tail),
                                                  _join(inner.inner.span, last_span)),
                        span=_join(inner.span, last_span))
        for modifier in reversed(modifiers):
            inner = replace(modifier, inner=inner)
        return replace(inner, span=_join(head.span, last_span))
    return ast_.Sequence(head=head, tail=tuple(tail), span=_join(head.span, last_span))


def _ends_in_relations(p: ast_.PatternExpr) -> bool:
    if isinstance(p, ast_.Node):
        return p.relations is not None
    if isinstance(p, (ast_.Maybe, ast_.Peek, ast_.Many)):
        return _ends_in_relations(ast_.children(p)[0])
    if isinstance(p, ast_.Sequence):
        return _ends_in_relations(ast_.children(p)[-1])
    if isinstance(p, ast_.Alternative):
        return any(_ends_in_relations(child) for child in ast_.children(p))
    return False


def _parse_atom(s: _ParserState) -> ast_.PatternExpr:
    """atom := node | '(' pattern_expr ')' | rule_ref | children_block
               | ('or' | 'xor') children_block | ('maybe' | 'peek') atom
               | 'many' ['[' DEC '..' [DEC] ']'] atom
    """
    t = s.peek()

    if t.kind is TokenKind.IDENT and t.text == "many":
        s.i += 1
        s.skip_newlines()
        lo = 1
        hi = None
        if s.try_eat(TokenKind.LBRACKET):
            s.skip_newlines()
            n = s.eat(TokenKind.DEC)
            lo = int(n.text)
            s.skip_newlines()
            if not s.try_eat(TokenKind.DOT):
                s.bag.error("C017_MANY", "write many[0..] / many[0..N]", n.span)
                raise CompileError(s.bag)
            s.skip_newlines()
            s.eat(TokenKind.DOT)
            s.skip_newlines()
            k = s.try_eat(TokenKind.DEC)
            if k is not None:
                hi = int(k.text)
                s.skip_newlines()
            s.eat(TokenKind.RBRACKET)
            s.skip_newlines()
            if hi is not None and (lo > hi or hi < 1):
                s.bag.error("C017_MANY", "many range needs n <= k and k >= 1", t.span)
                raise CompileError(s.bag)
        inner = _parse_atom(s)
        return ast_.Many(inner, lo, hi, _join(t.span, inner.span))

    if t.kind in (TokenKind.KW_MAYBE, TokenKind.KW_PEEK):
        s.i += 1
        s.skip_newlines()
        inner = _parse_atom(s)
        cls = ast_.Maybe if t.kind is TokenKind.KW_MAYBE else ast_.Peek
        return cls(inner=inner, span=_join(t.span, inner.span))

    if (s.peek(1).kind is TokenKind.LBRACE
            and (t.kind is TokenKind.KW_OR or (t.kind is TokenKind.IDENT and t.text == "xor"))):
        s.i += 1
        block = _parse_items_block(s)
        span = _join(t.span, block.span)
        if len(block.items) < 2:
            s.bag.error("P021_CHOICE_NEEDS_TWO_ARMS", "or/xor block needs at least two arms", span)
            raise CompileError(s.bag)
        return ast_.Alternative(branches=block.items, span=span, exclusive=t.text == "xor")

    if t.kind is TokenKind.LPAREN:
        s.i += 1
        inner = _parse_pattern_expr(s)
        end = s.eat(TokenKind.RPAREN).span
        if isinstance(inner, ast_.Alternative):
            return replace(inner, span=_join(t.span, end))
        if isinstance(inner, ast_.Sequence):
            return ast_.Sequence(head=inner.head, tail=inner.tail, span=_join(t.span, end))
        return inner

    if t.kind is TokenKind.LBRACE:
        return _parse_children_block(s)

    if t.kind is TokenKind.DOLLAR:
        s.i += 1
        name_tok = s.eat(TokenKind.IDENT)
        return ast_.RuleRef(name=name_tok.text, span=_join(t.span, name_tok.span))

    return _parse_node(s)


def _parse_op_head(s: _ParserState, start: Span, *, is_log: bool = False) -> ast_.OpHead:
    ref = s.peek()
    if ref.kind not in (TokenKind.IDENT, TokenKind.HEX, TokenKind.DEC):
        s.bag.error("P001_UNEXPECTED_TOKEN", "expected identifier or numeric literal after 'op'", ref.span)
        raise CompileError(s.bag)
    s.i += 1
    if ref.kind is TokenKind.IDENT:
        value: str | int = ref.text
    else:
        value = int(ref.text, 16 if ref.kind is TokenKind.HEX else 10)
        if value < 0 or value > 0xFFFFFFFF:
            s.bag.error(
                "P002_OPCODE_OUT_OF_RANGE",
                f"opcode literal {ref.text!r} does not fit in uint32",
                ref.span,
            )
            raise CompileError(s.bag)
    return ast_.OpHead(ref=value, span=_join(start, ref.span), is_log=is_log)


def _parse_node(s: _ParserState) -> ast_.Node:
    """node := node_head capture? predicate_clause? relations?"""
    t = s.peek()
    head: ast_.NodeHead
    head_start_span = t.span
    members: list[ast_.OpHead] = []
    implicit_where: ast_.Expr | None = None
    is_log = False
    if t.kind is TokenKind.IDENT and t.text == "log" and s.peek(1).kind is TokenKind.KW_OP:
        is_log = True
        s.i += 1
        t = s.peek()

    if t.kind is TokenKind.KW_OP:
        s.i += 1
        if s.try_eat(TokenKind.LBRACKET):
            while True:
                members.append(_parse_op_head(s, s.peek().span, is_log=is_log))
                if not s.try_eat(TokenKind.COMMA):
                    break
                if s.at(TokenKind.RBRACKET):
                    break
            head_start_span = _join(head_start_span, s.eat(TokenKind.RBRACKET).span)
            head = members[0]
        else:
            head = _parse_op_head(s, head_start_span, is_log=is_log)
            if is_log:
                head_start_span = head.span
    elif t.kind is TokenKind.IDENT and t.text == "bounce":
        s.i += 1
        members = [
            ast_.OpHead(ref=0xFFFFFFFF, span=t.span),
            ast_.OpHead(ref=0xFFFFFFFE, span=t.span),
        ]
        head = members[0]
        implicit_where = ast_.FieldAccess(
            target=ast_.FieldRef(field="msg", span=t.span),
            field="bounced",
            span=t.span,
        )
    elif t.kind is TokenKind.KW_BTYPE:
        s.i += 1
        name_tok = s.eat(TokenKind.IDENT)
        head = ast_.BTypeHead(name=name_tok.text, span=_join(t.span, name_tok.span))
    elif t.kind is TokenKind.KW_PRED:
        s.i += 1
        name_tok = s.eat(TokenKind.IDENT)
        head = ast_.PredHead(name=name_tok.text, span=_join(t.span, name_tok.span))
    elif t.kind is TokenKind.KW_ANY:
        s.i += 1
        head = ast_.AnyHead(span=t.span)
    else:
        s.bag.error("P001_UNEXPECTED_TOKEN", f"expected node head, found {t.kind.name}", t.span)
        raise CompileError(s.bag)

    capture: str | None = None
    if s.at(TokenKind.AT):
        s.i += 1
        cap_tok = s.eat_name()
        capture = cap_tok.text
        head_start_span = _join(head_start_span, cap_tok.span)

    parse_types: tuple[str, ...] | None = None
    parse_soft = False
    if s.at(TokenKind.KW_AS) or s.at(TokenKind.KW_AS_NULLABLE):
        parse_soft = s.peek().kind is TokenKind.KW_AS_NULLABLE
        s.i += 1
        msg = s.eat(TokenKind.IDENT)
        types = [msg.text]
        while s.at(TokenKind.PIPE) and s.peek(1).kind is TokenKind.IDENT:
            s.i += 1
            msg = s.eat(TokenKind.IDENT)
            types.append(msg.text)
        parse_types = tuple(types)
        head_start_span = _join(head_start_span, msg.span)

    where_predicate: str | None = None
    where_expr: ast_.Expr | None = None
    if s.at(TokenKind.KW_WHERE):
        s.i += 1
        if s.at(TokenKind.LPAREN):
            s.i += 1
            where_expr = _parse_expr(s)
            rp = s.eat(TokenKind.RPAREN)
            head_start_span = _join(head_start_span, rp.span)
        else:
            pred_tok = s.eat(TokenKind.IDENT)
            where_predicate = pred_tok.text
            head_start_span = _join(head_start_span, pred_tok.span)

    if implicit_where is not None:
        if where_expr is not None:
            where_expr = ast_.BinaryOp(
                op="and",
                left=implicit_where,
                right=where_expr,
                span=_join(implicit_where.span, where_expr.span),
            )
        else:
            where_expr = implicit_where

    relations = _parse_relations(s) if s.at(TokenKind.LBRACE) else None
    if relations is not None:
        head_start_span = _join(head_start_span, relations.span)
    node = ast_.Node(
        head=head,
        capture=capture,
        where_predicate=where_predicate,
        span=head_start_span,
        where_expr=where_expr,
        relations=relations,
        parse_types=parse_types,
        parse_soft=parse_soft,
    )
    if len(members) > 1:
        s.opcode_sets[id(node)] = tuple(members)
    return node


def _parse_relations(s: _ParserState) -> ast_.Relations:
    """relations := '{' sep* item (sep+ item)* sep* '}'."""
    start = s.eat(TokenKind.LBRACE).span
    while s.at(TokenKind.SEMI) or s.at(TokenKind.NEWLINE):
        s.i += 1
    relations = {}
    while True:
        arrow = s.peek()
        if arrow.kind not in (TokenKind.ARROW_R, TokenKind.ARROW_L):
            s.bag.error("P001_UNEXPECTED_TOKEN", "expected -> or <- relation item", arrow.span)
            raise CompileError(s.bag)
        s.i += 1
        target = _parse_pattern_expr(s, relation_item=True)
        if arrow.kind is TokenKind.ARROW_R and isinstance(target, ast_.ChildrenBlock):
            relations["children_first"] = relations.get("children_first", ()) + target.items
        else:
            kind = "children_all" if arrow.kind is TokenKind.ARROW_R else "parent"
            if kind in relations:
                message = ("one child chain per node; use a children set `-> { … }` for several children"
                           if kind == "children_all" else "one parent per node")
                s.bag.error("P018_DUPLICATE_RELATION_CLAUSE", message, arrow.span)
                raise CompileError(s.bag)
            relations[kind] = target
        if s.at(TokenKind.RBRACE):
            break
        if not (s.at(TokenKind.SEMI) or s.at(TokenKind.NEWLINE)):
            s.bag.error("P001_UNEXPECTED_TOKEN", "expected newline or ';' between relation items", s.peek().span)
            raise CompileError(s.bag)
        while s.at(TokenKind.SEMI) or s.at(TokenKind.NEWLINE):
            s.i += 1
        if s.at(TokenKind.RBRACE):
            break
    end = s.eat(TokenKind.RBRACE).span
    return ast_.Relations(
        children_all=relations.get("children_all"),
        children_first=relations.get("children_first"),
        parent=relations.get("parent"),
        span=_join(start, end),
    )


def _parse_children_block(s: _ParserState) -> ast_.ChildrenBlock:
    block = _parse_items_block(s)
    return block


def _parse_items_block(s: _ParserState) -> ast_.ChildrenBlock:
    start = s.eat(TokenKind.LBRACE).span
    items: list[ast_.PatternExpr] = []
    while True:
        while s.at(TokenKind.SEMI) or s.at(TokenKind.NEWLINE):
            s.i += 1
        if s.at(TokenKind.RBRACE):
            break
        item = _parse_pattern_expr(s)
        items.append(item)
    end = s.eat(TokenKind.RBRACE).span
    return ast_.ChildrenBlock(items=tuple(items), span=_join(start, end))


# Build statements


def _parse_build_stmts(s: _ParserState) -> tuple[ast_.BuildStmt, ...]:
    """Zero or more build statements after the pattern, newline/`;`-separated."""
    stmts: list[ast_.BuildStmt] = []
    while True:
        while s.at(TokenKind.NEWLINE) or s.at(TokenKind.SEMI):
            s.i += 1
        t = s.peek()
        if t.kind not in _BUILD_STMT_HEADS:
            break
        if t.kind in (TokenKind.KW_PARSE, TokenKind.KW_PARSE_NULLABLE):
            stmts.append(_parse_parse_stmt(s))
        elif t.kind in (TokenKind.KW_LET, TokenKind.KW_REQUIRE):
            stmt = _parse_let_stmt(s)
            stmts.append(stmt)
            if t.kind is TokenKind.KW_REQUIRE:
                stmts.append(ast_.RejectStmt(
                    condition=ast_.BinaryOp(
                        op="==", left=ast_.NameRef(name=stmt.name, span=stmt.span),
                        right=ast_.NullLit(span=stmt.span), span=stmt.span,
                    ),
                    span=stmt.span,
                ))
        elif t.kind is TokenKind.KW_REJECT:
            stmts.append(_parse_guard_stmt(s, TokenKind.KW_REJECT, ast_.RejectStmt))
        elif t.kind is TokenKind.KW_FAILED:
            stmts.append(_parse_guard_stmt(s, TokenKind.KW_FAILED, ast_.FailedStmt))
        elif t.kind is TokenKind.KW_OUT:
            stmts.append(_parse_out_stmt(s))
        elif t.kind is TokenKind.KW_PRODUCES:
            stmts.append(_parse_switch_stmt(s))
    return tuple(stmts)


def _parse_parse_stmt(s: _ParserState) -> ast_.ParseStmt:
    head = s.eat(s.peek().kind)
    cap = s.eat_name()
    as_tok = s.peek()
    if as_tok.kind in (TokenKind.KW_AS, TokenKind.KW_AS_NULLABLE):
        s.i += 1
    else:
        s.eat(TokenKind.KW_AS)
    soft = head.kind is TokenKind.KW_PARSE_NULLABLE or as_tok.kind is TokenKind.KW_AS_NULLABLE
    msg = s.eat(TokenKind.IDENT)
    types = [msg.text]
    end_span = msg.span
    while s.at(TokenKind.PIPE):
        s.i += 1
        alt = s.eat(TokenKind.IDENT)
        types.append(alt.text)
        end_span = alt.span
    return ast_.ParseStmt(
        capture=cap.text,
        msg_types=tuple(types),
        span=_join(head.span, end_span),
        soft=soft,
    )


def _parse_let_stmt(s: _ParserState) -> ast_.LetStmt:
    start = s.eat(s.peek().kind).span
    name = s.eat_name()
    s.eat(TokenKind.EQ)
    value = _parse_expr(s)
    return ast_.LetStmt(name=name.text, value=value, span=_join(start, value.span))


def _parse_guard_stmt(s: _ParserState, kw: TokenKind, cls) -> ast_.BuildStmt:
    """`reject|failed when expr`."""
    start = s.eat(kw).span
    s.eat(TokenKind.KW_WHEN)
    cond = _parse_expr(s)
    return cls(condition=cond, span=_join(start, cond.span))


def _parse_out_stmt(s: _ParserState) -> ast_.OutStmt:
    start = s.eat(TokenKind.KW_OUT).span
    s.eat(TokenKind.LBRACE)
    fields: list[ast_.OutField] = []
    while True:
        while s.at(TokenKind.NEWLINE) or s.at(TokenKind.SEMI) or s.at(TokenKind.COMMA):
            s.i += 1
        if s.at(TokenKind.RBRACE):
            break
        if s.at(TokenKind.KW_AS_NULLABLE) or s.at(TokenKind.KW_PARSE_NULLABLE):
            tok = s.eat(s.peek().kind)
            fname_text, fname_span, optional = tok.text[:-1], tok.span, True
        else:
            fname = s.eat_field_name()
            fname_text, fname_span, optional = fname.text, fname.span, False
            if s.at(TokenKind.QUESTION):
                s.i += 1
                optional = True
        s.eat(TokenKind.COLON)
        s.skip_newlines()
        value = _parse_expr(s)
        fields.append(ast_.OutField(
            name=fname_text, value=value, optional=optional,
            span=_join(fname_span, value.span),
        ))
    end = s.eat(TokenKind.RBRACE).span
    return ast_.OutStmt(fields=tuple(fields), span=_join(start, end))


def _parse_switch_stmt(s: _ParserState) -> ast_.SwitchStmt:
    """`produces switch { when EXPR => BTYPE out {…} … else => BTYPE out {…} }`."""
    start = s.eat(TokenKind.KW_PRODUCES).span
    s.eat(TokenKind.KW_SWITCH)
    s.eat(TokenKind.LBRACE)
    branches: list[ast_.SwitchBranch] = []
    while True:
        while s.at(TokenKind.NEWLINE) or s.at(TokenKind.SEMI):
            s.i += 1
        if s.at(TokenKind.RBRACE):
            break
        b_start = s.peek().span
        if s.at(TokenKind.KW_WHEN):
            s.i += 1
            cond: ast_.Expr | None = _parse_expr(s)
        elif s.at(TokenKind.KW_ELSE):
            s.i += 1
            cond = None
        else:
            t = s.peek()
            s.bag.error("P001_UNEXPECTED_TOKEN",
                        f"produces switch: expected `when` or `else`, found {t.kind.name}", t.span)
            raise CompileError(s.bag)
        s.eat(TokenKind.FATARROW)
        btype = s.eat(TokenKind.IDENT)
        out = _parse_out_stmt(s)
        branches.append(ast_.SwitchBranch(
            condition=cond, btype=btype.text, out=out,
            span=_join(b_start, out.span),
        ))
    end = s.eat(TokenKind.RBRACE).span
    return ast_.SwitchStmt(branches=tuple(branches), span=_join(start, end))


# Expression language
#
# Precedence, low -> high:
#   ternary ('A if C else B', right-assoc) -> or -> and -> not(prefix)
#      -> comparison(non-assoc) -> ??(coalesce)
#      -> unary '-' -> postfix(.field / call) -> primary


def _parse_expr(s: _ParserState) -> ast_.Expr:
    return _parse_ternary(s)


def _parse_ternary(s: _ParserState) -> ast_.Expr:
    """`then if cond else orelse` (Python-style). Right-associative: the else
    branch may itself be a ternary."""
    then = _parse_or(s)
    if not s.at(TokenKind.KW_IF):
        return then
    s.i += 1
    cond = _parse_or(s)
    s.skip_newlines()
    s.eat(TokenKind.KW_ELSE)
    orelse = _parse_ternary(s)
    return ast_.Ternary(cond=cond, then=then, orelse=orelse, span=_join(then.span, orelse.span))


def _parse_or(s: _ParserState) -> ast_.Expr:
    left = _parse_and(s)
    while s.at(TokenKind.KW_OR):
        s.i += 1
        right = _parse_and(s)
        left = ast_.BinaryOp(op="or", left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_and(s: _ParserState) -> ast_.Expr:
    left = _parse_not(s)
    while s.at(TokenKind.KW_AND):
        s.i += 1
        right = _parse_not(s)
        left = ast_.BinaryOp(op="and", left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_not(s: _ParserState) -> ast_.Expr:
    s.skip_newlines()
    if s.at(TokenKind.KW_NOT):
        tok = s.peek()
        s.i += 1
        operand = _parse_not(s)
        return ast_.UnaryOp(op="not", operand=operand, span=_join(tok.span, operand.span))
    return _parse_cmp(s)


def _parse_cmp(s: _ParserState) -> ast_.Expr:
    left = _parse_additive(s)
    negated = (s.at(TokenKind.KW_NOT)
               and s.peek(1).kind is TokenKind.IDENT and s.peek(1).text == "in")
    if negated or (s.peek().kind is TokenKind.IDENT and s.peek().text == "in"):
        s.i += 2 if negated else 1
        members = _parse_list_lit(s)
        span = _join(left.span, members.span)
        result: ast_.Expr = ast_.BoolLit(value=negated, span=span)
        for i, member in enumerate(members.elements):
            if (isinstance(member, ast_.UnaryOp) and member.op == "-"
                    and isinstance(member.operand, ast_.IntLit)):
                member = ast_.IntLit(value=-member.operand.value, span=member.span)
            comparison = ast_.BinaryOp(
                op="!=" if negated else "==", left=left, right=member, span=span,
            )
            result = comparison if i == 0 else ast_.BinaryOp(
                op="and" if negated else "or", left=result, right=comparison, span=span,
            )
        return result
    op = _CMP_OPS.get(s.peek().kind)
    if op is not None:
        s.i += 1
        right = _parse_additive(s)  # non-associative: exactly one comparison
        return ast_.BinaryOp(op=op, left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_additive(s: _ParserState) -> ast_.Expr:
    """`+` / `-` (left-associative); binds tighter than comparison, looser than
    `*`. A leading `-` is unary and belongs to `_parse_unary`."""
    left = _parse_multiplicative(s)
    while s.at(TokenKind.PLUS) or s.at(TokenKind.MINUS):
        op = "+" if s.at(TokenKind.PLUS) else "-"
        s.i += 1
        right = _parse_multiplicative(s)
        left = ast_.BinaryOp(op=op, left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_multiplicative(s: _ParserState) -> ast_.Expr:
    """`*` (left-associative); the tightest binary arithmetic level."""
    left = _parse_coalesce(s)
    while s.at(TokenKind.STAR):
        s.i += 1
        right = _parse_coalesce(s)
        left = ast_.BinaryOp(op="*", left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_coalesce(s: _ParserState) -> ast_.Expr:
    left = _parse_unary(s)
    while s.at(TokenKind.COALESCE):
        s.i += 1
        right = _parse_unary(s)
        left = ast_.BinaryOp(op="??", left=left, right=right, span=_join(left.span, right.span))
    return left


def _parse_unary(s: _ParserState) -> ast_.Expr:
    s.skip_newlines()
    if s.at(TokenKind.MINUS):
        tok = s.peek()
        s.i += 1
        operand = _parse_unary(s)
        return ast_.UnaryOp(op="-", operand=operand, span=_join(tok.span, operand.span))
    return _parse_postfix(s)


def _parse_postfix(s: _ParserState) -> ast_.Expr:
    start = s.peek()
    e = _parse_primary(s)
    while True:
        if s.at(TokenKind.DOT):
            s.i += 1
            name = s.eat_field_name()
            e = ast_.FieldAccess(target=e, field=name.text, span=_join(e.span, name.span))
        elif s.at(TokenKind.LPAREN):
            if start.kind is not TokenKind.IDENT or not isinstance(e, ast_.NameRef):
                s.bag.error(
                    "P025_CALLEE_NOT_NAME",
                    "only a function name can be called",
                    _join(start.span, s.peek().span),
                )
                raise CompileError(s.bag)
            s.i += 1
            args, end = _parse_arg_list(s)
            e = ast_.Call(callee=e, args=args, span=_join(e.span, end))
        else:
            break
    return e


def _parse_arg_list(s: _ParserState) -> tuple[tuple[ast_.Expr, ...], Span]:
    """Parse `expr (, expr)*` up to and including the closing ')'."""
    args: list[ast_.Expr] = []
    if not s.at(TokenKind.RPAREN):
        args.append(_parse_expr(s))
        while s.at(TokenKind.COMMA):
            s.i += 1
            args.append(_parse_expr(s))
    end = s.eat(TokenKind.RPAREN).span
    return tuple(args), end


# `any` lexes to KW_ANY (the node-head keyword), `map`/`all`/`find`/
# `stable_sort_by` stay plain identifiers.
def _at_comprehension(s: _ParserState) -> bool:
    """True at `map|any|all|find|stable_sort_by ( … as … => … )`, the lambda
    comprehension form, told apart from the `map(xs, "f")` builtin call by an
    `as` keyword at the argument list's top parenthesis depth."""
    t = s.peek()
    if t.kind is TokenKind.KW_ANY:
        pass
    elif t.kind is TokenKind.IDENT and t.text in ("map", "all", "find", "stable_sort_by"):
        pass
    else:
        return False
    if s.peek(1).kind is not TokenKind.LPAREN:
        return False
    depth = 0
    j = 1
    while True:
        k = s.peek(j).kind
        if k is TokenKind.EOF:
            return False
        if k in (TokenKind.LPAREN, TokenKind.LBRACKET, TokenKind.LBRACE):
            depth += 1
        elif k in (TokenKind.RPAREN, TokenKind.RBRACKET, TokenKind.RBRACE):
            depth -= 1
            if depth == 0:
                return False
        elif k is TokenKind.KW_AS and depth == 1:
            return True
        j += 1


def _parse_comprehension(s: _ParserState) -> ast_.Comprehension:
    """`map|any|all|find|stable_sort_by ( xs as VAR => body )`. VAR binds one
    element, visible only in `body`."""
    head = s.peek()
    kind = "any" if head.kind is TokenKind.KW_ANY else head.text
    s.i += 1
    s.eat(TokenKind.LPAREN)
    xs = _parse_expr(s)
    s.eat(TokenKind.KW_AS)
    var_tok = s.eat(TokenKind.IDENT)
    s.eat(TokenKind.FATARROW)
    body = _parse_expr(s)
    end = s.eat(TokenKind.RPAREN).span
    return ast_.Comprehension(kind=kind, xs=xs, var=var_tok.text, body=body,
                              span=_join(head.span, end))


def _parse_parse_expr(s: _ParserState, *, nullable: bool = False) -> ast_.ParseExpr:
    """`parse?` or `parse!` followed by a target and types."""
    head = s.eat(s.peek().kind)
    start = head.span
    nullable = nullable or head.kind is TokenKind.KW_PARSE_NULLABLE
    target = _parse_postfix(s)
    s.eat(TokenKind.KW_AS)
    msg = s.eat(TokenKind.IDENT)
    types = [msg.text]
    end = msg.span
    while s.at(TokenKind.PIPE):
        s.i += 1
        alt = s.eat(TokenKind.IDENT)
        types.append(alt.text)
        end = alt.span
    return ast_.ParseExpr(
        target=target,
        msg_types=tuple(types),
        span=_join(start, end),
        nullable=nullable,
    )


def _parse_primary(s: _ParserState) -> ast_.Expr:
    if _at_comprehension(s):
        return _parse_comprehension(s)
    t = s.peek()
    if t.kind in (TokenKind.KW_PARSE_NULLABLE, TokenKind.KW_PARSE_STRICT):
        return _parse_parse_expr(s)
    if t.kind is TokenKind.HEX:
        s.i += 1
        return ast_.IntLit(value=int(t.text, 16), span=t.span)
    if t.kind is TokenKind.DEC:
        s.i += 1
        return ast_.IntLit(value=int(t.text, 10), span=t.span)
    if t.kind is TokenKind.STRING:
        s.i += 1
        return ast_.StrLit(value=_decode_string(t.text), span=t.span)
    if t.kind is TokenKind.KW_TRUE:
        s.i += 1
        return ast_.BoolLit(value=True, span=t.span)
    if t.kind is TokenKind.KW_FALSE:
        s.i += 1
        return ast_.BoolLit(value=False, span=t.span)
    if t.kind is TokenKind.KW_NULL:
        s.i += 1
        return ast_.NullLit(span=t.span)
    if t.kind is TokenKind.KW_LOOKUP:
        return _parse_lookup(s)
    if t.kind is TokenKind.DOT:
        s.i += 1
        kind = s.peek().kind
        if kind is TokenKind.KW_AS or not (
            kind is TokenKind.IDENT or kind.name.startswith("KW_")
        ):
            return ast_.DotSelf(span=t.span)
        name = s.eat_field_name()
        return ast_.FieldRef(field=name.text, span=_join(t.span, name.span))
    if t.kind is TokenKind.LPAREN:
        s.i += 1
        inner = _parse_expr(s)
        s.eat(TokenKind.RPAREN)
        return inner
    if t.kind is TokenKind.LBRACKET:
        return _parse_list_lit(s)
    if t.kind is TokenKind.LBRACE:
        return _parse_record_lit(s)
    if t.kind is TokenKind.IDENT:
        s.i += 1
        return ast_.NameRef(name=t.text, span=t.span)
    s.bag.error("P001_UNEXPECTED_TOKEN", f"expected expression, found {t.kind.name} ({t.text!r})", t.span)
    raise CompileError(s.bag)


def _parse_lookup(s: _ParserState) -> ast_.LookupExpr:
    start = s.eat(TokenKind.KW_LOOKUP).span
    kind = s.eat(TokenKind.IDENT)
    s.eat(TokenKind.LPAREN)
    args, end = _parse_arg_list(s)
    return ast_.LookupExpr(kind=kind.text, args=args, span=_join(start, end))


def _parse_list_lit(s: _ParserState) -> ast_.ListLit:
    """Parse a list literal, allowing a trailing comma and newlines."""
    start = s.eat(TokenKind.LBRACKET).span
    elements: list[ast_.Expr] = []
    if not s.at(TokenKind.RBRACKET):
        elements.append(_parse_expr(s))
        while True:
            if not s.at(TokenKind.COMMA):
                break
            s.i += 1
            if s.at(TokenKind.RBRACKET):
                break  # trailing comma
            elements.append(_parse_expr(s))
    end = s.eat(TokenKind.RBRACKET).span
    return ast_.ListLit(elements=tuple(elements), span=_join(start, end))


def _parse_record_lit(s: _ParserState) -> ast_.RecordLit:
    """Parse a record literal. Fields are separated by
    comma/newline/`;` (same convention as `out { }`)."""
    start = s.eat(TokenKind.LBRACE).span
    fields: list[ast_.RecordField] = []
    while True:
        while s.at(TokenKind.NEWLINE) or s.at(TokenKind.SEMI) or s.at(TokenKind.COMMA):
            s.i += 1
        if s.at(TokenKind.RBRACE):
            break
        fname = s.eat_field_name()
        s.eat(TokenKind.COLON)
        s.skip_newlines()
        value = _parse_expr(s)
        fields.append(ast_.RecordField(name=fname.text, value=value, span=_join(fname.span, value.span)))
    end = s.eat(TokenKind.RBRACE).span
    return ast_.RecordLit(fields=tuple(fields), span=_join(start, end))


def _decode_string(text: str) -> str:
    """Strip surrounding quotes and unescape `\\"` / `\\\\` from a STRING token."""
    body = text[1:-1] if len(text) >= 2 else text
    out: list[str] = []
    i = 0
    while i < len(body):
        ch = body[i]
        if ch == "\\" and i + 1 < len(body):
            out.append(body[i + 1])
            i += 2
        else:
            out.append(ch)
            i += 1
    return "".join(out)


def _join(a: Span, b: Span) -> Span:
    return Span(
        path=a.path,
        start_line=a.start_line,
        start_col=a.start_col,
        end_line=b.end_line,
        end_col=b.end_col,
        start_off=a.start_off,
        end_off=b.end_off,
    )
