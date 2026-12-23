"""The forms a question can take, by the names the parser's own syntax tree gives them.

A form is a text with places in it, each of a sort:

    $E a number   $K a number where no column is at hand   $B a boolean   $S a text   $L a list   $T a time   $I an interval   $R a struct   $M a map   $J a lambda's body
    $Q a query with a column `a`   $F what stands after `from`   $G a second such relation   $Y a type's name   $Z a type's name as Arrow has it
    $N a number written out   $*,[: ... :] what may be repeated, with `,` between   # the number of the level, or of the repetition

and gives something of a sort itself. `None` where a variant is no text of its own, with the reason. Whether a build takes a form is asked of it,
not written here: a form it refuses once is counted as refused.

`check` holds the list to the parser's: a variant without an entry ends the program."""
import json
import os
import re

E, B, S, L, T, I, R, M, Q, F, Y, Z = "EBSLTIRMQFYZ"

EXPR = {
    "Identifier": None, "Value": None, "TypedString": None,  # leaves; their length is grown by $S and $N
    "CompoundIdentifier": [(E, "q0.a"), (E, "$*.[:a:]")],
    "CompoundFieldAccess": [(E, "$L[1]"), (L, "$L[1:$E]"), (E, "$R['x']"), (E, "($R).x"), (S, "$M['x']")],
    "JsonAccess": [(E, "$E:x")],
    "IsFalse": [(B, "$B is false")], "IsNotFalse": [(B, "$B is not false")], "IsTrue": [(B, "$B is true")], "IsNotTrue": [(B, "$B is not true")],
    "IsNull": [(B, "$E is null")], "IsNotNull": [(B, "$E is not null")], "IsUnknown": [(B, "$B is unknown")], "IsNotUnknown": [(B, "$B is not unknown")],
    "IsDistinctFrom": [(B, "$E is distinct from $E")], "IsNotDistinctFrom": [(B, "$E is not distinct from $E")],
    "IsJson": [(B, "$S is json")], "IsNormalized": [(B, "$S is normalized")],
    "InList": [(B, "$E in ($*,[:$E + #:])"), (B, "$E not in ($E, $E)"), (B, "$S in ($*,[:'w#':])")],
    "InSubquery": [(B, "$E in ($Q)"), (B, "$E not in ($Q)")],
    "InUnnest": [(B, "$E in unnest($L)")],
    "Between": [(B, "$E between $E and $E"), (B, "$E not between $E and $E"), (B, "$T between $T and $T")],
    "BinaryOp": None,  # an entry for each operator, below
    "Like": [(B, "$S like $S"), (B, "$S not like $S escape '!'")], "ILike": [(B, "$S ilike $S")],
    "SimilarTo": [(B, "$S similar to $S")], "RLike": [(B, "$S rlike $S"), (B, "$S regexp $S")],
    "AnyOp": [(B, "$E = any($L)"), (B, "$E = any($Q)")], "AllOp": [(B, "$E > all($L)"), (B, "$E > all($Q)")],
    "UnaryOp": None,  # an entry for each operator, below
    "Convert": [(E, "convert($E, bigint)"), (S, "convert($S using utf8)")],
    "Cast": [(E, "cast($E as bigint)"), (E, "try_cast($S as bigint)"), (E, "$E::bigint"), (S, "$E::varchar"), (T, "cast($S as timestamp)"), (E, "cast($E as decimal($N, 0))"), (E, "safe_cast($S as bigint)")],
    "AtTimeZone": [(T, "$T at time zone 'UTC'"), (T, "$T at time zone $S")],
    "Extract": [(E, "extract(epoch from $T)"), (E, "extract(day, $T)")],
    "Ceil": [(E, "ceil($E)"), (T, "ceil($T to day)"), (E, "ceil($E, 1)")], "Floor": [(E, "floor($E)"), (T, "floor($T to day)")],
    "Position": [(E, "position($S in $S)")],
    "Substring": [(S, "substring($S from $E for $E)"), (S, "substring($S, $E)"), (S, "substr($S, $E, $E)")],
    "Trim": [(S, "trim($S)"), (S, "trim(both $S from $S)"), (S, "trim($S, 'a')")],
    "Overlay": [(S, "overlay($S placing $S from $E for $E)")],
    "Collate": [(S, '$S collate "C"')],
    "Nested": [(E, "($E)"), (B, "($B)")],
    "Prefixed": [(S, "_utf8 $S")],
    "Function": [(E, "sum($E) over (partition by $E order by $E rows between $N preceding and current row)"), (E, "sum($E) filter (where $B) over ()"), (E, "coalesce($*,[:$E:])"), (S, "concat($*,[:$S:])"), (E, "greatest($E, $E)"), (E, "coalesce(value => $E)")],
    "Case": [(E, "case when $B then $E else $E end"), (E, "case $E when $E then $E else $E end"), (E, "case $* [:when a = # then $E:] end")],
    "Exists": [(B, "exists ($Q)"), (B, "not exists ($Q)")],
    "Subquery": [(E, "($Q)")],
    "GroupingSets": [(Q, "select max(a) as a from ($Q) g# group by grouping sets ($*,[:(a, a + #):])")],
    "Cube": [(Q, "select max(a) as a from ($Q) g# group by cube ($*,[:a + #:])")],
    "Rollup": [(Q, "select max(a) as a from ($Q) g# group by rollup ($*,[:a + #:])")],
    "Tuple": [(R, "($E, $E)"), (R, "row($*,[:$E:])")],
    "Struct": [(R, "struct($E, $E)"), (R, "struct($R, $R)")], "Named": [(R, "struct($E as x)")],
    "Dictionary": [(R, "{'x': $E, 'y': $E}"), (R, "{'x': $R, 'y': $R}")], "Map": [(M, "map {'x': $E}"), (M, "map(['x'], [$S])")],
    "Array": [(L, "[$*,[:$E:]]"), (L, "array[$E, $E]"), (L, "[$L, $L]")],
    "Interval": [(I, "interval $S day"), (I, "($I + $I)")],
    "MatchAgainst": [(B, "match (a) against ('a')")],
    "Wildcard": [(E, "(select count(*) from ($Q) z#)")], "QualifiedWildcard": [(Q, "select g#.* from ($Q) g#")],
    "OuterJoin": [(E, "$E (+)")], "Prior": [(E, "prior $E")],
    "Lambda": [(L, "array_transform($L, x -> $E)"), (L, "array_transform($L, x -> x + $E)")],
    "MemberOf": [(B, "$E member of ($S)")],
}

SETEXPR = {
    "Select": [
        (Q, "select $E as a from ($Q) g#"), (Q, "select a from ($Q) g# where $B"), (Q, "select distinct a from ($Q) g#"), (Q, "select distinct on (a) a from ($Q) g#"),
        (Q, "select a from ($Q) g# group by a having $B"), (Q, "select max(a) as a from ($Q) g# group by $*,[:a + #:]"), (Q, "select a from ($Q) g# order by $*,[:a + #:]"),
        (Q, "select a from ($Q) g# limit $N offset $N"), (Q, "select sum(a) over w as a from ($Q) g# window w as (order by a)"), (Q, "select a from ($Q) g# qualify row_number() over (order by a) = 1"),
        (Q, "select $*,[:sum(a) over (order by a + #) as a#:], a from ($Q) g#"),
        (Q, "with w# as ($Q) select a from w#"), (Q, "with $*,[:w# as (select # as a):] $Q"), (Q, "with w# as materialized ($Q) select a from w#"),
        (Q, "with recursive w# as (select 1 as a union all select a + 1 as a from w# where a < $N) select a from w#"), (Q, "with recursive w# as ($Q union all select a + 1 as a from w# where a < 3) select a from w#"),
        (Q, "explain $Q"), (Q, "explain analyze $Q"), (Q, "explain format tree $Q"), (Q, "describe $Q"),
    ],
    "Query": [(Q, "($Q)"), (Q, "($Q order by a limit 1)")],
    "SetOperation": [(Q, "$Q union all $Q"), (Q, "$Q union $Q"), (Q, "$Q except $Q"), (Q, "$Q intersect $Q"), (Q, "$Q union by name $Q"), (Q, "$* union all [:select # as a:]")],
    "Values": [(Q, "values $*,[:(#):]"), (Q, "select column1 as a from (values $*,[:($K):]) g#")],
    "Insert": [(Q, "insert into logs $Q")], "Update": [(Q, "update logs set severity_number = $K")], "Delete": [(Q, "delete from logs where severity_number = $K")],
    "Merge": [(Q, "merge into logs using ($Q) g# on a = severity_number when matched then delete")],
    "Table": [(Q, "table logs")],
}

TABLE = {
    "Table": [(F, "logs cross join $F"), (F, "logs tablesample (10 percent) cross join $F")],
    "Derived": [(F, "(select a from $F) d#"), (F, "$F cross join lateral (select 1 as b#) d#")],
    "TableFunction": [(F, "table(generate_series(1, $K)) as t#(a)")],
    "Function": [(F, "generate_series(1, $N) as t#(a)"), (F, "range(0, $N, 1) as t#(a)"), (F, "$F cross join lateral flatten($L) x#")],
    "UNNEST": [(F, "unnest($*,[:[$K, #]:]) as t#(a)"), (F, "$F cross join unnest([1, $K]) as t#(b#)")],
    "JsonTable": [(F, "json_table($S, '$' columns (a int path '$')) t#")], "OpenJsonTable": [(F, "openjson($S) t#")],
    "NestedJoin": [(F, "($F)")],
    "Pivot": [(F, "$F pivot (sum(a) for a in (1, 2)) as p#")], "Unpivot": [(F, "$F unpivot (v# for n# in (a)) as p#")], "UnpivotExpr": [(F, "unpivot $E as v#")],
    "MatchRecognize": [(F, "$F match_recognize (order by a pattern (x+) define x as a > 0) as p#")],
    "XmlTable": [(F, "xmltable('/x' passing $S columns a int path 'a') t#")], "SemanticView": [(F, "semantic_view(logs dimensions a) t#")],
}

PIPE = {
    "Limit": [(Q, "$Q |> limit $N offset 0")], "Where": [(Q, "$Q |> where $B")], "OrderBy": [(Q, "$Q |> order by $E")], "Select": [(Q, "$Q |> select $E as a")],
    "Extend": [(Q, "$Q |> extend $E as x#")], "Set": [(Q, "$Q |> set a = $E")], "Drop": [(Q, "$Q |> extend a as x# |> drop x#")], "As": [(Q, "$Q |> as p#")],
    "Aggregate": [(Q, "$Q |> aggregate max(a) as a"), (Q, "$Q |> aggregate max(a) as b# group by a")], "TableSample": [(Q, "$Q |> tablesample system (10 percent)")],
    "Rename": [(Q, "$Q |> rename a as a")], "Union": [(Q, "$Q |> union all ($Q)")], "Intersect": [(Q, "$Q |> intersect distinct ($Q)")], "Except": [(Q, "$Q |> except distinct ($Q)")],
    "Call": [(Q, "$Q |> call f(1)")], "Pivot": [(Q, "$Q |> pivot (sum(a) for a in (1, 2))")], "Unpivot": [(Q, "$Q |> unpivot (v# for n# in (a))")], "Join": [(Q, "$Q |> as l# |> join $G g# on l#.a = g#.a |> select l#.a")],
}

JOIN = {
    "Join": "join", "Inner": "inner join", "Left": "left join", "LeftOuter": "left outer join", "Right": "right join", "RightOuter": "right outer join", "FullOuter": "full outer join",
    "CrossJoin": "cross join", "Semi": "semi join", "LeftSemi": "left semi join", "RightSemi": "right semi join", "Anti": "anti join", "LeftAnti": "left anti join", "RightAnti": "right anti join",
    "CrossApply": "cross apply", "OuterApply": "outer apply", "AsOf": "asof join", "StraightJoin": "straight_join", "ArrayJoin": "array join", "LeftArrayJoin": "left array join", "InnerArrayJoin": "inner array join",
}

SELECTITEM = {
    "UnnamedExpr": [(Q, "select a, $E is null from ($Q) g#")], "ExprWithAlias": [(Q, "select $*,[:a + # as a#:], a from ($Q) g#"), (Q, "select *, $E as a# from ($Q) g#")],
    "ExprWithAliases": [(Q, "select $E as (a, b) from ($Q) g#")], "QualifiedWildcard": [(Q, "select g#.* from ($Q) g#")],
    "Wildcard": [(Q, "select * from ($Q) g#"), (Q, "select * replace ($E as a) from ($Q) g#"), (Q, "select * exclude (b) from (select a, a as b from ($Q) h#) g#")],
}

TYPES = [(Y, "array<$Y>"), (Y, "$Y[]"), (Y, "struct<x $Y>"), (Y, "map<varchar, $Y>"), (Y, "nullable($Y)"), (Y, "tuple($Y, $Y)"), (Y, "union(x $Y)"), (Y, "decimal($N, $N)"), (Y, "varchar($N)"), (Y, "timestamp($N)"),
         (Z, "List($Z)"), (Z, "LargeList($Z)"), (Z, "FixedSizeList(2, $Z)"), (Z, "FixedSizeList($N, $Z)"), (Z, "Dictionary(Int32, $Z)"), (Z, "Struct($*,[:\"x#\": $Z:])"), (Z, "Map(\"e\": Struct(\"k\": non-null Utf8, \"v\": $Z), unsorted)"),
         (Z, "RunEndEncoded(\"r\": non-null Int32, \"v\": $Z)"), (Z, "Decimal128($N, $N)"), (Z, "FixedSizeBinary($N)")]

SEED = {E: "a", B: "b", S: "s", L: "l", T: "t", I: "i", R: "r", M: "m", Q: "select 1 as a", F: "(select 1 as a) f0", "G": "(select 1 as a)", Y: "bigint", Z: "Int64", "N": "1", "K": "1"}

# From a sort to another, where a form is put in a place of another sort than it gives.
GLUE = {
    (B, E): "cast({} as bigint)", (S, E): "length({})", (L, E): "{}[1]", (T, E): "extract(epoch from {})", (I, E): "case when {} is null then 0 else 1 end", (R, E): "{}['x']", (M, E): "cardinality({})",
    (E, B): "({}) = 1", (S, B): "({}) = 'a'", (L, B): "({}) is not null", (T, B): "({}) is not null", (I, B): "({}) is not null", (R, B): "({}) is not null", (M, B): "({}) is not null",
    (E, S): "cast({} as varchar)", (B, S): "cast({} as varchar)", (L, S): "array_to_string({}, ',')", (T, S): "cast({} as varchar)", (I, S): "cast({} as varchar)", (R, S): "cast({} is null as varchar)", (M, S): "cast(cardinality({}) as varchar)",
    (E, L): "[{}]", (B, L): "[cast({} as bigint)]", (S, L): "[length({})]", (T, L): "[extract(epoch from {})]", (I, L): "[case when {} is null then 0 else 1 end]", (R, L): "[{}['x']]", (M, L): "[cardinality({})]",
    (E, T): "to_timestamp({})", (B, T): "to_timestamp(cast({} as bigint))", (S, T): "to_timestamp(length({}))", (L, T): "to_timestamp({}[1])", (I, T): "t + {}", (R, T): "to_timestamp({}['x'])", (M, T): "to_timestamp(cardinality({}))",
    (E, R): "named_struct('x', {})", (B, R): "named_struct('x', cast({} as bigint))", (S, R): "named_struct('x', length({}))", (L, R): "named_struct('x', {}[1])", (T, R): "named_struct('x', extract(epoch from {}))", (I, R): "named_struct('x', {} is null)", (M, R): "named_struct('x', cardinality({}))",
    (E, I): "interval '1 day' * {}", (E, M): "map(['x'], [{}])", (S, M): "map(['x'], [{}])", (B, M): "map(['x'], [{}])", (L, M): "map(['x'], [{}])", (R, M): "map(['x'], [{}])", (T, M): "map(['x'], [{}])",
    (E, Q): "select {} as a", (B, Q): "select cast({} as bigint) as a", (S, Q): "select length({}) as a", (Q, E): "({})", (F, Q): "select a from {}", (Q, F): "({}) d#", (L, Q): "select {}[1] as a", (R, Q): "select {}['x'] as a", (T, Q): "select extract(epoch from {}) as a",
    (Q, B): "exists ({})", (Q, S): "cast(({}) as varchar)", (Q, L): "array({})", (F, E): "(select max(a) from {})", (E, F): "(select {} as a) d#",
}


# Functions that want one of their arguments written out, and Siglake's own over a stored column, where the index has its say.
WRITTEN = [
    (E, "date_part('day', $T)"), (T, "date_trunc('day', $T)"), (S, "encode($S, 'hex')"), (S, "decode(encode($S, 'hex'), 'hex')"), (E, "arrow_cast($E, 'Int64')"), (E, "arrow_try_cast($S, 'Int64')"), (R, "named_struct('x', $E, 'y', $E)"),
    (T, "timezone('UTC', $T)"), (E, "ntile($N) over (order by $E)"), (E, "nth_value($E, $N) over (order by a)"), (E, "with_metadata($E, 'k', 'v')"), (S, "string_agg($S, ',') over ()"), (S, "array_to_string($L, $S)"),
]
OWN = [f"{f}(s, $S)" for f in ("word_terms", "word_any", "word_prefix", "word_pattern", "word_phrase")] + ["m[$S] = $S", "s = $S", "s like $S", "s ilike $S", "s ~ $S", "s in ($*,[:$S || '#':])", "a in ($*,[:#:])", "a = $N", "a between $N and $N", "t >= to_timestamp($N)"]


def glue(have, want, text):
    have, want = {"K": E}.get(have, have), {"K": E}.get(want, want)
    if have == want:
        return text
    how = GLUE.get((have, want))
    if how is None:
        between = GLUE.get((have, E)), GLUE.get((E, want))
        if None in between:
            return None
        return between[1].format(between[0].format(text))
    return how.format(text)


class Form:
    def __init__(self, name, gives, text):
        self.name, self.gives, self.text = name, gives, text
        self.places = re.findall(r"\$([A-Z])", re.sub(r"\$\*.*?\[:(.*?):\]", r"\1", text))
        self.wide = "$*" in text

    def seed(self, sort):
        """What stands in a place: a column of the relation asked, or within a query or a relation what is made of its `a`."""
        if self.gives in (Q, F) and sort in "BSLTIRM":
            return glue(E, sort, "a")
        return SEED[sort]

    def once(self, times=2, **put):
        """The form with its places at what they start from."""
        return re.sub(r"\$([A-Z])", lambda m: put.get(m.group(1)) or self.seed(m.group(1)), self.opened(times)).replace("#", "1")

    def opened(self, times=2):
        """The text with what repeats said `times` times."""
        def repeat(m):
            between = {",": ", "}.get(m.group(1), m.group(1))
            return between.join(m.group(2).replace("#", str(i)) for i in range(1, times + 1))
        return re.sub(r"\$\*(.*?)\[:(.*?):\]", repeat, self.text)


def operators(words):
    out = []
    for name, word in words["BinaryOperator"].items():
        for gives, hole in ((E, E), (B, E), (B, B), (S, S), (B, S), (L, L), (B, L), (T, I)):
            out.append((f"BinaryOp {name} {hole}{gives}", gives, f"${hole} {word} ${hole}" if gives != T else f"$T {word} $I"))
    out += [(f"BinaryOp Custom {n}", E, t) for n, t in (("operator()", "$E operator(+) $E"),)]
    for name, word in words["UnaryOperator"].items():
        for sort in (E, B, S):
            out.append((f"UnaryOp {name} {sort}", sort, f"${sort}{word}" if "Postfix" in name else f"{word} ${sort}"))
    return out


def joins():
    out = []
    for name, word in JOIN.items():
        if "Array" in name:
            out.append((f"Join {name}", F, f"$F {word} $L as v#"))
        elif "Cross" in name or "Apply" in name:
            out.append((f"Join {name}", F, f"$F {word} $G u#"))
        elif name == "AsOf":
            out.append((f"Join {name}", F, f"$F {word} $G u# match_condition (f0.a >= u#.a) on f0.a = u#.a"))
        else:
            out.append((f"Join {name} on", F, f"$F {word} $G u# on u#.a = 1"))
            out.append((f"Join {name} using", F, f"$F {word} $G u# using (a)"))
            out.append((f"Join {name} natural", F, f"$F natural {word} $G u#"))
    return out


def functions(listed):
    """Each function, with an argument of each kind its signature shows; where it shows none, by numbers of arguments and sorts, for the build to say which it takes."""
    sort = {"Int": E, "UIn": E, "Flo": E, "Dec": E, "Utf": S, "Lar": S, "Boo": B, "Lis": L, "Fix": L, "Tim": T, "Dat": T, "Int64": E, "Interval": I, "Dur": I, "Str": R, "Map": M, "Bin": S, "Null": E}
    out = []
    for f in listed:
        if f["kind"] == "table":
            continue
        takes = {tuple(sort.get(t, sort.get(t[:8], sort.get(t[:3], E))) for t in args) for args in f["takes"]}
        guessed = not takes
        if guessed:
            one = (E, S, L, T, R, M, B)
            takes = {()} | {(x,) for x in one} | {(x, y) for x in (E, S, L, T, M) for y in (E, S, L)} | {(x, y, z) for x in (E, S, L) for y in (E, S, L) for z in (E, S)} | {(S, S, S, S), (L, E, E, E)}
        for args in sorted(takes):
            inside = ", ".join(f"${x}" for x in args)
            text = f"{f['name']}({inside})"
            name = f"{f['kind']} {f['name']}({''.join(args)})"
            if f["kind"] == "aggregate":
                out.append((name + " over", None, f"{text} over ()"))
                out.append((name + " grouped", Q, f"select {text} as a from ($Q) g#"))
            else:
                out.append((name, None, text + (" over (order by a)" if f["kind"] == "window" else "")))
    return out


def everything(sources):
    """Every form there is, and the parser's variants that are none, by name."""
    out, none = [], []
    for title, table in (("Expr", EXPR), ("SetExpr", SETEXPR), ("TableFactor", TABLE), ("PipeOperator", PIPE), ("SelectItem", SELECTITEM)):
        for variant, entries in table.items():
            if entries is None:
                none.append(f"{title} {variant}")
            for i, (gives, text) in enumerate(entries or []):
                out.append(Form(f"{title} {variant} {i + 1}", gives, text))
    out += [Form(*x) for x in operators(sources["words"]) + joins() + functions(sources["functions"])]
    out += [Form(f"type {i + 1} {text}", gives, text) for i, (gives, text) in enumerate(TYPES)]
    for name, word in sources["words"]["DataType"].items():
        out += [Form(f"DataType {name} of a number", E, f"cast(cast($E as {word}) as bigint)"), Form(f"DataType {name} of a text", S, f"cast(cast($S as {word}) as varchar)")]
    out += [Form(f"written {text.split('(')[0]}", gives, text) for gives, text in WRITTEN]
    out += [Form(f"own {i + 1} {text}", B, text) for i, text in enumerate(OWN)]
    return out, none


def check(sources):
    """Every variant the parser has is named here, and none that it has not."""
    wrong = []
    for title, table in (("Expr", EXPR), ("SetExpr", SETEXPR), ("TableFactor", TABLE), ("PipeOperator", PIPE), ("JoinOperator", JOIN), ("SelectItem", SELECTITEM)):
        has = set(sources["syntax"][title])
        wrong += [f"{title} {v}: no form" for v in sorted(has - set(table))] + [f"{title} {v}: the parser has none" for v in sorted(set(table) - has)]
    if wrong:
        raise SystemExit("the forms are not the parser's:\n  " + "\n  ".join(wrong))


def load():
    with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "sources.json")) as f:
        sources = json.load(f)
    check(sources)
    return sources
