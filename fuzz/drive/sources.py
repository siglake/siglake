"""Where the forms come from: the syntax tree of the SQL parser this build uses, the functions of its query engine, and the protocol's own
definitions of a request. Printed as JSON and kept in `sources.json`, so that a new form in a new version is seen as a line that changed.

    python3 sources.py <functions.json, as the `functions` program prints it> > sources.json"""
import glob
import json
import os
import re
import sys

HERE = os.path.dirname(os.path.abspath(__file__))
SYNTAX = {"mod.rs": ["Expr"], "query.rs": ["SetExpr", "TableFactor", "PipeOperator", "JoinOperator", "SelectItem"], "operator.rs": ["BinaryOperator", "UnaryOperator"], "data_type.rs": ["DataType"]}


def crate(name):
    with open(f"{HERE}/../../query/Cargo.lock") as f:
        version = re.search(rf'name = "{name}"\nversion = "([^"]+)"', f.read())
    if version is None:
        with open(f"{HERE}/../../Cargo.lock") as f:
            version = re.search(rf'name = "{name}"\nversion = "([^"]+)"', f.read())
    return version.group(1), glob.glob(os.path.expanduser(f"~/.cargo/registry/src/*/{name}-{version.group(1)}"))[0]


def variants(text, name):
    body = re.search(r"pub enum " + name + r"\s*\{\n(.*?)\n\}", re.sub(r"//[^\n]*", "", text), re.S).group(1)
    return re.findall(r"^    ([A-Z]\w*)", body, re.M)


def words(text, name):
    """What each operator is written as, from how it is printed."""
    body = re.search(r"impl fmt::Display for " + name + r" \{\n(.*?)\n\}", text, re.S).group(1)
    return dict(re.findall(name + r'::(\w+) => (?:f\.write_str\()?"([^"]+)"', body))


def types(text):
    """The first words each type is printed as."""
    body = re.search(r"impl fmt::Display for DataType \{\n(.*?)\n\}", text, re.S).group(1)
    out = {}
    for part in re.split(r"\n            (?=DataType::)", body)[1:]:
        said = re.search(r'\(\s*f,\s*"([^"{(<]+)', part)
        if said:
            out[re.match(r"DataType::(\w+)", part).group(1)] = said.group(1).strip()
    return out


def messages(path):
    out = {}
    for file in sorted(glob.glob(f"{path}/src/proto/opentelemetry-proto/opentelemetry/proto/*/v1/*.proto") + glob.glob(f"{path}/src/proto/opentelemetry-proto/opentelemetry/proto/collector/*/v1/*.proto")):
        with open(file) as f:
            text = re.sub(r"//[^\n]*|/\*.*?\*/", "", f.read(), flags=re.S)
        at = 0
        while True:
            m = re.compile(r"\bmessage (\w+) \{").search(text, at)
            if not m:
                break
            depth, i = 1, m.end()
            while depth:
                depth += {"{": 1, "}": -1}.get(text[i], 0)
                i += 1
            own = re.sub(r"\b(message|enum) \w+ \{[^{}]*\}", "", text[m.end():i - 1])
            fields = [{"name": n, "number": int(k), "type": t.split(".")[-1], "repeated": r.strip() == "repeated"} for r, t, n, k in re.findall(r"(?:^|[;{}\n])\s*(repeated |optional )?([\w.]+) (\w+) = (\d+)", own) if t not in ("reserved", "option")]
            out[m.group(1)] = fields
            at = m.end()
    return out


def main():
    version, path = crate("sqlparser")
    out = {"sqlparser": version, "syntax": {}, "words": {}}
    for file, names in SYNTAX.items():
        with open(f"{path}/src/ast/{file}") as f:
            text = f.read()
        for name in names:
            out["syntax"][name] = variants(text, name)
        if file == "operator.rs":
            out["words"].update({name: words(text, name) for name in names})
        if file == "data_type.rs":
            out["words"]["DataType"] = types(text)
    out["opentelemetry-proto"], path = crate("opentelemetry-proto")
    out["messages"] = messages(path)
    out["datafusion"], _ = crate("datafusion")
    with open(sys.argv[1]) as f:
        out["functions"] = json.load(f)
    json.dump(out, sys.stdout, indent=0, sort_keys=True)
    print()


if __name__ == "__main__":
    main()
