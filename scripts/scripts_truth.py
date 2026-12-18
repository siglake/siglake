#!/usr/bin/env python3
"""Questions about words that are not ASCII, with their answers counted from
the documents before any system saw them.

    scripts_truth.py <directory of the corpus's NDJSON files> <out dir>

The corpus is the one scripts/gen_scripts_corpus.py writes. Each question
asks which rows hold words, by one of the five text functions, and the
answer is counted here from each document's message by code that shares
none with siglake: a word is a run of letters and digits as Unicode's own
tables have them, lowercased a character at a time (scripts/any_script.py).

queries.json  the questions, for scripts/hippo_bench.py (ids S01 on)
truth.json    their answers: a count of rows, or a count for each service
"""
import collections
import glob
import json
import multiprocessing
import os
import re
import sys

import any_script

# id, the function, what it is asked for, what it is about, and whether the
# rows are counted by service.
QUESTIONS = [
    ("S01", "word_terms", "запрос", "a Russian word", False),
    ("S02", "word_terms", "ЗАПРОС завершён", "two Russian words, one in capitals", False),
    ("S03", "word_any", "ошибка fehlgeschlagen échec 失败 실패 विफल فشل", "any of seven words of seven languages, one of which is only ever part of a longer word", False),
    ("S04", "word_prefix", "пользовател", "the beginning of a Russian word in two of its forms", False),
    ("S05", "word_pattern", "*ён", "words that end in two Cyrillic letters", False),
    ("S06", "word_pattern", "узел?", "a Cyrillic word and one more character", False),
    ("S07", "word_pattern", "узел??", "a Cyrillic word and two more characters", False),
    ("S08", "word_phrase", "к базе данных", "three Russian words in a row", False),
    ("S09", "word_terms", "数据库连接失败", "a run of Chinese, which is one word", False),
    ("S10", "word_prefix", "数据库", "the beginning of that run", False),
    ("S11", "word_terms", "请求 已完成", "two runs of Chinese", False),
    ("S12", "word_pattern", "节点*", "two Chinese characters and whatever follows", False),
    ("S13", "word_terms", "リクエスト", "a Japanese word in katakana", False),
    ("S14", "word_phrase", "が完了しました 所要時間", "two runs of Japanese in a row", False),
    ("S15", "word_pattern", "*しました", "runs of Japanese by their ending", False),
    ("S16", "word_terms", "사용자", "a Korean word", False),
    ("S17", "word_terms", "الطلب", "an Arabic word", False),
    ("S18", "word_terms", "٣", "a digit as Arabic writes it", False),
    ("S19", "word_terms", "अनुरोध", "a Hindi word with vowel signs", False),
    ("S20", "word_terms", "कनेक्शन", "a Hindi word a virama parts in two", False),
    ("S21", "word_terms", "µs", "a unit that is only ever the end of a word", False),
    ("S22", "word_pattern", "*µs", "words that end in that unit", False),
    ("S23", "word_terms", "İstek", "a Turkish word whose capital lowercases to two characters", False),
    ("S24", "word_terms", "işik", "a Turkish word written in capitals", False),
    ("S25", "word_terms", "Σφαλμα", "a Greek word written in capitals", False),
    ("S26", "word_terms", "χρήστη", "a Greek word with an accent", False),
    ("S27", "word_prefix", "GRÖ", "the beginning of a German word, asked in capitals", False),
    ("S28", "word_terms", "ms", "an ASCII word among words of other scripts", False),
    ("S29", "word_terms", "résumé", "a French word beside an underscore", False),
    ("S30", "word_phrase", "base de données", "three French words in a row", False),
    ("S31", "word_terms", "пользователем мария", "a Russian word and a name", False),
    ("S32", "word_terms", "ошибка", "a Russian word, by service", True),
    ("S33", "word_any", "请求 リクエスト 요청", "any of three words of three languages, by service", True),
    ("S34", "word_terms", "王伟", "a Chinese name", False),
    ("S35", "word_prefix", "yêu", "the beginning of a Vietnamese word", False),
    ("S36", "word_terms", "người dùng nguyễn", "three Vietnamese words", False),
    ("S37", "word_terms", "łukasz", "a Polish name", False),
    ("S38", None, None, "every row", False),
    ("S39", "word_pattern", "*失败*", "two Chinese characters wherever they stand in a run", False),
]


def lowered(text):
    return "".join(c.lower() for c in text)


def asks(function, argument):
    """What says whether a document's words, in order, answer the question."""
    if function is None:
        return lambda words, held: True
    if function in ("word_terms", "word_any", "word_phrase"):
        wanted = any_script.words(argument)
        assert wanted, argument
        if function == "word_terms":
            return lambda words, held: all(word in held for word in wanted)
        if function == "word_any":
            return lambda words, held: any(word in held for word in wanted)
        n = len(wanted)
        return lambda words, held: wanted[0] in held and any(words[i:i + n] == wanted for i in range(len(words) - n + 1))
    if function == "word_prefix":
        prefix = lowered(argument)
        return lambda words, held: any(word.startswith(prefix) for word in held)
    assert function == "word_pattern", function
    # `?` is one character and `*` any number of them.
    pattern = re.compile("".join(".*" if c == "*" else "." if c == "?" else re.escape(c) for c in lowered(argument)), re.DOTALL)
    return lambda words, held: any(pattern.fullmatch(word) for word in held)


def count_file(path):
    tests = [(q[0], asks(q[1], q[2]), q[4]) for q in QUESTIONS]
    counts = {q[0]: collections.Counter() for q in QUESTIONS}
    documents = 0
    with open(path, encoding="utf-8") as f:
        for line in f:
            document = json.loads(line)
            words = any_script.words(document["message"])
            held = set(words)
            documents += 1
            for qid, test, by_service in tests:
                if test(words, held):
                    counts[qid][document["service"] if by_service else ""] += 1
    return documents, counts


def main():
    source, out = sys.argv[1], sys.argv[2]
    files = sorted(glob.glob(os.path.join(source, "*.ndjson")))
    assert files, f"no NDJSON files in {source}"
    with multiprocessing.Pool(min(len(files), os.cpu_count() or 1)) as pool:
        done = pool.map(count_file, files)
    documents = sum(d[0] for d in done)
    queries, truth = [], []
    for qid, function, argument, about, by_service in QUESTIONS:
        counts = collections.Counter()
        for _, per_file in done:
            counts.update(per_file[qid])
        where = "" if function is None else f" WHERE {function}(body, '{argument}')"
        if by_service:
            sql = f"SELECT service_name, count(*) FROM hippo{where} GROUP BY service_name"
            rows = [[service, n] for service, n in sorted(counts.items())]
        else:
            sql = f"SELECT count(*) FROM hippo{where}"
            rows = [[counts[""]]]
        queries.append({"id": qid, "family": "by service" if by_service else "count", "description": about, "sql": sql})
        truth.append({"id": qid, "kind": "rows", "ordered": False, "rows": rows, "from": "the documents, by scripts/scripts_truth.py"})
    os.makedirs(out, exist_ok=True)
    json.dump(queries, open(os.path.join(out, "queries.json"), "w"), indent=1, ensure_ascii=False)
    json.dump(truth, open(os.path.join(out, "truth.json"), "w"), indent=1, ensure_ascii=False)
    print(json.dumps({"documents": documents, "questions": len(queries), "counts": {t["id"]: (t["rows"][0][0] if len(t["rows"]) == 1 and len(t["rows"][0]) == 1 else sum(r[1] for r in t["rows"])) for t in truth}}, ensure_ascii=False))


if __name__ == "__main__":
    main()
