"""查询官方公开产学研合作条目；所有关键词均需命中。"""
def search(records, query, limit=10):
    if not isinstance(query, str) or not query.strip():
        raise ValueError('请输入非空关键词')
    if not isinstance(limit, int) or isinstance(limit, bool) or limit < 1:
        raise ValueError('limit 必须是正整数')
    tokens = query.casefold().split()
    found, seen = [], set()
    for record in records:
        key = record['title'].strip()
        if key in seen or not all(t in key.casefold() for t in tokens):
            continue
        seen.add(key)
        found.append(dict(record))
        if len(found) == limit:
            break
    return found
