"""为 Binance 合约的 OpenAPI 规范生成一份可读索引。

yaml 本身可以 grep，但 600KB 一坨看不出有哪些接口。这个脚本只产出
INDEX.md：每个端点一行（方法 + 路径 + 摘要），指明在哪个 yaml 里。

用法：python index_openapi.py <目录>
"""
import os
import sys

import yaml

METHODS = ("get", "post", "put", "delete", "patch")


def main(root):
    out = ["# Binance 合约 API 索引", "",
           "由各 `*.yaml`（官方 OpenAPI 规范）生成。查字段细节直接 grep 对应的 yaml。", ""]
    total = 0

    for name in sorted(f for f in os.listdir(root) if f.endswith(".yaml")):
        with open(os.path.join(root, name), encoding="utf-8") as fh:
            spec = yaml.safe_load(fh)

        title = spec.get("info", {}).get("title", name)
        paths = spec.get("paths", {}) or {}
        out.append(f"## {title}")
        out.append(f"`{name}` — {len(paths)} 个端点")
        out.append("")
        out.append("| 方法 | 路径 | 摘要 |")
        out.append("|---|---|---|")

        for path, item in paths.items():
            for method in METHODS:
                op = (item or {}).get(method)
                if not op:
                    continue
                summary = (op.get("summary") or "").replace("|", "\\|").strip()
                out.append(f"| {method.upper()} | `{path}` | {summary} |")
                total += 1
        out.append("")

    out.insert(3, f"共 {total} 个端点。")
    with open(os.path.join(root, "INDEX.md"), "w", encoding="utf-8") as fh:
        fh.write("\n".join(out))
    print(f"endpoints={total}")


if __name__ == "__main__":
    main(sys.argv[1])
