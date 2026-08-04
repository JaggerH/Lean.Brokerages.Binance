# Binance API 官方文档（本地副本）

**这是 vendor 文档的镜像，不是本项目的文档。别在这里改内容——改了下次刷新就没了。**

## 现货 `spot/`

- 来源：<https://github.com/binance/binance-spot-api-docs>（官方仓库，本身就是 markdown）
- 抓取日期：2026-08-04
- 覆盖：全量

| 文件 | 内容 |
|---|---|
| `rest-api.md` | REST 全量（下单/查单/成交/账户，**最常用**） |
| `web-socket-api.md` / `web-socket-streams.md` | WS 接口与行情流 |
| `user-data-stream.md` | 账户与订单推送 |
| `errors.md` | 错误码 |
| `filters.md` / `enums.md` | 交易规则过滤器、枚举值 |

## 合约

**尚未镜像。** 币安已把合约文档搬到 <https://developers.binance.com>，该站对 curl 返回 202 空响应（反爬），且无 sitemap，没有对应的官方 markdown 仓库。抓取方式待定，见 Lean 仓库 `docs/TODO.md`。

在补齐之前，合约的接口行为**不要**照现货文档推断——两者确有差异，已知一例：

| | `newClientOrderId` 字符集 |
|---|---|
| 现货 | `^[a-zA-Z0-9-_]{1,36}$`（实测，错误信息原文给出） |
| USD-M 合约 | `^[\.A-Z\:/a-z0-9_-]{1,36}$`（官方文档，多出 `.` `:` `/`） |

## 怎么刷新（现货）

```bash
git clone --depth 1 https://github.com/binance/binance-spot-api-docs /tmp/bspot
cp /tmp/bspot/{rest-api,web-socket-api,web-socket-streams,user-data-stream,filters,errors,enums}.md docs/api/spot/
```

上游同时提供 `*_CN.md` 中文版，未镜像——中英不同步时以英文版为准。
