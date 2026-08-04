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

## 合约 `futures/`

- 来源：官方 **OpenAPI 3.0.2 规范**，币安文档站自己就是拿它渲染的
- 抓取日期：2026-08-05
- 覆盖：226 个端点，含中文描述（`x-description-cn`）

| 文件 | 内容 | 端点数 |
|---|---|---|
| `usdm-rest-api.yaml` | USD-M REST（`/fapi/*`，**最常用**） | 83 |
| `usdm-ws-api.yaml` / `usdm-ws-streams.yaml` | USD-M WebSocket 下单接口 / 行情流 | 18 / 20 |
| `coinm-rest-api.yaml` | 币本位 REST（`/dapi/*`） | 56 |
| `coinm-ws-api.yaml` / `coinm-ws-streams.yaml` | 币本位 WebSocket | 10 / 19 |

`INDEX.md` 列出全部端点（方法 + 路径 + 摘要），由 `index_openapi.py` 从 yaml 生成。字段细节直接
grep yaml，例如：

```bash
grep -n -A6 "name: newClientOrderId" docs/api/futures/usdm-rest-api.yaml
```

**合约的行为不要照现货推断**，已确认一处差异：

| | `newClientOrderId` 字符集 |
|---|---|
| 现货 | `^[a-zA-Z0-9-_]{1,36}$`（实测，错误信息原文给出） |
| 合约 | `^[\.A-Z\:/a-z0-9_-]{1,36}$`（规范原文，多出 `.` `:` `/`） |

唯一性语义两边一致：**只在挂单之间要求唯一**（"a unique id among open orders"）。

### 怎么刷新合约

规范文件**挡 curl 也挡页面内 fetch（都返回 202），只有浏览器导航拿得到**——它是下载而非渲染。
用 stream 的 ext-cdp 驱动真实浏览器逐个下载，URL 规律是：

```
https://developers.binance.com/en/docs/catalog/<product>/api/<type>/1.0.0/schema.yaml
  <product> = core-trading-derivatives-trading-usd-s-m-futures
            | core-trading-derivatives-trading-coin-m-futures
  <type>    = rest-api | ws-api | ws-streams
```

下载落在 Windows 的 `Downloads/schema.yaml`，逐个改名搬走。全部产品线（现货、期权、杠杆、组合
保证金……）都按这个规律取，`/en/docs/catalog` 页面列着全部 36 个 product slug。

搬完重建索引：

```bash
conda run -n qlib python docs/api/futures/index_openapi.py docs/api/futures
```

## 怎么刷新（现货）

```bash
git clone --depth 1 https://github.com/binance/binance-spot-api-docs /tmp/bspot
cp /tmp/bspot/{rest-api,web-socket-api,web-socket-streams,user-data-stream,filters,errors,enums}.md docs/api/spot/
```

上游同时提供 `*_CN.md` 中文版，未镜像——中英不同步时以英文版为准。
