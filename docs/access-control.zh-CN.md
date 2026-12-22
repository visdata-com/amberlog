# 访问控制与单点登录

[English](access-control.md)

> 适用于 Amberlog 0.2.0。

本文写给运维 Amberlog 的人：怎样发放权限受限的令牌，怎样经 OIDC 让人用企业账号登录检索界面，以及 Amberlog 的授权管到哪里为止。

从 0.1.0 升级、什么都不改时，`auth.token` 照旧可用：它是管理员的令牌。本文的内容都是可选的。

配置项见 [配置项参考](configuration.zh-CN.md)，HTTP 接口见 [API 参考](api.zh-CN.md)。

## 1. 怎样判定一个请求

### 1.1 三种凭据

`auth.enabled` 为 true（默认）时，`/api/`、`/metrics` 与 `/iceberg/` 下的请求要在请求头 `Authorization: Bearer <令牌>` 里带一种有效凭据：

| 凭据 | 从哪里来 | 能做什么 |
|---|---|---|
| `auth.token` | Amberlog 的配置 | 全部的事：它是管理员 |
| 服务令牌 | 由 `amberlog token new` 生成，哈希登记在授权文件里（第 2 节） | 授权文件里它的条目所授予的 |
| 身份平台令牌 | OIDC 身份平台签发的 JWT 访问令牌 | 授权文件对令牌里的组、用户或客户端所授予的（第 3 节） |

- 身份只取自凭据。`X-Forwarded-User` 一类请求头不起作用。
- 认证失败多次也不锁定凭据。要按来源地址限制次数，用反向代理。

### 1.2 六种角色

| 角色 | 标识 | 能做什么 |
|---|---|---|
| 写入者 | `writer` | 写入范围内的数据集（`_json`、`_sent`） |
| 查询者 | `querier` | 检索范围内的数据集（`_search`）、列出它们的字段（`_fields`）；在系统表里看到这些数据集的行；经 Iceberg 目录找到它们的表 |
| 目录读者 | `catalog_reader` | 只能经 Iceberg 目录找到范围内的表 |
| 治理查看者 | `governance_viewer` | 在 `_ledger`、`_reconciliation`、`_alert_evaluations` 里看到范围内数据集的行。不能检索数据集本身，查 `_field_profile` 得到空结果 |
| 指标读者 | `metrics_reader` | 读 `/metrics`，含全部数据集的序列 |
| 管理员 | `admin` | 以上全部，范围为全部数据集 |

- 一个凭据可以有几个授予，权限是它们的总和。
- 角色只有这六种，不能自定义。
- `GET /api/version` 有任一角色就能访问。`/healthz`、`/readyz` 与界面页面不要求凭据。
- 告警规则以系统身份评估，不受授权文件影响。

### 1.3 范围：哪些数据集

授予的范围是数据集名的列表，每一项取三种写法之一：

| 写法 | 例子 | 匹配 |
|---|---|---|
| 精确名 | `app` | 只匹配数据集 `app` |
| 前缀 | `app_*` | 名字以 `app_` 开头的数据集，如 `app_web`；不匹配 `app`，也不匹配 `apple` |
| 全部 | `*` | 全部数据集 |

### 1.4 拒绝时的应答

| 情形 | 应答 |
|---|---|
| 没带凭据，或凭据不对、已过期 | HTTP 401，`reason` 为 `unauthorized` |
| 没有这个端点所需的角色 | HTTP 403，`reason` 为 `forbidden` |
| 写入的数据集不在写入范围内 | HTTP 403，`reason` 为 `forbidden`，不论数据集是否存在 |
| 检索、列字段或经目录取表的数据集不在范围内 | 与数据集不存在时的应答相同：400 `stream_not_found`，目录里为 404。所以不能借此试探有哪些数据集 |

系统表里，凭据看不到的行直接略去，不报错。`_alert_evaluations` 中，查系统表的规则的行、内置规则 `missed_collection` 的行，以及 0.1.0 写下的行，只对范围为全部数据集的凭据出现。

被拒的请求不留下任何东西：不创建数据集，不写记录，不写计数。

## 2. 服务令牌与授权文件

### 2.1 生成令牌

```sh
amberlog token new
```

命令输出两行：令牌，和它的哈希。例子（每次运行的值都不同）：

```text
amb_0000000000000000000000000000000000000000000
sha256:3cf66a6e325a0ec362c861402f40ffd62de2cdd30330cc488c29e00d72427fa5
```

1. 把第一行写进使用这个令牌的程序的配置。
2. 把第二行写进授权文件。
3. 清掉终端里的输出。

Amberlog 不保存令牌本身。丢了就重新生成。这个命令不需要配置，也不联网，可以在任何一台机器上运行。只有它生成的令牌才能登记：自己想的口令，把哈希写进文件也无效。

### 2.2 写授权文件

授权文件是 TOML。例子，`/etc/amberlog/authz.toml`（哈希换成自己的）：

```toml
format_version = 1

# 运维人员：替代 auth.token
[[tokens]]
name = "ops-admin"
hashes = ["sha256:3cf66a6e325a0ec362c861402f40ffd62de2cdd30330cc488c29e00d72427fa5"]
grants = [{ role = "admin" }]

# 采集器：只能写 app_ 开头的数据集，只能用这两个来源标识
[[tokens]]
name = "collector-web"
hashes = ["sha256:9233283d259946b885f281cc90057e130a3e5e0cb99cdd4f03d9db3ad93489b3"]
grants = [{ role = "writer", streams = ["app_*"] }]
sources = ["web-01", "web-02"]

# Prometheus：只能读 /metrics
[[tokens]]
name = "prometheus"
hashes = ["sha256:d2d68579dc1dd4ad71dc05d1fe3508e21afa28bc5eaeafb44aecbaea632520f9"]
grants = [{ role = "metrics_reader" }]

# 外部引擎：只能找到 app_ 开头的表，到 expires_at 所写的时刻为止
[[tokens]]
name = "spark-etl"
hashes = ["sha256:6c21d61b69b915800368c0832091bc528be66ad28f3604886e1337bac6df4eb7"]
grants = [{ role = "catalog_reader", streams = ["app_*"] }]
expires_at = "2027-06-30T00:00:00+08:00"
```

`[[tokens]]` 条目的键：

| 键 | 必填 | 说明 |
|---|---|---|
| `name` | 是 | 条目名，匹配 `^[a-z0-9][a-z0-9_-]{0,63}$`，各条目不同。日志里写作 `token:<name>` |
| `hashes` | 是 | 一条或几条 `amberlog token new` 输出的哈希。同一条哈希在文件里只能出现一次 |
| `grants` | 是 | 一个或几个授予。每个含 `role`；`writer`、`querier`、`catalog_reader`、`governance_viewer` 还要有 `streams`（范围）。`admin` 与 `metrics_reader` 不能写 `streams` |
| `expires_at` | 否 | 到期时刻，带引号的 RFC 3339 字符串，要带时区偏移 |
| `sources` | 否 | 这个令牌可以用的来源标识。写了以后，每个 `_json` 请求都要带 `X-Amberlog-Source`、取值在其中，`_sent` 请求每个元素的 `source` 也要在其中，否则回 403 |

顶层只能有 `format_version`（恒为 `1`）、`tokens` 与 `idp_grants`（第 3.3 节）。有一处错误，整个文件就无效，多一个不认识的键或角色也算。

### 2.3 启用

1. 让授权文件只有运行 Amberlog 的用户读得到。
2. 在 Amberlog 的配置里写上路径：

   ```toml
   [auth]
   authz_file = "/etc/amberlog/authz.toml"
   ```

3. 重启 Amberlog。文件无效时，它以退出码 2 退出，并在 stderr 指出这个文件。
4. 用每个令牌各发一个请求，确认它能做该做的事。

文件里有了试过可用的 `admin` 条目以后，把 `auth.token` 从配置里去掉。`auth.token` 与 `auth.authz_file` 至少要配一个。

### 2.4 运行中修改

Amberlog 每 60 秒重读一次授权文件。有效的改动在 70 秒内对新请求生效，不需要重启。

新内容无效或文件不见了时，Amberlog 沿用最近一次有效的内容，输出一条 `authz_reload_failed` 日志事件，并在每次读取时把 `amberlog_authz_reload_failures_total` 加 1。

要一次换掉整个文件，免得 Amberlog 读到写了一半的内容：先在同一目录写临时文件，再用 `mv` 改名覆盖。

**不中断地更换令牌：**

1. 生成新令牌。
2. 把新哈希加进同一条目的 `hashes`，保留旧哈希，替换文件。
3. 等 70 秒。这时新旧令牌都可用。
4. 把程序换成新令牌，确认可用。
5. 删去旧哈希，再替换一次文件。

**吊销令牌**：删去它的哈希，或删去整个条目。至多 70 秒以后，用它的请求回 401。吊销 `auth.token` 要改配置并重启。

### 2.5 哪个程序用哪个角色

| 程序 | 角色 | 说明 |
|---|---|---|
| 采集器（Vector、Fluent Bit） | `writer` | 每个或每组采集器一个令牌。写了 `sources`，采集器就不能冒用别的来源标识 |
| Prometheus | `metrics_reader` | 指标里有全部数据集的名字，这个令牌只给监控系统 |
| 经目录找表的外部引擎 | `catalog_reader` | 另外还要对象存储的凭据（第 4 节） |
| 做检索的脚本或报表 | `querier` | |
| 只看台账与对账的审计人员 | `governance_viewer` | |

只读目录进程（`amberlog catalog`）读它自己的 `auth.authz_file`。同一个令牌在两个进程上可以有不同的授予。

## 3. OIDC 单点登录

Amberlog 验证身份平台签发的访问令牌，把令牌里的组映射到角色。再配上客户端，就可以在检索界面登录。Amberlog 没有本地账号，也没有单点登出。SAML 2.0 与 LDAP 经身份代理（如 Keycloak、Dex）转成 OIDC 接入。

### 3.1 身份平台要满足的条件

- 经 HTTPS 提供 `<issuer>/.well-known/openid-configuration`。其中的 `issuer` 要与 `auth.oidc.issuer` 逐字相同，`jwks_uri` 与 `token_endpoint` 也要是 `https://`。
- 访问令牌是 JWT，签名算法为 `RS256`、`RS384`、`RS512`、`PS256`、`PS384`、`PS512`、`ES256`、`ES384` 之一。
- 令牌里有：含 `auth.oidc.audience` 的 `aud`；`exp`；主体（默认 `sub`）；字符串数组形式的组（默认 `groups`）。

Amberlog 要能直接连到身份平台。这条连接不使用代理环境变量（`HTTPS_PROXY` 等）。

**令牌的有效期要短，5～15 分钟。** Amberlog 不向身份平台询问令牌是否已吊销。在身份平台停用一个人以后，他手上的令牌过期之前仍能访问。

### 3.2 配置项

```toml
[auth]
authz_file = "/etc/amberlog/authz.toml"

[auth.oidc]
issuer = "https://keycloak.example.com/realms/acme"
audience = "amberlog"
# 要在检索界面登录时：
client_id = "amberlog-ui"
```

客户端密钥用环境变量 `AMBERLOG_AUTH__OIDC__CLIENT_SECRET` 给，或以 `client_secret` 写进只有运行 Amberlog 的用户读得到的配置文件。全部配置项见 [配置项参考](configuration.zh-CN.md#auth)，只在启动时读取。

### 3.3 把组映射到角色

在授权文件里加 `[[idp_grants]]` 条目。每个条目有 `grants`，以及 `group`、`subject`、`client_id` 三者中的恰好一个：

```toml
# sec 组的人可以检索 audit_ 开头的数据集
[[idp_grants]]
group = "sec"
grants = [{ role = "querier", streams = ["audit_*"] }]

# 一个人，按令牌里的主体
[[idp_grants]]
subject = "f3a1c2d4-0000-4000-8000-000000000001"
grants = [{ role = "governance_viewer", streams = ["*"] }]

# 以客户端凭据流程取得令牌的程序
[[idp_grants]]
client_id = "batch-loader"
grants = [{ role = "writer", streams = ["app_*"] }]
```

- 一个人得到全部匹配条目的授予。
- 令牌有效、却没有匹配的条目时，这个人算已登录，但处处得到 403。
- `client_id` 与令牌的 `client_id` 声明比较；没有这个声明时，与 `azp` 比较。

### 3.4 在检索界面登录

配了 `issuer`、`client_id` 与 `client_secret` 以后，界面在口令框旁显示「登录」。在身份平台一侧：

1. 建一个机密客户端，启用授权码流程。它要接受 HTTP Basic 方式的客户端认证（`client_secret_basic`）。
2. 登记回调地址 `https://<浏览器里 Amberlog 的地址>/ui/callback`。前面有反向代理时，写代理对外的地址。
3. 确认给这个客户端签发的访问令牌满足第 3.1 节。

访问令牌只留在当前标签页里，不用 Cookie。过期后，界面自动重新登录。口令框仍然可用，也可以填服务令牌。

前面有反向代理时，把 Amberlog 放在根路径上，不要放在 `/amberlog/` 这样的子路径下。放在子路径下不能登录。

### 3.5 例子：Keycloak

下面的步骤用 0.2.0 发布前的构建实测过：登录、组映射、过期后重新登录、由脚本查询。

1. 在领域 `acme` 里建客户端 `amberlog-ui`，打开客户端认证与标准流程。
2. 把 `https://amberlog.example.com/ui/callback` 加进有效的重定向地址。
3. 在这个客户端的专用作用域上加受众映射器，把自定义受众 `amberlog` 加进访问令牌。
4. 在同一个作用域上加组成员映射器，声明名为 `groups`，加进访问令牌。「完整组路径」打开时，组形如 `/sec`，否则形如 `sec`。`group` 要写成同一种形式。
5. 给 Keycloak 固定对外主机名（`KC_HOSTNAME`），使浏览器与 Amberlog 看到相同的 `issuer`。
6. 取得 `auth.oidc.issuer` 的准确取值：

   ```sh
   curl -sS https://keycloak.example.com/realms/acme/.well-known/openid-configuration | jq -r .issuer
   ```

7. Keycloak 的证书由内部 CA 签发时，配置 `auth.oidc.ca_file`。

### 3.6 例子：Microsoft Entra ID

这个例子没有实测。Entra ID 一侧的设置以 Microsoft 的文档为准。

1. 为 Amberlog 注册一个应用。把 `https://amberlog.example.com/ui/callback` 加为 Web 类型的重定向地址，并建一个客户端密钥。
2. 在「公开 API」里设应用程序 ID URI，并定义一个范围，例如 `access_as_user`。
3. 在清单里把访问令牌版本设为 2。
4. 给访问令牌加组声明。取值是组的对象 ID。

```toml
[auth.oidc]
issuer = "https://login.microsoftonline.com/<租户 ID>/v2.0"
audience = "<应用程序（客户端）ID>"
subject_claim = "oid"
client_id = "<应用程序（客户端）ID>"
scope = "openid api://<应用程序（客户端）ID>/access_as_user"
```

- 写租户 ID，不要写域名，也不要写 `common`。
- `scope` 只写 `openid` 时，令牌不是签发给 Amberlog 的，登录后得到 401。
- 一个人所属的组很多时，Entra ID 不在令牌里放组列表。Amberlog 读不到组，这个人得到 403。改为只发出分配给该应用的组。

### 3.7 身份平台不可用时

Amberlog 照常启动，保持就绪，每 30 秒重试一次，直到取得公钥。在这之前，身份平台令牌回 401；`auth.token` 与服务令牌照常可用。它输出一条 `oidc_unavailable` 日志事件，并在每次失败时把 `amberlog_oidc_fetch_failures_total` 加 1。

请在安全的地方留一个 `admin` 服务令牌，供这时使用。

## 4. 直读不受这套授权管

外部引擎直接读对象存储里的冷层表。**它们能读什么，只由对象存储的凭据决定，不由本文的角色决定。** `catalog_reader` 的范围限制的是引擎能找到哪些表，不是能读哪些文件。直读也不在 Amberlog 的日志里留下访问事件，要看对象存储自己的访问日志。

要让一个引擎只能读部分数据集，就把它的存储凭据限制在这些表的前缀 `<storage.prefix>/_iceberg/default/<stream>/` 之内。下面是 MinIO 的策略，只允许读桶 `logs` 里的数据集 `app`：

```json
{"Version": "2012-10-17", "Statement": [
  {"Effect": "Allow", "Action": ["s3:GetObject"],
   "Resource": ["arn:aws:s3:::logs/amberlog/_iceberg/default/app/*"]},
  {"Effect": "Allow", "Action": ["s3:ListBucket"],
   "Resource": ["arn:aws:s3:::logs"],
   "Condition": {"StringLike": {"s3:prefix": ["amberlog/_iceberg/default/app", "amberlog/_iceberg/default/app/*"]}}},
  {"Effect": "Allow", "Action": ["s3:GetBucketLocation"],
   "Resource": ["arn:aws:s3:::logs"]}
]}
```

- 写 `app/*`，不要写 `app*`。后者连 `apple` 也允许。
- 这样的凭据不能列举 `_iceberg/` 本身，在那里找表的引擎会失败。让引擎直接指向表目录，或经目录找表。
- 使用 SSE-KMS 时，凭据还要有该密钥的解密权限。
- `amberlog retire` 与 `amberlog evidence` 同样只看存储凭据，不看授权文件。

建用户、挂策略的做法见 [安装与部署指南](install.zh-CN.md) 第 7.1 节。

## 5. 谁访问了什么

Amberlog 输出两种日志事件，都不受 `log.level` 过滤：

| 事件 | `level` | 何时输出 |
|---|---|---|
| `access` | `info` | 答复了一个请求。为哪些端点输出由 `log.access` 决定：`reads`（默认）为检索、字段列表与目录；`all` 另含写入与 `/metrics`；`none` 都不输出 |
| `access_denied` | `warn` | 请求得到 403。总是输出 |

两者都有字段 `principal`（`token:auth.token`、`token:<name>` 或 `oidc:<主体>`）、`principal_name`（身份平台给出的用户名，或 null）、`roles`、`endpoint`、`method`、`dataset`、`status` 与 `request_id`。其中没有令牌、SQL 和客户端的地址。要查客户端地址，用反向代理的访问日志，按 `x-request-id` 对上。

得到 401 的请求不逐条记，只计入 `amberlog_auth_denied_total{status="401"}`。

## 6. 还没有的能力

- 管理令牌与角色的 HTTP 接口或界面。请修改授权文件。
- 自定义角色。
- 一个进程服务几个组织。请为每个组织各部署一套。
- 在身份平台令牌过期之前吊销它。
- 入站双向 TLS。
