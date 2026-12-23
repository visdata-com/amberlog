# Search UI and alerting

[中文](ui-and-alerting.zh-CN.md)

> Applies to Amberlog 0.2.0.

This guide is for people who use Amberlog to search logs, look at data assets and reconciliation, and configure alerts. The first half describes the search UI in the browser. It has three screens: 台账 (Ledger), 对账 (Reconciliation) and 检索 (Search). The second half describes how to configure scheduled alerting and how to receive notifications.

In this release the search UI is in Chinese only, and the screenshots show the Chinese UI. This guide gives each Chinese label with its English meaning in parentheses at first use.

The UI screenshots use synthetic sample data, with the browser time zone set to Asia/Shanghai. The outputs in the alerting part come from one real run (local disk storage, synthetic test data). The HTTP interface is in the [API reference](api.md). The configuration keys are in the [Configuration reference](configuration.md).

## 1. Open the UI

Open `https://<Amberlog address>/ui` in a browser. The first screen is the Ledger screen. On the left of the top bar are the three screens: 台账 (Ledger), 对账 (Reconciliation) and 检索 (Search). On the right are the appearance switch, the help menu (question mark icon) and the 访问口令 (Access token) box.

- Opening the page needs no token, and the page itself contains no data. You need the token only to query: enter a token (`auth.token` or a service token) in the 访问口令 (Access token) box at the top right. When you query without a token, the result area shows a token entry. Enter the token there and click 进入 (Enter); the UI then runs the query.
- The token is kept only in the current browser tab. Closing the tab clears it. The token is not written to the address bar, to cookies or to persistent browser storage. When the token is wrong or missing, the message 口令无效或未填写 (invalid or missing token) appears next to the token box.
- When the operators configured an identity platform, 登录 (Log in) appears next to the token box. Click it to log in with your company account. See section 3 of [Access control and single sign-on](access-control.md).
- What you see depends on the permissions of your token. A dataset that you cannot access does not appear in the ledger, and a search on it reports that it does not exist.
- The appearance has three choices: follow the system, light and dark. Switch it in the top bar.
- The help menu has 关于 (About), which shows the version and the commit ID of the server. On the Search screen, the help menu also has 使用指引 (Guide), which points out, step by step, the controls that you use for a search.
- Times are shown in the selected time zone. The default is the browser's time zone. To change the time zone, click 自定义 (Custom) in the time range control and select it in the panel, or click the time zone name in the provenance line above the results. The full form of a time is `YYYY-MM-DD HH:MM:SS.ffffff`, to the microsecond. To be easy to read, tables show times in a short form, such as `12-14 05:35`. Hover the mouse over a time to see the full time, the UTC offset and the time in UTC.
- The browser keeps the time zone, the appearance, whether the histogram and the field panel are hidden, the columns that you chose for each dataset, and the query history, and uses them again the next time you open the UI.
- The scripts, styles and fonts that the page needs are all inside the page. The page does not access any address other than Amberlog, so it also works on an internal network.

### 1.1 Views and addresses

The **view** of a screen is what the screen queries: the dataset, the time range, the conditions or the SQL, and 只看需留意 (Needs attention only). The view is written in the query string of the address.

- The addresses of the three screens are `/ui/ledger`, `/ui/reconciliation` and `/ui/search` (`/ui` shows the Ledger screen).
- Send the address to someone else. When they open it and enter a token, they see the same view. The token is not put into the address.
- Each change of the view adds one entry to the browser history. Use the browser's Back and Forward buttons to return to an earlier view. If that view is different, the UI queries again; if it is the same, the UI sends no request.
- Switching between the three screens sends no request. Each screen keeps the inputs and results it already has.

### 1.2 Changes query at once

The Ledger and Reconciliation screens have no Query button, and on the Search screen you do not need to click 查询 (Query) in condition mode: when you select a quick time range, settle on a dataset, or add or delete a condition, the UI queries at once. Only in SQL mode on the Search screen does a change take effect when you click 查询 (Query) (section 4.6).

- The time range control is a row of quick choices followed by 自定义 (Custom). Click 自定义 (Custom) to open a panel: enter the start and the end, select the time zone, and click 应用 (Apply).
- Type the start and the end as `YYYY-MM-DD HH:MM`, `YYYY-MM-DD HH:MM:SS` or with fractional seconds; the UI reads them in the selected time zone. You can also type a time with `Z` or an offset such as `+08:00`, for example `2026-10-16T09:00:00Z`; the UI reads it with that offset. When a box is empty or not in a valid form, or the start is not earlier than the end, the panel shows 时刻格式无效 (invalid time format) and the UI does not query.
- With a quick choice (such as 7 天, 7 days), each query takes the range at the moment it is sent. The **provenance** next to the results gives the start and end that this query actually used, the time zone, and the time at which the result was obtained.

### 1.3 Waiting, canceling and errors

The three screens follow the same rules:

- When a query has no result after 2 seconds, the UI shows the elapsed seconds and 取消 (Cancel). After you cancel, the server can still be running the query. If you query again at once, the UI can report that the service is busy.
- On an error, the message appears at the top of the result area. The earlier results stay where they are, fade, and are labeled 下面是上一次查询的结果 (below are the results of the previous query) with the time at which they were obtained. The UI labels the old results in the same way when an input has changed but no new query has run (for example, you changed the SQL but have not clicked 查询 (Query)).
- When the response has a request ID, the message also shows 请求编号 (Request ID). You can select and copy it and give it to the operators to search the log.

| Message | Cause and what to do |
|---|---|
| 口令无效或未填写 (invalid or missing token) | The token is wrong or missing |
| 当前身份没有这项操作的权限 (no permission for this operation) | The token is valid, but it has no permission. Ask the operators |
| 查询写法有误 (invalid query) | The SQL or the condition is not supported. The reason is listed below the message |
| 这次查询需要的内存超过上限 (this query needs more memory than the limit) | Narrow the time range, or remove the full-text conditions and use field conditions |
| 服务繁忙：同时执行的查询已满 (service busy: the concurrent query limit is reached) | The number of queries running at the same time has reached the limit. The UI does not query until the countdown ends |
| 暂时无法读取数据 (data temporarily unreadable) | Object storage is not accessible, or the service is stopping. The message has 重试 (Retry) |
| 请求失败 (request failed) | Another error. The HTTP status code is shown. The message has 重试 (Retry) |
| 无法连接服务 (cannot connect to the service) | The browser cannot connect to Amberlog. The message has 重试 (Retry) |

### 1.4 Values that need attention

The three verdicts 缺失 (Missing), 重复 (Duplicate) and 上报中断 (Reporting stopped) (section 3.2) **need attention**. On the Ledger and Reconciliation screens, their non-zero window counts, their verdict labels and non-zero differences are shown in bold, with a diamond mark ◆, in amber. Other values are not emphasized, and cells whose value is 0 use a lighter text color. The UI does not use green or red for verdicts. When nothing needs attention, the UI writes no conclusion; it only shows the values as usual.

## 2. Ledger screen

![Ledger screen: two datasets need attention, the payments row is expanded](images/ui-ledger.png)

The Ledger screen shows an overview of each dataset. The quick time ranges are 24 小时 (24 hours), 7 天 (7 days) and 30 天 (30 days). The default is 7 days. The screen queries when it opens, and queries again when you change the time range. The time range affects only the reconciliation columns (the window counts for each verdict). The record count, storage, earliest and latest columns cover all data; the provenance says 条数与存储是全部数据 (record count and storage cover all data).

- **Conclusion line**: when some datasets need attention, the line above the table says `<N> 个数据集需要留意` (N datasets need attention) and lists at most 5 of them, by the number of windows that need attention, from most to fewest, each with its Missing, Duplicate and Reporting stopped window counts. Click a dataset name to switch to the Reconciliation screen for that dataset and the same time range, showing only what needs attention.
- **Totals**: the number of datasets (and how many of them are two-way), the number of windows in the selected range (by verdict), the number of records and the storage of all data, and the time span of the data. The table also has a totals row at the bottom, which stays visible when you scroll.
- **Table**: rows that need attention come first. Click a column header to sort by that column in ascending order; click it again for descending order.

| Column | Meaning |
|---|---|
| 数据集 (Dataset) | Tags next to the name: 两方 (Two-way; hover to see 发送计数缺失, sent counts missing), 计数不可读 (Counts unreadable), 已停用 · 格式版本不兼容 (Disabled · incompatible format version), 已停用 · 清单不可读 (Disabled · manifest unreadable) |
| 对账 · 所选范围内各判定的时间窗数 (Reconciliation · windows by verdict in the selected range) | 缺失 (Missing), 重复 (Duplicate), 上报中断 (Reporting stopped), 一致 (Consistent), 待定 (Pending), 不可判定 (Undeterminable). For the verdicts, see section 3.2 |
| 条数 (Records), 存储 (Storage) | Hot tier and cold tier together. Hover to see the raw value |
| 最早 (Earliest), 最新 (Latest) | The earliest and the latest `_timestamp` in the dataset |
| 所在层 (Tier) | 热层 (Hot), 热层（待入湖） (Hot, pending lake entry), 冷层 (Cold), 热层与冷层 (Hot and cold) |
| 保留期 (Retention) | Only when `retention.period` is configured; otherwise 未设期限 (not set) |

Click a row to expand its details below it: 来源 (Sources), 按时间戳上报的来源 (Sources reporting by timestamp), 上报中断的来源数 (Sources whose reporting stopped), 待入湖条数 (Records pending lake entry), 最早数据到期 (Earliest data expires), 状态 (Status) and 对账状态 (Reconciliation status). Expanding and collapsing send no request.

Each row has two links on the right. The magnifier switches to the Search screen for this dataset. The arrow switches to the Reconciliation screen for this dataset and the same time range.

The Ledger screen is read-only. You cannot change anything on it. The ledger lists the datasets that your token has permission for. It lists at most 1000 datasets; at the limit it shows 结果已达本页上限 1000 行 (the result has reached the page limit of 1000 rows).

## 3. Reconciliation screen

![Reconciliation screen: payments, last 7 days, the newest segment expanded](images/ui-reconciliation.png)

The Reconciliation screen looks at one dataset: how many records the collectors say they sent, how many Amberlog confirmed it wrote, and whether the two agree. Select or type a dataset at the top left; the UI queries as soon as you select it. The quick time ranges are 24 小时 (24 hours), 7 天 (7 days) and 30 天 (30 days). The default is 7 days. 全部 (All) and 只看需留意 (Needs attention only) switch what the segments and the daily table list.

### 3.1 Get data for reconciliation

Reconciliation depends on collectors reporting how many records they sent. If you only ingest and do not report, the screen has only the received and the write-confirmed counts.

1. Send ingestion requests with the request header `X-Amberlog-Source: <source>`, for example the name of a machine (section 2.5 of the [API reference](api.md)).
2. Have the collector report every minute, with `_sent`, how many records this source sent (section 3 of the [API reference](api.md)).
   - `basis` is `timestamp`: counted by the minute that contains the `_timestamp` of the record. Only these reports take part in the verdicts.
   - `basis` is `delivery` (the default): counted the way the collector defines. These counts are only shown in the 来源发出 (Sent by source) column, next to the received count.

### 3.2 How to read the verdicts

Reconciliation uses one-minute **windows**. Each window has one verdict:

| Verdict | Meaning |
|---|---|
| 待定 (Pending) | The grace period after the end of the window (`reconciliation.grace`, default 5 minutes) has not passed, or a source can still be resending. No verdict yet |
| 一致 (Consistent) | For every source that reported by timestamp, the write-confirmed count equals the count that it reported as sent |
| 缺失 (Missing) | For at least one source, the write-confirmed count is less than the count that it reported as sent |
| 重复 (Duplicate) | Nothing is missing, but for at least one source, the write-confirmed count is greater than the count that it reported as sent |
| 上报中断 (Reporting stopped) | A source reported within the previous 24 hours but did not report for this window |
| 不可判定 (Undeterminable) | No source reported by timestamp for this window, and no reporting stopped |

When you read the verdicts, keep in mind:

- A verdict only compares the counts that the collectors reported with the counts that Amberlog confirmed. 一致 (Consistent) means that the two are equal. It does not prove that the collector missed no logs. 缺失 (Missing) means that the two differ. Look for the cause at the collector.
- Amberlog computes the verdict at query time, from the counts at that time. When late records fill the gap, 缺失 (Missing) changes to 一致 (Consistent). After you backfill historical data, wait one grace period before the verdicts become stable.
- The write-confirmed count counts a record when it is written to the local write-ahead log (WAL) and acknowledged. It does not reflect later losses, such as records not yet committed when the local disk fails.
- 判定的含义 (What the verdicts mean; the question mark icon at the top right of the summary) opens a panel with a description of each verdict and the two notes above. The marks on the 判定 (Verdict) and 写入确认 (Write-confirmed) column headers of the per-minute details refer to those two notes.

### 3.3 What the screen shows

From top to bottom:

- **Summary**: when some segments need attention, it starts with `<S> 段需要留意` (S segments need attention). Then come the total number of windows and the number of windows for each of the six verdicts.
- **Time band**: a band below the summary covers the selected time range from left to right. Periods that contain windows that need attention are marked in amber. Hover over a period to see its start and its window count for each verdict. Click a marked period to expand the newest segment that overlaps it.
- **Segments that need attention**: windows that need attention, have the same verdict and follow each other in time form a **segment**. Segments are listed from newest to oldest, one per row: the verdict, the start and end, the number of windows, 应有 (Expected), 实有 (Actual) and 差 (Difference). The newest segment is expanded by default. At most the newest 50 segments are listed.
- **Daily table**: one row per day, from newest to oldest: the window count for each of the six verdicts, and 应有 (Expected), 实有 (Actual) and 差 (Difference), counted only over windows with a verdict (一致, 缺失, 重复). The table has a totals row at the bottom. With 只看需留意 (Needs attention only), the daily table lists only the days that have windows that need attention.

Click a segment or a day to expand its **per-minute details** below it. Expanding a segment sends no request. Expanding a day queries the windows of that day: with 全部 (All), the windows whose verdict is not 一致 (Consistent); with 只看需留意 (Needs attention only), only the windows that need attention. The details show at most 12 rows at a time; click 显示全部 (Show all) for the rest.

![The What the verdicts mean panel](images/ui-reconciliation-legend.png)

The columns of the per-minute details:

| Column | Meaning |
|---|---|
| 时间窗 (Window) | The start of the minute |
| 判定 (Verdict) | See section 3.2 |
| 判定依据 · 按记录时间 (Basis of the verdict · by record time): 应有 (Expected), 实有 (Actual), 差 (Difference) | The two counts that the verdict compares, counted by the minute that contains `_timestamp`: the sent count reported by timestamp, the write-confirmed count of those records, and Actual minus Expected. Expected shows 未上报 (not reported) when there is no report |
| 参考 · 按到达时间 (Reference · by arrival time): 来源发出 (Sent by source), 发出来源 (Sending sources) | The sum of the sent counts reported by send time (`basis` `delivery`), and those sources. Shows 未上报 (not reported) when there is no report |
| 参考 · 按到达时间 (Reference · by arrival time): 平台接收 (Received), 写入确认 (Write-confirmed) | The number of records assigned to this minute by the time Amberlog received the request |

Each segment, each day of the daily table and each per-minute row has a magnifier. It switches to the Search screen for this dataset and the time of that segment, day or minute.

## 4. Search screen

![Search screen: dataset app, last 1 hour, histogram and result table](images/ui-search.png)

### 4.1 Dataset and time range

- In the dataset box at the top left, select or type the name of a dataset, for example `app`. The suggestions come from the ledger. The UI queries as soon as you select it.
- The quick time ranges in the row are 15 分钟 (15 minutes), 1 小时 (1 hour), 24 小时 (24 hours) and 7 天 (7 days). The default is 1 hour. The 自定义 (Custom) panel also has 6 小时 (6 hours) and 30 天 (30 days), and the start and end boxes (section 1.2).
- Above the results, the UI shows the total count and the provenance (the dataset, the start and end actually used, the time zone, and the time at which the result was obtained). The information icon next to them shows the time taken and the amount scanned. Each page has 100 rows. Use the left and right arrows to move between pages; the row range of this page is shown next to them.
- When there is no result, the UI shows 无结果 (no results) and a way forward: with conditions, 可以去掉一个条件，或放宽时间范围 (remove a condition, or widen the time range); without conditions, when the newest record of the dataset is earlier than the queried range, the time of that newest record; otherwise 可以放宽时间范围 (widen the time range).

### 4.2 Conditions

Type a condition into the condition box and press Enter. The condition becomes a chip in the condition box, and the UI queries at once. Several conditions are combined with AND. Click × on a chip to delete it; the UI queries again at once.

| Input | Becomes |
|---|---|
| `level = error` | A field condition. The operator can be `=`, `!=`, `<`, `<=`, `>`, `>=` or `LIKE` |
| `user.name IS NULL`, `user.name IS NOT NULL` | The field is null or is not null |
| `timeout` | A full-text condition: any text field contains this word. The chip reads 全文 timeout (full text timeout) |
| `"level = error"` | Put in double quotes, the whole text is a full-text condition |

- How values are compared: when the field has a text type, the `500` in `code = 500` is compared as text. When the field has a numeric type, it is compared as a number. When you put the value in double quotes, for example `code = "500"`, it is always compared as text. When the operator is `LIKE`, the value is always text.
- While you type, the UI suggests field names and operators. When the field panel already lists the common values of a field (section 4.4), the UI also suggests these values. When the text you typed would be added as a full-text condition, the last suggestion is `添加全文条件：<text>` (add a full-text condition).
- Input that is not finished is not added when you press Enter; a message next to the condition box says what to complete. Examples: `status >=` (no value), `level IS` (unfinished operator), `"abc` (only an opening quote).
- Typing in the box alone does not query. Text in the condition box that you have not added with Enter is added as a condition first when you click 查询 (Query), and then the UI queries.
- Keys: when the focus is not in an input box, `/` moves the focus to the condition box. When the condition box has no text, Backspace deletes the last condition, and Enter does the same as 查询 (Query).

Full-text search has no index. It scans all the text in the time range:

- When you add the first full-text condition, a time range longer than 24 hours is reduced to 24 hours. A note below the time range control says what the range was, what it is now and why, and has 恢复 (Restore): click it to set the original range back and query again.
- With a full-text condition, the time range is at most 7 days. Above that, the UI does not query and shows 含全文检索时，时间范围最多 7 天。可以先用字段条件缩小，或分段查询 (with full-text search, the time range is at most 7 days; narrow it with field conditions first, or query in parts).

![Conditions: level = error and full-text timeout; the time range reduced from 7 days to 24 hours; the matched word highlighted](images/ui-search-conditions.png)

### 4.3 Histogram

The bar chart above the results shows the number of records in each time interval. Its top right corner shows `每柱 <interval>` (each bar is `<interval>`). Hover over a bar to see the start of its interval and its record count.

- Click one bar, or drag across several bars, to set the time range to that interval and query again. After that, 回到上一个时间范围 (Back to the previous time range) appears above the results. If you zoomed in several times, you can go back the same number of times.
- 收起分布图 (Hide histogram) hides the chart. While it is hidden, the UI does not request histogram data. 显示分布图 (Show histogram) shows it again and fetches the histogram for the most recent query.
- In SQL mode the UI draws no histogram.

### 4.4 Result table and field panel

- By default the result table has three columns: `_timestamp`, a distinguishing field and `message` (`body` when there is no `message`). The distinguishing field is the text field in the 有多个取值 (Several values) group (see below) that has a value in the most records.
- Click the `_timestamp` column header to switch between newest first and oldest first.
- Each field in the field panel and in the record detail has 加为列 (Add as column), and each column header has 移出这一列 (Remove this column). The browser keeps the chosen columns for each dataset.
- The parts of the results that match a full-text condition are highlighted. Long content is cut short; hover to see all of it.

The field panel on the left lists the fields of the current dataset. Each field has a type mark in front of it, and the box at the top filters fields by name. The panel divides the fields into three groups by the **field profile** (whether each field has values in the selected time range, and how many different values):

- **有多个取值 (Several values)**: the fields that you can filter by. When only some records have a value, the share of records with a value is shown next to the name, for example `60%`.
- **只有一个取值 (One value)**: the value is shown next to the name.
- **没有值 (No values)**: collapsed to one line by default. Click it to expand.

The field profile comes from the system table `_field_profile` on the server (section 6.4 of the [API reference](api.md)). It is computed from the column statistics of the data files, without reading the data. A file that crosses the edge of the time range counts as a whole, so a field can be in 有多个取值 (Several values) even though the range itself has only one value. Data that has entered the lake (cold tier) is not counted. When there are such records, hover over a group name to see `有 <n> 条记录没有计入` (n records not counted). When the field profile is not available, the panel lists all fields by name, without groups.

- Click a field in the 有多个取值 (Several values) group to list its 10 most common values, with counts, under the conditions and time range of the most recent query.
- Click a value to add the condition "field = value" and query. Click a selected value again to delete that condition. The ≠ next to a value adds "field != value".
- When a field has too many values and counting them goes over the memory limit, the UI shows 取值太多，无法统计 (too many values to count).

![Field panel: three groups, with the common values of http.route listed](images/ui-search-fields.png)

### 4.5 Record detail

Click a row of the result table. The detail docks to the right of the result table. You can still scroll the result table and click other rows; the detail then shows that row.

- The top of the detail shows the position of the row in this page (such as `3 / 59`) and the full time. Press ↑ or ↓, or click the up and down arrows, to move to the previous or next record. The detail stops at the first and last rows of the page and does not move to another page. Press Esc or click × to close it.
- The 字段 (Fields) tab lists all fields, with `message` first. Fields that have only one value in the selected time range come last, in a group of their own. The box at the top filters by field name or value. Each field has = 加入 (= add) and ≠ 排除 (≠ exclude); click one to add the matching condition and query.
- The 原始 JSON (Raw JSON) tab shows the record exactly as it is in the search response.
- 看前后记录 (Show surrounding records) shows at most 20 records before this record and at most 20 after it (each within 1 hour), so that you can see the context. By default it does not apply the current conditions. When you select 保留当前条件 (Keep current conditions), it shows only the records that match the conditions. While the context is shown, paging and sorting are not available; 返回检索结果 (Back to search results) returns to the original results. This works only in condition mode.

![Record detail docked on the right: the Fields tab](images/ui-search-detail.png)

### 4.6 SQL mode

Click SQL to switch to SQL mode and write SQL directly. When you switch from condition mode, the UI writes the current conditions as the equivalent SQL. Switching does not query.

![SQL mode: counts grouped by level](images/ui-search-sql.png)

- Changing the SQL does not query. While the SQL has changes that have not run, a dot appears at the top right of 查询 (Query), and the results on the screen are labeled as the results of the previous query. Click 查询 (Query), or press Ctrl+Enter (⌘+Enter on macOS) in the SQL box, to query.
- When the SQL has no changes that have not run, changing the time range queries again at once; when it has such changes, the UI waits until you click 查询 (Query). Changing the dataset does not query: the table after `FROM` is what the query reads.
- The supported SQL is in section 4.3 of the [API reference](api.md). For unsupported SQL, the UI shows 查询写法有误 (invalid query) and the reason. For example, the `round` function is not supported.
- The UI draws no histogram, and you cannot sort the results by a column header or add and remove columns. In the record detail, = 加入 (= add) and ≠ 排除 (≠ exclude) insert the matching condition text at the cursor in the SQL, and do not query.
- When the SQL contains `match_all` or `str_match` and the time range is longer than 7 days, the UI queries as usual and shows 含全文检索的长范围查询会扫描范围内的全部文本字段，可能很慢 (a full-text query over a long range scans all text fields in the range and can be slow).
- When you switch back to condition mode after changing the SQL, the UI asks you to choose 放弃修改并切回 (Discard changes and switch back) or 留在 SQL (Stay in SQL).

### 4.7 Query history

Each query is added to the query history, which the browser keeps, up to 20 entries. Click the clock icon to the right of 查询 (Query) to open the list. Select an entry to restore the Search screen to the settings of that query and query again. If the SQL has changes that have not run, the UI first asks you to choose 放弃修改并恢复 (Discard changes and restore) or 不恢复 (Do not restore). 清空查询历史 (Clear query history) deletes all entries.

## 5. Scheduled alerting

Amberlog can run an SQL query at a fixed interval. When the result meets a condition, Amberlog sends a `POST` request to an HTTP address (a webhook). The rules are in the configuration file. To change a rule, restart the process. Only the write instance (`amberlog serve`) evaluates rules.

### 5.1 Write a rule

```toml
[alerts]
max_concurrency = 1

# Every minute, look at the error records of the last 2 minutes and notify when there are more than 3.
[[alerts.rules]]
name = "error_burst"
interval = "1m"
window = "2m"
sql = "SELECT count(*) AS n FROM app WHERE level = 'error'"
condition = { column = "n", op = ">", threshold = 3 }
webhook_url = "https://hooks.example.com/amberlog"
webhook_headers = { "Authorization" = "Bearer <receiver token>" }
```

| Field | Required | Description |
|---|---|---|
| `name` | Yes | Lower-case letters, digits and underscores, at most 64 characters. It must not start with `amberlog_`, must not be `missed_collection`, and must be unique among the rules |
| `interval` | Yes | The evaluation interval, in whole minutes, from `1m` to `24h`. Evaluations happen at whole multiples of the interval in UTC: with an interval of 5 minutes, at :00, :05 … of each hour |
| `window` | No | The length of the query range, in whole minutes, from `1m` to `7d`. The default is equal to `interval`. The evaluation at time T queries `[T − window, T)` |
| `sql` | Yes | One SQL statement, written as for search |
| `condition` | Yes | A row-count condition or a column condition, see section 5.2 |
| `webhook_url` | Yes | The address that receives notifications, `https://` or `http://` |
| `webhook_headers` | No | Custom request headers, for example the token the receiver requires |
| `enabled` | No | Default `true`. A rule set to `false` is still validated but not evaluated |

- There can be at most 100 rules. `alerts.rules` and `webhook_headers` can be set only in the configuration file, not with environment variables.
- When a rule is wrong, the process exits with exit code 2, and stderr names the wrong rule. At startup, Amberlog checks only the SQL syntax. Whether the datasets and columns that the SQL refers to exist is known only at evaluation time.
- Before you put a rule into use, try the same SQL and time range on the Search screen or with `_search`. The evaluation sees the same result as such a query.

### 5.2 Two kinds of condition

- **Row-count condition** `{ rows = "> 0" }`: compares the number of rows in the result.
- **Column condition** `{ column = "n", op = ">", threshold = 3 }`: the rule matches when this column of any row in the result meets the comparison. The column must be an integer or floating-point column.

The comparison operators are `>`, `>=`, `<`, `<=`, `=` and `!=`.

SQL without aggregation returns at most `query.max_size` rows (default 10000). The rows above that are truncated. So, to decide by the number of records, write `count(*)` in the SQL and compare it with a column condition, as in the example in section 5.1. Keyword alerts are also written in SQL, for example `WHERE match_all('timeout')`.

### 5.3 Time windows and missed records

- Within the throughput limit, acknowledged records can be searched within 10 seconds. When the backlog exceeds its memory limit, overflow records are kept only in the WAL and can be searched only after they are read back into memory (see section 4.1 of [Known limitations and roadmap](known-limitations.md)). So records that arrive in about the last 10 seconds of the window can be not yet visible in this evaluation, and the range of the next evaluation does not include them. Overflow records can be missed in the same way even when they arrive earlier.
- Set `window` to `interval` plus 1 minute or more. The cost is that two adjacent evaluations overlap, so the same records can make both evaluations match. In a test, the rule in section 5.1 matched in two evaluations in a row for the same 5 error records.
- A larger `window` does not help with these records: late records whose timestamp is before the window; records covered by an evaluation that was skipped or failed with an error; the evaluations during downtime (after a restart, missed evaluations are not run).

### 5.4 Slots

- `alerts.max_concurrency` (default 1) is the number of evaluations that run queries at the same time. Rules that are due at the same time wait in order of rule name. If a rule does not get its turn before the next interval, this evaluation is recorded as skipped.
- The query of an evaluation also takes one query slot. It shares the `query.max_concurrency` slots (default 4) with search. When all slots are taken, this evaluation is recorded as skipped. It does not wait.
- Set `alerts.max_concurrency` lower than `query.max_concurrency` to leave slots for search.
- Evaluations do not affect ingestion and do not affect `/readyz`.

### 5.5 Webhook requests

On each match, Amberlog sends a `POST` to `webhook_url`. The request headers are `Content-Type: application/json`, `User-Agent: amberlog/<version>` and each entry of `webhook_headers`. A request body received in a test:

```json
{
  "version": 1,
  "rule": "error_burst",
  "evaluation_id": "error_burst-1792637880000000",
  "scheduled_at": "2026-10-22T02:58:00.000000Z",
  "window_start": "2026-10-22T02:56:00.000000Z",
  "window_end": "2026-10-22T02:58:00.000000Z",
  "matched_rows": 1,
  "truncated": false,
  "rows": [{"n": 5}],
  "sql": "SELECT count(*) AS n FROM app WHERE level = 'error'"
}
```

| Field | Meaning |
|---|---|
| `evaluation_id` | The rule name plus the scheduled time in UTC microseconds. All retries of one notification have the same value |
| `scheduled_at`, `window_start`, `window_end` | The scheduled time and the query range, RFC 3339 UTC |
| `matched_rows` | Row-count condition: the number of rows in the result. Column condition: the number of rows that meet the condition |
| `truncated` | Whether the result was truncated because it was larger than `query.max_size` |
| `rows` | The first 10 rows of the result (or of the rows that meet the condition). Columns whose value is NULL do not appear |
| `sql` | The SQL text of the rule |

The order of the fields is not fixed. Read the fields by name.

**Delivery and retries:**

- A 2xx response counts as delivered. Amberlog does not read the response body.
- An attempt times out when no response headers arrive within 10 seconds. On a timeout, a connection failure, or a 5xx, 408 or 429 response, Amberlog retries: at intervals of 1, 2, 4 and 8 seconds, at most 5 times. It does not adjust to `Retry-After`.
- Amberlog sends until the scheduled time plus `interval` at the latest. After that it does not send. A rule with an interval of 1 minute may not get all 5 attempts.
- On a 3xx or any other 4xx response, Amberlog does not retry and does not follow redirects.
- Notifications that were not delivered are not persisted. After a restart, they are not sent again.

**Recommendations for the receiver:**

- Return 2xx as soon as possible. Do slow processing after the response.
- Remove duplicates by `evaluation_id`: when the receiver processed a request but did not respond in time, it receives the request again. `evaluation_id` does not solve matches in two adjacent evaluations (section 5.3).
- When you cannot process a request for the moment, return 503 or 429. Amberlog then retries.
- Put tokens in `webhook_headers`, not in the query string of `webhook_url`. Amberlog does not write the request header values to its logs, evaluation records or metrics.

**TLS:** for `https://` addresses, Amberlog always verifies the certificate. There is no configuration key to skip verification. When the receiver uses an internal CA, set `alerts.ca_file`. Amberlog sends to `http://` addresses as usual and prints a `webhook_plaintext` warning at startup. Amberlog does not read environment variables such as `HTTP_PROXY`. It connects to the receiver directly.

Email, SMS, instant messaging and other channels are not built in. The receiver forwards notifications to them.

### 5.6 See the result of each evaluation

Each evaluation (including skipped ones) writes one evaluation record, kept for `alerts.history_retention` (default 30 days). Query the system table `_alert_evaluations`, in SQL mode on the Search screen or with `_search`:

```sql
SELECT rule, scheduled_at, outcome, reason, delivery, attempts, last_http_status
FROM _alert_evaluations WHERE outcome != 'not_matched'
```

Result from a test (extract):

```json
{"rule":"missed_collection","scheduled_at":1792638000000000,"outcome":"matched","matched_rows":1,"delivery":"delivered","attempts":1,"last_http_status":200}
{"rule":"error_burst","scheduled_at":1792637940000000,"outcome":"matched","matched_rows":1,"delivery":"delivered","attempts":1,"last_http_status":200}
```

- `outcome`: `matched`, `not_matched`, `skipped` or `error`.
- `delivery`: `delivered`, `delivered_after_retry`, `abandoned`, or `not_attempted` (no match, so nothing to deliver).
- Without `ORDER BY`, the rows are ordered by scheduled time, latest first.

Common values of `reason`:

| Outcome | `reason` | How to read it |
|---|---|---|
| Skipped | `previous_running` | The previous evaluation has not finished yet |
| Skipped | `alert_slots_full` | The evaluation did not get an alert slot before the next interval. Consider increasing `alerts.max_concurrency` |
| Skipped | `query_slots_full` | All query slots are taken |
| Error | `stream_not_found` | The dataset has no data yet. This is common just after a new deployment starts. It stops when there is data |
| Error | `query_memory_exceeded` | The query went over the memory limit for a single query |
| Error | `condition_column_missing`, `condition_column_not_numeric` | The column of the column condition is not in the result, or is not a numeric column |

### 5.7 Built-in rule `missed_collection`

The built-in rule sends a notification when the verdict of a window (section 3.2) changes to 缺失 (Missing). It does not run SQL. Its result comes from the background verdicts. The background calculates the verdicts at most every 60 seconds.

```toml
[alerts.missed_collection]
enabled = true
interval = "5m"
webhook_url = "https://hooks.example.com/amberlog"
webhook_headers = { "Authorization" = "Bearer <receiver token>" }
```

- It is off by default. When you turn it on, you must set `webhook_url`. Otherwise the process exits with exit code 2.
- Slots, evaluation records, request format and retries are the same as for ordinary rules. The `sql` of the request body is `builtin:missed_collection`. Each row of `rows` is one minute that changed to missing, with the columns `dataset`, `window_start`, `window_end`, `ts_sent`, `ts_durable` and `missing_sources`.
- Each minute is notified only once. Minutes notified before a restart are not notified again after the restart. Minutes that change to missing during downtime or just after a restart are not notified either. You can still see these minutes on the Reconciliation screen.
- From the end of the minute to the notification, the longest time is about: the grace period, plus the interval of the background verdicts (at most 60 seconds), plus the `interval` of the rule.

In a test (grace period 1 minute, `interval` `1m`), the source `web-2` reported 12 records sent for the minute 02:57, but 10 records were actually written. The notification arrived at 03:00:

```json
{
  "version": 1,
  "rule": "missed_collection",
  "evaluation_id": "missed_collection-1792638000000000",
  "scheduled_at": "2026-10-22T03:00:00.000000Z",
  "window_start": "2026-10-22T02:59:00.000000Z",
  "window_end": "2026-10-22T03:00:00.000000Z",
  "matched_rows": 1,
  "truncated": false,
  "rows": [{"dataset": "default/app", "window_start": 1792637820000000, "window_end": 1792637880000000,
            "ts_sent": 12, "ts_durable": 10, "missing_sources": "web-2"}],
  "sql": "builtin:missed_collection"
}
```

### 5.8 Metrics

| Metric | Meaning |
|---|---|
| `amberlog_alert_evaluations_total{rule,outcome}` | Increases by 1 when an evaluation ends |
| `amberlog_alert_deliveries_total{rule,result}` | Increases by 1 when a delivery has a result. `result` is `delivered` or `abandoned` |

Set an alert on increases of `amberlog_alert_deliveries_total{result="abandoned"}`: an increase means that a notification was not delivered. When `outcome="skipped"` and `outcome="error"` keep increasing, look up the cause by `reason` in `_alert_evaluations`.

### 5.9 Not supported

- Real-time alerting (a decision as each record arrives): there is only scheduled evaluation.
- Running the evaluations missed during downtime, and sending undelivered notifications again after a restart.
- Adding, changing or deleting rules in the UI or through the HTTP interface: change the configuration file and restart.
- Built-in email, SMS and instant-messaging channels.
