# CLAUDE.md — ETL Google Ads

> File gồm 3 phần:
> - **Phần 1 — Quy chuẩn ETL chung:** copy được nguyên văn sang repo khác.
> - **Phần 2 — Riêng cho `etl-google-ads`:** phạm vi, dữ liệu và Google Ads API của repo này.
> - **Phần 3 — Nhật ký can thiệp của Claude:** các lỗi đã sửa, dùng để rà soát ETL khác.
>
> Khi Phần 1 và Phần 2 mâu thuẫn, **Phần 2 được ưu tiên**.

---

# PHẦN 1 — QUY CHUẨN ETL CHUNG

## Ngôn ngữ

Giao tiếp với người dùng bằng **tiếng Việt**. Code, tên biến, docstring, log, commit message và `docs/` bằng tiếng Anh.

## Nguyên lý ETL pipeline

```
main (MODE cố định) ────────┐
                            ├─► dags (start_date, end_date) ─► extract ─► transform ─► load ─► plugins
backfill (ngày tự do) ──────┘
```

| Tầng | Trách nhiệm |
|---|---|
| `auth` | Xác thực. Chỉ dùng cho ETL cần xác thực riêng (vd. Google token generator); ETL khác để trống |
| `extract` | Làm việc trực tiếp với API: khởi tạo client, gọi API, đóng gói dữ liệu thành DataFrame |
| `transform` | Biến đổi dữ liệu theo tuỳ chỉnh |
| `load` | Gọi plugin để gửi dữ liệu đi |
| `dags` | Quản lý quy trình theo timeline: nhận `start_date`, `end_date` và các tham số liên quan, xử lý **tuần tự insights trước**, rồi **tổng hợp các ID phát sinh thay đổi** để lấy metadata tương ứng |
| `main` | Chạy DAG theo một số `MODE` cố định (`today`, `last3days`, …) |
| `backfill` | Chạy DAG tự do theo khoảng ngày bất kỳ |

## Quy ước chung

- Mỗi nguồn dữ liệu **một repo**; mỗi tài khoản (ad account, Page, …) **một Cloud Run Job**, chạy định kỳ bằng Cloud Scheduler.
- **Không tạo file utils / helper / file `.py` phụ.** Mỗi hàm extract **tự khởi tạo** client và **tự xử lý lỗi** ngay trong thân hàm; `main.py` / backfill tự gọi Secret Manager; DAG tự viết vòng retry và chuỗi direction. Chấp nhận lặp code để mỗi file đọc độc lập được.
- Load luôn **UPSERT idempotent**.
- Lỗi mang cờ `retryable`; chỉ lỗi `retryable=True` được retry, vòng retry viết trực tiếp trong DAG.
- Token không bao giờ được in ra log.
- Unit test không gọi API thật.

## Naming Convention

Tên gọi dùng để **mô tả behavior của code**: đọc tên là biết code làm gì, không cần mở thân hàm.

| Đối tượng | Quy tắc | Ví dụ đúng | Ví dụ sai |
|---|---|---|---|
| Function | Các từ phân tách bằng dấu gạch dưới (underscore), **đúng 3 từ** | `extract_page_insights` | `extractPageInsights`, `extract_insights` |
| Class | **TitleCase** viết liền, không dấu cách, không gạch dưới | `InternalGoogleBigqueryLoader` | `internalGoogleBigqueryLoader`, `Google_Bigquery_Loader` |

## Văn phong code Python

### Điểm chính

1. **Bố cục file:** mở đầu bằng khối `ROOT_FOLDER_LOCATION` + `sys.path.append`; import chia nhóm stdlib → thư viện ngoài → module nội bộ; import nhiều tên thì mỗi tên một dòng trong ngoặc; biến môi trường đọc ở đầu module thành hằng viết hoa.
2. **Một file một hàm public**, tên file trùng tên hàm (`{extract|transform|load}_{entity}.py`, `_dags_{entity}.py`, `dags_{source}.py`). **Không helper / utils / hàm phụ** — chấp nhận lặp code để mỗi file đọc độc lập được.
3. **Trình bày thoáng:** mỗi câu lệnh cách nhau một dòng trống; tham số hàm, list, dict, set viết **mỗi phần tử một dòng** kèm dấu phẩy cuối; chuỗi dùng nháy kép.
4. **Docstring cố định cho cả Function lẫn Class:** tiêu đề → `---` → `Principles:` **đúng 5 ý** rất ngắn gọn → `---` → `Returns:`.
5. **Log bằng `print`** (không `logging`), dạng `{emoji} [{TAG}] {câu}`; emoji có nghĩa cố định: 🔄 bắt đầu bước (`Trigger to …`), 🔍 khởi tạo client / gọi API / đọc secret, ✅ thành công (`Successfully …`), ⚠️ lỗi được retry hoặc dữ liệu rỗng, ❌ lỗi dừng job.
6. **Câu log:** lỗi theo mẫu `Failed to … due to … then …`; câu đang chạy kết thúc `...`, câu hoàn tất kết thúc `.`; chuỗi tách nhiều dòng, mỗi dòng f-string **bắt đầu bằng biến**; số đếm ghi `row(s)`, `{x}/{y}`.
7. **Extract:** hai khối có comment tiêu đề (`# Initialize … client`, `# Make … API call for …`), **tự khởi tạo client trong hàm**; xử lý lỗi theo thứ tự cố định token hết hạn → retryable → non-retryable → unknown; lỗi tạo bằng `error.retryable = …` rồi `raise error from e`.
8. **Transform:** mở đầu bằng khối kiểm tra cột `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` kèm log shape, rồi `df = df.copy()`.
9. **DAG:** hằng cấu hình viết hoa **ngay trong hàm** (`DAGS_*_ATTEMPTS`); vòng retry viết tay `for attempt in range(1, N + 1)`; mốc comment `# Extract` / `# Transform` / `# Load` thụt lùi về mức 8 khoảng trắng; chuỗi bảng đích trong biến `_…_direction`.
10. **Entrypoint:** kiểm tra env bằng `if not all([...])`, tự đọc Secret Manager, kết thúc bằng khối `# Entrypoint` + `try/except` + `traceback.print_exc()` + `sys.exit(1)`.

Chi tiết và code mẫu cho từng điểm ở các mục dưới.

### Bố cục file

- Mỗi file mở đầu bằng khối path cố định, rồi import theo thứ tự **stdlib → thư viện ngoài → module nội bộ**, mỗi nhóm cách một dòng trống:
  ```python
  import os
  import sys
  from pathlib import Path
  ROOT_FOLDER_LOCATION = Path(__file__).resolve().parents[1]   # [0] cho file ở root, [1] cho file trong thư mục con
  sys.path.append(str(ROOT_FOLDER_LOCATION))

  from datetime import (
      datetime,
      timedelta
  )
  import pandas as pd

  from facebook_business.api import FacebookAdsApi
  ```
- Import nhiều tên từ một module dùng ngoặc, **mỗi tên một dòng**.
- Biến môi trường đọc ở **đầu module** thành hằng số viết hoa: `COMPANY = os.getenv("COMPANY")`.
- **Một file = một hàm public**, tên file trùng tên hàm: `{extract|transform|load}_{entity}.py`. DAG con là `_dags_{entity}.py`, DAG tổng là `dags_{source}.py`. Không có hàm private / hằng module phụ.
- Giữa các hàm top-level chỉ **một dòng trống**.
- Dùng `print`, **không dùng `logging`**.

### Chữ ký hàm & docstring

- Tham số **mỗi cái một dòng**, có type hint, dấu phẩy cuối; có kiểu trả về (`-> pd.DataFrame`, `-> str`).
- DAG và load dùng **keyword-only** (`*,`); extract và transform nhận tham số thường.
- Docstring theo mục **Docstring** ngay dưới.

### Docstring (áp dụng cho cả Function lẫn Class)

- Phần mô tả (Description) nằm giữa cặp `"""` và `"""`, thụt lề theo khuôn: nhãn `Principles:` / `Returns:` ngang lề docstring, nội dung bên trong thụt thêm một tab (4 khoảng trắng).
- Thứ tự cố định: tiêu đề → `---` → **bắt đầu bằng `Principles:`** → `---` → **kết thúc bằng `Returns:`**.
- **Đúng 5 Principle**, đánh số theo thứ tự chạy, mô tả nguyên tắc hoạt động **rất ngắn gọn**: mở đầu bằng động từ nguyên mẫu, khoảng 3 đến 6 từ, không giải thích lý do, không dấu chấm cuối.
- `Returns:` của function ghi kiểu trả về, hoặc `None`; của class ghi kết quả của method public.
- Với class, Principles là mục lục của method public; method nội bộ (bắt đầu bằng `_`) không cần docstring riêng.
- Kiểm tra chính tả tiếng Anh trong docstring, comment và log.

  ```python
  class InternalGoogleBigqueryLoader:
      """
      Internal Google BigQuery Loader
      ---
      Principles:
          1. Initialize BigQuery client
          2. Check dataset existence
          3. Check table existence
          4. Resolve INSERT/UPSERT conflict
          5. Write data into table
      ---
      Returns:
          None
      """
  ```

  Hàm có giá trị trả về:

  ```python
      Returns:
          1. pandas.DataFrame:
              Flattened Facebook Page insights records
  ```

### Cách dòng

- **Mỗi câu lệnh cách nhau một dòng trống.**
- **Sau dòng mở khối có một dòng trống**: `if`, `elif`, `else`, `for`, `while`, `try`, `except`, `finally`, `with`. Riêng docstring nằm ngay dưới `def` / `class`.
- **Không cách dòng** giữa các import cùng nhóm, các hằng ở đầu file, và các phần tử trong list, dict, tham số.
- Comment tiêu đề có dòng trống phía trên, code nằm ngay phía dưới. Không để khoảng trắng thừa cuối dòng.

### Thụt lề

- Mỗi cấp **4 khoảng trắng**.
- Lời gọi và chữ ký hàm nhiều dòng: dấu `(` cuối dòng đầu, nội dung thụt một cấp, dấu `)` đứng riêng và thẳng lề với dòng đầu.
- Lời gọi ngắn giữ một dòng, vd. `time.sleep(wait_to_retry)`.
- Comment khối lớn (`# ETL for ...`) thụt 4. Comment bước con trong ETL / DAG (`# Extract`, `# Transform`, `# Load`, loại lỗi API) thụt **8**, kể cả khi code nằm sâu hơn.

### Print

- **Đi theo cặp:** một câu trước khi làm, một câu sau khi xong.
- Cấu trúc `{emoji} [{TAG}] {câu tiếng Anh}`. TAG theo tầng: `MAIN`, `BACKFILL`, `DAGS`, `EXTRACT`, `TRANSFORM`, `LOADER`, `PLUGIN`, `DBT`.

  | Tình huống | Emoji | Mẫu câu | Kết thúc |
  |---|---|---|---|
  | Bắt đầu một bước | 🔄 | `Trigger to ...` | `...` |
  | Khởi tạo, gọi API, truy vấn | 🔍 | `Extracting ...` (V-ing) | `...` |
  | Thành công | ✅ | `Successfully` + động từ quá khứ | `.` |
  | Rỗng, bỏ qua, sẽ thử lại | ⚠️ | `Failed to ... due to ... then ...` | `.` |

- Dòng đầu là **chuỗi thường** (không `f`), mỗi dòng sau là f-string **bắt đầu bằng một biến**. Tỉ lệ `{x}/{y}` tính là một biến.
- Số lượng ghi `row(s)`, `attempt(s)`, `{x}/{y}`. **Không in token.**

### Raise lỗi

- Câu lỗi: `❌ [{TAG}] Failed to {việc} due to {nguyên nhân} then {hệ quả}.` Phần `then` có thể bỏ. Lỗi được thử lại dùng ⚠️.

  | Loại | Khi nào |
  |---|---|
  | `EnvironmentError` | Thiếu biến môi trường |
  | `ValueError` | Sai đầu vào: thiếu cột, sai ngày, sai mode |
  | `TypeError` | Lệch kiểu dữ liệu |
  | `RuntimeError` | Lỗi khi chạy: API, BigQuery, Secret Manager, dbt |

- Lỗi dừng job thì `raise`. Trường hợp bỏ qua được thì print ⚠️ rồi `return` / `break`.
- Trong `except` luôn `raise ... from e`; in lỗi gốc bằng `{e}`, không dùng `{str(e)}`.
- Extract gắn cờ `error.retryable` rồi `raise error from e`; DAG đọc cờ này để quyết định thử lại.
- Không print lại câu sắp raise. Chỉ entrypoint in traceback và `sys.exit(1)`.

  ```python
      # Initialize Google BigQuery client
      try:

          print(
              "🔍 [PLUGIN] Initializing Google BigQuery client for project "
              f"{project}..."
          )

          self.client = bigquery.Client(project=project)

          print(
              "✅ [PLUGIN] Successfully initialized Google BigQuery client for project "
              f"{project}."
          )

      except Exception as e:

          raise RuntimeError(
              "❌ [PLUGIN] Failed to initialize Google BigQuery client for project "
              f"{project} due to "
              f"{e}."
          ) from e
  ```

### Extract

- Hai khối, mỗi khối có comment tiêu đề: `# Initialize {Source} ... client` và `# Make {Source} ... API call for ...`.
- Khối init bọc `try/except`; lỗi init luôn `retryable = False`.
- `fields` / `params` khai báo thành biến list/dict, **mỗi phần tử một dòng**, ngay trước lời gọi API.
- Xử lý lỗi API theo đúng thứ tự, mỗi nhánh có comment: `# Expired token` → `# Retryable API error` (HTTP ≥ 500 hoặc mã throttling, tập mã viết mỗi số một dòng) → `# Non-retryable API error` → `except Exception` với comment `# Unknown non-retryable error`. Mã lỗi cụ thể của từng API ghi ở Phần 2.
- Lỗi được tạo rồi gắn cờ trước khi raise:
  ```python
  error = RuntimeError("... then this request is eligible to retry.")

  error.retryable = True

  raise error from e
  ```
- Response API → `rows: list[dict]` → `pd.DataFrame(rows)`; log `Successfully extracted ... with {len(df)} row(s)`.

### Transform

- Mở đầu bằng khối validate cố định: log `Validating column(s) ...`, `if df.empty: raise ValueError(...)`, rồi `required_cols` / `actual_cols` / `missing_cols` / `extra_cols` (set, mỗi phần tử một dòng), log shape và số cột, `raise ValueError` nếu thiếu cột.
- `df = df.copy()` trước khi sửa; ép kiểu bằng `pd.to_numeric(..., errors="coerce").fillna(0)`; ngày → `date`, `year`, `month` (`%Y-%m`).
- Bỏ cột thô bằng `df.drop(columns=[...], errors="ignore")`. Kết thúc bằng log `Successfully transformed ... with {len(df)} row(s).`

### Load

- Khuôn cố định: kiểm tra `df.empty` → log `⚠️ ... loading will be suspended.` rồi `return`; log `🔄 [LOADER] Loading ...`; gọi `InternalGoogleBigqueryLoader().load(df=, direction=, mode="upsert", keys=[...], partition={...}, cluster=[...])`.

### DAG

- Hằng số cấu hình viết hoa **ngay trong hàm**: `DAGS_INSIGHTS_ATTEMPTS = 3`, `DAGS_INSIGHTS_COOLDOWN = 60`.
- Mỗi entity là một khối `# ETL for {Source} ... {entity}`, bên trong có các mốc comment `# Extract`, `# Transform`, `# Load` (thụt lề **lùi về mức 8 khoảng trắng** dù code nằm sâu hơn).
- Vòng retry viết tay: `for attempt in range(1, N + 1)` → `try` → `except` đọc `getattr(e, "retryable", False)` → raise khi không retry được hoặc hết lượt → `wait_to_retry = 60 + (attempt - 1) * 30` → `time.sleep`.
- Với danh sách ID: `remaining_*_ids` / `failed_*_ids` / `total_*_ids: set[str]`, gom kết quả vào `dfs_*` rồi `pd.concat(..., ignore_index=True)`.
- Chuỗi đích BigQuery là biến bắt đầu bằng gạch dưới, ghép bằng nhiều f-string:
  ```python
  _page_insights_direction = (
      f"{PROJECT}."
      f"{COMPANY}_dataset_facebook_social_raw."
      f"{COMPANY}_table_facebook_social_{DEPARTMENT}_{ACCOUNT}_page_insights"
  )
  ```
- DAG tổng chạy các DAG con bằng `ThreadPoolExecutor` + `future.result()`.

### Entrypoint (`main.py`, backfill)

- Kiểm tra env bằng `if not all([...]): raise EnvironmentError("❌ [MAIN] ...")`.
- Thứ tự: resolve khoảng ngày (MODE hoặc argparse) → init Secret Manager → đọc từng secret (mỗi secret một khối `secret_*_id` / `secret_*_name` / `try`) → `# Execute DAGS`.
- Cuối file:
  ```python
      # Entrypoint
  if __name__ == "__main__":

      try:

          main()

      except Exception:

          print("❌ [MAIN] Failed to execute ... due to...")

          traceback.print_exc()

          sys.exit(1)
  ```

### Plugin (class)

- Tên class theo mục **Naming Convention**; method public `load`, method nội bộ `_init_client`, `_check_*`, `_create_*`, `_handle_*`, `_write_*`.
- Các phần đánh số bằng comment `# 1.1. Initialize`, `# 1.2. Loader`, `# 1.3. Workflow`, `    # 1.3.1. ...`.

### Chuỗi, biến và tập hợp

- Chuỗi luôn dùng nháy kép; list/dict/set nhiều phần tử viết **mỗi phần tử một dòng** kèm dấu phẩy cuối.
- Tên biến tả rõ nghĩa và dài (`ad_insights_session`, `df_campaign_metadatas`, `secret_token_response`), ID luôn kiểu `str`.
- Chấp nhận lặp code giữa các file để mỗi file đọc độc lập được — **không gom helper**.

## Git, versioning & commit

### Branch

- Mỗi major version có một branch phát triển `branch_{X}x`. Không commit thẳng lên `main`.
- `main` = production; chỉ nhận code đã ổn định từ `branch_{X}x`.

### Versioning `X.Y.Z` (bắt đầu từ `1.0.0`)

| Phần | Tăng khi | Ví dụ | Reset |
|---|---|---|---|
| `X` (major) | Thay đổi **lớn về kiến trúc**: đổi cấu trúc raw/mart, đổi data contract với SaaS, đổi cơ chế auth/orchestration | `1.4.2 → 2.0.0` | `Y = 0`, `Z = 0`, mở branch mới `branch_{X}x` |
| `Y` (minor) | Thay đổi **vừa về tính năng**: thêm entity/metric/mart, thêm MODE, thêm bước DAG | `1.4.2 → 1.5.0` | `Z = 0` |
| `Z` (hotfix) | **Bản vá (hotfix)**: sửa lỗi nhỏ, không đổi tính năng | `1.4.2 → 1.4.3` | – |

- Bản phát hành chỉ tăng `Z` (`Z + 1`) gọi là **bản vá (hotfix)**.
- Nguồn version duy nhất: tag image trong `cloudbuild.yaml` (`_IMAGE: .../{repo}/vX.Y.Z`).
- Khi phát hành lên `main`: cập nhật `cloudbuild.yaml` và gắn git tag `vX.Y.Z`.

### Commit message

- **Đúng một câu tiếng Anh hoàn chỉnh**, **bắt đầu bằng động từ ở thì quá khứ** (Added, Updated, Fixed, Refactored, Removed, Renamed, Moved…).
- **Không dùng bất kỳ dấu câu nào**: không dấu phẩy, chấm, chấm phẩy, hai chấm, gạch nối, ngoặc, không có dấu chấm cuối câu. Không dùng tiền tố kiểu `feat:` / `fix:`.
- Nối các ý bằng từ nối như `and`, `with`, `for`, `to`, `in`, `from`.
- Không viết tên file có dấu chấm (vd. `dbt_project.yml`) — mô tả bằng chữ (vd. `dbt project config`).
- Một commit = một thay đổi có ý nghĩa; nếu câu cần quá nhiều `and` thì tách commit.
- **Không thêm bất kỳ dòng trailer nào** (kể cả `Co-Authored-By` ghi credit Claude) — message chỉ gồm đúng một câu.

Ví dụ đúng:

```
Added page insights extraction with metric fallback for deprecated metrics
Fixed duplicated post snapshots when post insights retry failed post ids
Updated dbt marts to expose followers count and engagement rate for SaaS dashboard
```

Ví dụ sai:

```
feat: add page insights            # tiền tố + không phải thì quá khứ
Added page insights, post insights # dấu phẩy
Fixed bug.                         # dấu chấm + không đủ ý
Add retry logic                    # không phải thì quá khứ
```

---
# PHẦN 2 — RIÊNG CHO `etl-google-ads`

## 1. Mục tiêu

Lấy insights theo ngày và metadata cấp campaign của Google Ads theo từng tài khoản (customer), ghi raw vào BigQuery, chạy dbt ra 1 bảng mart campaign cho SaaS dashboard và `etl-budget-reconcile` đọc.

## 2. Vị trí trong hệ thống

```
Google Ads API ─► etl-google-ads ─► BigQuery raw ─► dbt ─► BigQuery mart ─┬─► SaaS dashboard (chỉ đọc)
(gRPC, GAQL)      (main / backfill)                                        └─► etl-budget-reconcile
```

- Bảng mart là **data contract** (người dùng xác nhận): đổi tên / xoá cột, đổi kiểu cột, đổi grain hay đổi nghĩa metric là thay đổi major. Thêm cột cũng phải báo cho các bên đọc.
- SaaS chỉ đọc mart; không đọc raw, không gọi hay điều khiển ETL.
- Một số chỉ số cần đồng bộ giữa Facebook, Google, TikTok được xử lý ở pipeline riêng `etl-budget-reconcile`: `stg_ads_spend` của repo đó tìm mọi bảng `%_all_all_campaign_performance` trong các dataset `%_api_mart`, đọc theo tên cột `platform`, các cột tách từ tên campaign, `month`, `year`, `spend`, `campaign_status` (so `'🟢'`), rồi `sum(spend)` không phân biệt `currency`. Giữ nguyên tên, nghĩa và giá trị các cột này; khi đổi phải sửa đồng thời repo đó.

## 3. Trong phạm vi / Ngoài phạm vi

| Trong phạm vi | Ngoài phạm vi |
|---|---|
| Insights theo ngày cấp campaign | Cấp ad group, ad, keyword, search term, asset (code không lấy) |
| Metadata campaign (tên, trạng thái, các cột tách từ tên) | Tạo hoặc sửa chiến dịch trên Google Ads |
| dbt mart campaign | Dữ liệu Facebook (`etl-facebook-ads`) |

## 4. Cấu trúc repo

```
main.py                    # Entrypoint production, chạy theo MODE
backfill/
  backfill_google_ads.py   # Chạy tay theo --start_date / --end_date
dags/
  dags_google_ads.py       # DAG duy nhất: insights → metadata → dbt, chạy tuần tự
etl/                       # extract_* / transform_* / load_* cho campaign_insights và campaign_metadata
plugins/google_bigquery.py # Loader BigQuery: tạo dataset/bảng, UPSERT (chép từ repo chuẩn)
dbt/
  run.py                         # Gọi `dbt build` bằng subprocess
  dbt_project.yml, profiles.yml  # Cấu hình dbt, vars lấy từ env; profiles.yml ghi cứng project GCP
  models/stg                     # Ephemeral: union bảng raw insights và bảng raw metadata của mọi tài khoản
  models/int                     # Ephemeral: join insights với metadata theo department, account, customer_id, campaign_id
  models/mart                    # Bảng mart
auth/google_ads_oauth.py   # Script chạy tay một lần trên máy local: sinh payload OAuth (refresh_token)
docs/                      # Hướng dẫn theo tầng (code là chuẩn khi lệch)
requirements/base.in       # Dependency trực tiếp ghim `==`; base.txt bị gitignore
Dockerfile                 # Python 3.13 (f-string lồng nháy kép, cần từ 3.12)
.dockerignore              # Loại venv, .git, cache, auth/*.json, base.txt khỏi build context
cloudbuild.yaml            # Chỉ build và push image, không deploy Job
```

- `Dockerfile` chạy `pip-compile` mỗi lần build. `base.in` ghim `==` mọi thư viện trực tiếp (kể cả `dbt-core`); thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép.
- Luôn chạy từ thư mục gốc: `dbt/run.py` dùng `cwd="dbt"`, backfill chạy bằng `python -m backfill.backfill_google_ads`.
- Thư mục `dbt/` che package `dbt` của dbt-core: chỉ gọi dbt qua CLI, không import dbt-core trong Python.
- `auth/oauth2_desktop_client.json` (client secret OAuth) chỉ nằm trên máy local và bị gitignore; không đọc, không chép nội dung file này.

## 5. Luồng DAG

`dags_google_ads` là DAG duy nhất, mọi bước chạy **tuần tự** cho một tài khoản:

| Bước | Nội dung |
|---|---|
| 1. Insights từng ngày | extract → transform → load, nghỉ 60 giây giữa các ngày; gom `campaign_id` |
| 2. Metadata | campaign ← toàn bộ `campaign_id` gom được, mỗi lượt một lần gọi `search` |
| Cuối | `dbt build --select tag:campaign` |

- Khung DAG theo `etl-facebook-ads`; chỗ nào khác là do đặc điểm riêng của Google.
- **Một DAG duy nhất, giữ cấu trúc chung:** repo chỉ có `dags_google_ads.py`, không tách DAG con `_dags_{entity}.py` và không có DAG tổng chạy bằng `ThreadPoolExecutor` như Phần 1 mô tả; bên trong vẫn giữ đúng các khối `# ETL for ...`, mốc `# Extract` / `# Transform` / `# Load`, vòng retry viết tay. Hiện chưa có kế hoạch mở rộng entity: **chủ ý, không sửa** (xem K08). Khi thêm entity (vd. ad group) thì tách DAG con và DAG tổng theo Phần 1.
- Insights retry 3 lần, chỉ khi lỗi có `retryable=True`; chờ `60 + (attempt - 1) * 30` giây (60 rồi 90 giây).
- Metadata retry 3 lần, chờ 60 rồi 90 giây: extract trả ID lỗi tạm thời qua `df.attrs["failed_campaign_ids"]` và `df.attrs["retryable"]`, DAG chỉ gọi lại các ID đó. **Riêng Google:** một lần `search` lấy mọi ID nên kết quả là tất cả hoặc không có gì; lỗi tạm thời thì mọi ID của lượt đó vào `failed_campaign_ids`.
- Metadata dừng job khi: token hết hạn hoặc lỗi non-retryable (extract `raise`), hoặc hết lượt mà không lấy được dòng nào (`no row extracted`).
- Cả khoảng ngày không có `campaign_id`: DAG dừng sớm, không lấy metadata, không chạy dbt.
- Ngày extract trả DataFrame rỗng thì bỏ qua ngày đó, không retry.

## 6. Quy ước riêng

- **Env:** `PROJECT`, `COMPANY`, `DEPARTMENT`, `ACCOUNT`; `main.py` cần thêm `MODE`. `stg` tách department và account từ tên bảng theo `_` (vị trí 3 và 4), nên `COMPANY`, `DEPARTMENT`, `ACCOUNT` **không được chứa dấu gạch dưới**.
- **Tên hàm entrypoint:** `main()` và `backfill()` được miễn quy tắc 3 từ, giống các repo ETL khác. Method của plugin giữ đúng quy tắc mục Plugin của Phần 1 (`load`, `_init_client`, `_check_*`, `_create_*`, `_handle_*`, `_write_*`) và giữ nguyên tên như repo chuẩn; không áp quy tắc 3 từ cho method.
- **MODE** (giờ `Asia/Ho_Chi_Minh`):

  | MODE | Khoảng ngày |
  |---|---|
  | `today` | Hôm nay |
  | `last3days` / `last7days` | 3 / 7 ngày, kết thúc hôm qua |
  | `thismonth` | Từ ngày 1 đến hôm nay |
  | `lastmonth` | Trọn tháng trước |

- **Secret** (bản `latest`):
  - `{COMPANY}_secret_{DEPARTMENT}_google_account_id_{ACCOUNT}`: customer ID; code bỏ dấu `-` và khoảng trắng.
  - `{COMPANY}_secret_all_google_token_access_user`: JSON dùng chung cả công ty gồm `developer_token`, `client_id`, `client_secret`, `refresh_token`, `login_customer_id` (tài khoản MCC). Sinh bằng `auth/google_ads_oauth.py`.
- **Raw:** `{PROJECT}.{COMPANY}_dataset_google_api_raw.{COMPANY}_table_google_{DEPARTMENT}_{ACCOUNT}_{hậu tố}`. Insights chia **mỗi tháng một bảng** (`m{MM}{YYYY}`), partition ngày theo `date`; metadata một bảng, không partition.
- **Mart:** `{COMPANY}_dataset_google_api_mart.{COMPANY}_table_google_all_all_campaign_performance`, gộp mọi tài khoản và **dựng lại toàn bộ** mỗi lần chạy. Dataset lấy từ `profiles.yml`.
- **Múi giờ dữ liệu:** `segments.date` là ngày theo múi giờ tài khoản Google Ads. Raw lưu `date` dạng TIMESTAMP 00:00 UTC, mart đổi về DATE. Không quy đổi sang giờ Việt Nam. Múi giờ của từng tài khoản nằm ở cột `time_zone` (lấy từ `customer.time_zone` trong lời gọi `search` metadata sẵn có, L13), `stg_campaign_metadata` gán theo customer, mart đặt ngay sau `year`. Không cộng hoặc so số liệu theo ngày giữa các `time_zone` khác nhau. `main.py` tính MODE theo `Asia/Ho_Chi_Minh`: tài khoản khác múi giờ có thể bị lệch ngày ở `today`; tính MODE theo múi giờ từng tài khoản để bản 3.x.x cùng vấn đề nhiều tài khoản.
- **Tiền:** API trả `cost_micros`; extract chia `1_000_000`, transform giữ nguyên số lẻ và ép `spend` thành `float64` (L11, thay K02). Đơn vị tiền nằm ở cột `currency`, lấy từ `customer.currency_code` trong lời gọi `search` metadata sẵn có; `stg_campaign_metadata` gán theo customer. Đồng bộ L13 của `etl-facebook-ads` và L14 của `etl_tiktok_ads`: tài khoản USD hoặc tiền tệ có phần lẻ vẫn chạy đúng. Không cộng `spend` giữa các `currency` khác nhau.
- **Vùng BigQuery:** `asia-southeast1`.
- **Project GCP của dbt:** `profiles.yml` ghi cứng project production, không đọc `PROJECT`. Mọi Job đều chạy trên project này vì quy tắc đặt tên dataset, bảng và secret áp dụng cho project đó: **chủ ý, không sửa** (xem K01). Job chạy với `PROJECT` khác sẽ ghi raw một nơi còn dbt đọc raw và ghi mart ở project ghi cứng.

## 7. Bảng dữ liệu

UPSERT = DELETE theo khoá rồi `WRITE_APPEND`, không nằm trong một transaction. **Chủ ý, không sửa** (xem K09), đồng bộ `etl-facebook-ads`: `today` và `last3days` chạy lại thường xuyên nên tự bù số thiếu nếu job lỗi giữa DELETE và APPEND; plugin giống hệt repo chuẩn. Schema raw suy từ DataFrame lúc tạo bảng.

### Raw

| Hậu tố | Grain | Khoá UPSERT | Partition / Cluster | Cột |
|---|---|---|---|---|
| `campaign_m{MM}{YYYY}` | ngày × campaign | `date` | `date` / `campaign_id` | `date`, `customer_id`, `campaign_id`, `channel_type`, `impressions`, `clicks`, `spend` (`FLOAT64`), `conversions`, `conversion_value`, `year`, `month` |
| `campaign_metadata` | campaign | `customer_id`, `campaign_id` | – / `campaign_id` | `customer_id`, `campaign_id`, `campaign_name`, `campaign_status`, `currency`, `time_zone`, `platform` (`Google`), các cột tách từ tên |

- Metadata chỉ giữ giá trị mới nhất.
- Cột tách từ `campaign_name` theo dấu `|` (đếm từ 0, thiếu thì `unknown`): 0 `objective`, 1 `budget_group`, 2 `region`, 3 `category_level_1`, 6 `optimization`, 7 `track`, 8 `pillar`, 9 `group` (bỏ 4 và 5). Quy ước đặt tên campaign giống hệt giữa các repo ETL quảng cáo (người dùng xác nhận), nên giữ đúng vị trí như `etl-facebook-ads`.

### Mart (data contract với SaaS và `etl-budget-reconcile`)

| | `..._google_all_all_campaign_performance` |
|---|---|
| Model | `mart_campaign_insights` (`stg_campaign_insights` + `stg_campaign_metadata` → `int_campaign_insights` → mart) |
| Grain | ngày × campaign |
| Partition / Cluster | `date` / `customer_id`, `campaign_id` |
| Thời gian | `date` (DATE), `month` (`YYYY-MM`), `year`, `time_zone` |
| Định danh | `department`, `account`, `customer_id`, `campaign_id`, `campaign_name`, `campaign_status`, `channel_type` |
| Metric | `impressions`, `clicks` (`INT64`), `spend` (`FLOAT64`), `currency`, `conversions`, `conversion_value` (`FLOAT64`) |
| Từ tên campaign | `platform`, `objective`, `region`, `budget_group`, `category_level_1`, `optimization`, `track`, `pillar`, `group` |

- `campaign_status`: 🟢 ENABLED, ⚪ PAUSED, 🔴 REMOVED, ❓ còn lại hoặc thiếu metadata.
- `channel_type` (`campaign.advertising_channel_type`: SEARCH, DISPLAY, PERFORMANCE_MAX, …) lấy từ raw insights và đưa lên mart để phân theo loại campaign (L12). Nếu sau này cần `campaign.serving_status` thì làm thành tính năng riêng: thêm vào GAQL, transform, dbt; giữ dataset cũ thì phải `ALTER TABLE ... ADD COLUMN` trước khi deploy vì plugin `WRITE_APPEND` không cho thêm cột.
- `conversions`, `conversion_value` lấy theo cột Conversions mặc định của tài khoản (không chọn conversion action hay mô hình phân bổ), mart cộng chung giữa các campaign như hiện tại: người dùng chọn giữ nguyên.

## 8. Lưu ý Google Ads API

- **SDK và phiên bản:** `google-ads` (gRPC), `GoogleAdsClient.load_from_dict` không chỉ định version nên dùng mặc định của SDK. `base.in` ghim `google-ads==31.0.0` nên API là `v24`. Google tắt mỗi phiên bản API sau khoảng một năm: tới lúc đó job lỗi cho tới khi nâng SDK, và mỗi lần nâng phải kiểm tra lại GAQL và bảng phân loại lỗi bên dưới. Nâng SDK **thủ công** theo checklist ở `docs/requirements.md` (comment ngay trên dòng `google-ads` trong `base.in` ghi phiên bản API mặc định); không dùng `~=` để giữ tính tất định, không ghim thêm `version` trong `load_from_dict` vì `==` đã khoá API.
- **Insights:** `GoogleAdsService.search_stream`, mỗi lần một ngày, không đặt timeout riêng. GAQL `FROM campaign`: `segments.date`, `customer.id`, `campaign.id`, `campaign.advertising_channel_type`, `metrics.impressions`, `metrics.clicks`, `metrics.cost_micros`, `metrics.conversions`, `metrics.conversions_value`, lọc `segments.date BETWEEN`.
- **Metadata:** `GoogleAdsService.search`, **một lần gọi** cho mọi ID bằng `WHERE campaign.id IN (...)`. GAQL: `campaign.id`, `campaign.name`, `campaign.status`, `customer.id`, `customer.currency_code`, `customer.time_zone`.
- **Phân loại lỗi:** dùng mã riêng của Google, **xét lỗi xác thực trước tiên**, bóc tách càng chi tiết càng tốt; khung comment giữ như Phần 1 (`# Expired token` → `# Retryable API error` → `# Non-retryable API error` → `# Unknown non-retryable error`) để gần tương đồng với các repo khác. Mỗi lỗi trong `GoogleAdsException` được đọc thành `{error_field}.{ENUM}` (vd. `quota_error.RESOURCE_EXHAUSTED`) bằng `WhichOneof("error_code")` và in kèm `request_id`.

  | Nhánh | Điều kiện | `retryable` |
  |---|---|---|
  | `# Expired token` | `GoogleAdsException` có bất kỳ `authentication_error.*`; `RefreshError`; `grpc.RpcError` có details chứa `Getting metadata from plugin failed` | `False` |
  | `# Retryable API error` | `internal_error.INTERNAL_ERROR`, `internal_error.TRANSIENT_ERROR`, `internal_error.DEADLINE_EXCEEDED`, `quota_error.RESOURCE_EXHAUSTED`, `quota_error.RESOURCE_TEMPORARILY_EXHAUSTED`, `quota_error.EXCESSIVE_SHORT_TERM_QUERY_RESOURCE_CONSUMPTION` | `True` |
  | `# Non-retryable API error` | Mọi `GoogleAdsException` còn lại (vd. `authorization_error.*`, `request_error.*`, `query_error.*`) | `False` |
  | `# Retryable request error` | `grpc.RpcError` không có `GoogleAdsFailure`, status `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `RESOURCE_EXHAUSTED`; `TimeoutError`, `ConnectionError` của Python | `True` |
  | `# Non-retryable request error` | `grpc.RpcError` với status khác | `False` |
  | `# Unknown non-retryable error` | Mọi lỗi khác | `False` |

  - Refresh token hết hạn / bị thu hồi **không** đến code dưới dạng `GoogleAdsException` hay `RefreshError`: gRPC bọc nó thành `grpc.RpcError` status `UNAVAILABLE` (cùng status với lỗi mạng). Vì vậy nhánh `# Expired token` của `grpc.RpcError` phải đứng **trước** nhánh retry theo status.
  - Trường lỗi phải có thật trong `ErrorCode` của SDK: truy cập trường không tồn tại báo `AttributeError` ngay trong khối `except`. Khi nâng SDK, kiểm tra lại các trường và enum trong bảng trên.
- **Bảo mật token:** đã kiểm tra mã nguồn SDK. `developer-token` và access token OAuth nằm trong **header gRPC**, `refresh_token` nằm trong **body** request làm mới token, không nằm trong URL. `GoogleAdsException` chỉ giữ lỗi gRPC, `failure` và `request_id`; `RefreshError` chỉ giữ mã lỗi và mô tả do máy chủ OAuth trả về. Vì vậy repo này **không cần ngoại lệ** "không in `{e}`, dùng `from None`" như `etl-facebook-ads`: áp dụng nguyên quy tắc raise ở Phần 1. Vẫn không in `google_ads_credentials` hay `google_ads_config` ra log. Riêng `auth/google_ads_oauth.py` in payload ra màn hình theo thiết kế, chỉ chạy trên máy local tin cậy.
- **Log `customer_id`:** customer ID được in ở mọi tầng (entrypoint, DAG, extract, loader) để biết tài khoản nào lỗi. Customer ID không phải thông tin xác thực, giống `etl-facebook-ads` in `account_id`: **chủ ý, không sửa** (xem K04). Nếu log được chia sẻ ra ngoài công ty thì che ID ở cả hai repo cùng lúc.
- **Giới hạn gọi API:** code không đọc hạn mức, chỉ nghỉ 60 giây giữa các ngày insights. Developer token đang ở mức truy cập **Standard**, người dùng xác nhận đủ dùng (xem K06).

## 9. Chưa theo chuẩn Phần 1

**Đây là nợ cần sửa. Code mới không được bắt chước.**

Đã rà soát toàn repo (Bước 3): lỗi đã sửa nằm ở Phần 3 (L01–L11, T01–T15), các điểm chủ ý giữ nguyên nằm ở bảng K (K01–K08). Còn lại các nợ dưới đây, người dùng chọn chưa làm.

### Ảnh hưởng dữ liệu hoặc bảo mật

Không còn nợ.

### Văn phong và vận hành

| File:dòng | Quy tắc bị lệch | Cách sửa đề xuất |
|---|---|---|
| Toàn repo (không có thư mục `tests/`) | Phần 1: "Unit test không gọi API thật" nhưng repo chưa có unit test nào; mọi kiểm thử trong các lần sửa chạy bằng script tạm | Thêm `tests/` với pytest: lỗi thật của SDK `google-ads` cho 2 file extract (kiểu lỗi L01 chỉ bắt được bằng `GoogleAdsFailure` thật), `assert_frame_equal` cho 2 file transform, client giả cho các kịch bản DAG (retry insights, retry metadata, `no row extracted`), không gọi API thật |
| `dbt/models` (không có file `.yml`) | Chưa có dbt test: `dbt build` chạy nhưng không kiểm tra gì; metadata trùng dòng sẽ nhân đôi `spend` ở mart (như L04 của `etl-facebook-ads`) mà không bị phát hiện | Thêm `schema.yml`: `unique` theo `department`, `account`, `customer_id`, `campaign_id` cho `stg_campaign_metadata` (hoặc kiểm tra số dòng `int` bằng `stg_campaign_insights`); `not_null` cho `date`, `campaign_id` ở mart |
| Repo (`git tag` trống) | Phần 1: khi phát hành lên `main` phải gắn git tag `vX.Y.Z`; hiện version chỉ nằm trong `cloudbuild.yaml` (`v2.1.0`, người dùng chọn minor), chưa có tag nào | Gắn tag `v2.1.0` khi merge `branch_2x` vào `main` |

## 10. Việc còn mở

- **Nhiều tài khoản (để bản 3.x.x):** production có bao nhiêu tài khoản / Job, các Job có chạy trùng giờ không, có dùng chung một MCC (`login_customer_id`) không? Mọi Job dựng lại cùng bảng mart, hai Job chạy dbt cùng lúc có thể ghi đè nhau. Ngày 10/12/2026 raw chỉ có 1 tài khoản. Người dùng chọn xử lý từ bản 3.x.x trở đi.
- **Múi giờ:** đã lưu `time_zone` lên mart (L13), chưa biết các tài khoản có cùng múi giờ không. Sau khi chạy lại dataset, kiểm tra bằng `select distinct account, time_zone` trên mart; nếu có tài khoản khác `Asia/Ho_Chi_Minh` thì xử lý cách tính MODE ở bản 3.x.x.

---

# PHẦN 3 — NHẬT KÝ CAN THIỆP CỦA CLAUDE

- **Mục đích:** ghi lại lỗi Claude đã sửa, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.2` là bản cuối của `etl-google-ads` chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp ở mục **Nhật ký `etl-google-ads`** và xoá nợ tương ứng ở mục 9. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.
- Mục **Tham chiếu từ etl-facebook-ads** chỉ dùng làm danh sách kiểm tra, không ghi thêm vào đó.

## Nhật ký `etl-google-ads`

### Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | v2.1.0 | Extract đọc `failure.error_code.resource_exhausted`, `server_error`, `timeout_error`, nhưng các trường này không có trong `ErrorCode` của SDK. Mọi `GoogleAdsException` không phải `internal_error` (xác thực, hạn mức, quyền, request) làm chính khối `except` báo `AttributeError: Unknown field for ErrorCode`: câu lỗi vô nghĩa, không có cờ `retryable`, lỗi hạn mức không bao giờ được retry | Trong extract, liệt kê mọi trường `error_code.*` được đọc và so với `ErrorCode.pb(ErrorCode()).DESCRIPTOR.fields` của bản SDK đang dùng; kiểm thử bằng `GoogleAdsFailure` thật của SDK, không dùng object tự chế | 2 file extract đọc mã lỗi bằng `WhichOneof("error_code")` thành `{error_field}.{ENUM}`, phân loại theo tập mã viết mỗi mã một dòng; mọi `GoogleAdsException` không khớp đều thành non-retryable thay vì rơi khỏi khối `except` |
| L02 | v2.1.0 | Lỗi mạng của gRPC đến dưới dạng `grpc.RpcError` (`UNAVAILABLE`, `DEADLINE_EXCEEDED`), không phải `TimeoutError` / `ConnectionError` của Python, nên nhánh retry lỗi mạng không bao giờ chạy: lỗi mạng thoáng qua làm DAG dừng trước metadata và dbt | Với SDK gRPC, tìm extract chỉ bắt `TimeoutError` / `ConnectionError` mà không bắt `grpc.RpcError`; giả lập `grpc.RpcError` có `code()` trả `UNAVAILABLE` | Thêm nhánh `grpc.RpcError`: status `UNAVAILABLE`, `DEADLINE_EXCEEDED`, `INTERNAL`, `RESOURCE_EXHAUSTED` là retryable, status khác non-retryable kèm details; giữ nhánh `TimeoutError`, `ConnectionError` |
| L03 | v2.1.0 | Lỗi xác thực không được xét trước: `authentication_error` nằm sau nhánh retryable nên response có cả lỗi xác thực và lỗi hạn mức bị retry; refresh token hết hạn đến dưới dạng `grpc.RpcError` `UNAVAILABLE` (cùng status lỗi mạng) và rơi vào lỗi không xác định, câu lỗi không chỉ cách khắc phục. Nếu chỉ sửa L02 mà không xét xác thực trước thì token hết hạn sẽ bị retry | Kiểm tra thứ tự nhánh: lỗi xác thực phải đứng đầu; giả lập credentials có `refresh()` báo `RefreshError` qua một server gRPC localhost và xem lỗi đến code dưới dạng gì | Nhánh `# Expired token` đứng đầu ở cả `GoogleAdsException` (mọi `authentication_error.*`), `RefreshError` và `grpc.RpcError` có details `Getting metadata from plugin failed`; `retryable = False`, câu lỗi chỉ dẫn sinh lại credentials bằng `auth/google_ads_oauth.py` |
| L04 | v2.1.0 | DAG insights chờ `2 ** attempt` giây (2 rồi 4 giây) giữa các lần retry thay vì 60 rồi 90 giây theo Phần 1. Sau L01, L02, lỗi hạn mức và lỗi mạng mới thật sự được retry: 3 lần thử dồn trong khoảng 6 giây nên gần như chắc chắn hết lượt, DAG dừng, các ngày sau, metadata và dbt không chạy | Trong DAG, tìm `wait_to_retry = ` và so với `60 + (attempt - 1) * 30`; so giữa khối insights và khối metadata trong cùng file | `wait_to_retry = 60 + (attempt - 1) * 30` như khối metadata và `etl-facebook-ads` |
| L05 | v2.1.0 | Metadata không bao giờ retry: DAG đọc `getattr(df, "failed_campaign_ids")` (DataFrame không có thuộc tính này nên luôn ra `[]`), còn extract `raise` ngay; một lỗi mạng hay hạn mức thoáng qua làm DAG dừng trước dbt, mart giữ số cũ. Cùng dạng L07 của `etl-facebook-ads` | Trong DAG, tìm `getattr(df` đọc `failed_*_ids` hoặc `retryable`, rồi kiểm tra extract có thật sự trả về qua `df.attrs` không | Extract metadata: 4 nhánh retryable trả DataFrame rỗng với `df.attrs["failed_campaign_ids"]` là mọi ID của lượt gọi (riêng Google: một lần `search` cho mọi ID) và `df.attrs["retryable"] = True`; nhánh token hết hạn và non-retryable vẫn `raise`. DAG đọc `df.attrs` theo khung `etl-facebook-ads` |
| L06 | v2.1.0 | Không lấy được dòng metadata nào thì `pd.concat([])` báo `ValueError: No objects to concatenate`, câu lỗi không cho biết bước nào hỏng. Câu ❌ hết lượt ghi "DAG execution will be suspended" trong khi DAG vẫn chạy tiếp; câu ✅ chia cho số ID còn lại nên tỉ lệ sai sau retry | Trong DAG, tìm `pd.concat(dfs_*` mà phía trước không kiểm tra list rỗng; so câu log với lệnh `break` / `raise` ngay sau nó | Thêm khối `if not dfs_campaign_metadata and (...)` raise `no row extracted`; câu hết lượt đổi thành ⚠️ `remaining campaign_id(s) will be skipped`; câu ✅ chia cho `len(total_campaign_ids)`, theo `etl-facebook-ads` |
| L07 | v2.1.0 | Mart `..._google_all_all_campaign_performance` gộp insights của mọi tài khoản cùng `COMPANY` (`stg` dùng `LIKE`) và dựng lại toàn bộ mỗi lần chạy, nhưng `int_campaign_insights` chỉ join bảng metadata ghép từ `var('department')`, `var('account')` của Job đang chạy. Một company có nhiều department và tài khoản, mỗi tài khoản một Job, nên sau mỗi lần chạy tài khoản khác mất `campaign_name`, phân loại (NULL) và `campaign_status` thành ❓; metric vẫn đúng. Nhánh rỗng của `stg_campaign_insights` thiếu cột `date`, thiếu `from` và lệch kiểu `spend`, `conversions`, `conversion_value` so với raw. Cùng dạng L01 của `etl-facebook-ads` | Trong `dbt/models`, tìm `var('account')` hoặc `var('department')` ở bảng được join trong khi `stg` gộp bằng `LIKE` và mart có tên `all_all`; so cột và kiểu của nhánh rỗng trong `stg_*` với nhánh có bảng. Trên BigQuery: mart có nhiều `account` nhưng chỉ một tài khoản có `campaign_name` | Thêm `stg_campaign_metadata` gộp mọi bảng `{company}_table_google_%_campaign_metadata`, tách `department`, `account` từ tên bảng, ép cột về `string`, nhánh rỗng `from (select 1) where false`; `int_campaign_insights` join theo `department`, `account`, `customer_id`, `campaign_id`. Không thêm `qualify row_number()` (L04 của `etl-facebook-ads`) vì DAG Google chạy tuần tự và mỗi tài khoản một bảng metadata. Nhánh rỗng `stg_campaign_insights` thêm `date`, `from (select 1)`, sửa kiểu `spend` INT64, `conversions` và `conversion_value` FLOAT64. Raw không đổi, mart đúng lại từ lần chạy dbt kế tiếp, không cần backfill |
| L08 | v2.1.0 | `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build. `google-ads` quyết định phiên bản Google Ads API (`load_from_dict` không chỉ định `version`), nên build ngày khác có thể tự lên API mới, đổi trường GAQL hoặc mã lỗi mà extract đọc (trường không tồn tại báo `AttributeError` như L01). `dbt-core` không được khai báo, chỉ có nhờ `dbt-bigquery` kéo theo, có thể lên dbt 2.x. Cùng dạng L10 của `etl-facebook-ads` | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit; kiểm tra `dbt-core` có được khai báo riêng không | Ghim `==` 15 thư viện trực tiếp, thêm `dbt-core==1.11.11`, theo đúng bản trong `base.txt` local đã dùng để kiểm thử (`google-ads==31.0.0`, API `v24`); thêm marker `python_version` cho `google-ads`, `grpcio`, `orjson`. `pip-compile` trên `base.in` mới giải được, 15 thư viện trực tiếp và `protobuf` trùng `base.txt`. Không commit `base.txt`, không sửa `Dockerfile`. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L09 | v2.1.0 | `transform_campaign_insights.py` ép kiểu bằng `.astype(...)` thay vì `pd.to_numeric(..., errors="coerce").fillna(0)` theo Phần 1: chỉ một giá trị rỗng hoặc sai định dạng (`clicks` là `None`, `cost` là `None`, `conversions` là chuỗi) làm cả ngày báo `IntCastingNaNError` / `TypeError` / `ValueError` không có cờ `retryable`, DAG dừng trước metadata và dbt. `required_cols` chỉ có `date` trong khi code dùng thêm 7 cột, nên thiếu cột thì validate vẫn báo ✅ rồi lỗi `KeyError` không có tag; `drop` thiếu `errors="ignore"`. Hiện extract luôn dựng đủ 9 key từ proto (trường số không bao giờ `None`) nên chưa xảy ra | Trong `transform_*`, tìm `.astype("int64")` / `.astype("float64")` trên cột metric không đi qua `pd.to_numeric`; so `required_cols` với các cột được đọc bằng `df["..."]` trong thân hàm; tìm `drop(columns=` thiếu `errors="ignore"` | Metric đi qua `pd.to_numeric(..., errors="coerce").fillna(0)` rồi mới ép kiểu; `required_cols` thêm `customer_id`, `campaign_id`, `impressions`, `clicks`, `cost`, `conversions`, `conversion_value`; `drop` thêm `errors="ignore"`. Khác K01 của `etl-facebook-ads` (giữ `required_cols` tối thiểu) vì extract Google luôn trả đủ key nên không có nguy cơ dừng oan. Dữ liệu chuẩn cho output giống hệt bản cũ (84 dòng, `assert_frame_equal`); giá trị lỗi nay thành 0 thay vì dừng job |
| L10 | v2.1.0 | Không có `.dockerignore` trong khi `Dockerfile` chạy `COPY . .`: build bằng `docker build` trên máy sẽ chép `auth/oauth2_desktop_client.json` (client secret OAuth, nằm sẵn trong repo trên máy local dù bị gitignore), `venv/`, `.git/` vào image; ai pull được image ở Artifact Registry đọc được client secret. Build context trên máy là 34.097 file, 768 MB. Cloud Build trigger từ git không bị ảnh hưởng vì file gitignore không có trong bản checkout. `etl-facebook-ads` cũng thiếu `.dockerignore` nhưng không có file bí mật nằm trong repo | Mở `Dockerfile`: có `COPY . .` mà không có `.dockerignore`; liệt kê file bị gitignore đang nằm trong thư mục repo trên máy (`*.json`, `.env`, `venv/`) | Thêm `.dockerignore` loại `.git`, `venv`, `.venv`, `.env`, cache Python, `**/.DS_Store`, `auth/*.json`, `requirements/*.txt` (Docker tự sinh lại), artifact dbt. Kiểm tra bằng image `FROM scratch` + `COPY . /` rồi liệt kê bằng `docker export`, không giải nén: context còn 46 file, không còn client secret, `venv`, `.git`, `.DS_Store`; đủ file runtime. Không đổi `Dockerfile`, không đổi code. File dùng chung được cho `etl-facebook-ads` |
| L11 | v2.1.0 | **`spend` làm tròn về INT64 và mart không có đơn vị tiền**, đồng bộ L13 của `etl-facebook-ads` và L14 của `etl_tiktok_ads`; thay quyết định K02. Transform `round().astype("int64")` làm mất phần lẻ khi tiền tệ không phải VND (vd. `12.345678` USD thành `12`); `stg_campaign_insights` không cast metric ở nhánh union, nhánh rỗng để `spend` `int64`; mart có `spend` mà không có `currency`. Kiểu cột vốn đã cố định nhờ L09 nên các bảng tháng không lệch kiểu | Tìm transform làm tròn hoặc ép `spend` thành số nguyên; tìm nhánh union của `stg_*_insights` không `cast` metric; tìm mart có tiền mà không có cột đơn vị | `transform_campaign_insights.py` ép `spend` thành `float64` không làm tròn, `impressions`, `clicks` `round().astype("int64")`, `conversions`, `conversion_value` giữ `float64` (proto là double, lẻ do phân bổ; người dùng duyệt). `stg_campaign_insights` cast mọi metric ở cả hai nhánh. `extract_campaign_metadata.py` thêm `customer.currency_code` vào GAQL `search` sẵn có (không thêm lượt gọi; chưa kiểm chứng bằng API thật, GAQL từ chối thì báo `query_error` non-retryable). `stg_campaign_metadata` gán `max(currency) over (partition by department, account, customer_id)`; `int` và mart đặt `currency` ngay sau `spend`. Đổi kiểu `spend` mart sang `FLOAT64` và thêm cột là thay đổi data contract, version để sau. Người dùng xoá trắng dataset rồi chạy lại nên không `ALTER TABLE`. Kiểm thử: chạy trọn DAG với API giả (chặn ghi BigQuery và dbt), `spend` `float64` giữ `12.345678`, metadata có `currency`; 6 kiểu đầu vào cho cùng một bộ dtype, plugin suy `spend` `FLOAT64`, `currency` `STRING`; render Jinja và chạy SQL trên DuckDB với 2 tài khoản VND, USD: `spend` DOUBLE, dòng metadata cũ thiếu `currency` nhận theo customer, không nhân dòng |
| L12 | v2.1.0 | `channel_type` (`campaign.advertising_channel_type`) được lấy và ghi vào raw insights nhưng không lên mart, nên không phân được chi phí theo loại campaign (Search, Display, Performance Max, …) | So các cột raw với các cột được `select` ở `stg`, `int`, mart; cột lấy từ API mà không đi tới mart thì hỏi người dùng cần hay bỏ | Người dùng chọn đưa lên mart: `stg_campaign_insights` thêm `cast(channel_type as string)` ở nhánh union và `cast(null as string)` ở nhánh rỗng; `int_campaign_insights` và mart thêm `channel_type` ngay sau `campaign_status`. Extract, transform, raw không đổi. Thêm cột mart là thay đổi data contract, version để sau cùng L11. Kiểm thử: render Jinja (0 bảng vẫn parse, mart 25 cột) và chạy SQL trên DuckDB với 2 tài khoản: `channel_type` lên đúng từng campaign, không nhân dòng |
| L13 | v2.1.0 | `segments.date` tính theo múi giờ của từng tài khoản Google Ads nhưng raw và mart không ghi múi giờ: tài khoản khác múi giờ bị cộng chung theo ngày lệch giờ thực mà không phát hiện được; `main.py` tính MODE theo `Asia/Ho_Chi_Minh` nên `today` có thể hỏi một ngày chưa bắt đầu ở tài khoản khác múi giờ | Tìm cột ngày lấy theo múi giờ tài khoản (`segments.date`, `date_start`, `stat_time_day`) mà mart không có cột múi giờ đi kèm | Người dùng chọn ghi lại múi giờ, cách làm như `currency` (L11): `extract_campaign_metadata.py` thêm `customer.time_zone` vào `fields` của lời gọi `search` sẵn có (không thêm lượt gọi; có trong SDK v24, chưa kiểm chứng bằng API thật) và key `time_zone`; `stg_campaign_metadata` gán `max(time_zone) over (partition by department, account, customer_id)`; `int` và mart đặt `time_zone` ngay sau `year`. Không quy đổi ngày (số liệu theo ngày không quy đổi chính xác được, lấy `segments.hour` sẽ tăng khoảng 24 lần số dòng). Thêm cột mart là thay đổi data contract, version để sau cùng L11, L12; dataset xoá trắng nên không `ALTER TABLE`. Kiểm thử: chạy trọn DAG với API giả, GAQL có `customer.time_zone`, metadata có `time_zone` kiểu `str`; render Jinja (mart 26 cột) và chạy SQL trên DuckDB với tài khoản `Asia/Ho_Chi_Minh` và `America/Los_Angeles`: dòng metadata cũ thiếu `time_zone` nhận theo customer, không nhân dòng |

### Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | v2.1.0 | Plugin được chép lại từ repo chuẩn với tên `InternalGoogleBigqueryLoader`, nhưng 2 file load vẫn import tên cũ `internalGoogleBigqueryLoader` nên job lỗi `ImportError` ngay khi chạy. Đổi tên ở dòng import, chỗ khởi tạo, docstring của `load_campaign_insights.py`, `load_campaign_metadata.py` và `docs/etl.md` | Sau khi chép plugin, tìm `internalGoogle` trong toàn repo; chạy thử `python -c "import dags.dags_google_ads"` |
| T02 | v2.1.0 | Cách dòng, khoảng trắng cuối dòng, dấu phẩy cuối, import nhiều tên trong ngoặc, `import time` về nhóm stdlib, dấu `)` thẳng lề, bỏ khoảng trắng căn thẳng hàng trước `=` ở 11 file `.py` | Đối chiếu mục Văn phong code Python ở Phần 1; tìm khoảng trắng cuối dòng, `[a-z_]  = ` |
| T03 | v2.1.0 | Viết lại docstring 11 hàm cho đúng 5 ý, 3 đến 6 từ. Ý cũ có chỗ sai sự thật: transform insights ghi `Parse actions`, `Resolve results` chép từ Facebook; extract metadata ghi `search_stream` trong khi code gọi `search`. Thêm `-> None` cho `main`, `backfill`, `dags_google_ads`, `dbt_google_ads` và `-> dict` cho `internal_bootstrap_oauth`; đổi `Returns: 1. None:` thành `None` | Đếm số từ mỗi principle; so principle với lời gọi API thật trong thân hàm; tìm `def` có `):` mà không có `->` |
| T04 | v2.1.0 | Câu log: `Triggering to` thành `Trigger to`, `Initialize ...` thành `Initializing ...`, lỗi mode sai đổi ⚠️ thành ❌ vì job dừng, bỏ tiền tố `f` ở dòng đầu không có biến, `attempts` thành `attempt(s)`, `Dataframe` thành `DataFrame`, thêm dấu chấm cuối câu lỗi, sửa `form CLI`, `campaing`, `Cloud Project` | Tìm `Triggering`, `🔍 [...] Initialize `, `⚠️` trong `raise`, `f"🔄`, `f"✅`, `f"⚠️`, `attempts`, `Dataframe`, `form CLI` |
| T05 | v2.1.0 | Thêm `from e` cho 7 chỗ `raise` trong `except` ở `main.py` (3) và `backfill_google_ads.py` (4) để traceback giữ lỗi gốc. Token không nằm trong URL nên không cần `from None` (xem mục 8) | Trong `main.py` và `backfill/`, tìm `raise` nằm trong `except` mà không kết thúc bằng `from e` |
| T06 | v2.1.0 | Sửa cấp `parents[...]` ở 9 file (`backfill/`, `dags/`, `dbt/run.py`, 6 file `etl/`) để `ROOT_FOLDER_LOCATION` trỏ đúng thư mục gốc. Trước đó chạy riêng một file báo `ModuleNotFoundError`; chạy từ `main.py` không bị ảnh hưởng | Tìm `parents[`: file ở gốc phải là `[0]`, file trong thư mục con một cấp phải là `[1]` |
| T07 | v2.1.0 | Khối `except` insights ở `dags_google_ads.py`: dòng ⚠️ in trước khi xét retry nên lỗi dừng job vẫn hiện ⚠️ và câu lỗi gốc bị in hai lần. Chuyển ⚠️ xuống sau 2 lệnh raise; đổi `extraction` thành `processing` vì khối bao cả transform và load. Thời gian chờ retry không đổi | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; kiểm tra câu lỗi có nêu đúng bước không |
| T08 | v2.1.0 | Bỏ hằng `MODE` không dùng trong `dags_google_ads.py`; `typing.List` thành `list`; bỏ `*,` ở `extract_campaign_insights` vì Phần 1 quy định extract nhận tham số thường (DAG vẫn gọi bằng keyword); backfill chuyển phép ghép tên secret ra ngoài `try` như `main.py` | Tìm hằng đọc từ env mà không dùng; `from typing import List`; `*,` trong hàm extract; so bố cục đọc secret giữa `main.py` và backfill |
| T09 | v2.1.0 | Đồng bộ `docs/` với code: `etl.md` sửa mô tả `spend` (ghi sai "multiplying by 100"), dấu tách `\|`, `search` / `search_stream`, thêm phân loại lỗi; `dags.md` bỏ nội dung chép từ repo khác (`Budget Reconciliation`, `--input_month`), thêm `MODE` và luồng DAG; `dbt.md` bỏ ad insights không tồn tại, sửa `select` thành `tag:campaign`; `AUTH.md` bỏ dòng lặp, tên repo cũ `pipeline_recon_ads`, thêm API và quyền Secret Manager; sửa chính tả ở mọi file docs | So từng câu trong `docs/` với code; tìm tên repo khác, entity và tham số không còn tồn tại |
| T10 | v2.1.0 | Thêm `grpcio` vào `requirements/base.in`: 2 file extract import `grpc` trực tiếp (từ L02, L03) nhưng chỉ có nhờ `google-ads` cài kèm. Không ghim phiên bản; `docs/etl.md` cập nhật cách phân loại lỗi mới | So các `import` thư viện ngoài trong code với `requirements/*.in` |
| T11 | v2.1.0 | Đồng bộ trình bày DAG với `etl-facebook-ads`: đổi tham số `campaign_id_list` thành `campaign_ids` (extract metadata, DAG, `docs/etl.md`); thêm `.dropna()` khi gom `campaign_id`; câu nghỉ giữa các ngày bỏ chữ `cooldown`; `docs/dags.md` cập nhật thời gian chờ và retry metadata | So tên tham số, câu log và khung DAG giữa các repo cùng chuẩn |
| T12 | v2.1.0 | Thêm dấu phẩy cuối sau `name=secret_credentials_name` trong lời gọi `access_secret_version` ở `main.py` và `backfill_google_ads.py`, chỗ T02 bỏ sót. AST trước và sau giống hệt | Tìm `access_secret_version(` và kiểm tra tham số cuối có dấu phẩy |
| T13 | v2.1.0 | Gỡ `.DS_Store` và `auth/.DS_Store` khỏi git bằng `git rm --cached` (file trên máy vẫn còn). Commit `bb6562f` chỉ thêm `.DS_Store` vào `.gitignore`, mà `.gitignore` không gỡ file đã được theo dõi; `auth/.DS_Store` có thể lộ tên file trong `auth/` | `git ls-files \| grep -i ds_store`; kiểm tra `.gitignore` có chặn `.DS_Store` không |
| T14 | v2.1.0 | Bỏ `campaign.serving_status` khỏi GAQL metadata ở `extract_campaign_metadata.py`: trường được API trả về nhưng extract bỏ ngay, không có trong transform, dbt, bảng raw `campaign_metadata` và mart trên BigQuery (đã đọc schema). Kiểm thử bằng client giả: GAQL còn `campaign.id`, `campaign.name`, `campaign.status`, `customer.id`; DataFrame trả về giống hệt bản cũ | So các trường trong `SELECT` của GAQL với các key được đọc từ `row` khi dựng `rows` |
| T15 | v2.1.0 | Đưa GAQL ở `extract_campaign_insights.py`, `extract_campaign_metadata.py` về khuôn `fields` của Phần 1: trường cần lấy khai báo thành list `fields`, mỗi phần tử một dòng, ngay trước lời gọi API; câu truy vấn ghép thành biến `query` (`SELECT {', '.join(fields)} FROM campaign WHERE ...`). Đổi tên `_QUERY_CAMPAIGN_INSIGHTS`, `_QUERY_CAMPAIGN_METADATA` thành `query` vì tiền tố gạch dưới dành cho `_..._direction`, chữ in hoa dành cho hằng số. Câu GAQL gửi đi giống hệt bản cũ sau khi chuẩn hoá khoảng trắng; chạy lại DAG giả cho cùng kết quả | Tìm câu truy vấn viết thẳng thành chuỗi nhiều dòng (`f"""SELECT`) hoặc biến `_QUERY_*` trong file extract |
| T16 | v2.1.0 | Ghi cách quản lý phiên bản `google-ads`: comment ngay trên dòng `google-ads==31.0.0` trong `base.in` ghi API mặc định `v24` và việc phải kiểm tra GAQL, mã lỗi khi nâng; `docs/requirements.md` thêm checklist nâng SDK thủ công (lịch tắt API, `pip-compile`, kiểm tra `client._DEFAULT_VERSION`, kiểm tra trường `ErrorCode` và enum, chạy thử GAQL, ghi nhật ký). Phiên bản thư viện không đổi | Tìm SDK quyết định phiên bản API mà `base.in` không ghi API tương ứng và repo không có hướng dẫn nâng |

### Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `dbt/profiles.yml` ghi cứng `project` GCP, không đọc `PROJECT` như Python; tham số `google_cloud_project` của `dbt_google_ads` chỉ dùng để in log. Job chạy với `PROJECT` khác thì raw ghi vào project đó còn dbt đọc raw và ghi mart ở project ghi cứng, log vẫn báo thành công với `PROJECT`. `etl-facebook-ads` ghi cứng y hệt | Người dùng xác nhận mọi Job chạy trên đúng project này vì quy tắc đặt tên dataset, bảng và secret áp dụng cho project đó. Khi có Job ở project khác, đổi thành `project: "{{ env_var('PROJECT') }}"` |
| K02 | `transform_campaign_insights.py` làm tròn `spend` về số nguyên (`round().astype("int64")`), raw và mart là INT64. Với tiền tệ có phần lẻ (USD) sẽ mất phần thập phân, vd. `12.34` thành `12` | Người dùng xác nhận mọi tài khoản Google Ads hiện dùng VND. Sau này có thể có USD: khi đó làm theo gợi ý ở mục 6 Phần 2 (lấy `customer.currency_code`, bỏ làm tròn, đưa tiền tệ lên mart) |
| K03 | `main.py` và `backfill_google_ads.py` đọc secret customer ID với `timeout=10.0` nhưng đọc secret credentials bằng mặc định của SDK. `google-cloud-secret-manager` 2.29.0 mặc định `timeout` 60 giây và tự retry `ResourceExhausted`, `ServiceUnavailable` trong tối đa 60 giây, nên không treo vô hạn | Không có lỗi thật; người dùng chọn giữ giống `etl-facebook-ads` (secret account `timeout=10.0`, secret token mặc định SDK ở `main.py` và 3 file backfill). Nếu thống nhất timeout thì sửa cả hai repo cùng lúc |
| K04 | Customer ID được in ra log ở 42 chỗ (`{customer_id}`, `{google_customer_id}`) trong `main.py`, backfill, DAG, extract, kể cả câu lỗi | Người dùng chọn giữ giống `etl-facebook-ads` (in `account_id` ở 123 chỗ). Customer ID không phải thông tin xác thực, không gọi được API nếu thiếu `developer_token`, OAuth và quyền MCC; ID cần để biết Job nào lỗi. Nếu cần che thì sửa cả hai repo cùng lúc |
| K05 | Khối retry metadata trong `dags_google_ads.py` có 2 nhánh không bao giờ chạy tới với Google: `if not retryable` (❌ `unexpected non-retryable`) và `if attempt == DAGS_CAMPAIGN_ATTEMPTS` (⚠️ `remaining campaign_id(s) will be skipped`). Extract chỉ trả `failed_campaign_ids` kèm `retryable = True` và DataFrame rỗng (một lần `search` cho mọi ID), nên hết lượt thì nhánh `no row extracted` raise trước. Câu log nhánh `not retryable` ghi `DAG execution will be suspended` nhưng lệnh sau là `break` | Người dùng chọn tạm giữ để khung DAG giống `etl-facebook-ads` (gọi API từng ID nên có kết quả một phần). Hai nhánh có ý nghĩa lại nếu Google chia ID thành nhiều lần gọi. Câu log lệch hành động nên sửa đồng thời ở cả hai repo |
| K06 | Lỗi `quota_error.RESOURCE_EXHAUSTED`, `RESOURCE_TEMPORARILY_EXHAUSTED`, `EXCESSIVE_SHORT_TERM_QUERY_RESOURCE_CONSUMPTION` được retry với thời gian chờ cố định 60 rồi 90 giây; extract không đọc `error.details.quota_error_details.retry_delay` mà Google trả kèm. Khi chạm hạn mức theo ngày của developer token, chờ 150 giây là vô ích và câu lỗi không cho biết phải chờ bao lâu | Người dùng chọn giữ nguyên: production hiện có 1 tài khoản, mỗi lần chạy gọi khoảng số ngày + 1 lần nên khó chạm hạn mức ngày; khung retry giống `etl-facebook-ads`. Nếu cần: in `retry_delay` trong câu ⚠️, hoặc DAG chờ `max(retry_delay, 60 + (attempt - 1) * 30)` và dừng ngay khi `retry_delay` quá dài |
| K07 | `dags_google_ads.py` gặp ngày extract trả DataFrame rỗng thì `break` mà không in ⚠️ như Phần 1 quy định, nên log không phân biệt ngày không có quảng cáo với ngày bị sót. Ngày rỗng không chạy UPSERT nên dòng cũ của ngày đó (nếu trước đó có số liệu) vẫn nằm trong raw | Người dùng chọn bỏ qua. GAQL có metric chỉ bỏ dòng mọi metric bằng 0, số liệu một ngày hầu như không về 0 sau khi đã có; `etl-facebook-ads` có cùng đoạn code. Nếu cần: in ⚠️ `due to empty extracted DataFrame then this date will be skipped` trước `break` ở cả hai repo |
| K08 | Repo chỉ có một DAG `dags_google_ads.py` chạy tuần tự insights → metadata → dbt; không có DAG con `_dags_{entity}.py` và DAG tổng chạy bằng `ThreadPoolExecutor` như mục DAG của Phần 1 | Người dùng chọn giữ đúng cấu trúc chung bên trong DAG (khối `# ETL for ...`, mốc Extract / Transform / Load, retry viết tay) dù chỉ có một DAG, vì Google chỉ có một entity campaign và chưa có kế hoạch mở rộng. Khi thêm entity thì tách DAG con và DAG tổng theo Phần 1 |
| K09 | UPSERT của plugin là DELETE theo khoá rồi `WRITE_APPEND`, không nằm trong một transaction: job lỗi giữa hai bước thì dữ liệu ngày đó (hoặc các campaign metadata đó) mất cho tới lần chạy sau | Người dùng chọn giữ nguyên, đồng bộ `etl-facebook-ads` (cũng ghi chủ ý ở Phần 2 bên đó): `today` và `last3days` chạy lại thường xuyên nên tự bù; plugin giống hệt repo chuẩn, sửa thì sửa ở repo chuẩn rồi chép lại cho mọi repo |

## Tham chiếu từ etl-facebook-ads

Nhật ký gốc của `etl-facebook-ads`, giữ nguyên nội dung. Các mã L / T / K, số mục và tên file bên dưới là của repo đó.

- **Mục đích:** ghi lại lỗi Claude đã sửa, làm danh sách kiểm tra khi rà soát ETL chưa có AI can thiệp. Khi rà soát, đi theo cột **Cách phát hiện ở ETL khác**.
- **Mốc:** `v2.0.4` là bản cuối chưa có AI can thiệp.
- **Quy tắc:** mỗi lần sửa code, Claude thêm một dòng vào cuối bảng phù hợp và xoá nợ tương ứng ở mục 9. Không sửa hay xoá dòng cũ; sửa lại thì thêm dòng mới và nhắc mã cũ.
- **Version:** ghi `Chưa phát hành` cho tới khi có version chính thức. Riêng cột này được cập nhật.

### Sửa logic

| Mã | Version | Lỗi và hậu quả | Cách phát hiện ở ETL khác | Cách đã sửa |
|---|---|---|---|---|
| L01 | Chưa phát hành | Mart dùng chung cho mọi tài khoản, dựng lại toàn bộ mỗi lần chạy, nhưng chỉ join metadata của tài khoản đang chạy. Tài khoản khác mất tên, trạng thái, phân loại (NULL / ❓); `spend` vẫn đúng | Trong `dbt/models`, tìm `var('account')` hoặc `var('department')` ở bảng được join, trong khi `stg` gộp bằng `LIKE` và mart có tên `all_all`. Trên BigQuery: mart có nhiều `account` nhưng chỉ một tài khoản có tên | Thêm `stg_campaign_metadata`, `stg_adset_metadata`, `stg_ad_metadata`, `stg_ad_creative` gộp mọi tài khoản; `int_*` join theo `department`, `account`, `account_id` và ID đối tượng |
| L02 | Chưa phát hành | Chiến dịch REACH chủ ý lấy impressions làm `result`, nhưng cấp ad gắn `result_type` là `reach` còn cấp campaign gắn `impressions`. Người đọc mart cấp ad hiểu nhầm là số người tiếp cận | Trong các file `transform_*_insights.py`, so nhánh `mapped_action in {"reach", "impressions"}`: giá trị lấy từ `impressions` thì `rtype` cũng phải là `impressions` | `transform_ad_insights.py` gắn cố định `impressions`. Dữ liệu cũ giữ nhãn `reach` cho tới khi backfill |
| L03 | Chưa phát hành | Mục tiêu THRUPLAY lấy `video_view` (xem từ 3 giây) làm `result`, thường cao hơn ThruPlay thật (xem hết hoặc ít nhất 15 giây), làm chi phí trên mỗi kết quả thấp giả | Tìm `"THRUPLAY": "video_view"` trong `transform_*_insights.py`, và kiểm tra `fields` của extract insights có `video_thruplay_watched_actions` không | Extract lấy thêm `video_thruplay_watched_actions`; transform lấy `result` từ field này, gắn `result_type` là `thruplay`, thiếu field thì `result` bằng 0; bỏ cột thô trước khi load. Dữ liệu cũ giữ `video_view` cho tới khi backfill |
| L04 | Chưa phát hành | Hai DAG con chạy song song cùng UPSERT `campaign_metadata`, có thể để lại hai dòng cho một campaign. dbt join làm **nhân đôi `spend`** ở cả hai mart | Tìm bảng metadata được nhiều DAG con chạy song song (`ThreadPoolExecutor`) cùng ghi. Trên BigQuery: nhóm bảng metadata theo khoá UPSERT, tìm nhóm có nhiều hơn một dòng | Giữ nguyên DAG; `stg_campaign_metadata` dùng `qualify row_number()` chỉ giữ một dòng cho mỗi `department`, `account`, `account_id`, `campaign_id`. Raw không đổi |
| L05 | Chưa phát hành | API bỏ hẳn field `actions` khi quảng cáo chưa có tương tác. Cả ngày không dòng nào có thì DataFrame thiếu cột, transform lỗi `Length of values`, DAG con dừng trước metadata và dbt. Dễ gặp ở `today` lúc sáng sớm hoặc tài khoản nhỏ | Tìm `df.get("...", [])` được lặp rồi gán lại thành cột; chạy thử transform với DataFrame thiếu cột API có thể không trả về | `transform_ad_insights.py`, `transform_campaign_insights.py` tạo cột `actions` bằng `None` khi thiếu, vòng lặp sẵn có đổi thành list rỗng |
| L06 | Chưa phát hành | **Lộ `access_token` ra log:** SDK đặt token trong URL, lỗi kết nối in `{e}` kèm URL; `raise ... from e` khiến traceback in lại lỗi gốc, kể cả lỗi 190 có token trong message. Lỗi mạng còn bị coi là không retry | Trong các file extract, tìm `{e}` và `from e`; kiểm tra token có nằm trong URL hoặc params không. Trong log cũ, tìm `access_token=` và `Malformed access token` | 6 file extract: không in `{e}`, dùng `raise error from None`, chỉ in loại lỗi hoặc status, mã và message đã che token; thêm nhánh `RequestException` với `retryable = True` |
| L07 | Chưa phát hành | Metadata không bao giờ retry: DAG đọc `failed_*_ids` / `retryable` từ DataFrame, nhưng extract `raise` ngay. Một ID lỗi làm mất các ID đã lấy và DAG con dừng trước dbt, mart giữ số cũ | Trong DAG, tìm `getattr(df` đọc `failed_*_ids` hoặc `retryable`, rồi kiểm tra extract có thật sự trả về không; tìm vòng lặp gọi API từng ID mà `raise` ngay ở ID lỗi đầu tiên | 4 file extract metadata / creative giữ ID đã lấy, trả ID lỗi tạm thời qua `df.attrs`, bỏ qua ID lỗi vĩnh viễn; DAG đọc `df.attrs` và dừng khi không lấy được ID nào. Response hỏng, vd. trang lỗi HTML (SDK báo `TypeError` hoặc `FacebookBadObjectError`), cũng được retry |
| L08 | Chưa phát hành | Bảng quy đổi thiếu `CONVERSATIONS`, mục tiêu tin nhắn hiện hành. `result` của chiến dịch tin nhắn thành 0 (`unknown`) hoặc lấy nhầm số lead; `messaging_conversations_started` vẫn đúng | So `_MAPPING_GOAL_ACTION` với `AdSet.OptimizationGoal` của SDK đang dùng. Trên BigQuery: tìm dòng có `messaging_conversations_started > 0` mà `result_type` là `unknown` hoặc lead | Thêm `CONVERSATIONS` quy về `onsite_conversion.messaging_conversation_started_7d` ở hai file `transform_*_insights.py`. Dữ liệu cũ sai cho tới khi backfill |
| L09 | Chưa phát hành | Facebook trả trang lỗi HTML lúc trục trặc tạm thời: SDK coi là gọi thành công rồi lỗi khi đọc nội dung, code xếp vào lỗi không retry. DAG con dừng trước metadata và dbt, mart giữ số cũ. Bổ sung cho L07 | Trong các file extract, kiểm tra nhánh retry có bắt lỗi response không phải JSON không; giả lập response HTML với HTTP 200 và 503 | `extract_ad_insights.py`, `extract_campaign_insights.py` thêm `FacebookBadObjectError`, `TypeError` vào nhánh lỗi kết nối, `retryable = True` |
| L10 | Chưa phát hành | `base.in` không ghim phiên bản, `Dockerfile` chạy `pip-compile` mỗi lần build: image lấy bản mới nhất vào ngày build, có thể tự đổi phiên bản API Facebook (SDK) hoặc lên dbt 2.x (`pip-compile` đã thử kéo dbt 2.0.15) | Mở `requirements/*.in` và `Dockerfile`: thư viện không có `==` và không có file khoá được commit | Ghim `==` 13 thư viện trực tiếp và thêm `dbt-core==1.11.11`, theo đúng bản trong `base.txt` đã kiểm thử; không commit `base.txt`. Thư viện kéo theo vẫn có thể đổi bản trong khoảng cho phép |
| L11 | Chưa phát hành | `transform_campaign_insights.py` ghi `None` khi không khớp mục tiêu nên cả cột `result` thành số thực, còn cấp ad là số nguyên. Plugin suy schema từ ngày đầu tạo bảng tháng, nên `result` raw campaign lúc `INT64` lúc `FLOAT64`, và kiểu `result` ở mart campaign đổi theo thời gian. Giá trị không sai | So kiểu cột metric giữa các bảng raw cùng loại (`INFORMATION_SCHEMA.COLUMNS`); trong transform tìm `append(value)` mà không thay `None` bằng 0 | Transform campaign ghi `0` / `unknown` ngay như cấp ad; `stg_campaign_insights`, `stg_ad_insights` ép `cast(result as int64)` để mart luôn là `INT64`. Kiểu `result` ở mart campaign có thể đổi từ `FLOAT64` sang `INT64` |

### Sửa trình bày và chính tả (không đổi logic)

| Mã | Version | Nội dung | Cách phát hiện ở ETL khác |
|---|---|---|---|
| T01 | Chưa phát hành | Cách dòng, khoảng trắng thừa, dấu phẩy cuối, thụt lề, nhóm import, docstring 5 ý ngắn gọn | Đối chiếu mục Văn phong code Python ở Phần 1 |
| T02 | Chưa phát hành | Chính tả, câu log, emoji sai trong code và `docs/` | Tìm `extractio `, `Successfull `, `form CLI`, `Writer data`, `🔁`, `due to."` |
| T03 | Chưa phát hành | Đổi `internalGoogleBigqueryLoader` thành `InternalGoogleBigqueryLoader`; `{str(e)}` thành `{e}` | Tìm `class internal`, `{str(e)}` |
| T04 | Chưa phát hành | Thêm `from e` cho 15 chỗ `raise` trong `except` ở `main.py` và 3 file backfill, để traceback ghi rõ lỗi gốc | Trong `main.py` và `backfill/`, tìm `raise` nằm trong `except` mà không kết thúc bằng `from e`. Riêng extract có token trong URL thì dùng `from None` (xem L06) |
| T05 | Chưa phát hành | Sửa cấp `parents[...]` ở 22 file để `ROOT_FOLDER_LOCATION` trỏ đúng thư mục gốc repo. Trước đó chạy riêng một file báo `ModuleNotFoundError`; chạy từ `main.py` không bị ảnh hưởng | Tìm `parents[`: file ở gốc phải là `[0]`, file trong thư mục con một cấp phải là `[1]` |
| T06 | Chưa phát hành | Thêm `df = df.copy()` ở `transform_ad_insights.py`, `transform_campaign_insights.py` để không sửa thẳng lên DataFrame của bên gọi | Trong các file `transform_*`, tìm file không có `df.copy()` |
| T07 | Chưa phát hành | Thêm `-> None` cho 8 hàm `main`, `backfill` (3 file), 3 hàm DAG, `dbt_facebook_ads`; viết lại principle docstring 2 từ ở 4 file transform thành 3 đến 5 từ; bỏ khoảng trắng căn thẳng hàng trước `=` ở `_dags_ad_insights.py` | Tìm `def` có `):` mà không có `->`; đếm số từ mỗi principle; tìm `[a-z_]  += ` |
| T08 | Chưa phát hành | Tách `fields` viết thẳng trong lời gọi `api_get` thành biến list ở 4 file extract metadata / creative (8 chỗ); field nằm trong vòng lặp ID được khai báo trước vòng lặp. Field gửi lên API không đổi | Tìm `fields=[` trong file extract |
| T09 | Chưa phát hành | Khối `except` insights ở 2 file `_dags_*_insights.py`: dòng ⚠️ in trước khi xét retry nên lỗi dừng job vẫn hiện ⚠️ và câu lỗi gốc bị in hai lần. Chuyển ⚠️ xuống sau 2 lệnh raise; đổi `extraction` thành `processing` vì khối bao cả transform và load; đồng bộ `non-retryable error`. Lỗi DAG vẫn ghi tài khoản và ngày, lỗi gốc vẫn hiện trong traceback | Trong DAG, tìm `print` nằm trước `raise` trong cùng `except`; kiểm tra câu lỗi có nêu đúng bước không |
| T10 | Chưa phát hành | Đổi `except:` trống thành `except ValueError:` trong `_infer_df_schema` của `plugins/google_bigquery.py` (thử đổi chuỗi có dấu chấm sang FLOAT64). Trước đó bắt cả `KeyboardInterrupt` và lỗi do bug; kiểu cột suy ra không đổi | Tìm `except:` |
| T11 | Chưa phát hành | Thêm `requests` vào `requirements/base.in`: 6 file extract import `requests.exceptions` trực tiếp (từ L06) nhưng chỉ có nhờ thư viện khác cài kèm. Không ghim phiên bản | So các `import` thư viện ngoài trong code với `requirements/*.in` |
| T12 | Chưa phát hành | Đồng bộ `docs/` với code: `dbt.md` sửa `select` thành `tag:campaign`; `auth.md` bỏ dòng lặp và tên repo cũ `pipeline_recon_ads`; `etl.md` sửa `level`, thêm `AdCreative`, sửa mô tả ép kiểu, bổ sung retry, bảo mật token, cách tính `result`, cluster và khoá `ad_creative`; `dags.md` thêm luồng chạy | So từng câu trong `docs/` với code; tìm tên repo khác và tham số không còn tồn tại |

### Đã xem xét, không sửa

| Mã | Nội dung | Lý do giữ nguyên |
|---|---|---|
| K01 | `required_cols` trong `transform_ad_insights.py`, `transform_campaign_insights.py` chỉ có `date_start`, `date_stop` | Xem mục 8 của Phần 2. Bắt buộc thêm cột có thể làm job dừng oan, vd. ngày 0 impression, 0 spend nhưng vẫn có action do phân bổ chuyển đổi |

Lỗi đã phát hiện nhưng **chưa sửa** nằm ở mục 9 của Phần 2; khi rà soát ETL khác, kiểm tra cả các lỗi đó.

- Nợ chưa sửa của `etl-facebook-ads` tại thời điểm chép (mục 9 của repo đó): toàn repo chưa có unit test, dbt test, git tag version.
