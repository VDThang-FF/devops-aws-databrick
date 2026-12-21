# Hướng dẫn triển khai từng bước

# DevOps cho Data Pipeline: Databricks Free Edition + AWS + GitHub

> **Project:** `retail_devops` — pipeline đơn hàng **S3 → Bronze → Silver → Gold → S3 → Athena**, được build, test và deploy tự động qua 3 môi trường **dev → staging → prod**.
>
> **Không dùng Terraform, không dùng CloudShell.** Mọi tài nguyên AWS được tạo **bằng tay trên AWS Console** (Bước 4), sau đó được kiểm tra tự động bằng workflow **Check connection** trên GitHub (Bước 5.2).
>
> **Cách đọc tài liệu:** làm **tuần tự** từ Bước 0. Cuối mỗi bước có mục **✅ Checkpoint**. Chỉ chuyển sang bước tiếp theo khi checkpoint đạt. Nếu không đạt, tra bảng **Xử lý lỗi** ở cuối tài liệu.

---

## Mục lục

- [Phần I — Hiểu project trước khi làm](#phần-i--hiểu-project-trước-khi-làm)
- [Bước 0 — Cài công cụ trên máy](#bước-0--cài-công-cụ-trên-máy)
- [Bước 1 — Chuẩn bị Databricks Free Edition](#bước-1--chuẩn-bị-databricks-free-edition)
- [Bước 2 — Tạo GitHub repo và đẩy code](#bước-2--tạo-github-repo-và-đẩy-code)
- [Bước 3 — Lấy định danh OIDC của repo](#bước-3--lấy-định-danh-oidc-của-repo)
- [Bước 4 — Tạo tài nguyên AWS bằng tay trên Console](#bước-4--tạo-tài-nguyên-aws-bằng-tay-trên-console)
- [Bước 5 — Khai báo GitHub Variables & kiểm tra kết nối](#bước-5--khai-báo-github-variables--kiểm-tra-kết-nối)
- [Bước 6 — Phát triển & chạy thử trên DEV (máy local)](#bước-6--phát-triển--chạy-thử-trên-dev-máy-local)
- [Bước 7 — Pull Request & CI](#bước-7--pull-request--ci)
- [Bước 8 — Merge & CD Staging](#bước-8--merge--cd-staging)
- [Bước 9 — Truy vấn kết quả bằng Athena](#bước-9--truy-vấn-kết-quả-bằng-athena)
- [Bước 10 — Release lên PROD](#bước-10--release-lên-prod)
- [Bước 11 — Chạy pipeline PROD end-to-end](#bước-11--chạy-pipeline-prod-end-to-end)
- [Bước 12 — Demo quality gate chặn dữ liệu xấu](#bước-12--demo-quality-gate-chặn-dữ-liệu-xấu)
- [Bước 13 — Demo cổng release & rollback](#bước-13--demo-cổng-release--rollback)
- [Bước 14 — Dọn dẹp](#bước-14--dọn-dẹp)
- [Xử lý lỗi](#xử-lý-lỗi)
- [Phụ lục — Giải thích từng file trong project](#phụ-lục--giải-thích-từng-file-trong-project)

---

## Phần I — Hiểu project trước khi làm

### I.1 Mỗi nền tảng làm gì

| Nền tảng | Vai trò | Bạn sẽ dùng |
|---|---|---|
| **GitHub** | Lưu code, review, CI/CD tự động | Repo **public**, Actions, Environments `staging` / `prod` |
| **AWS** | Cửa vào/ra của dữ liệu, giữ thông tin đăng nhập, lưu vết release | 3 S3 bucket, Secrets Manager, IAM OIDC + role, Athena |
| **Databricks Free Edition** | Xử lý dữ liệu | Catalog `workspace`, Volume, Lakeflow Pipeline, Job, SQL warehouse |

### I.2 Sơ đồ

![GitHub Actions triển khai lên staging và prod. Runner đồng bộ đơn hàng từ S3 landing vào Databricks, rồi xuất kết quả ra S3 serving để truy vấn bằng Athena.](docs/so-do-trien-khai.svg)

### I.3 Luồng của một thay đổi code

![Push nhánh feature và mở PR để chạy CI. Merge vào main kích hoạt CD staging. Sau khi staging ghi marker cho commit, đẩy tag v1.0.0 và duyệt để triển khai prod.](docs/luong-thay-doi-code.svg)

### I.4 Vì sao thiết kế như vậy (đọc 2 phút)

1. **3 môi trường trong 1 workspace:** Free Edition chỉ có 1 workspace, nên mỗi môi trường là một **schema** riêng (`retail_dev`, `retail_stg`, `retail_prod`).
2. **GitHub runner làm cầu nối S3 ↔ Databricks:** serverless của Free Edition bị giới hạn truy cập internet và không cho trỏ storage ra S3 của bạn. Vì vậy GitHub runner (đã có quyền AWS) sẽ đọc S3 rồi ghi vào Volume, và chiều ngược lại.
3. **GitHub không giữ secret nào:**
   - GitHub đăng nhập AWS bằng **OIDC**: không có access key, credential chỉ tồn tại tạm thời.
   - Token Databricks nằm trong **AWS Secrets Manager**. Chỉ role của GitHub, chạy từ đúng environment, mới đọc được.
4. **Repo để public:** với gói GitHub Free/Pro/Team, tính năng **Required reviewers** (người duyệt trước khi deploy) chỉ có cho repo public. Vì repo không chứa secret nên để public là an toàn. Chỉ lưu ý: log Actions của repo public ai cũng xem được, nên không dùng dữ liệu thật.

### I.5 Chi phí & giới hạn cần biết

- **AWS:** S3 và Athena với dữ liệu demo gần như 0đ. Secrets Manager khoảng 0,4 USD/secret/tháng. Bạn có thể đặt AWS Budget để được cảnh báo (tuỳ chọn).
- **Databricks Free Edition:**
  - Chỉ có serverless.
  - Mỗi loại pipeline chỉ được 1 pipeline chạy cùng lúc.
  - Tối đa 5 task chạy đồng thời.
  - Có **quota sử dụng theo ngày**; vượt quota thì compute bị tắt đến hết ngày.
  - → Project đã pause mọi lịch chạy tự động, và các workflow được xếp hàng để không chạy chồng lên nhau.

---

## Bước 0 — Cài công cụ trên máy

> Ví dụ dưới đây dùng **Windows + PowerShell**. Với macOS/Linux, lệnh tương ứng ghi trong ngoặc.

### 0.1 Cài đặt

Mở **PowerShell** và chạy:

```powershell
winget install --id Git.Git -e
winget install --id Python.Python.3.11 -e
winget install --id Databricks.DatabricksCLI -e
```

(macOS: `brew install git python@3.11 databricks/tap/databricks`)

**Đóng PowerShell rồi mở lại** để PATH được cập nhật.

### 0.2 Kiểm tra

```powershell
git --version
python --version
databricks --version
```

### ✅ Checkpoint 0

| Lệnh | Kết quả mong đợi |
|---|---|
| `git --version` | `git version 2.x` |
| `python --version` | `Python 3.11.x` (3.10 trở lên đều được) |
| `databricks --version` | `Databricks CLI v0.2xx` trở lên |

> Nếu `python` mở Microsoft Store: vào **Settings → Apps → Advanced app settings → App execution aliases**, tắt 2 mục `python.exe` / `python3.exe`.

---

## Bước 1 — Chuẩn bị Databricks Free Edition

### 1.1 Lấy URL workspace

1. Đăng nhập Databricks Free Edition.
2. Nhìn thanh địa chỉ trình duyệt, copy phần đầu dạng `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com` (**không** kèm `/` hay đường dẫn phía sau).
3. Ghi lại → **`DBX_HOST`**.

### 1.2 Tạo landing volume

1. Thanh bên trái → **SQL Editor**.
2. Mở file `scripts/setup_landing.sql` trong project, copy toàn bộ nội dung dán vào.
3. Góc trên chọn SQL warehouse (Free Edition có sẵn một warehouse serverless) → bấm **Run all**.

**Kết quả mong đợi:** câu `SHOW VOLUMES` trả về 1 dòng `orders_raw`.

> 💡 **Vì sao volume landing không do bundle tạo?** Volume này dùng chung cho cả 3 môi trường và chứa **dữ liệu nguồn**. Nếu bundle quản lý nó thì lệnh `bundle destroy` sẽ xoá luôn dữ liệu nguồn.

### 1.3 Tạo token cho GitHub Actions

1. Click avatar góc phải → **Settings** → **Developer** → cạnh **Access tokens** bấm **Manage** → **Generate new token**.
2. **Comment:** `github-actions-retail-devops`
3. **Lifetime:** `90` ngày.
4. **Scope** (nếu giao diện có mục này):
   - Tắt **Auto-scope**.
   - Chọn **Other APIs**, rồi chọn phạm vi rộng nhất có thể (nếu có lựa chọn kiểu "all APIs" thì chọn mục đó).
   - Lý do: CI cần gọi nhiều API (workspace, jobs, pipelines, files, SQL, Unity Catalog).
5. Bấm **Generate** → **copy token** (dạng `dapi...`). Token chỉ hiện **1 lần duy nhất**.
6. Tạm lưu token vào Notepad; sẽ dùng ở Bước 4, sau đó xoá khỏi Notepad.

> ⚠️ Token không dùng trong 90 ngày sẽ bị Databricks tự thu hồi. Khi token hết hạn: tạo token mới rồi cập nhật secret trên AWS (mục 4.5: **Retrieve secret value** → **Edit**).

### ✅ Checkpoint 1

- [ ] Đã có `DBX_HOST`.
- [ ] Đã có token `dapi...`.
- [ ] Catalog Explorer → `workspace` → `retail_landing` → thấy volume `orders_raw`.

---

## Bước 2 — Tạo GitHub repo và đẩy code

### 2.1 Tạo repo trống

GitHub → **New repository**:
- **Repository name:** `retail-devops`
- **Visibility:** **Public** (lý do ở mục I.4)
- **Không** tick *Add a README*, *.gitignore* hay *license* (repo phải trống hoàn toàn).

→ **Create repository**.

### 2.2 Điền URL workspace vào code

Giải nén file zip, mở `databricks.yml`, sửa đúng 1 dòng:

```yaml
workspace:
  host: https://dbc-a1b2c3d4-e5f6.cloud.databricks.com   # <- DBX_HOST của bạn
```

> Host ở đây phải **giống hệt** host bạn sẽ nhập vào AWS Secrets Manager ở Bước 4.

Kiểm tra nhanh trên máy (chỉ cần Python, chưa cần cài thư viện):

```powershell
python scripts/preflight.py
```

**Kết quả mong đợi:** `[OK] host = https://dbc-...cloud.databricks.com` và `[OK] cấu trúc project đầy đủ`. Nếu báo `[FAIL]`, sửa đúng như nội dung thông báo.

### 2.3 Push code lên GitHub

Trong PowerShell, `cd` vào thư mục `retail-devops`:

```powershell
git init -b main
git add -A
git commit -m "Initial commit"
git remote add origin https://github.com/<owner>/retail-devops.git
git push -u origin main
```

Lần push đầu, Git sẽ mở trình duyệt để đăng nhập GitHub.

> Ngay sau khi push, workflow **CD** sẽ tự chạy và **FAIL**, vì chưa có biến cấu hình. Đây là hành vi **bình thường**; bỏ qua và làm tiếp.

### 2.4 Tạo 2 Environments

Repo → **Settings** → **Environments** → **New environment**.

**Environment `staging`:**
- Name: `staging` → **Configure environment**
- Không cần thêm gì (Deployment branches để *No restriction*) → **Save protection rules**.

**Environment `prod`:**
- Name: `prod` → **Configure environment**
- Tick **Required reviewers** → thêm chính bạn (hoặc trưởng nhóm). **Không** tick *Prevent self-review* nếu bạn làm một mình.
- **Deployment branches and tags** → chọn **Selected branches and tags** → **Add deployment branch or tag rule**:
  - Rule 1: Ref type **Branch**, pattern `main`
  - Rule 2: Ref type **Tag**, pattern `v*`
- **Save protection rules**.

> ⚠️ Tên environment phải viết **đúng chính tả**. Nếu workflow gọi tới một environment chưa tồn tại, GitHub sẽ tự tạo environment rỗng, không có bảo vệ nào.

### 2.5 Bảo vệ nhánh main

**Settings** → **Branches** → **Add branch ruleset** (hoặc **Add classic branch protection rule**):
- **Branch name pattern / Target:** `main`
- Tick **Require a pull request before merging**. Nếu làm một mình, **bỏ tick** *Require approvals*.
- Tick **Require status checks to pass** → tìm và thêm `test` và `bundle-validate`. Hai check này chỉ xuất hiện trong danh sách sau khi CI đã chạy ít nhất 1 lần; nếu chưa thấy, quay lại thêm sau Bước 7.
- **Save**.

### ✅ Checkpoint 2

- [ ] Repo có đủ code, trong đó có thư mục `.github/workflows/` gồm 7 file.
- [ ] Settings → Environments có `staging` và `prod`; `prod` có Required reviewers.

---

## Bước 3 — Lấy định danh OIDC của repo

**Mục đích:** AWS chỉ tin GitHub khi claim `sub` trong token khớp **chính xác** với giá trị khai báo. Định dạng `sub` phụ thuộc vào thời điểm repo được tạo, nên ta in ra giá trị thật thay vì đoán.

1. Repo → tab **Actions** → bên trái chọn **Debug OIDC** → **Run workflow** → environment `staging` → **Run workflow**.
2. Chờ khoảng 20 giây → mở run vừa chạy → xem **Summary**.

**Kết quả mong đợi:**

```text
- sub: repo:<owner>/retail-devops:environment:staging
- GITHUB_SUB_PREFIX: repo:<owner>/retail-devops
```

(Với repo mới có thể có dạng `repo:<owner>@12345/retail-devops@67890`. Cứ dùng **đúng giá trị in ra**.)

3. Copy giá trị **GITHUB_SUB_PREFIX**.

### ✅ Checkpoint 3

- [ ] Đã có `GITHUB_SUB_PREFIX`, bắt đầu bằng `repo:`.

---

## Bước 4 — Tạo tài nguyên AWS bằng tay trên Console

**Mục tiêu:** tạo 6 tài nguyên dưới đây, hoàn toàn bằng giao diện web AWS Console.

| # | Tài nguyên | Tên | Dùng để |
|---|---|---|---|
| 1 | S3 bucket | `retail-devops-landing-<ACCOUNT_ID>` | Hệ thống nguồn thả file CSV vào `orders/<env>/` |
| 2 | S3 bucket | `retail-devops-artifacts-<ACCOUNT_ID>` | Lưu bản release và dấu "commit đã qua staging" |
| 3 | S3 bucket | `retail-devops-serving-<ACCOUNT_ID>` | Gold xuất ra từ Databricks, và kết quả Athena |
| 4 | IAM Identity provider | `token.actions.githubusercontent.com` | Để AWS tin token do GitHub cấp (OIDC) |
| 5 | Secret | `retail-devops/databricks` | Lưu `host` và `token` của Databricks |
| 6 | IAM role | `retail-devops-gha-deploy` | Role mà GitHub Actions "đóng vai" khi làm việc với AWS |

> ⏱️ Thời gian: khoảng 30–40 phút.
>
> Giao diện AWS Console thỉnh thoảng đổi vị trí nút. Nếu không thấy đúng tên nút như trong hướng dẫn, hãy tìm nút có ý nghĩa tương đương. **Tên tài nguyên và nội dung JSON thì phải giữ chính xác.**

### 4.1 Xác định Account ID và Region

1. Đăng nhập **AWS Console** bằng user có quyền quản trị IAM, S3 và Secrets Manager.
2. **Account ID:** bấm tên tài khoản ở góc phải trên. Menu hiện **Account ID** dạng `1234-5678-9012`. Ghi lại **12 chữ số, bỏ dấu gạch**, ví dụ `123456789012` → gọi là **`ACCOUNT_ID`**.
3. **Region:** bấm tên region cạnh tên tài khoản, chọn **Asia Pacific (Singapore) `ap-southeast-1`**. Ghi lại mã `ap-southeast-1` → gọi là **`REGION`**.

> ⚠️ Mọi tài nguyên ở bước này (trừ IAM, vốn là dịch vụ toàn cầu) phải tạo ở **cùng một region**. Trước khi tạo bucket hoặc secret, hãy liếc góc phải trên để chắc region vẫn là `ap-southeast-1`.

**Sinh sẵn policy JSON và danh sách tên (khuyến nghị).** Bước này giúp tránh gõ sai. Trên máy local, trong thư mục project, chạy:

```powershell
python scripts/render_aws_policies.py --account-id 123456789012 --region ap-southeast-1 --sub-prefix "repo:<owner>/retail-devops"
```

- `--sub-prefix` là **GITHUB_SUB_PREFIX** bạn lấy được ở Bước 3.
- Script chỉ xử lý file trên máy, không gọi AWS.

**Kết quả:** tạo ra thư mục `aws/policies/out/` gồm:
- `trust-policy.json`: dùng ở mục 4.6
- `permissions-policy.json`: dùng ở mục 4.6
- `github-variables.txt`: dùng ở Bước 5

Màn hình cũng in ra 3 tên bucket cần tạo.

> Nếu không muốn chạy script: mở 2 file `aws/policies/*.template.json` bằng Notepad, dùng **Ctrl+H** thay `<ACCOUNT_ID>`, `<REGION>`, `<GITHUB_SUB_PREFIX>` bằng giá trị thật.

### 4.2 Tạo 3 S3 bucket

Thanh tìm kiếm trên cùng → gõ **S3** → mở **S3** → **Create bucket**.

Điền như sau cho bucket thứ nhất:

| Mục trên form | Giá trị |
|---|---|
| **Bucket type** | **General purpose** |
| **Bucket name** | `retail-devops-landing-<ACCOUNT_ID>`, ví dụ `retail-devops-landing-123456789012` (chữ thường, không dấu cách) |
| **Object Ownership** | **ACLs disabled (recommended)**, để mặc định |
| **Block Public Access settings for this bucket** | ✅ **Block *all* public access**, để mặc định |
| **Bucket Versioning** | **Disable** |
| **Tags – optional** | **Add tag**: Key `project`, Value `retail_devops` |
| **Default encryption** | **Server-side encryption with Amazon S3 managed keys (SSE-S3)**, để mặc định |

→ Kéo xuống cuối, bấm **Create bucket**.

Làm lại thêm **2 lần** với 2 bucket còn lại. Chỉ khác nhau ở các mục sau:

| Bucket | Bucket name | Bucket Versioning |
|---|---|---|
| Artifacts | `retail-devops-artifacts-<ACCOUNT_ID>` | **Enable** (để lưu lịch sử release) |
| Serving | `retail-devops-serving-<ACCOUNT_ID>` | Disable |

**Kết quả mong đợi:** danh sách **General purpose buckets** có đủ 3 bucket. Cột *AWS Region* của cả 3 đều là `Asia Pacific (Singapore) ap-southeast-1`.

> Nếu báo **Bucket with the same name already exists**: kiểm tra xem đã nhập đúng Account ID chưa. Tên bucket có kèm Account ID nên gần như không thể trùng với người khác.

### 4.3 Tạo thư mục landing và quy tắc dọn file cũ

**a) Tạo các thư mục**

1. Mở bucket `retail-devops-landing-<ACCOUNT_ID>` → **Create folder** → Folder name: `orders` → **Create folder**.
2. Click vào thư mục `orders/` → **Create folder**, lần lượt tạo 3 thư mục `dev`, `staging`, `prod`.

**Kết quả mong đợi:** đường dẫn `orders/` chứa 3 thư mục `dev/`, `prod/`, `staging/`.

**b) (Khuyến nghị) Tự xoá file thô sau 90 ngày**

1. Ở trang bucket landing → tab **Management** → **Create lifecycle rule**.
2. Điền:
   - **Lifecycle rule name:** `expire-raw-90d`
   - **Choose a rule scope:** chọn **Limit the scope of this rule using one or more filters**
   - **Prefix:** `orders/`
   - **Lifecycle rule actions:** tick **Expire current versions of objects**
   - **Days after object creation:** `90`
3. Bấm **Create rule**.

### 4.4 Tạo Identity provider cho GitHub (OIDC)

Ở bước này, bạn khai báo với AWS rằng **GitHub Actions là nơi phát hành token**. Khi một workflow chạy, GitHub có thể cấp cho nó một token giống như giấy giới thiệu. Ở mục 4.6, bạn sẽ tạo IAM role quy định workflow của repo nào, trong môi trường nào, được dùng giấy đó để nhận quyền AWS tạm thời. [GitHub Docs – Kết nối GitHub Actions với AWS bằng OIDC](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

#### a) Mở đúng màn hình trong AWS Console

1. Bấm tên tài khoản ở góc trên bên phải AWS Console. Kiểm tra **Account ID** khớp với 12 chữ số bạn ghi ở mục 4.1. Provider và role ở mục 4.6 phải nằm trong cùng tài khoản.
2. Tại thanh tìm kiếm trên cùng, gõ `IAM`, rồi chọn dịch vụ **IAM**. Bạn cũng có thể mở trực tiếp [IAM Console](https://console.aws.amazon.com/iam/).
3. Trong menu bên trái, mở **Access management** → **Identity providers**. Tìm `token.actions.githubusercontent.com` trong danh sách. **Nếu đã có**, bấm tên provider và chuyển thẳng đến phần **c)**. **Nếu chưa có**, chọn **Add provider** để mở biểu mẫu.

#### b) Điền biểu mẫu Add provider

| Trường trên màn hình | Chọn hoặc dán giá trị này | Ý nghĩa |
|---|---|---|
| **Provider type** | **OpenID Connect** | Cách GitHub Actions xác minh danh tính của workflow với AWS. |
| **Provider URL** | `https://token.actions.githubusercontent.com` | Địa chỉ phát hành token dùng chung của GitHub Actions. Dán nguyên giá trị, kể cả `https://`. |
| **Audience** | `sts.amazonaws.com` | Dịch vụ AWS nhận token. Điền đúng chuỗi này, bắt đầu bằng `sts`. |
| **Tags** (tuỳ chọn) | Có thể để trống | Nhãn để quản lý tài nguyên AWS. |

Tên repo và `GITHUB_SUB_PREFIX` bạn lấy ở Bước 3 sẽ dùng trong **trust policy** của role ở mục 4.6. Hai giá trị **Provider URL** và **Audience** ở trên dùng chung cho cả `staging` và `prod`. [GitHub Docs – Giá trị URL và audience cho AWS](https://docs.github.com/en/actions/how-tos/secure-your-work/security-harden-deployments/oidc-in-aws)

Bấm **Add provider** ở cuối biểu mẫu. IAM sẽ tự thử lấy dấu vân tay của chứng chỉ (*thumbprint*) khi tạo provider. Nếu AWS báo `Provider with url ... already exists`, quay lại **Identity providers**, mở provider đã có và kiểm tra theo phần **c)**. [AWS IAM – Tạo và quản lý OIDC provider](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html)

#### c) Kiểm tra provider vừa tạo hoặc đã có sẵn

1. Trong **Identity providers**, bấm `token.actions.githubusercontent.com`. Kiểm tra **Provider type** là **OpenID Connect**.
2. Tìm mục **Audiences**. Nếu đã thấy `sts.amazonaws.com` thì mục này đã đúng. Nếu thiếu, trong **Audiences** chọn **Actions** → **Add audience**, nhập `sts.amazonaws.com`, rồi bấm **Add audiences** để lưu. [AWS IAM – Quản lý audience của provider](https://docs.aws.amazon.com/IAM/latest/UserGuide/id_roles_providers_create_oidc.html)
3. Kiểm tra **ARN** của provider. Ví dụ với tài khoản `123456789012`, ARN là `arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com`. Trong tài khoản của bạn, 12 chữ số phải khớp mục 4.1. Đây là giá trị `Principal.Federated` trong trust policy ở mục 4.6.

**Hoàn thành mục 4.4** khi provider đúng loại, đúng tài khoản và có audience `sts.amazonaws.com`. Tiếp tục mục **4.5** để lưu thông tin Databricks rồi tạo role ở **4.6**. Sau đó, ở **5.2**, chạy **Check connection** với `staging`. Khi bước **1. Assume IAM role qua OIDC** xanh và bước **2. Danh tính AWS** in ARN chứa `assumed-role/retail-devops-gha-deploy/`, bạn đã xác nhận workflow đăng nhập AWS bằng role của project.

### 4.5 Lưu Databricks host + token vào Secrets Manager

1. Thanh tìm kiếm → **Secrets Manager** → kiểm tra region vẫn là `ap-southeast-1` → **Store a new secret**.
2. **Step 1 – Choose secret type:**
   - **Secret type:** **Other type of secret**
   - **Key/value pairs:** nhập 2 dòng (bấm **+ Add row** để thêm dòng thứ hai). Key viết **chữ thường**:

| Key | Value |
|---|---|
| `host` | `https://dbc-a1b2c3d4-e5f6.cloud.databricks.com`, tức `DBX_HOST` (không có `/` ở cuối) |
| `token` | `dapi...`, token tạo ở Bước 1.3 |

   - **Encryption key:** `aws/secretsmanager`, để mặc định
   - → **Next**
3. **Step 2 – Configure secret:**
   - **Secret name:** `retail-devops/databricks` (phải đúng chính xác, có dấu `/`)
   - **Description:** `Databricks Free Edition host + token for GitHub Actions`
   - **Tags:** Key `project`, Value `retail_devops`
   - → **Next**
4. **Step 3 – Configure rotation:** để **tắt** (Automatic rotation off) → **Next**.
5. **Step 4 – Review** → **Store**.

**Kiểm tra:** mở secret `retail-devops/databricks` → **Retrieve secret value**. Phải thấy đúng 2 key `host` và `token`. Bấm chế độ **Plaintext**, nội dung phải có dạng:

```json
{"host":"https://dbc-a1b2c3d4-e5f6.cloud.databricks.com","token":"dapi..."}
```

Xong bước này thì **xoá token khỏi Notepad**.

> 💡 **Vì sao lưu token ở AWS mà không lưu ở GitHub Secrets?**
> - Chỉ role ở mục 4.6, và chỉ khi được gọi từ environment `staging`/`prod` của đúng repo, mới đọc được token.
> - Mỗi lần đọc đều được CloudTrail ghi lại.
> - Khi đổi token, chỉ cần sửa ở một chỗ: mở secret → **Retrieve secret value** → **Edit** → dán token mới → **Save**.

### 4.6 Tạo IAM role cho GitHub Actions

**a) Tạo role với trust policy**

1. **IAM** → **Roles** → **Create role**.
2. **Step 1 – Select trusted entity:**
   - **Trusted entity type:** **Custom trust policy**
   - Xoá toàn bộ nội dung mẫu trong ô editor, dán nội dung file `aws/policies/out/trust-policy.json`. Nó có dạng:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "GitHubActionsStagingProd",
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::123456789012:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com",
          "token.actions.githubusercontent.com:sub": [
            "repo:<owner>/retail-devops:environment:staging",
            "repo:<owner>/retail-devops:environment:prod"
          ]
        }
      }
    }
  ]
}
```

   - → **Next**
3. **Step 2 – Add permissions:** **không chọn gì** → **Next**. Quyền sẽ được thêm bằng inline policy ở phần b.
4. **Step 3 – Name, review, and create:**
   - **Role name:** `retail-devops-gha-deploy`
   - **Description:** `GitHub Actions (staging/prod) for retail-devops`
   - **Tags:** `project` = `retail_devops`
   - → **Create role**

> Nếu báo **Invalid principal in policy**: Identity provider ở mục 4.4 chưa được tạo, hoặc Account ID trong JSON bị sai.

> 💡 **Giải thích trust policy:** chỉ cho phép token GitHub có `aud = sts.amazonaws.com` và có `sub` **đúng bằng** `<repo>:environment:staging` hoặc `<repo>:environment:prod`. Repo khác, nhánh khác, hay job không khai báo `environment` thì đều **bị từ chối**.

**b) Gắn quyền cho role (inline policy)**

1. Trong danh sách Roles, click `retail-devops-gha-deploy` → tab **Permissions** → **Add permissions** ▾ → **Create inline policy**.
2. **Policy editor:** chuyển sang **JSON** → xoá nội dung mẫu → dán nội dung file `aws/policies/out/permissions-policy.json` → **Next**.
3. **Policy name:** `retail-devops-gha-deploy` → **Create policy**.

Policy này cấp đúng các quyền sau, không thừa:

| Sid | Quyền | Phạm vi |
|---|---|---|
| `ReadDatabricksSecret` | Đọc giá trị secret | Chỉ secret `retail-devops/databricks-*` (AWS tự thêm 6 ký tự ngẫu nhiên vào cuối ARN, nên cần dấu `-*`) |
| `ListProjectBuckets` | Liệt kê object | Chỉ 3 bucket của project |
| `LandingReadWrite` | Đọc/ghi | `landing/orders/*` |
| `LandingDeleteStagingOnly` | Xoá | Chỉ `landing/orders/staging/*` (dùng cho workflow Reset staging) |
| `ArtifactsReadWrite`, `ServingReadWrite` | Đọc/ghi | Bucket artifacts và serving |

**c) Ghi lại ARN của role**

Trang role → phần **Summary** → copy **ARN**, ví dụ `arn:aws:iam::123456789012:role/retail-devops-gha-deploy` → đây là **`AWS_DEPLOY_ROLE_ARN`**.

### 4.7 Tự kiểm tra trên Console

| Kiểm tra | Ở đâu | Phải thấy |
|---|---|---|
| 3 bucket | S3 → General purpose buckets | 3 tên `retail-devops-*-<ACCOUNT_ID>`, cùng region |
| Versioning | Bucket artifacts → tab **Properties** → Bucket Versioning | **Enabled** |
| Thư mục | Bucket landing → `orders/` | `dev/`, `prod/`, `staging/` |
| Identity provider | IAM → Identity providers | `token.actions.githubusercontent.com` |
| Secret | Secrets Manager (đúng region) | `retail-devops/databricks`, có 2 key `host` và `token` |
| Trust policy | IAM → Roles → `retail-devops-gha-deploy` → tab **Trust relationships** | 2 giá trị `sub` kết thúc bằng `:environment:staging` và `:environment:prod` |
| Permissions | Role → tab **Permissions** | Inline policy `retail-devops-gha-deploy` |

> Trên Console chưa thể chứng minh GitHub **thực sự** đăng nhập được. Việc đó sẽ được kiểm tra tự động bằng workflow **Check connection** ở Bước 5.2.

### 4.8 (Tuỳ chọn) Cảnh báo chi phí

**Billing and Cost Management** → **Budgets** → **Create budget** → **Use a template** → **Monthly cost budget** → nhập số tiền (ví dụ `5` USD) và email nhận cảnh báo → **Create budget**.

### ✅ Checkpoint 4

- [ ] Tất cả các dòng trong bảng 4.7 đều đạt.
- [ ] Đã có `ACCOUNT_ID`, `REGION`, `AWS_DEPLOY_ROLE_ARN`. Nếu đã chạy script ở 4.1, các giá trị này nằm sẵn trong file `aws/policies/out/github-variables.txt`.

---

## Bước 5 — Khai báo GitHub Variables & kiểm tra kết nối

### 5.1 Thêm variables

Repo → **Settings** → **Secrets and variables** → **Actions** → tab **Variables** → **New repository variable**. Thêm lần lượt 6 biến. Nếu đã chạy script ở mục 4.1, giá trị có sẵn trong file `aws/policies/out/github-variables.txt`:

| Name | Ví dụ giá trị |
|---|---|
| `AWS_REGION` | `ap-southeast-1` |
| `AWS_DEPLOY_ROLE_ARN` | `arn:aws:iam::123456789012:role/retail-devops-gha-deploy` |
| `DATABRICKS_SECRET_NAME` | `retail-devops/databricks` |
| `LANDING_BUCKET` | `retail-devops-landing-123456789012` |
| `ARTIFACTS_BUCKET` | `retail-devops-artifacts-123456789012` |
| `SERVING_BUCKET` | `retail-devops-serving-123456789012` |

> Đây là **Variables**, không phải **Secrets**. Tab *Secrets* để trống, đúng như thiết kế.

### 5.2 Kiểm tra kết nối AWS + Databricks từ GitHub

Workflow **Check connection** kiểm tra lại toàn bộ những gì bạn đã làm tay ở Bước 1–4. Mỗi step tương ứng với một mục trong hướng dẫn, nên step nào đỏ thì bạn biết ngay cần xem lại mục nào.

![Check connection kiểm tra GitHub Variables và danh tính OIDC, tiếp đến quyền truy cập S3 và secret, cuối cùng kiểm tra đăng nhập Databricks, Volume và host.](docs/kiem-tra-ket-noi.svg)

1. **Actions** → **Check connection** → **Run workflow** → environment **staging** → **Run workflow**.
2. Mở run vừa chạy → job `check`.

| Step | Kiểm tra gì | Nếu đỏ, xem lại |
|---|---|---|
| 0. GitHub variables đã khai báo đủ | Đủ 6 variables | Bước 5.1 |
| 1. Assume IAM role qua OIDC | Trust policy + Identity provider | Mục 4.4, 4.6a; bảng Xử lý lỗi, dòng 1 |
| 2. Danh tính AWS | In ra `arn:aws:sts::...:assumed-role/retail-devops-gha-deploy/...` | — |
| 3. Đọc được 3 bucket | Tên bucket + quyền `ListBucket` | Mục 4.2, 4.6b |
| 4. Thư mục `orders/...` | Có 3 folder (chỉ cảnh báo, không làm fail) | Mục 4.3 |
| 5. Ghi + đọc file vào artifacts | Quyền `PutObject`/`GetObject` | Mục 4.6b |
| 6. Đọc secret Databricks | Tên secret, region, key `host`/`token` | Mục 4.5 |
| 7. Token Databricks hợp lệ | Gọi API Databricks thành công (HTTP 200) | Bước 1.3 |
| 8. Landing volume tồn tại | Có `workspace.retail_landing.orders_raw` | Bước 1.2 |
| 9. Host trong `databricks.yml` khớp với secret | Hai host giống hệt nhau | Bước 2.2, mục 4.5 |

**Kết quả mong đợi:** tất cả step xanh, Summary hiện `✅ Tất cả kiểm tra đều PASS (staging)`.

3. Chạy lại một lần nữa với environment **prod**. Lần này job sẽ **chờ duyệt**, vì environment `prod` có Required reviewers → bấm **Review deployments** → **Approve and deploy**. Kết quả mong đợi: cũng PASS toàn bộ.

### 5.3 Chạy CI thủ công

**Actions** → **CI** → **Run workflow** (branch `main`) → **Run workflow**.

**Kết quả mong đợi:**
- Job `test`: xanh. Log có `All checks passed!` (ruff) và `33 passed` (pytest).
- Job `bundle-validate`:
  - Bước *Verify Databricks login* in `Logged in to Databricks as: you@...`
  - 3 nhóm `bundle validate -t dev/staging/prod` đều kết thúc bằng `Validation OK!`

### ✅ Checkpoint 5

- [ ] **Check connection** PASS với cả `staging` và `prod`.
- [ ] Workflow **CI** xanh cả 2 job.

---

## Bước 6 — Phát triển & chạy thử trên DEV (máy local)

**Mục đích:** developer chạy thử thay đổi trên môi trường cá nhân trước khi mở PR.

### 6.1 Tạo môi trường Python

```powershell
cd retail-devops
python -m venv .venv
.\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt -r requirements-ci.txt
python scripts/install_git_hooks.py
```

(macOS/Linux: `source .venv/bin/activate`)

> Nếu PowerShell báo không chạy được script: `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned`, sau đó activate lại.

**Kết quả mong đợi:** dấu nhắc lệnh có tiền tố `(.venv)`, và hiện dòng `Installed ...pre-commit`.

### 6.2 Đăng nhập Databricks CLI (OAuth, không cần token)

```powershell
databricks auth login --host https://dbc-a1b2c3d4-e5f6.cloud.databricks.com
```

- CLI hỏi *profile name* → Enter để dùng tên gợi ý.
- Trình duyệt mở ra → đăng nhập → thấy thông báo thành công thì quay lại PowerShell.

Kiểm tra:
```powershell
databricks current-user me
```

### 6.3 Test & validate

```powershell
pytest -q
databricks bundle validate -t dev
```

**Kết quả mong đợi:** `33 passed` và `Validation OK!`.

### 6.4 Deploy lên dev

```powershell
databricks bundle deploy -t dev
```

Lệnh deploy mất khoảng 1–2 phút.

![CLI build wheel, upload code rồi tạo schema, pipeline và job dev. Upload CSV từ máy vào Volume, chạy pipeline và kiểm tra Gold bằng validate_gold.](docs/trien-khai-dev.svg)

**Kết quả mong đợi:** dòng cuối là `Deployment complete!`.

Xem tài nguyên vừa tạo:
```powershell
databricks bundle summary -t dev
```
Ghi lại tên schema dev, có dạng **`dev_<tên_bạn>_retail_dev`**. Development mode tự thêm tiền tố này để nhiều người không đè lên nhau.

### 6.5 Đưa dữ liệu mẫu vào landing dev

Ở dev, ta upload thẳng từ máy lên volume, không đi qua S3, để developer không cần quyền AWS:

```powershell
databricks fs mkdir dbfs:/Volumes/workspace/retail_landing/orders_raw/dev
databricks fs cp tests/data/orders_sample.csv dbfs:/Volumes/workspace/retail_landing/orders_raw/dev/orders_sample.csv
databricks fs ls dbfs:/Volumes/workspace/retail_landing/orders_raw/dev
```

**Kết quả mong đợi:** thấy `orders_sample.csv`.

### 6.6 Chạy job

```powershell
databricks bundle run orders_job -t dev
```

Lệnh chờ đến khi job kết thúc (lần đầu khoảng 3–6 phút vì serverless phải khởi động). Có thể mở link `Run URL` được in ra để xem trực tiếp trên giao diện.

**Kết quả mong đợi:**
- Lệnh kết thúc với `TERMINATED SUCCESS`.
- Trên UI: **Jobs & Pipelines** → `[dev <tên>] retail_orders_job_dev` → run mới nhất có 2 task xanh.
- Click task `validate_gold` → Output có:
  ```text
  Metrics: PipelineMetrics(bronze_rows=10, silver_rows=10, gold_rows=4, negative_revenue_days=0)
  [QUALITY PASS] All checks passed
  ```

### 6.7 Kiểm tra dữ liệu

![Bronze đọc CSV từ Volume. Silver chuẩn hoá trạng thái và loại dòng vi phạm expectations. Gold khử trùng order_id, chọn đơn delivered rồi tổng hợp số đơn và doanh thu theo ngày.](docs/du-lieu-don-hang.svg)

SQL Editor:
```sql
SELECT * FROM workspace.dev_<tên_bạn>_retail_dev.gold_daily_sales ORDER BY order_date;
```

**Kết quả mong đợi:**

| order_date | orders | revenue |
|---|---|---|
| 2026-12-01 | 2 | 195.50 |
| 2026-12-02 | 2 | 243.90 |
| 2026-12-03 | 1 | 150.25 |
| 2026-12-04 | 1 | 64.00 |

### ✅ Checkpoint 6

- [ ] Job dev thành công, Gold có 4 dòng như bảng trên.

> 💡 **Giải thích cho học viên:** Bronze giữ nguyên dữ liệu thô. Silver chuẩn hoá dữ liệu (`DELIVERED` → `delivered`, `cancelled` → `canceled`) và loại bản ghi lỗi bằng expectations. Gold chỉ tổng hợp các đơn `delivered` theo ngày. Task `validate_gold` là **quality gate**: nếu tỉ lệ bản ghi bị loại vượt 5% thì job FAIL.

---

## Bước 7 — Pull Request & CI

### 7.1 Tạo một thay đổi nhỏ

```powershell
git checkout -b feature/first-change
```

Mở `src/retail_devops/rules.py`, thêm một trạng thái mới vào `STATUS_MAP`:

```python
    "unavailable": "unavailable",
    "returned": "returned",
```

### 7.2 Commit (git hook tự chạy test)

```powershell
git add -A
git commit -m "Add returned status"
```

**Kết quả mong đợi:** thấy `[pre-commit] ruff + pytest`, rồi `33 passed`, sau đó commit thành công.

> **Demo hook chặn commit:** xoá dòng `"cancelled": "canceled",` rồi commit → test fail → commit bị chặn. Hoàn tác bằng `git checkout -- src/retail_devops/rules.py`.

### 7.3 Push & mở PR

```powershell
git push -u origin feature/first-change
```

GitHub hiện nút **Compare & pull request** → **Create pull request**.

![Hook chạy ruff và pytest khi commit. Push và mở PR để chạy job test, sau đó bundle-validate kiểm tra cả ba môi trường trước khi merge.](docs/pull-request-ci.svg)

**Kết quả mong đợi:** trong PR, 2 check `test` và `bundle-validate` chạy và chuyển xanh. Nút **Merge** sáng lên.

> Nếu ở Bước 2.5 bạn chưa thêm được required checks, giờ hãy quay lại thêm `test` và `bundle-validate`.

### ✅ Checkpoint 7

- [ ] PR có 2 check xanh.

---

## Bước 8 — Merge & CD Staging

### 8.1 Merge

Trong PR → **Merge pull request** → **Confirm**.

Workflow **CD** tự chạy job `staging` (khoảng 6–10 phút).

### 8.2 Theo dõi từng bước

![Sau khi merge vào main, CD chạy test, deploy staging rồi đưa CSV từ S3 vào Volume. Job xử lý dữ liệu và kiểm tra Gold. Khi job đạt, runner xuất Gold và ghi marker cho đúng commit.](docs/cd-staging.svg)

**Actions** → **CD** → run mới nhất → job `staging`:

| Step | Ý nghĩa | Log mong đợi |
|---|---|---|
| Verify Databricks login | Lấy token từ AWS thành công | `Logged in to Databricks as: ...` (token hiển thị `***`) |
| Unit tests | Chạy lại test | `33 passed` |
| Deploy bundle → staging | Tạo/cập nhật schema `retail_stg`, pipeline, job | `Deployment complete!` |
| Upload test data to S3 | Giả lập hệ thống nguồn thả file | `upload: tests/data/orders_sample.csv to s3://...` |
| Sync S3 → Databricks volume | Runner chép file sang volume | `COPY s3://... -> /Volumes/.../staging/run_..._good.csv`, `copied=1` |
| Integration test | Chạy job và chờ kết quả | `TERMINATED SUCCESS` |
| Export Gold → S3 | Xuất kết quả ra AWS | `Exported 4 rows ...` |
| Mark commit as passed staging | Ghi "giấy thông hành" cho release | Summary: `✅ Staging passed for <sha>` |

### 8.3 Kiểm tra ở cả 3 nơi

**AWS Console → S3:**
- `retail-devops-landing-...` → `orders/staging/` có file `run_<id>_good.csv`
- `retail-devops-serving-...` → `staging/gold_daily_sales/current/gold_daily_sales.csv`
- `retail-devops-artifacts-...` → `staging-passed/<commit_sha>.json`

**Databricks:**
- Jobs & Pipelines → `retail_orders_job_staging` (**không** có tiền tố dev) → run thành công; pipeline `retail_orders_pipeline_staging`
- SQL: chạy các câu trong `scripts/verify.sql`

### ✅ Checkpoint 8

- [ ] Job `staging` xanh.
- [ ] Có file trong S3 serving và marker trong S3 artifacts.

---

## Bước 9 — Truy vấn kết quả bằng Athena

1. AWS Console → **Athena** → **Launch query editor**.
2. Lần đầu dùng, Athena yêu cầu nơi lưu kết quả: bấm **Edit settings** → nhập `s3://retail-devops-serving-<account>/athena-results/` → **Save**.
3. Mở file `aws/athena_setup.sql`, thay `123456789012` bằng account ID của bạn (cả 2 chỗ).
4. Chạy **từng câu** (bôi đen một câu → **Run**), theo thứ tự (1) → (2) → (3) → (4).

**Kết quả mong đợi** của câu (4): 4 dòng giống bảng ở Bước 6.7.

> 💡 **Ý nghĩa:** dữ liệu sau khi xử lý trong Databricks được trả về AWS, để nhóm khác hoặc công cụ khác (Athena, QuickSight...) dùng mà không cần tài khoản Databricks.

### ✅ Checkpoint 9

- [ ] Athena trả về 4 dòng.

---

## Bước 10 — Release lên PROD

### 10.1 Tạo tag trên đúng commit đã qua staging

```powershell
git checkout main
git pull
git tag v1.0.0
git push origin v1.0.0
```

### 10.2 Phê duyệt

**Actions** → **CD** → run của tag `v1.0.0` → job `prod` đang ở trạng thái **Waiting** → **Review deployments** → tick `prod` → **Approve and deploy**.

### 10.3 Theo dõi

![Sau khi duyệt tag, job prod kiểm tra commit thuộc main, marker staging trên S3 và unit test theo thứ tự. Gate lỗi sẽ dừng release. Nếu cả ba đạt, deploy bundle, tạo thư mục landing và lưu release lên S3.](docs/cong-release-prod.svg)

| Step | Kết quả mong đợi |
|---|---|
| Gate 1 – tag must be on main | Pass |
| Gate 2 – commit must have passed staging | Pass (đọc được marker trên S3) |
| Gate 3 – unit tests | `33 passed` |
| Deploy bundle → prod | `Deployment complete!` |
| Ensure prod landing folder exists | Pass |
| Archive release to S3 | Summary: `🚀 Released v1.0.0 to prod` |

### 10.4 Kiểm tra

- S3 `retail-devops-artifacts-...` → `releases/v1.0.0/` có `release.json`, `bundle-summary.json`, `dist/*.whl`.
- Databricks: schema `retail_prod` đã có; job prod tồn tại với schedule **Paused** (cố ý, để tiết kiệm quota).

### ✅ Checkpoint 10

- [ ] Job `prod` xanh và có `releases/v1.0.0/` trên S3.

---

## Bước 11 — Chạy pipeline PROD end-to-end

### 11.1 Hệ thống nguồn thả file vào S3

AWS Console → S3 → `retail-devops-landing-...` → `orders/` → `prod/` → **Upload** → chọn `tests/data/orders_sample.csv` → **Upload**.

### 11.2 Chạy workflow

**Actions** → **Run prod pipeline** → **Run workflow** → nếu được hỏi thì **Approve** (environment `prod`).

![GitHub runner đồng bộ CSV từ orders/prod/ trên S3 vào Volume prod. Job prod chạy pipeline và validate_gold. Khi đạt, runner xuất Gold sang S3 serving cho Athena truy vấn.](docs/chay-pipeline-prod.svg)

### 11.3 Kiểm tra

Athena:
```sql
SELECT * FROM retail_devops_serving.gold_daily_sales_prod ORDER BY order_date;
```
**Kết quả mong đợi:** 4 dòng.

> Muốn chạy hằng ngày: trong `run-prod.yml`, bỏ comment khối `schedule`. Lưu ý việc này tiêu thêm quota Free Edition.

### ✅ Checkpoint 11

- [ ] Athena đọc được Gold prod.

---

## Bước 12 — Demo quality gate chặn dữ liệu xấu

`tests/data/orders_bad.csv` có 4/10 dòng lỗi: thiếu `order_id`, thiếu `customer_id`, thiếu thời gian, `amount` âm.

> ⚠️ **Chuẩn bị để số liệu khớp với hướng dẫn:** mỗi lần chạy CD staging với dữ liệu tốt sẽ cộng thêm 10 dòng vào Bronze. Nếu staging đã chạy nhiều lần, 4 dòng lỗi sẽ bị "pha loãng": từ khoảng 7 lần chạy trở lên, tỉ lệ drop có thể ≤ 5% và quality gate sẽ **không** fail. Vì vậy, trước demo này hãy chạy **Reset staging** (mục 12.2), rồi chạy **CD** với `test_data = good` **1 lần**.

### 12.1 Chạy CD staging với dữ liệu xấu

**Actions** → **CD** → **Run workflow** → branch `main`, `test_data` = **bad** → **Run workflow**.

![Sau khi reset staging và chạy good một lần, thêm file bad cho 20 dòng Bronze và 16 dòng Silver. Tỉ lệ bị loại 4/20 bằng 20%, vượt ngưỡng 5%, nên lần chạy dừng trước khi xuất Gold và ghi marker.](docs/quality-gate-staging.svg)

**Kết quả mong đợi:**
- Step *Integration test* **FAIL** (đỏ).
- Databricks → job staging → task `validate_gold` → Output:
  ```text
  Metrics: PipelineMetrics(bronze_rows=20, silver_rows=16, gold_rows=6, negative_revenue_days=0)
  [QUALITY FAIL] Drop rate 20.00% exceeds threshold 5.00%
  ```
  Ngay sau đó là lỗi `RuntimeError: Quality gate failed: ...`. Các con số trên đúng khi staging vừa được reset và chạy dữ liệu tốt **đúng 1 lần** (xem lưu ý ở đầu bước).
- Pipeline staging → tab **Data quality**: thấy 4 bản ghi bị drop, phân theo từng expectation.
- Email báo job failed gửi về hộp thư của bạn.
- Các step *Export* và *Mark commit as passed staging* **không chạy** → lần chạy này không được tính là đã qua staging.

> 💡 **Thông điệp cho học viên:** CI/CD cho data không chỉ test **code** mà còn test **dữ liệu**. Dữ liệu xấu bị chặn trước khi lên prod.

### 12.2 Đưa staging về trạng thái sạch

1. **Actions** → **Reset staging** → **Run workflow**. Workflow sẽ xoá bundle staging cùng các bảng, và xoá các file `*_bad.csv` trên S3 và trong volume.
2. **Actions** → **CD** → **Run workflow** (`test_data` = **good**).

**Kết quả mong đợi:** CD staging xanh trở lại.

---

## Bước 13 — Demo cổng release & rollback

### 13.1 Tag một commit chưa qua staging → bị chặn

```powershell
git checkout -b feature/try-skip
git commit --allow-empty -m "try skipping staging"
git tag v9.9.9
git push origin v9.9.9
```

Approve job `prod`. **Kết quả mong đợi:** FAIL ở **Gate 1** với thông báo `Tag v9.9.9 không nằm trên nhánh main`.

Dọn dẹp:
```powershell
git push origin --delete v9.9.9
git tag -d v9.9.9
git checkout main
```

### 13.2 Release phiên bản mới v1.1.0

![Release v1.1.0 nâng ngưỡng lên 0.10. Để quay về 0.05, chọn tag v1.0.0 trong Rollback prod và duyệt. Workflow kiểm tra release.json trên S3 trước khi deploy lại bundle của tag.](docs/rollback-prod.svg)

1. Tạo nhánh `feature/threshold`. Trong `databricks.yml`, đổi `max_drop_rate` → `default: "0.10"`.
2. Commit → push → PR → merge → chờ CD staging xanh.
3. `git checkout main`, `git pull`, `git tag v1.1.0`, `git push origin v1.1.0` → Approve.
4. Databricks → job prod → **Tasks** → `validate_gold` → Parameters: thấy `--max-drop-rate 0.10`.

### 13.3 Rollback về v1.0.0

**Actions** → **Rollback prod** → **Run workflow** → `tag` = `v1.0.0` → Approve.

**Kết quả mong đợi:** job prod quay lại tham số `--max-drop-rate 0.05`.

> 💡 Bundle là **declarative**: trạng thái workspace bằng trạng thái code đã deploy. Vì vậy rollback code = deploy lại phiên bản tốt. Rollback dữ liệu thì dùng `DESCRIBE HISTORY` / `RESTORE TABLE` của Delta.

---

## Bước 14 — Dọn dẹp

**Databricks** (PowerShell, venv đang bật):
```powershell
databricks bundle destroy -t dev --auto-approve
```
Staging và prod: chạy workflow **Reset staging**. Với prod, chạy local bằng lệnh `databricks bundle destroy -t prod --auto-approve`.

SQL Editor:
```sql
DROP SCHEMA IF EXISTS workspace.retail_landing CASCADE;
```

Thu hồi token: Settings → Developer → Access tokens → xoá token `github-actions-retail-devops`.

**Athena** (Query editor, chạy từng câu):
```sql
DROP TABLE retail_devops_serving.gold_daily_sales_staging;
DROP TABLE retail_devops_serving.gold_daily_sales_prod;
DROP DATABASE retail_devops_serving;
```

**AWS Console** — xoá theo thứ tự dưới đây:

1. **S3 → 3 bucket `retail-devops-*`.** Với từng bucket:
   - Chọn bucket → **Empty** → gõ `permanently delete` → **Empty**. Thao tác này xoá cả các phiên bản cũ trong bucket có versioning.
   - Quay lại danh sách → chọn bucket → **Delete** → gõ tên bucket → **Delete bucket**.
2. **IAM → Roles → `retail-devops-gha-deploy`** → **Delete** → gõ tên role → **Delete**.
3. **Secrets Manager → `retail-devops/databricks`** → **Actions** → **Delete secret** → *Waiting period* đặt `7` ngày → **Schedule deletion**.
   - Trong 7 ngày chờ xoá, bạn **không tạo lại** được secret cùng tên. Nếu cần làm lại sớm, mở secret → **Cancel deletion** để dùng tiếp.
4. **IAM → Identity providers → `token.actions.githubusercontent.com`** → **Delete**. Chỉ xoá nếu provider này không còn project nào khác dùng.
5. **Budgets** (nếu đã tạo) → chọn budget → **Actions** → **Delete**.

**GitHub:** Settings → General → Delete this repository (nếu muốn).

---

## Xử lý lỗi

| # | Triệu chứng | Nguyên nhân | Cách xử lý |
|---|---|---|---|
| 1 | `Not authorized to perform sts:AssumeRoleWithWebIdentity` | `sub` trong trust policy không khớp | Chạy lại **Debug OIDC** để lấy đúng `GITHUB_SUB_PREFIX`. IAM → Roles → `retail-devops-gha-deploy` → **Trust relationships** → **Edit trust policy** → sửa 2 giá trị `sub` → **Update policy** |
| 2 | `Credentials could not be loaded` / `Could not fetch an OIDC token` | Thiếu `permissions: id-token: write` hoặc chạy từ fork | Dùng workflow gốc trong repo, không chạy từ fork |
| 3 | `AccessDeniedException` / `ResourceNotFoundException` khi đọc secret | Sai tên secret, secret ở region khác, hoặc `<REGION>` trong permissions policy sai | Secrets Manager: đổi sang đúng region để kiểm tra secret; so sánh với `AWS_REGION` và với ARN trong inline policy |
| 4 | Step 7 của Check connection / `Verify Databricks login` lỗi HTTP 401/403 | Token sai, hết hạn hoặc thiếu scope | Tạo token mới (Bước 1.3, scope rộng) → Secrets Manager → **Retrieve secret value** → **Edit** → dán token mới → **Save** |
| 5 | `bundle validate` báo host không khớp / `cannot resolve profile` | `workspace.host` trong `databricks.yml` khác host trong secret | Sửa cho giống hệt nhau (không có `/` ở cuối) |
| 6 | Local: `databricks bundle deploy` báo `No module named build` | Chưa bật venv / chưa cài requirements | `.\.venv\Scripts\Activate.ps1` → `pip install -r requirements-dev.txt` |
| 7 | Pipeline lỗi `Path does not exist` | Chưa có thư mục `<env>` trong volume | Dev: chạy lệnh `fs mkdir` ở 6.5. Staging/prod: script sync tự tạo |
| 8 | Pipeline lỗi `ModuleNotFoundError: retail_devops` | Thiếu thư mục `src` khi sync | Không đổi cấu trúc thư mục; deploy lại |
| 9 | Task `validate_gold` lỗi import `retail_devops` | Wheel chưa được build hoặc upload | Xem log deploy có dòng build wheel; deploy lại |
| 10 | Pipeline báo đã có update khác đang chạy | Giới hạn 1 pipeline active của Free Edition | Chờ run kia xong rồi re-run; workflow đã xếp hàng sẵn |
| 11 | Compute bị tắt giữa chừng | Vượt quota ngày của Free Edition | Đợi sang ngày; hạn chế chạy lại nhiều lần |
| 12 | Job `prod` FAIL ở Gate 2 | Commit được tag chưa chạy CD staging thành công | Đảm bảo CD staging trên `main` xanh, rồi mới tag **đúng commit đó** |
| 13 | Job `prod` không chờ duyệt | Repo private trên gói Free, hoặc environment chưa có reviewers | Để repo public; kiểm tra Settings → Environments → `prod` |
| 14 | Job `prod` báo branch/tag not allowed | Rule của environment `prod` thiếu `main` hoặc `v*` | Thêm lại rule theo Bước 2.4 |
| 15 | Export: `No SQL warehouse found` hoặc timeout | Warehouse bị xoá hoặc đang khởi động lâu | SQL Warehouses → Start; chạy lại job |
| 16 | Athena: `No output location provided` | Chưa cấu hình nơi lưu kết quả | Bước 9.2 |
| 17 | Athena trả về 0 dòng | Sai account ID trong `LOCATION` | Sửa câu `CREATE TABLE` (DROP rồi tạo lại) |
| 18 | `git push` bị từ chối trên main | Branch protection đang bật | Đây là hành vi đúng: làm qua PR |
| 19 | Khi tạo role báo `Invalid principal in policy` | Chưa tạo Identity provider (mục 4.4), hoặc Account ID trong JSON sai | Tạo provider trước; kiểm tra 12 chữ số Account ID |
| 20 | Khi dán JSON báo `MalformedPolicyDocument` / lỗi cú pháp | Dán thiếu dấu `{}` hoặc còn placeholder `<...>` | Dùng file trong `aws/policies/out/` do script sinh ra; dán toàn bộ nội dung |
| 21 | Step 3 Check connection: `AccessDenied` khi list bucket | Tên bucket trong GitHub variable khác tên thật, hoặc Account ID trong permissions policy sai | So sánh tên bucket trên S3 với variable và với policy |
| 22 | Step 6: `Secret thiếu key 'host'` | Key gõ hoa (`Host`) hoặc có dấu cách | Sửa lại key trong secret: `host`, `token` viết thường |
| 23 | Tạo secret báo tên đã tồn tại / đang chờ xoá | Secret cùng tên đang trong thời gian chờ xoá | Mở secret → **Cancel deletion** rồi dùng lại |
| 24 | Local: `multiple profiles matched` khi chạy `bundle ...` | File `~/.databrickscfg` có nhiều profile cùng host | Thêm `-p <tên_profile>` vào lệnh, hoặc xoá profile thừa trong `~/.databrickscfg` |
| 25 | `git commit` báo `No module named pytest` | Git hook chạy khi venv chưa bật | Bật venv (`.\.venv\Scripts\Activate.ps1`) rồi commit lại |
| 26 | Bước 12 quality gate **không** fail | Bronze đã có quá nhiều dòng tốt từ các lần chạy trước | Chạy **Reset staging** → CD `good` 1 lần → CD `bad` |
| 27 | `preflight.py` báo host sai định dạng | Còn `/` ở cuối hoặc dán kèm đường dẫn `/?o=...` | Chỉ giữ phần `https://dbc-....cloud.databricks.com` |

Mẹo debug chung:
- Trong job GitHub bị lỗi, mở step đỏ và đọc **10 dòng cuối** của log.
- Với lỗi Databricks, mở `Run URL` in trong log → click vào task đỏ → tab **Output** / **Logs**.

---

## Phụ lục — Giải thích từng file trong project

| File | Vai trò |
|---|---|
| `databricks.yml` | Định nghĩa bundle: artifact wheel, biến, 3 target dev/staging/prod |
| `resources/schema.yml` | Schema của mỗi môi trường |
| `resources/orders_pipeline.yml` | Pipeline serverless; `landing_path` đổi theo target |
| `resources/orders_job.yml` | Job gồm 2 task: refresh pipeline → `validate_gold` |
| `src/retail_devops/rules.py` | Schema CSV, expectations, chuẩn hoá trạng thái |
| `src/retail_devops/quality.py` | Logic quality gate (có unit test) |
| `src/pipelines/orders_pipeline.py` | Bronze (Auto Loader) → Silver (expectations) → Gold (MV, khử trùng `order_id`) |
| `src/jobs/validate_gold.py` | Đếm số dòng, gọi `evaluate()`, trả exit code 1 nếu fail |
| `tests/unit/*` | 33 unit test: logic nghiệp vụ, dữ liệu mẫu, script sinh policy, preflight, sync S3→Volume và export Gold→S3 (dùng client giả), tính nhất quán giữa bundle–workflows–policy |
| `tests/data/*.csv` | Dữ liệu tốt (10/10 hợp lệ) và dữ liệu xấu (4/10 lỗi) |
| `scripts/setup_landing.sql` | Tạo volume landing (chạy 1 lần) |
| `scripts/sync_s3_to_volume.py` | S3 → Volume, idempotent |
| `scripts/export_gold_to_s3.py` | Gold → S3 qua SQL warehouse |
| `scripts/verify.sql` | Các câu SQL kiểm tra |
| `scripts/install_git_hooks.py` | Pre-commit hook: ruff + pytest |
| `aws/policies/trust-policy.template.json` | Mẫu trust policy cho IAM role (mục 4.6a) |
| `aws/policies/permissions-policy.template.json` | Mẫu quyền cho IAM role (mục 4.6b) |
| `scripts/preflight.py` | Kiểm tra host trong `databricks.yml` và cấu trúc project (Bước 2.2) |
| `scripts/render_aws_policies.py` | Điền Account ID / Region / repo vào 2 mẫu trên, sinh danh sách GitHub variables |
| `aws/athena_setup.sql` | Database + bảng Athena |
| `.github/actions/setup-env/action.yml` | Bước dùng chung: Python, AWS OIDC, đọc token, Databricks CLI |
| `.github/workflows/debug-oidc.yml` | In claim `sub` (Bước 3) |
| `.github/workflows/check-connection.yml` | Kiểm tra cấu hình AWS làm tay + kết nối Databricks (Bước 5.2) |
| `.github/workflows/ci.yml` | CI cho PR |
| `.github/workflows/cd.yml` | main → staging; tag → prod |
| `.github/workflows/run-prod.yml` | Chạy pipeline prod end-to-end |
| `.github/workflows/rollback.yml` | Deploy lại một tag cũ |
| `.github/workflows/reset-staging.yml` | Đưa staging về trạng thái sạch |

---

### Mức độ kiểm chứng của tài liệu

**Đã chạy thực tế khi đóng gói bản final:**
- 33 unit test pass và `ruff` pass; build wheel thành công.
- Script sync S3 → Volume được kiểm thử bằng client giả: chép file mới, bỏ qua file đã có (idempotent), bỏ qua file không phải CSV và thư mục con.
- Script export Gold → S3 được kiểm thử bằng client giả: chờ warehouse, ghi CSV đúng định dạng, báo lỗi khi câu SQL thất bại.
- Đã đối chiếu các API Databricks SDK mà script gọi (`files.*`, `statement_execution.*`) với SDK bản 0.175.
- Kiểm tra tính nhất quán: mọi tham chiếu `${resources.*}` / `${var.*}` trong bundle đều tồn tại; tên schema giữa bundle và script export khớp nhau; mọi job dùng AWS đều có `id-token: write` và `environment`; workflows chỉ dùng 6 variables đã hướng dẫn, không dùng secret; tên check CI khớp với branch protection; policy mẫu là JSON hợp lệ.
- Mọi khối `run:` trong workflow qua `bash -n`; các đoạn Python nhúng đều compile được; YAML hợp lệ.

**Chưa chạy được trong môi trường đóng gói** (cần tài khoản thật của bạn): thao tác trên AWS Console, Databricks và GitHub Actions. Hai workflow **Debug OIDC** và **Check connection** được thiết kế để xác nhận phần này ngay trên hệ thống của bạn. Tên nút trên các Console có thể thay đổi nhẹ theo thời gian.
