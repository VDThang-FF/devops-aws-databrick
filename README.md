# retail_devops — DevOps: Databricks Free Edition + AWS + GitHub

S3 landing → Databricks Lakeflow (Bronze/Silver/Gold + quality gate) → S3 serving → Athena.

- **CI/CD:** GitHub Actions. GitHub → AWS qua OIDC (không access key); token Databricks nằm trong AWS Secrets Manager (GitHub không giữ secret nào).
- **AWS:** tạo bằng tay trên AWS Console (không Terraform, không CloudShell); kiểm tra tự động bằng workflow *Check connection*.
- **Databricks:** Declarative Automation Bundles, 3 môi trường dev/staging/prod tách bằng schema.

Luồng: `feature/*` → PR (CI) → `main` (CD staging + integration test) → tag `vX.Y.Z` (approve → prod)

👉 Làm theo **HUONG_DAN_TRIEN_KHAI.md** từ Bước 0. Việc cần sửa trong code duy nhất: `workspace.host` trong `databricks.yml`.
