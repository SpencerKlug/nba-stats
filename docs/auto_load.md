# Cheap automatic warehouse loads

Use **GitHub Actions** on a daily cron. There is no always-on EC2/Fargate —
you pay roughly **$0 for compute** (Actions free minutes) plus pennies of S3/Glue
API usage when the job runs.

Workflow: [`.github/workflows/load-nba.yml`](../.github/workflows/load-nba.yml)

| Step | What it does |
|------|----------------|
| Schedule `0 15 * * *` | Daily bronze load (~7am PT) |
| `workflow_dispatch` | Manual run (league / season / heavy datasets / dbt) |
| OIDC → IAM role | Temporary AWS creds (no access keys in GitHub) |
| `python -m load.sportsdataverse` | NBA + MBB Parquet → `bronze_nba` / `bronze_ncaa` (`sdv_*`) |
| `dbt build` (separate workflow) | Daily silver/gold from `sdv_*` (excludes play-by-play until heavy backfill) |

Daily core datasets (both leagues): schedule, player/team boxscore, standings, rosters.
NBA also loads `stats_player_game_logs` and `stats_team_boxscores`. Enable **include_heavy**
for pbp/shots. See [sportsdataverse.md](sportsdataverse.md).

Historical backfill (local):

```bash
chmod +x scripts/backfill_sportsdataverse.sh
./scripts/backfill_sportsdataverse.sh
# optional: END_OVERRIDE=2027 NBA_START=2002 MBB_START=2002 ./scripts/backfill_sportsdataverse.sh
```

dbt cron workflow: [`.github/workflows/dbt-build.yml`](../.github/workflows/dbt-build.yml) (`0 17 * * *`).

## One-time AWS setup (OIDC)

1. Create an IAM OIDC provider for GitHub if the account does not have one:

   - Provider URL: `https://token.actions.githubusercontent.com`
   - Audience: `sts.amazonaws.com`

2. Create role `nba-stats-gha-load` (name is up to you) with trust:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Effect": "Allow",
      "Principal": {
        "Federated": "arn:aws:iam::YOUR_ACCOUNT_ID:oidc-provider/token.actions.githubusercontent.com"
      },
      "Action": "sts:AssumeRoleWithWebIdentity",
      "Condition": {
        "StringEquals": {
          "token.actions.githubusercontent.com:aud": "sts.amazonaws.com"
        },
        "StringLike": {
          "token.actions.githubusercontent.com:sub": "repo:SpencerKlug/nba-stats:*"
        }
      }
    }
  ]
}
```

3. Attach a least-privilege policy for the warehouse (adjust account/bucket as needed):

```json
{
  "Version": "2012-10-17",
  "Statement": [
    {
      "Sid": "S3Iceberg",
      "Effect": "Allow",
      "Action": ["s3:GetObject", "s3:PutObject", "s3:DeleteObject", "s3:ListBucket"],
      "Resource": [
        "arn:aws:s3:::nba-talk-to-data",
        "arn:aws:s3:::nba-talk-to-data/iceberg/*",
        "arn:aws:s3:::nba-talk-to-data/_dbt_scratch/*"
      ]
    },
    {
      "Sid": "GlueCatalog",
      "Effect": "Allow",
      "Action": [
        "glue:GetCatalog",
        "glue:GetDatabase",
        "glue:GetDatabases",
        "glue:CreateDatabase",
        "glue:GetTable",
        "glue:GetTables",
        "glue:CreateTable",
        "glue:UpdateTable",
        "glue:DeleteTable"
      ],
      "Resource": "*"
    },
    {
      "Sid": "LakeFormationDataAccess",
      "Effect": "Allow",
      "Action": ["lakeformation:GetDataAccess"],
      "Resource": "*"
    }
  ]
}
```

4. In the GitHub repo → **Settings → Secrets and variables → Actions**:

   | Name | Type | Value |
   |------|------|--------|
   | `AWS_ROLE_ARN` | Secret | `arn:aws:iam::ACCOUNT:role/nba-stats-gha-load` |
   | `NBA_S3_BUCKET` | Variable (optional) | `nba-talk-to-data` |
   | `NBA_S3_REGION` | Variable (optional) | `us-west-2` |

5. Run **Actions → Load NBA → Iceberg → Run workflow** once to verify.

## Cost notes

- **GitHub Actions**: private repos include free minutes; one ~15–60 min daily job is usually free.
- **AWS**: S3 PUT/GET + Glue metadata only while the job runs — typically cents/month.
- **Avoid**: always-on EC2, NAT gateways, or Fargate for this cadence — they dominate cost.

## Local equivalent

```bash
pip install -r requirements-load.txt
python -m load.nba --season 2026
DBT_PROFILES_DIR=transform dbt build --project-dir transform
```
