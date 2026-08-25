data "aws_caller_identity" "current" {}
resource "aws_iam_role" "data_engineer" {
  name = "DataEngineerRole"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
        }

        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Role      = "DataEngineer"
    ManagedBy = "terraform"
  }
}

resource "aws_iam_policy" "data_engineer_s3" {
  name = "DataEngineerS3ReadWrite"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "ListBucket"
        Effect = "Allow"

        Action = [
          "s3:ListBucket"
        ]

        Resource = aws_s3_bucket.data_platform.arn
      },
      {
        Sid    = "ReadWriteObjects"
        Effect = "Allow"

        Action = [
          "s3:GetObject",
          "s3:PutObject"
        ]

        Resource = "${aws_s3_bucket.data_platform.arn}/*"
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "data_engineer_s3" {
  role       = aws_iam_role.data_engineer.name
  policy_arn = aws_iam_policy.data_engineer_s3.arn
}


resource "aws_iam_role" "data_architect" {
  name = "DataArchitectRole"

  assume_role_policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Effect = "Allow"

        Principal = {
          AWS = "arn:aws:iam::${data.aws_caller_identity.current.account_id}:root"
        }

        Action = "sts:AssumeRole"
      }
    ]
  })

  tags = {
    Role      = "DataArchitect"
    ManagedBy = "terraform"
  }
}

resource "aws_iam_policy" "data_architect_s3" {
  name = "DataArchitectS3FullAccess"

  policy = jsonencode({
    Version = "2012-10-17"

    Statement = [
      {
        Sid    = "FullS3Access"
        Effect = "Allow"

        Action = [
          "s3:*"
        ]

        Resource = [
          aws_s3_bucket.data_platform.arn,
          "${aws_s3_bucket.data_platform.arn}/*"
        ]
      }
    ]
  })
}

resource "aws_iam_role_policy_attachment" "data_architect_s3" {
  role       = aws_iam_role.data_architect.name
  policy_arn = aws_iam_policy.data_architect_s3.arn
}