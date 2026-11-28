#!/bin/sh
set -eu

LC_ALL=C
export LC_ALL

bucket=discovery-test

validate_key() {
    case "$2" in
        ""|*[!a-zA-Z0-9_-]*)
            printf '%s must contain only ASCII letters, digits, underscores or hyphens\n' "$1" >&2
            exit 1
            ;;
    esac
}

validate_secret() {
    case "$2" in
        ""|*[!a-zA-Z0-9_./+=-]*)
            printf '%s must contain only ASCII letters, digits or _./+=-\n' "$1" >&2
            exit 1
            ;;
    esac
}

check_bucket() {
    # Pass credentials through stdin so they are absent from the curl command line.
    if [ "$(printf 'user = "%s:%s"\n' "$S3_READER_ACCESS_KEY" "$S3_READER_SECRET_KEY" |
        curl --disable --config - --aws-sigv4 'aws:amz:us-east-1:s3' \
            --noproxy '*' --silent --show-error --max-time 4 --output /dev/null \
            --header 'x-amz-content-sha256: e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855' \
            --write-out '%{http_code}' "http://127.0.0.1:8333/$bucket?list-type=2&max-keys=1")" != 200 ]; then
        printf 'S3 reader could not list bucket %s\n' "$bucket" >&2
        exit 1
    fi
}

validate_key S3_READER_ACCESS_KEY "${S3_READER_ACCESS_KEY-}"
validate_secret S3_READER_SECRET_KEY "${S3_READER_SECRET_KEY-}"

if [ "${1-}" = healthcheck ]; then
    check_bucket
    exit 0
fi

validate_key S3_ACCESS_KEY "${S3_ACCESS_KEY-}"
validate_secret S3_SECRET_KEY "${S3_SECRET_KEY-}"
if [ "$S3_ACCESS_KEY" = "$S3_READER_ACCESS_KEY" ]; then
    printf 'S3_ACCESS_KEY and S3_READER_ACCESS_KEY must differ\n' >&2
    exit 1
fi

data_dir=${S3_DATA_DIR:-/data}
s3_config="$data_dir/s3.json"

umask 077
temporary_config=$(mktemp "$data_dir/.s3.json.XXXXXX")
trap 'rm -f "$temporary_config"' EXIT
cat > "$temporary_config" <<EOF_CONFIG
{
  "identities": [
    {
      "name": "fixture-writer",
      "credentials": [{"accessKey": "$S3_ACCESS_KEY", "secretKey": "$S3_SECRET_KEY"}],
      "actions": ["Write:$bucket", "Read:$bucket", "List:$bucket"]
    },
    {
      "name": "discovery-reader",
      "credentials": [{"accessKey": "$S3_READER_ACCESS_KEY", "secretKey": "$S3_READER_SECRET_KEY"}],
      "actions": ["Read:$bucket", "List:$bucket"]
    }
  ]
}
EOF_CONFIG
mv -f "$temporary_config" "$s3_config"

# mini can create an administrator from the AWS variables.
unset AWS_ACCESS_KEY_ID AWS_SECRET_ACCESS_KEY
export S3_BUCKET="$bucket"
exec weed mini "-dir=$data_dir" "-s3.config=$s3_config"
