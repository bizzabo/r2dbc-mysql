#!/bin/bash
#
# Copyright 2026 asyncer.io projects
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#
# Uploads one version of the driver from a local Maven repository to the Maven repository in S3.
# A released version is never changed: uploading other files for it fails.
#
# Usage: MAVEN_S3_BUCKET=... MAVEN_S3_PREFIX=... upload_to_s3.sh <local Maven repository>
set -euo pipefail

: "${MAVEN_S3_BUCKET:?}" "${MAVEN_S3_PREFIX:?}"
artifact=com/bizzabo/r2dbc-mysql
source=$1/$artifact
work=$(mktemp -d)

fail() {
  echo "$1" >&2
  exit 1
}

put() {
  aws s3api put-object --bucket "$MAVEN_S3_BUCKET" --body "$1" --key "$2" "${@:3}" > /dev/null
}

# S3 rejects the upload if the file exists. That is fine after a partial upload, as long as the content is the same.
put_new() {
  if ! put "$1" "$2" --if-none-match '*'; then
    aws s3api get-object --bucket "$MAVEN_S3_BUCKET" --key "$2" "$work/existing" > /dev/null
    cmp -s "$1" "$work/existing" || fail "$version is already released with a different ${1##*/}. Use a new version."
    echo "${1##*/} is already there with the same content."
  fi
}

versions=("$source"/*/)
[ "${#versions[@]}" -eq 1 ] && [ -d "${versions[0]}" ] || fail "Expected exactly one version in $source."
version=$(basename "${versions[0]}")

if [[ $version == *-SNAPSHOT ]]; then
  target=$MAVEN_S3_PREFIX/snapshots/$artifact
  put_file=put
else
  target=$MAVEN_S3_PREFIX/releases/$artifact
  put_file=put_new
fi

# The metadata goes last, because it makes the new files visible.
for file in "$source/$version"/r2dbc-mysql-*; do
  "$put_file" "$file" "$target/$version/${file##*/}"
done
if [[ $version == *-SNAPSHOT ]]; then
  for file in "$source/$version"/maven-metadata.xml*; do
    put "$file" "$target/$version/${file##*/}"
  done
fi

# The local metadata only knows this version, so list all published ones.
aws s3api list-objects-v2 --bucket "$MAVEN_S3_BUCKET" --prefix "$target/" --delimiter / \
  --query 'CommonPrefixes[].[Prefix]' --output text > "$work/prefixes"
{
  echo '<?xml version="1.0" encoding="UTF-8"?>'
  echo '<metadata>'
  echo '  <groupId>com.bizzabo</groupId>'
  echo '  <artifactId>r2dbc-mysql</artifactId>'
  echo '  <versioning>'
  echo "    <latest>$version</latest>"
  [[ $version == *-SNAPSHOT ]] || echo "    <release>$version</release>"
  echo '    <versions>'
  sed -E 's|^.*/([^/]+)/$|      <version>\1</version>|' "$work/prefixes" | sort -V
  echo '    </versions>'
  echo "    <lastUpdated>$(date -u +%Y%m%d%H%M%S)</lastUpdated>"
  echo '  </versioning>'
  echo '</metadata>'
} > "$work/maven-metadata.xml"
for algorithm in md5 sha1; do
  openssl dgst "-$algorithm" -r "$work/maven-metadata.xml" | cut -d ' ' -f 1 | tr -d '\n' > "$work/maven-metadata.xml.$algorithm"
done
for file in "$work"/maven-metadata.xml*; do
  put "$file" "$target/${file##*/}"
done

# A snapshot's file name holds the exact version, such as 1.4.3-bz.1-20260131.120000-1.
jar=$(find "$source/$version" -name '*.jar' ! -name '*-sources.jar' ! -name '*-javadoc.jar')
exact=${jar##*/r2dbc-mysql-}
echo "version=$version" >> "${GITHUB_OUTPUT:-/dev/null}"
echo "Published \`com.bizzabo:r2dbc-mysql:${exact%.jar}\`, SHA-256 \`$(openssl dgst -sha256 -r "$jar" | cut -d ' ' -f 1)\`" \
  | tee -a "${GITHUB_STEP_SUMMARY:-/dev/null}"
