// Copyright 2023 Greptime Team
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! Connection options shared by table option validation and object store builders.

pub const ACCESS_KEY_ID: &str = "access_key_id";
pub const ACCESS_KEY_SECRET: &str = "access_key_secret";
pub const ALLOW_ANONYMOUS: &str = "allow_anonymous";
const BUCKET: &str = "bucket";
pub const DISABLE_EC2_METADATA: &str = "disable_ec2_metadata";
pub const ENABLE_VIRTUAL_HOST_STYLE: &str = "enable_virtual_host_style";
pub const ENDPOINT: &str = "endpoint";
pub const REGION: &str = "region";
const ROOT: &str = "root";
pub const SECRET_ACCESS_KEY: &str = "secret_access_key";
pub const SESSION_TOKEN: &str = "session_token";
pub const SKIP_SIGNATURE: &str = "skip_signature";

/// Returns whether the key is a supported S3 connection option.
pub fn is_supported_in_s3(key: &str) -> bool {
    [
        ENDPOINT,
        ACCESS_KEY_ID,
        SECRET_ACCESS_KEY,
        SESSION_TOKEN,
        REGION,
        ENABLE_VIRTUAL_HOST_STYLE,
        DISABLE_EC2_METADATA,
    ]
    .contains(&key)
}

/// Returns whether the key is a supported OSS connection option.
pub fn is_supported_in_oss(key: &str) -> bool {
    [
        ROOT,
        ALLOW_ANONYMOUS,
        SKIP_SIGNATURE,
        BUCKET,
        ENDPOINT,
        ACCESS_KEY_ID,
        ACCESS_KEY_SECRET,
    ]
    .contains(&key)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_is_supported_in_s3() {
        assert!(is_supported_in_s3(ENDPOINT));
        assert!(is_supported_in_s3(ACCESS_KEY_ID));
        assert!(is_supported_in_s3(SECRET_ACCESS_KEY));
        assert!(is_supported_in_s3(SESSION_TOKEN));
        assert!(is_supported_in_s3(REGION));
        assert!(is_supported_in_s3(ENABLE_VIRTUAL_HOST_STYLE));
        assert!(is_supported_in_s3(DISABLE_EC2_METADATA));
        assert!(!is_supported_in_s3("foo"))
    }

    #[test]
    fn test_is_supported_in_oss() {
        assert!(is_supported_in_oss(ROOT));
        assert!(is_supported_in_oss(ALLOW_ANONYMOUS));
        assert!(is_supported_in_oss(SKIP_SIGNATURE));
        assert!(is_supported_in_oss(BUCKET));
        assert!(is_supported_in_oss(ENDPOINT));
        assert!(is_supported_in_oss(ACCESS_KEY_ID));
        assert!(is_supported_in_oss(ACCESS_KEY_SECRET));
        assert!(!is_supported_in_oss("foo"));
        assert!(!is_supported_in_oss("BAR"));
    }
}
