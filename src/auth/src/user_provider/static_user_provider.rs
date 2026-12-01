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

use async_trait::async_trait;
use snafu::OptionExt;

use crate::common::REDACTED_USER_PROVIDER_OPTION;
use crate::error::{InvalidConfigSnafu, Result};
use crate::user_provider::{
    PgAuthInfo, UserInfoMap, authenticate_with_credential, load_credential_from_file,
    parse_credential_line, postgres_auth_info_with_credential, warn_if_pg_scram_disabled,
};
use crate::{Identity, Password, UserInfoRef, UserProvider};

pub(crate) const STATIC_USER_PROVIDER: &str = "static_user_provider";

pub struct StaticUserProvider {
    users: UserInfoMap,
}

impl StaticUserProvider {
    pub(crate) fn new(value: &str) -> Result<Self> {
        let (mode, content) = value.split_once(':').context(InvalidConfigSnafu {
            value: REDACTED_USER_PROVIDER_OPTION,
            msg: "StaticUserProviderOption must be in format `<option>:<value>`",
        })?;
        match mode {
            "file" => {
                let users = load_credential_from_file(content)?;
                Ok(StaticUserProvider { users })
            }
            "cmd" => content
                .split(',')
                .map(|kv| {
                   parse_credential_line(kv).context(InvalidConfigSnafu {
                        value: REDACTED_USER_PROVIDER_OPTION,
                        msg: "StaticUserProviderOption cmd values must be in format `user=pwd[,user=pwd]`",
                    })
                })
                .collect::<Result<UserInfoMap>>()
                .map(|users| {
                    warn_if_pg_scram_disabled(&users);
                    StaticUserProvider { users }
                }),
            _ => InvalidConfigSnafu {
                value: REDACTED_USER_PROVIDER_OPTION,
                msg: "StaticUserProviderOption must be in format `file:<path>` or `cmd:<values>`",
            }
                .fail(),
        }
    }
}

#[async_trait]
impl UserProvider for StaticUserProvider {
    fn name(&self) -> &str {
        STATIC_USER_PROVIDER
    }

    async fn authenticate(&self, id: Identity<'_>, pwd: Password<'_>) -> Result<UserInfoRef> {
        authenticate_with_credential(&self.users, id, pwd)
    }

    async fn postgres_auth_info(&self, id: Identity<'_>, _catalog: &str) -> Result<PgAuthInfo> {
        postgres_auth_info_with_credential(&self.users, id)
    }

    async fn authorize(
        &self,
        _catalog: &str,
        _schema: &str,
        _user_info: &UserInfoRef,
    ) -> Result<()> {
        // default allow all
        Ok(())
    }
}

#[cfg(test)]
pub mod test {
    use std::fs::File;
    use std::io::{LineWriter, Write};

    use common_test_util::temp_dir::create_temp_dir;
    use pbkdf2::pbkdf2_hmac;
    use sha2::Sha256;

    use crate::UserProvider;
    use crate::user_info::DefaultUserInfo;
    use crate::user_provider::static_user_provider::StaticUserProvider;
    use crate::user_provider::{Identity, Password};

    #[tokio::test]
    async fn test_explicit_administrator() {
        for permission in ["", ":rw", ":ro", ":wo", ":admin"] {
            let provider =
                StaticUserProvider::new(&format!("cmd:user{permission}=secret")).unwrap();
            let user = provider
                .authenticate(
                    crate::Identity::UserId("user", None),
                    crate::Password::PlainText("secret".to_string().into()),
                )
                .await
                .unwrap();
            assert_eq!(user.is_admin(), permission == ":admin");
            if permission == ":admin" {
                let info = user.as_any().downcast_ref::<DefaultUserInfo>().unwrap();
                assert!(info.permission_mode().can_read());
                assert!(info.permission_mode().can_write());
            }
        }
    }

    async fn test_authenticate(provider: &dyn UserProvider, username: &str, password: &str) {
        let re = provider
            .authenticate(
                Identity::UserId(username, None),
                Password::PlainText(password.to_string().into()),
            )
            .await;
        let _ = re.unwrap();
    }

    async fn test_authenticate_fails(provider: &dyn UserProvider, username: &str, password: &str) {
        let re = provider
            .authenticate(
                Identity::UserId(username, None),
                Password::PlainText(password.to_string().into()),
            )
            .await;
        assert!(re.is_err());
    }

    fn pbkdf2_sha256_verifier(password: &str) -> String {
        let iterations = 4096;
        let salt = b"salt";
        let mut hash = [0u8; 32];
        pbkdf2_hmac::<Sha256>(password.as_bytes(), salt, iterations, &mut hash);
        format!(
            "pbkdf2_sha256:{iterations}:{}:{}",
            hex::encode(salt),
            hex::encode(hash)
        )
    }

    #[tokio::test]
    async fn test_authorize() {
        let user_info = DefaultUserInfo::with_name("root");
        let provider = StaticUserProvider::new("cmd:root=123456,admin=654321").unwrap();
        provider
            .authorize("catalog", "schema", &user_info)
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn test_inline_provider() {
        let provider = StaticUserProvider::new("cmd:root=123456,admin=654321").unwrap();
        test_authenticate(&provider, "root", "123456").await;
        test_authenticate(&provider, "admin", "654321").await;

        assert!(StaticUserProvider::new("cmd:user:readonyl=password").is_err());
    }

    #[tokio::test]
    async fn test_inline_provider_with_pbkdf2_sha256_verifier() {
        let provider =
            StaticUserProvider::new(&format!("cmd:root={}", pbkdf2_sha256_verifier("123456")))
                .unwrap();

        test_authenticate(&provider, "root", "123456").await;
        test_authenticate_fails(&provider, "root", "654321").await;
    }

    #[tokio::test]
    async fn test_file_provider() {
        let dir = create_temp_dir("test_file_provider");
        let file_path = format!("{}/test_file_provider", dir.path().to_str().unwrap());
        {
            // write a tmp file
            let file = File::create(&file_path);
            let file = file.unwrap();
            let mut lw = LineWriter::new(file);
            assert!(
                lw.write_all(
                    b"root=123456
invalid:readonyl=password
admin=654321",
                )
                .is_ok()
            );
            lw.flush().unwrap();
        }

        let param = format!("file:{file_path}");
        let provider = StaticUserProvider::new(param.as_str()).unwrap();
        test_authenticate(&provider, "root", "123456").await;
        test_authenticate(&provider, "admin", "654321").await;
        test_authenticate_fails(&provider, "invalid", "password").await;
    }
}
