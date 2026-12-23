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

use api::v1::Basic;
use base64::Engine;
use base64::prelude::BASE64_STANDARD;
use common_base::secrets::{ExposeSecret, SecretString};
use snafu::{OptionExt, ResultExt, ensure};

use crate::error::{self, InvalidAuthHeaderSnafu, Result, UnsupportedAuthSchemeSnafu};

#[derive(Debug)]
pub enum AuthScheme {
    Basic(Username, Password),
}

pub type Username = String;
pub type Password = SecretString;

impl TryFrom<&str> for AuthScheme {
    type Error = error::Error;

    fn try_from(value: &str) -> Result<Self> {
        let (scheme, encoded_credentials) =
            value.split_once(' ').context(InvalidAuthHeaderSnafu)?;

        ensure!(!encoded_credentials.contains(' '), InvalidAuthHeaderSnafu);

        match scheme.to_lowercase().as_str() {
            "basic" => decode_basic(encoded_credentials)
                .map(|(username, password)| AuthScheme::Basic(username, password)),
            other => UnsupportedAuthSchemeSnafu { name: other }.fail(),
        }
    }
}

impl From<AuthScheme> for api::v1::auth_header::AuthScheme {
    fn from(value: AuthScheme) -> Self {
        match value {
            AuthScheme::Basic(username, password) => {
                api::v1::auth_header::AuthScheme::Basic(Basic {
                    username,
                    password: password.expose_secret().clone(),
                })
            }
        }
    }
}

pub fn decode_basic(credential: &str) -> Result<(Username, Password)> {
    let decoded = BASE64_STANDARD
        .decode(credential)
        .context(error::InvalidBase64ValueSnafu)?;
    let as_utf8 =
        String::from_utf8(decoded).context(error::InvalidAuthHeaderInvalidUtf8ValueSnafu)?;

    if let Some((user_id, password)) = as_utf8.split_once(':') {
        return Ok((user_id.to_string(), password.to_string().into()));
    }

    InvalidAuthHeaderSnafu {}.fail()
}
